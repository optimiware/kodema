package memory

import (
	"bytes"
	"context"
	"time"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// absenceGuard is the single declaration-derived switch for the absence
// guard. It mirrors ControllerEventCommitImplemented: the adapters consult the
// declaration, each keeps an overridable unexported gate for tests, and
// while the gate is off the guard refuses the unit before anything is staged.
var absenceGuard = store.AbsenceGuardImplemented

// Execute applies one complete commit unit against a transactional copy of the
// shared committed state and publishes it all-or-nothing.
//
// The whole unit is validated before any effect, then an existing receipt is
// consulted: equal content replays the original durable result and applies
// nothing, while changed content is refused. Locks are validated in the
// declared lock order, writes are applied in the declared write order, and the
// receipt, audit rows and event publication intent are published together with
// them. A refused, failed or canceled unit leaves no partial effect behind.
func (s *Store) Execute(ctx context.Context, scope tenancy.Scope, unit store.Unit) (store.UnitResult, error) {
	if err := ctx.Err(); err != nil {
		return store.UnitResult{}, err
	}
	if err := scope.Validate(); err != nil {
		return store.UnitResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.executeLocked(scope, unit, false)
}

// executeLocked applies one unit while the store lock is held. controller
// selects the cross-scope controller seam's rules: the caller already derived
// the owning scope from the execution row and the unit may contain only state
// rows inside that scope.
func (s *Store) executeLocked(scope tenancy.Scope, unit store.Unit, controller bool) (store.UnitResult, error) {
	if controller {
		// The controller holds execution-bound event/audit authority and never
		// commits receipts. Check before unit.Validate so a non-zero receipt
		// mode or expectation is always forbidden, never invalid_input.
		if unit.Receipt != nil || unit.ReceiptExpect != nil || unit.ReceiptMode != store.ReceiptInsert {
			return store.UnitResult{}, faultForbidden("the controller cannot commit a receipt")
		}
		if !controllerEventCommit && (len(unit.Audit) > 0 || len(unit.Events) > 0) {
			return store.UnitResult{}, faultForbidden("the controller cannot commit an audit row or event until the controller event write path is implemented")
		}
	}
	// The absence guard is declared and implemented by this adapter. While
	// the single declaration-derived gate is off the adapter refuses such a
	// unit before it stages anything, so a declared-but-unimplemented guard can
	// never be silently ignored.
	if !absenceGuard && unit.HasAbsenceGuard() {
		return store.UnitResult{}, faultInvalid("the memory adapter does not implement the absence guard")
	}
	// The whole unit is validated before it is planned, so a malformed absence
	// guard (or any other malformed shape) is invalid_input before any effect.
	if err := unit.Validate(); err != nil {
		return store.UnitResult{}, err
	}
	now := s.now()
	locks, err := planLocks(scope, unit.Locks)
	if err != nil {
		return store.UnitResult{}, err
	}
	writes, err := planUnitWrites(scope, unit.Writes)
	if err != nil {
		return store.UnitResult{}, err
	}

	if unit.Receipt != nil {
		if err := store.ValidateReceipt(scope, *unit.Receipt); err != nil {
			return store.UnitResult{}, err
		}
	}
	// Every event and audit row is validated against the same scope the unit is
	// applied under. For the controller that scope was derived from the
	// guarded execution row inside this atomic section, so a row in another
	// tenant or project refuses the whole unit before anything is staged.
	for _, audit := range unit.Audit {
		if err := store.ValidateAudit(scope, audit); err != nil {
			return store.UnitResult{}, err
		}
	}
	for _, envelope := range unit.Events {
		if err := store.ValidateEvent(scope, envelope); err != nil {
			return store.UnitResult{}, err
		}
	}

	// Resolve the receipt before staging anything. An equal-key insert replays
	// the original durable result and applies no business write, audit row or
	// event. A completion unit compare-and-sets on the stored completion marker
	// and content hash, so a concurrent second completer replays the first
	// result instead of overwriting it.
	var stored storedReceipt
	insertReceipt := unit.Receipt
	if record := unit.Receipt; record != nil {
		existing, found := s.state.receipts[record.Key]
		completing := unit.ReceiptMode == store.ReceiptComplete
		if completing && !found {
			return store.UnitResult{}, faultConflict("the receipt to complete is missing")
		}
		if found {
			if !store.SameContentHash(existing.ContentHash, record.ContentHash) ||
				(completing && !store.SameContentHash(existing.ContentHash, unit.ReceiptExpect.ContentHash)) {
				return store.UnitResult{}, fault.New(fault.ChangedIdempotencyContent,
					"a receipt with the same caller key already holds different request content")
			}
			if !completing || !existing.completedAt.IsZero() {
				return store.UnitResult{Replayed: true, Receipt: copyReceipt(existing.Record)}, nil
			}
			if unit.ReceiptExpect.Completed {
				return store.UnitResult{}, faultConflict("the receipt is not at the expected completion state")
			}
			// Completion updates the original row, retaining its identity and creation time.
			insertReceipt = nil
			stored = existing
			stored.Result = record.Result
			stored.ExecutionID = record.ExecutionID
			if record.SnapshotHash != nil {
				stored.SnapshotHash = record.SnapshotHash
			}
		} else {
			stored.Record = *record
		}
		if unit.ReceiptMode != store.ReceiptInsertIncomplete {
			stored.completedAt = record.At
			if stored.Result == nil {
				stored.Result = []byte{}
			}
		}
	}
	if err := checkPublicationIdentities(s.state, insertReceipt, unit.Audit, unit.Events); err != nil {
		return store.UnitResult{}, err
	}

	staged := s.state.clone()
	if err := applyLocks(staged, scope, locks, now, controller); err != nil {
		return store.UnitResult{}, err
	}
	for _, write := range writes {
		if err := applyWrite(staged, scope, write, now, controller); err != nil {
			return store.UnitResult{}, err
		}
		if write.table == "threads" && !write.delete {
			// Plan writes also arrive through the existing turn CAS. Retain
			// opaque legacy refs, but require canonical keys on a bound row.
			values, _ := staged.row(write.table, write.identity)
			revision, ok := asUint64(values["plan_revision"])
			ref, _ := values["plan_ref"].(string)
			if !ok || revision > coding.MaxRevision || (values["base_commit"] != nil &&
				(values["topic_kind"] != nil || values["plan_ref"] == "" || !coding.ValidPlan(ref, revision))) {
				return store.UnitResult{}, faultInvalid("invalid stored thread plan or coding topic")
			}
		}
	}
	if unit.Receipt != nil {
		stored.Record = copyReceipt(stored.Record)
		staged.receipts[stored.Key] = stored
	}
	staged.audits = append(staged.audits, unit.Audit...)
	for _, envelope := range unit.Events {
		staged.sequence++
		staged.pendingTriggers[len(staged.events)] = true
		staged.events = append(staged.events, CommittedEvent{
			Sequence: staged.sequence,
			Envelope: copyEnvelope(envelope),
		})
	}

	// FailNextCommit simulates a failure after the unit is fully staged and
	// before anything is published. The armed error is returned unchanged and
	// the staged copy is discarded, so no effect becomes visible and no
	// publication sequence is consumed.
	if s.failNext != nil {
		armed := s.failNext
		s.failNext = nil
		return store.UnitResult{}, armed
	}

	s.state = staged
	result := store.UnitResult{Replayed: false}
	if unit.Receipt != nil {
		result.Receipt = copyReceipt(stored.Record)
	}
	return result, nil
}

// applyLocks verifies every locked row exists inside the unit scope, then
// asserts every read-only guard. A zero-row lock or guard is a version_conflict:
// the row is missing, out of scope, or no longer at the expected version, so the
// unit must not continue. Under the controller seam a row that exists outside
// the derived owning scope is forbidden rather than merely missing.
//
// An absence guard is the inverse: it scans the staged table for a row whose
// registered unique-key columns equal the guard key and is a version_conflict
// when one exists. NULL matches only NULL, so a tenant-wide key and a project
// key are different identities. The check runs inside the store's single atomic
// section before any write, so a concurrently committed first grant and this
// unit cannot both succeed.
func applyLocks(staged *state, scope tenancy.Scope, locks []plannedLock, now time.Time, controller bool) error {
	for _, lock := range locks {
		if lock.absence {
			if _, present := absenceMatch(staged, lock); present {
				return faultConflict("an absence guard matched an existing row")
			}
			continue
		}
		values, ok := staged.visible(lock.meta, scope, lock.table, lock.identity, lock.tenantWide)
		if !ok {
			if controller && staged.hasRow(lock.table, lock.identity) {
				return faultForbidden("a locked row is outside the owning scope")
			}
			return faultConflict("a locked row is missing or out of scope")
		}
		if lock.bindingCount > 0 {
			count := 0
			for _, row := range staged.rows["resource_bindings"] {
				if row["tenant_id"] == string(scope.TenantID) && row["project_id"] == string(scope.ProjectID) &&
					(lock.table == "projects" || row["resource_id"] == lock.identity) {
					count++
				}
			}
			if count != lock.bindingCount {
				return faultConflict("the observed binding set changed")
			}
		}
		if lock.guarded {
			if lock.expectVersion != 0 {
				current, ok := asUint64(values["version"])
				if !ok || current != lock.expectVersion {
					return faultConflict("a guarded row was not at the expected version")
				}
			}
			for name, expected := range lock.expect {
				if !valuesEqual(values[name], expected) {
					return faultConflict("a guarded row no longer matches its expected column values")
				}
			}
		}
		if lock.deadline != nil {
			if err := checkDeadline(values, *lock.deadline, now); err != nil {
				return err
			}
		}
	}
	return nil
}

// absenceMatch returns the identity of a staged row whose registered unique-key
// columns equal the guard key. Every registered column must match exactly, and a
// NULL key column matches only a NULL stored value, so a tenant-wide row never
// satisfies a project-scoped guard and vice versa.
func absenceMatch(staged *state, lock plannedLock) (string, bool) {
	for identity, values := range staged.rows[lock.table] {
		matched := true
		for _, name := range lock.keyColumns {
			if !valuesEqual(values[name], lock.key[name]) {
				matched = false
				break
			}
		}
		if matched {
			return identity, true
		}
	}
	return "", false
}

// checkDeadline asserts that the guarded timestamp column of the row is
// strictly after the transaction clock. A NULL value or a value at or before
// the clock is deadline_expired.
func checkDeadline(values map[string]any, guard store.DeadlineGuard, now time.Time) error {
	stamp, ok := values[guard.Column].(time.Time)
	if !ok || !stamp.After(now) {
		return fault.New(fault.DeadlineExpired, "the guarded timestamp is not strictly after the transaction clock")
	}
	return nil
}

// applyWrite applies one validated write to the staged state. A duplicate insert
// and a zero-row update or delete are version_conflict, never a silent success,
// and so is an insert or update whose row violates a declared uniqueness rule.
// Under the controller seam a row that exists outside the derived owning scope
// is forbidden. An event write is the publisher's publish_state transition, not
// a generic business-row write.
func applyWrite(staged *state, scope tenancy.Scope, write plannedWrite, now time.Time, controller bool) error {
	if write.table == "events" {
		return applyEventPublishWrite(staged, scope, write)
	}
	switch {
	case write.insert:
		if _, exists := staged.row(write.table, write.identity); exists {
			return faultConflict("an inserted row already exists")
		}
		values := copyValues(write.values)
		switch write.table {
		case "projects":
			if _, present := values["coding_defaults_version"]; !present {
				values["coding_defaults_version"] = int64(1)
			}
		case "threads":
			for _, name := range []string{"work_revision", "plan_revision"} {
				if _, present := values[name]; !present {
					values[name] = int64(0)
				}
			}
		}
		values["id"] = write.identity
		if write.meta.hasTenant {
			values["tenant_id"] = string(scope.TenantID)
		}
		if write.meta.hasProject {
			if scope.TenantScoped() {
				values["project_id"] = nil
			} else {
				values["project_id"] = string(scope.ProjectID)
			}
		}
		if staged.rows[write.table] == nil {
			staged.rows[write.table] = make(map[string]map[string]any)
		}
		staged.rows[write.table][write.identity] = values
		return checkUnique(staged, write)
	case write.delete:
		values, ok := staged.visible(write.meta, scope, write.table, write.identity, false)
		if !ok {
			if controller && staged.hasRow(write.table, write.identity) {
				return faultForbidden("a deleted row is outside the owning scope")
			}
			return faultConflict("a deleted row is missing or out of scope")
		}
		if err := checkWriteGuards(values, write); err != nil {
			return err
		}
		if write.deadline != nil {
			if err := checkDeadline(values, *write.deadline, now); err != nil {
				return err
			}
		}
		delete(staged.rows[write.table], write.identity)
		return nil
	default:
		values, ok := staged.visible(write.meta, scope, write.table, write.identity, false)
		if !ok {
			if controller && staged.hasRow(write.table, write.identity) {
				return faultForbidden("an updated row is outside the owning scope")
			}
			return faultConflict("an updated row is missing or out of scope")
		}
		if err := checkWriteGuards(values, write); err != nil {
			return err
		}
		if write.deadline != nil {
			if err := checkDeadline(values, *write.deadline, now); err != nil {
				return err
			}
		}
		for name, value := range write.values {
			values[name] = copyValue(value)
		}
		if write.meta.hasVersion && write.expectVersion != 0 {
			current, ok := asUint64(values["version"])
			if !ok {
				return faultInternal("the stored row has no usable version")
			}
			values["version"] = int64(current + 1)
		}
		return checkUnique(staged, write)
	}
}

// applyEventPublishWrite updates guarded delivery metadata on a scoped event.
func applyEventPublishWrite(staged *state, scope tenancy.Scope, write plannedWrite) error {
	for index := range staged.events {
		committed := &staged.events[index]
		if string(committed.Envelope.ID) != write.identity {
			continue
		}
		if !scopeVisible(scope, committed.Envelope.Scope) {
			return faultConflict("an updated event is missing or out of scope")
		}
		values := eventRowValues(*committed)
		if err := checkWriteGuards(values, write); err != nil {
			return err
		}
		if due, ok := write.values["trigger_due"].(int64); ok {
			committed.TriggerDue = due
			if due == 1<<63-1 {
				delete(staged.pendingTriggers, index)
			}
			committed.TriggerBlockers = bytes.Clone(write.values["trigger_blockers"].([]byte))
			return nil
		}
		published, ok := write.values["publish_state"].(string)
		if !ok {
			return faultInvalid("an event publication write must set publish_state")
		}
		committed.Published = published == "published"
		return nil
	}
	return faultConflict("an updated event is missing or out of scope")
}

// checkPublicationIdentities enforces the primary-key uniqueness the PostgreSQL
// reference gets from its receipts, events and audit primary keys. A receipt,
// event or audit id that already exists in committed state, or appears twice in
// the same unit, is a version_conflict before anything is staged or published,
// so the whole unit rolls back and no publication sequence is consumed. A
// completion unit passes no record: it advances the row already stored under
// the same receipt key.
func checkPublicationIdentities(committed *state, record *receipt.Record, audits []event.Audit, events []event.Envelope) error {
	if record != nil {
		for _, existing := range committed.receipts {
			if existing.ID == record.ID {
				return faultConflict("a receipt with the same id already exists")
			}
		}
	}
	auditIDs := make(map[string]struct{}, len(audits))
	for _, audit := range audits {
		identity := string(audit.ID)
		if _, duplicate := auditIDs[identity]; duplicate {
			return faultConflict("an audit row with the same id appears twice in one unit")
		}
		auditIDs[identity] = struct{}{}
		for _, existing := range committed.audits {
			if existing.ID == audit.ID {
				return faultConflict("an audit row with the same id already exists")
			}
		}
	}
	eventIDs := make(map[string]struct{}, len(events))
	for _, envelope := range events {
		identity := string(envelope.ID)
		if _, duplicate := eventIDs[identity]; duplicate {
			return faultConflict("an event with the same id appears twice in one unit")
		}
		eventIDs[identity] = struct{}{}
		for _, existing := range committed.events {
			if existing.Envelope.ID == envelope.ID {
				return faultConflict("an event with the same id already exists")
			}
		}
	}
	return nil
}

// checkWriteGuards asserts the optimistic version and explicit column
// expectations of one update or delete against the staged row.
func checkWriteGuards(values map[string]any, write plannedWrite) error {
	if write.meta.hasVersion && write.expectVersion != 0 {
		current, ok := asUint64(values["version"])
		if !ok || current != write.expectVersion {
			return faultConflict("a written row was not at the expected version")
		}
	}
	for name, expected := range write.expect {
		if !valuesEqual(values[name], expected) {
			return faultConflict("a written row no longer matches its expected column values")
		}
	}
	return nil
}

// CommittedEvent is one committed event row and its global publication sequence.
type CommittedEvent struct {
	TriggerDue      int64
	TriggerBlockers []byte
	Sequence        uint64
	Envelope        event.Envelope
	// Published reports the events.publish_state acknowledgement. A committed
	// row is publication intent until the outbox marks it published.
	Published bool
}
