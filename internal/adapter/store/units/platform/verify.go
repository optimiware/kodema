package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/adapter/store/units/workpush"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// reportOperation is the declared registry operation a verified report commits
// under. It is also the receipt key operation of every report.
const reportOperation = "resource.report"

// RecordAdapter is the store-backed verify.RecordPort.
//
// Record maps one verification record to a single verifications row and commits
// it together with the unit's receipt, audit rows and event publication intent.
// The current-authority reads the capability attached become read-only locks, so
// a service, binding, actor or execution fact that changed after the capability
// observed it refuses the commit instead of persisting a stale fact.
type RecordAdapter struct {
	executor store.Executor
	scanner  store.Scanner
}

// NewRecordAdapter builds the verification record adapter.
func NewRecordAdapter(executor store.Executor, scanner store.Scanner) (*RecordAdapter, error) {
	if executor == nil {
		return nil, fault.New(fault.InvalidInput, "verification record adapter requires an executor")
	}
	return &RecordAdapter{executor: executor, scanner: scanner}, nil
}

var _ verify.RecordPort = (*RecordAdapter)(nil)

// Record commits one durable verification record.
func (adapter *RecordAdapter) Record(ctx context.Context, unit verify.RecordUnit) (verify.RecordResult, error) {
	if err := unit.Owner.Validate(); err != nil {
		return verify.RecordResult{}, err
	}
	if unit.Record.Scope != unit.Owner {
		return verify.RecordResult{}, fault.New(fault.Forbidden, "verification record scope does not match the unit owner")
	}
	if _, err := verify.ParseVerificationID(string(unit.Record.ID)); err != nil {
		return verify.RecordResult{}, err
	}
	workLocks, err := adapter.guardWork(ctx, &unit)
	if err != nil {
		return verify.RecordResult{}, err
	}
	if r := unit.Record; r.Approved && r.Operation == "git.ref.update" && (r.DecisionID != "" || r.MatchedRequestID != "") {
		exec, action := r.ExecutionID, r.MatchedRequestID
		if r.DecisionID != "" {
			row, err := adapter.executor.Read(ctx, unit.Owner, approvalDecisionsTable, string(r.DecisionID))
			if err != nil {
				return verify.RecordResult{}, err
			}
			decision, err := decodeApprovalDecisionRow(row, unit.Owner)
			if err != nil {
				return verify.RecordResult{}, err
			}
			exec, action = decision.ExecutionID, decision.ActionID
		}
		source, err := adapter.executor.Read(ctx, unit.Owner, executionsTable, string(exec))
		if err != nil {
			return verify.RecordResult{}, err
		}
		review, err := snapshotdoc.ReviewLock(ctx, adapter.executor, adapter.scanner, unit.Owner, source, action, true)
		if err != nil {
			return verify.RecordResult{}, err
		}
		if review != nil {
			// A partial subject may be useful to other services but can never
			// describe the Git effect authorized by a coding review.
			for _, name := range []string{"ref", "expected_base", "candidate"} {
				field, ok := r.Subject.Field(name)
				if !ok || field.Kind != verify.KindString || field.Value == "" {
					return verify.RecordResult{}, fault.New(fault.Forbidden, "incomplete coding approval subject")
				}
			}
			f, err := workpush.BindingFence(ctx, adapter.executor, unit.Owner, review.ThreadID, review.Pin)
			if err != nil {
				return verify.RecordResult{}, err
			}
			if f.Pin.RepositoryBindingID != string(r.BindingID) || f.Pin.RepositoryResourceID != string(r.ResourceID) || f.Binding.Values["service_id"] != string(r.CallingService) {
				return verify.RecordResult{}, fault.New(fault.Forbidden, "review belongs to another Git binding")
			}
			binding, err := store.CodingBindingLock(f.Binding)
			if err != nil {
				return verify.RecordResult{}, err
			}
			review.Lock.Expect["repository_binding_id"] = f.Pin.RepositoryBindingID
			review.Lock.Expect["repository_binding_sha256"] = f.Pin.RepositoryBindingSHA256[:]
			workLocks = append(workLocks, binding, review.Lock)
		}
	}
	values, err := verificationRowValues(unit.Record)
	if err != nil {
		return verify.RecordResult{}, err
	}
	locks, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Owner, unit.Authority, authorityFacts{
		ExecutionID: unit.Record.ExecutionID,
		ActionID:    unit.Record.ActionID,
		ActorKind:   unit.Record.Actor.Kind,
	})
	if err != nil {
		return verify.RecordResult{}, err
	}
	if unit.Record.Approved && unit.Record.DecisionID != "" && unit.DecisionVersion > 0 {
		locks = append(locks, store.Lock{
			Table:         approvalDecisionsTable,
			IDs:           []string{string(unit.Record.DecisionID)},
			ExpectVersion: unit.DecisionVersion,
		})
	}
	result, err := adapter.executor.Execute(ctx, unit.Owner, store.Unit{
		Locks: append(locks, workLocks...),
		Writes: []store.Write{{
			Table:  verificationsTable,
			ID:     string(unit.Record.ID),
			Insert: true,
			Values: values,
		}},
		Receipt: receiptPointer(unit.Receipt),
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	})
	if err != nil {
		return verify.RecordResult{}, err
	}
	if result.Replayed {
		var replayed verify.RecordResult
		if err := decodeJSON(result.Receipt.Result, &replayed, "result"); err != nil {
			return verify.RecordResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return verify.RecordResult{ID: unit.Record.ID, WorkPush: unit.Record.WorkPush}, nil
}

func (adapter *RecordAdapter) guardWork(ctx context.Context, unit *verify.RecordUnit) ([]store.Lock, error) {
	r := &unit.Record
	if r.WorkPush != nil || (unit.WorkAttempt != nil && r.Operation != string(resource.OperationGitRefUpdate)) {
		return nil, fault.New(fault.Forbidden, "unexpected work authorization")
	}
	if r.Operation != string(resource.OperationGitRefUpdate) || r.Result != verify.ResultApproved {
		return nil, nil
	}
	fields := make(map[string]string)
	for _, field := range r.Subject.Fields {
		fields[field.Name] = field.Value
	}
	ref := fields["ref"]
	if unit.WorkAttempt == nil {
		// Noncoding threads keep their legacy workflow. The initial ref stays
		// reserved even after rotation, and recovery refs never become generic.
		thread, work := strings.CutPrefix(ref, "refs/heads/work/")
		if !work {
			return nil, nil
		}
		if suffix, ok := strings.CutPrefix(thread, "recovery."); ok && len(suffix) == 32 && strings.Trim(suffix, "0123456789abcdef") == "" {
			return nil, fault.New(fault.Forbidden, "reserved recovery ref")
		}
		if !id.Valid(thread) {
			return nil, nil
		}
		row, err := adapter.threadOwner(ctx, unit.Owner, thread)
		if err == nil && row.Values == nil {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if row.Values["base_commit"] != nil {
			// Resource IDs can be remapped by policy. Only an authoritative
			// distinct physical repository permits the legacy path.
			path := unit.WorkRepository
			owner, _ := row.Values["repository"].(string)
			if !api.ValidRepositoryName(path) || !coding.ValidRepository(owner) || owner == path ||
				row.Values["tenant_id"] != string(unit.Owner.TenantID) {
				return nil, fault.New(fault.Forbidden, "managed ref requires work attempt")
			}
			binding, err := adapter.executor.Read(ctx, unit.Owner, "resource_bindings", string(r.BindingID))
			if err != nil {
				return nil, err
			}
			data, _ := binding.Values["metadata"].([]byte)
			var meta map[string]string
			if binding.Values["tenant_id"] != string(unit.Owner.TenantID) || binding.Values["project_id"] != string(unit.Owner.ProjectID) ||
				binding.Values["resource_id"] != string(r.ResourceID) || binding.Values["service_id"] != string(r.CallingService) ||
				json.Unmarshal(data, &meta) != nil || meta["repository"] != path {
				return nil, fault.New(fault.Forbidden, "repository path not confirmed")
			}
			// This is an ordinary (possibly admin) binding, not a new coding
			// selection. Pin its identity and path even across ID reuse.
			version, err := intValue(binding, "version")
			created, createdErr := timeValue(binding, "created_at")
			if err != nil || version <= 0 || createdErr != nil || created.IsZero() {
				return nil, fault.New(fault.Forbidden, "invalid repository binding")
			}
			return []store.Lock{{Table: "resource_bindings", IDs: []string{string(r.BindingID)}, ExpectVersion: uint64(version),
				Expect: map[string]any{"resource_id": string(r.ResourceID), "service_id": string(r.CallingService), "metadata": data, "created_at": created}}}, nil
		}
		if row.Values["project_id"] != string(unit.Owner.ProjectID) {
			return nil, nil
		}
		return []store.Lock{{Table: "threads", IDs: []string{thread}, Expect: map[string]any{"base_commit": nil}}}, nil
	}
	res, err := workpush.Guard(ctx, adapter.executor, unit.Owner, *unit.WorkAttempt, r.Actor, r.ActionID)
	if err != nil {
		return nil, err
	}
	old, present := fields["expected_base"]
	if !present || old != res.Lease.OldTip || ref != res.WorkRef || fields["candidate"] == res.Lease.CheckoutCommit ||
		res.ResourceID != string(r.ResourceID) || res.BindingID != string(r.BindingID) ||
		r.DecisionID != "" || r.RequestedApproval != (request.Assignment{}) {
		return nil, fault.New(fault.Forbidden, "work effect outside reservation")
	}
	r.WorkPush = &res.Lease
	return res.Locks, nil
}

// Thread IDs are primary keys. A policy change can route the same tenant
// repository to another project, so a scoped miss isn't proof of absence.
// Only read that one ID, never return another project's data to the caller.
func (adapter *RecordAdapter) threadOwner(ctx context.Context, scope tenancy.Scope, thread string) (store.Row, error) {
	row, err := adapter.executor.Read(ctx, scope, "threads", thread)
	if class, _ := fault.ClassOf(err); class != fault.NotFound {
		return row, err
	}
	if adapter.scanner == nil {
		return store.Row{}, fault.New(fault.DependencyUnavailable, "work ownership unavailable")
	}
	tenant := tenancy.Scope{TenantID: scope.TenantID}
	query := store.ScanQuery{Table: "projects", OrderBy: []store.Order{{Column: "id"}}, Limit: store.MaxQueryLimit}
	for {
		page, err := adapter.scanner.Query(ctx, tenant, query)
		if err != nil {
			return store.Row{}, err
		}
		for _, project := range page.Rows {
			key, err := textValue(project, "id")
			if err != nil {
				return store.Row{}, err
			}
			if key == string(scope.ProjectID) {
				continue
			}
			other := tenancy.Scope{TenantID: scope.TenantID, ProjectID: id.ProjectID(key)}
			row, err := adapter.executor.Read(ctx, other, "threads", thread)
			if class, _ := fault.ClassOf(err); class != fault.NotFound {
				return row, err
			}
		}
		if !page.HasMore {
			return store.Row{}, nil
		}
		query.After = page.Next
	}
}

// verificationRowValues maps every Record field onto its declared column. A
// verification precedes the reported effect, so the table carries no
// source-event identity.
func verificationRowValues(record verify.Record) (map[string]any, error) {
	subject, err := jsonValue(record.Subject)
	if err != nil {
		return nil, err
	}
	approval, err := nullableJSON(optionalAssignment(record.RequestedApproval))
	if err != nil {
		return nil, err
	}
	values := map[string]any{
		"actor_kind":         string(record.Actor.Kind),
		serviceIDColumn:      string(record.CallingService),
		actorIDColumn:        string(record.Actor.ID),
		executionIDColumn:    nullableIdentity(string(record.ExecutionID)),
		actionIDColumn:       nullableIdentity(string(record.ActionID)),
		bindingIDColumn:      string(record.BindingID),
		resourceIDColumn:     string(record.ResourceID),
		operationColumn:      record.Operation,
		subjectColumn:        subject,
		requestedApprovalCol: approval,
		decisionIDColumn:     nullableIdentity(string(record.DecisionID)),
		"matched_request_id": nullableIdentity(string(record.MatchedRequestID)),
		resultColumn:         string(record.Result),
		approvedColumn:       record.Approved,
		createdAtColumn:      record.At,
	}
	if p := record.WorkPush; p != nil {
		data, err := jsonValue(p)
		if err != nil {
			return nil, err
		}
		values["work_parent_id"], values["work_push"] = p.WorkAttempt.ExecutionID, data
	}
	return values, nil
}

// ReportAdapter is the store-backed verify.ReportPort.
//
// Report guards the cited verification row inside the commit and applies the
// complete receipt, audit rows and accepted resource.verified event as one
// store.Unit. Report deduplication is the receipts partial unique identity
// (resource.report keyed by the reporting service principal and the
// source-event caller key); an equal retry replays the original ReportResult
// before any lock or write, and changed content is refused by the executor.
type ReportAdapter struct {
	executor store.Executor
	scanner  store.Scanner
}

// NewReportAdapter builds the verified report adapter.
func NewReportAdapter(executor store.Executor, scanner store.Scanner) (*ReportAdapter, error) {
	if executor == nil {
		return nil, fault.New(fault.InvalidInput, "verified report adapter requires an executor")
	}
	return &ReportAdapter{executor: executor, scanner: scanner}, nil
}

var _ verify.ReportPort = (*ReportAdapter)(nil)

// Report commits one verified resource report.
func (adapter *ReportAdapter) Report(ctx context.Context, unit verify.ReportUnit) (verify.ReportResult, error) {
	if err := unit.Owner.Validate(); err != nil {
		return verify.ReportResult{}, err
	}
	if _, err := verify.ParseVerificationID(string(unit.VerificationID)); err != nil {
		return verify.ReportResult{}, err
	}
	if unit.SourceEventID == "" || len(unit.SourceEventID) > id.MaxIDLength {
		return verify.ReportResult{}, fault.New(fault.InvalidInput, "report source event id is invalid")
	}
	accepted, err := acceptedReportEvent(unit.Events)
	if err != nil {
		return verify.ReportResult{}, err
	}
	if err := validateReportUnit(unit, accepted); err != nil {
		return verify.ReportResult{}, err
	}
	locks, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Owner, unit.Authority, authorityFacts{
		// A report is committed by an authenticated service; resource.report
		// carries no execution/action authority read.
		ActorKind: identity.KindService,
	})
	if err != nil {
		return verify.ReportResult{}, err
	}
	// The cited verification record is the report's durable causation. Locking
	// it proves the referenced fact still exists in the report scope inside the
	// same transaction; the typed linkage check belongs to the capability.
	locks = append(locks, store.Lock{Table: verificationsTable, IDs: []string{string(unit.VerificationID)}})
	if unit.ApprovalVerificationID != "" && unit.ApprovalVerificationID != unit.VerificationID {
		locks = append(locks, store.Lock{Table: verificationsTable, IDs: []string{string(unit.ApprovalVerificationID)}})
	}
	receiptRecord := unit.Receipt
	var writes []store.Write
	if unit.WorkParentID != "" {
		if accepted.CorrelationID != unit.WorkParentID || unit.EventType != "git.ref.updated" {
			return verify.ReportResult{}, fault.New(fault.Forbidden, "invalid managed event")
		}
		// The source receipt replays before CAS. A different source cannot
		// reuse a verification to mint a second applied effect.
		writes = []store.Write{{Table: verificationsTable, ID: string(unit.VerificationID),
			Expect: map[string]any{"work_parent_id": unit.WorkParentID, "work_event_id": nil, "work_source_id": nil},
			Values: map[string]any{"work_event_id": string(accepted.ID), "work_source_id": unit.SourceEventID}}}
	}
	commit := store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &receiptRecord,
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	}
	result, err := adapter.executor.Execute(ctx, unit.Owner, commit)
	if class, _ := fault.ClassOf(err); class == fault.VersionConflict && unit.WorkParentID != "" {
		// Concurrent identical reports can both miss the receipt before the
		// loser waits on the verification CAS. Re-enter receipt-first once,
		// without refreshing any authority, linkage or write expectation.
		result, err = adapter.executor.Execute(ctx, unit.Owner, commit)
	}
	if err != nil {
		return verify.ReportResult{}, err
	}
	if result.Replayed {
		var replayed verify.ReportResult
		if err := decodeJSON(result.Receipt.Result, &replayed, "result"); err != nil {
			return verify.ReportResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return verify.ReportResult{
		VerificationID: unit.VerificationID,
		EventID:        accepted.ID,
		Replayed:       false,
	}, nil
}

// validateReportUnit checks the durable consistency facts the report adapter
// owns. These are not policy decisions: the capability already authorized the
// report and built the receipt. They prove the unit it built can only commit
// under the exact deduplication identity and causation the report contract
// names, so a missing receipt or a receipt for another principal, operation or
// source event can never publish an event without deduplication.
func validateReportUnit(unit verify.ReportUnit, accepted event.Envelope) error {
	if unit.Receipt.ID == "" {
		return fault.New(fault.InvalidInput, "report unit requires a deduplication receipt")
	}
	if err := unit.Receipt.Key.Validate(); err != nil {
		return err
	}
	key := unit.Receipt.Key
	if key.TenantID != unit.Owner.TenantID || key.ProjectID != unit.Owner.ProjectID {
		return fault.New(fault.InvalidInput, "report receipt key is outside the unit scope")
	}
	if key.PrincipalID != id.PrincipalID(unit.ReportingService) {
		return fault.New(fault.InvalidInput, "report receipt principal is not the reporting service")
	}
	if key.Operation != reportOperation {
		return fault.New(fault.InvalidInput, fmt.Sprintf("report receipt operation %q is not %q", key.Operation, reportOperation))
	}
	if key.CallerKey != unit.SourceEventID {
		return fault.New(fault.InvalidInput, "report receipt caller key is not the source event id")
	}
	if accepted.Source.PrincipalID != id.PrincipalID(unit.ReportingService) {
		return fault.New(fault.InvalidInput, "accepted report event source is not the reporting service")
	}
	if accepted.CausationID != string(unit.VerificationID) {
		return fault.New(fault.InvalidInput, "accepted report event causation is not the verification id")
	}
	return nil
}

// acceptedReportEvent returns the exactly-one accepted resource.verified
// envelope of a report unit. The binding-declared type check belongs to the
// capability that holds the binding; the adapter proves the committed event
// shape is the accepted one.
func acceptedReportEvent(envelopes []event.Envelope) (event.Envelope, error) {
	var accepted event.Envelope
	count := 0
	for _, envelope := range envelopes {
		if envelope.Type != event.TypeVerifiedReport {
			continue
		}
		accepted = envelope
		count++
	}
	if count != 1 {
		return event.Envelope{}, fault.New(fault.InvalidInput, "verified report unit must carry exactly one resource.verified event")
	}
	return accepted, nil
}

// EvidenceReader is the store-backed verify.EvidenceReader.
//
// ReadEvidence returns the durable prior request facts of one execution: actions
// that are request actions, succeeded, and resolved with a pass decision. The
// typed approval match itself stays in the verifier; the adapter returns the
// stored assignment, subject and resolution time unchanged.
//
// The action row's request_subject column carries the immutable
// definition.Subject the request-activation adapter persisted (an object keyed
// by field name with literal/reference values). A request used as approval
// evidence carries its `operation` and `resource` in that subject alongside the
// effect fields (KODEMA.md, S05 §4), so the reader derives both from the stored
// literals instead of echoing the query. This reader decodes that exact shape
// strictly and converts it to verify.Subject; a reference that was never
// resolved, an unknown value shape or an empty recorded subject is an
// internal_failure, never a silently empty subject.
//
// A subject that omits either approval field is still returned as evidence, but
// with that field empty. The verifier's exact operation/resource comparison
// then fails closed: a missing stored fact can never match a validated query,
// and one malformed historical row does not fail the whole read.
type EvidenceReader struct {
	scanner store.Scanner
}

// NewEvidenceReader builds the evidence reader.
func NewEvidenceReader(scanner store.Scanner) (*EvidenceReader, error) {
	if scanner == nil {
		return nil, fault.New(fault.InvalidInput, "evidence reader requires a scanner")
	}
	return &EvidenceReader{scanner: scanner}, nil
}

var _ verify.EvidenceReader = (*EvidenceReader)(nil)

// ReadEvidence returns every matching prior-request fact in one execution.
func (reader *EvidenceReader) ReadEvidence(ctx context.Context, query verify.EvidenceQuery) ([]verify.Evidence, error) {
	if err := query.Validate(); err != nil {
		return nil, err
	}
	evidence := make([]verify.Evidence, 0)
	cursor := ""
	for {
		page, err := reader.scanner.Query(ctx, query.Scope, store.ScanQuery{
			Table: actionsTable,
			Equals: map[string]any{
				executionIDColumn:     string(query.ExecutionID),
				"kind":                requestActionKind,
				stateColumn:           succeededActionState,
				requestDecisionColumn: passRequestDecision,
			},
			OrderBy: []store.Order{{Column: idColumn}},
			After:   cursor,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			fact, err := decodeEvidenceRow(row, query)
			if err != nil {
				return nil, err
			}
			evidence = append(evidence, fact)
		}
		if !page.HasMore {
			return evidence, nil
		}
		cursor = page.Next
	}
}

func decodeEvidenceRow(row store.Row, query verify.EvidenceQuery) (verify.Evidence, error) {
	actionID, err := textValue(row, idColumn)
	if err != nil {
		return verify.Evidence{}, err
	}
	decision, err := textValue(row, requestDecisionColumn)
	if err != nil {
		return verify.Evidence{}, err
	}
	assignmentBytes, err := bytesValue(row, assignmentColumn)
	if err != nil {
		return verify.Evidence{}, err
	}
	subjectBytes, err := bytesValue(row, requestSubjectColumn)
	if err != nil {
		return verify.Evidence{}, err
	}
	resolvedAt, err := nullableTimeValue(row, requestResolvedAtCol)
	if err != nil {
		return verify.Evidence{}, err
	}
	var assignment request.Assignment
	if err := decodeJSON(assignmentBytes, &assignment, assignmentColumn); err != nil {
		return verify.Evidence{}, err
	}
	stored, subject, err := decodeStoredSubject(subjectBytes)
	if err != nil {
		return verify.Evidence{}, err
	}
	// The approval operation and resource are stored literals of the immutable
	// request subject. A missing field stays empty so the verifier's exact
	// comparison refuses the evidence instead of this read failing.
	operation, _ := storedLiteral(stored, approvalOperationField)
	resourceID, _ := storedLiteral(stored, approvalResourceField)
	return verify.Evidence{
		ExecutionID: query.ExecutionID,
		ActionID:    id.ActionID(actionID),
		Assignment:  assignment,
		Operation:   operation,
		ResourceID:  resource.ResourceID(resourceID),
		Subject:     subject,
		Decision:    request.Decision(decision),
		ResolvedAt:  resolvedAt,
	}, nil
}

// The stored request subject field names that carry the approval's operation
// and resource (KODEMA.md, S05 §4).
const (
	approvalOperationField = "operation"
	approvalResourceField  = "resource"
)

// storedLiteral returns one stored subject literal by name. A missing field, an
// unresolved reference or any other shape is reported as absent; the strict
// decoder has already refused malformed subjects before this is called.
func storedLiteral(subject definition.Subject, name string) (string, bool) {
	value, present := subject.Fields()[name]
	if !present || value.Kind != definition.SubjectLiteral {
		return "", false
	}
	return value.Literal, true
}

// decodeStoredSubject strictly decodes the persisted definition.Subject shape
// and converts it to the typed verify.Subject. Every field must be a resolved
// literal; a reference, an unknown kind, an empty name or an empty recorded
// subject refuses as internal_failure because a committed request action can
// never carry one.
func decodeStoredSubject(data []byte) (definition.Subject, verify.Subject, error) {
	if len(data) == 0 {
		return definition.Subject{}, verify.Subject{}, missingColumn(actionsTable, requestSubjectColumn)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var stored definition.Subject
	if err := decoder.Decode(&stored); err != nil {
		return definition.Subject{}, verify.Subject{}, fault.Wrap(fault.InternalFailure,
			fmt.Sprintf("%s row column %q does not decode as a definition subject", actionsTable, requestSubjectColumn), err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return definition.Subject{}, verify.Subject{}, fault.New(fault.InternalFailure,
			fmt.Sprintf("%s row column %q carries trailing data", actionsTable, requestSubjectColumn))
	}
	fields := stored.Fields()
	if len(fields) == 0 {
		return definition.Subject{}, verify.Subject{}, fault.New(fault.InternalFailure,
			fmt.Sprintf("%s row column %q carries an empty request subject", actionsTable, requestSubjectColumn))
	}
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	subject := verify.Subject{Fields: make([]verify.SubjectField, 0, len(names))}
	for _, name := range names {
		if name == "" {
			return definition.Subject{}, verify.Subject{}, fault.New(fault.InternalFailure,
				fmt.Sprintf("%s row column %q carries an unnamed subject field", actionsTable, requestSubjectColumn))
		}
		value := fields[name]
		switch value.Kind {
		case definition.SubjectLiteral:
			// The approval operation and resource are immutable fields of the
			// recorded request subject. They stay in the matched subject so the
			// enforcing service's canonical five-field subject compares field by
			// field; the dedicated Evidence fields are derived from them below.
			subject.Fields = append(subject.Fields, verify.SubjectField{
				Name:  name,
				Kind:  verify.KindString,
				Value: value.Literal,
			})
		case definition.SubjectReference:
			return definition.Subject{}, verify.Subject{}, fault.New(fault.InternalFailure,
				fmt.Sprintf("%s row column %q carries an unresolved subject reference %q", actionsTable, requestSubjectColumn, name))
		default:
			return definition.Subject{}, verify.Subject{}, fault.New(fault.InternalFailure,
				fmt.Sprintf("%s row column %q carries an unmappable subject kind %q", actionsTable, requestSubjectColumn, value.Kind))
		}
	}
	return stored, subject, nil
}

// receiptPointer returns the unit's receipt as the store pointer shape, or nil
// when the capability attached no receipt.
func receiptPointer(record receipt.Record) *receipt.Record {
	if record.ID == "" {
		return nil
	}
	copied := record
	return &copied
}

// nullableIdentity renders an optional identity as a SQL NULL or its text.
func nullableIdentity(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// optionalAssignment renders a zero assignment as SQL NULL.
func optionalAssignment(assignment request.Assignment) any {
	if assignment == (request.Assignment{}) {
		return nil
	}
	return assignment
}

// DecisionReader is the store-backed verify.DecisionReader.
//
// It reads one persisted immutable approval decision in the verification scope
// together with the current task state and actor linkage facts (the calling
// execution's thread_id, or whether a service actor currently holds an active
// unexpired running request action on the decision's execution or task).
type DecisionReader struct {
	executor store.Executor
	scanner  store.Scanner
}

// NewDecisionReader builds the approval-decision reader.
func NewDecisionReader(executor store.Executor, scanner store.Scanner) (*DecisionReader, error) {
	if executor == nil || scanner == nil {
		return nil, fault.New(fault.InvalidInput, "decision reader requires an executor and a scanner")
	}
	return &DecisionReader{executor: executor, scanner: scanner}, nil
}

var _ verify.DecisionReader = (*DecisionReader)(nil)

// ReadDecision reads one persisted approval decision and actor linkage facts
// strictly inside query.Scope. Missing or foreign-scope decisions return
// Found=false with nil error so the verifier fails closed without an existence
// oracle.
func (reader *DecisionReader) ReadDecision(ctx context.Context, query verify.DecisionQuery) (verify.DecisionContext, error) {
	if err := ctx.Err(); err != nil {
		return verify.DecisionContext{}, err
	}
	if err := query.Validate(); err != nil {
		return verify.DecisionContext{}, err
	}
	row, err := reader.executor.Read(ctx, query.Scope, approvalDecisionsTable, string(query.DecisionID))
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return verify.DecisionContext{Found: false}, nil
		}
		return verify.DecisionContext{}, err
	}
	decision, err := decodeApprovalDecisionRow(row, query.Scope)
	if err != nil {
		return verify.DecisionContext{}, err
	}
	result := verify.DecisionContext{
		Found:    true,
		Decision: decision,
	}
	if decision.ThreadID != "" {
		taskRow, err := reader.executor.Read(ctx, query.Scope, tasksTable, string(decision.ThreadID))
		if err != nil {
			if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
				return verify.DecisionContext{}, err
			}
		} else {
			state, err := textValue(taskRow, stateColumn)
			if err != nil {
				return verify.DecisionContext{}, err
			}
			result.ThreadState = state
		}
	}
	switch query.Actor.Kind {
	case identity.KindExecution:
		if query.Actor.ExecutionID != "" {
			execRow, err := reader.executor.Read(ctx, query.Scope, executionsTable, string(query.Actor.ExecutionID))
			if err != nil {
				if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
					return verify.DecisionContext{}, err
				}
			} else {
				threadID, err := nullableTextValue(execRow, threadIDColumn)
				if err != nil {
					return verify.DecisionContext{}, err
				}
				result.ActorThreadID = id.ThreadID(threadID)
			}
		}
	case identity.KindService:
		assigned, err := reader.isServiceAssignedToDecision(ctx, query, decision)
		if err != nil {
			return verify.DecisionContext{}, err
		}
		result.ServiceAssigned = assigned
	}
	return result, nil
}

func decodeApprovalDecisionRow(row store.Row, scope tenancy.Scope) (verify.ApprovalDecision, error) {
	tenantID, err := textValue(row, tenantIDColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	projectID, err := textValue(row, projectIDColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	rowScope := tenancy.Scope{TenantID: id.TenantID(tenantID), ProjectID: id.ProjectID(projectID)}
	if rowScope != scope {
		return verify.ApprovalDecision{}, fault.New(fault.Forbidden, "approval decision row is outside the read scope")
	}
	decisionID, err := textValue(row, idColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	threadID, err := nullableTextValue(row, threadIDColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	executionID, err := textValue(row, executionIDColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	actionID, err := textValue(row, actionIDColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	assignmentText, err := textValue(row, decisionAssignmentCol)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	assignment, err := request.ParseAssignment(assignmentText)
	if err != nil {
		return verify.ApprovalDecision{}, fault.Wrap(fault.InternalFailure, "stored approval decision assignment is invalid", err)
	}
	operation, err := nullableTextValue(row, operationColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	resourceID, err := nullableTextValue(row, resourceIDColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	subjectBytes, err := bytesValue(row, subjectColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	_, subject, err := decodeStoredSubject(subjectBytes)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	approver, err := textValue(row, approverColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	resolvedAt, err := timeValue(row, resolvedAtColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	expiresAt, err := timeValue(row, expiresAtColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	revokedAt, err := nullableTimeValue(row, revokedAtColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	revokedReason, err := nullableTextValue(row, revokedReasonColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	version, err := nullableUintValue(row, versionColumn)
	if err != nil {
		return verify.ApprovalDecision{}, err
	}
	return verify.ApprovalDecision{
		ID:            id.DecisionID(decisionID),
		Scope:         rowScope,
		ThreadID:      id.ThreadID(threadID),
		ExecutionID:   id.ExecutionID(executionID),
		ActionID:      id.ActionID(actionID),
		Assignment:    assignment,
		Operation:     operation,
		ResourceID:    resource.ResourceID(resourceID),
		Subject:       subject,
		Approver:      id.PrincipalID(approver),
		ResolvedAt:    resolvedAt,
		ExpiresAt:     expiresAt,
		RevokedAt:     revokedAt,
		RevokedReason: revokedReason,
		Version:       version,
	}, nil
}

// isServiceAssignedToDecision reports whether the service actor currently owns
// an active, unexpired running `request: service/<actor.ID>` action in
// query.Scope on either decision.ExecutionID or any running execution belonging
// to decision.ThreadID.
func (reader *DecisionReader) isServiceAssignedToDecision(ctx context.Context, query verify.DecisionQuery, decision verify.ApprovalDecision) (bool, error) {
	if query.Actor.ID == "" {
		return false, nil
	}
	candidateExecutions := make(map[string]struct{})
	if decision.ExecutionID != "" {
		execRow, err := reader.executor.Read(ctx, query.Scope, executionsTable, string(decision.ExecutionID))
		if err != nil {
			if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
				return false, err
			}
		} else {
			state, err := textValue(execRow, stateColumn)
			if err != nil {
				return false, err
			}
			if state == runningExecutionState {
				candidateExecutions[string(decision.ExecutionID)] = struct{}{}
			}
		}
	}
	if decision.ThreadID != "" {
		cursor := ""
		for {
			page, err := reader.scanner.Query(ctx, query.Scope, store.ScanQuery{
				Table: executionsTable,
				Equals: map[string]any{
					threadIDColumn: string(decision.ThreadID),
					stateColumn:    runningExecutionState,
				},
				OrderBy: []store.Order{{Column: idColumn}},
				After:   cursor,
				Limit:   store.MaxQueryLimit,
			})
			if err != nil {
				return false, err
			}
			for _, row := range page.Rows {
				execID, err := textValue(row, idColumn)
				if err != nil {
					return false, err
				}
				candidateExecutions[execID] = struct{}{}
			}
			if !page.HasMore {
				break
			}
			cursor = page.Next
		}
	}
	wantAssignment := request.Assignment{
		Kind:      request.AssignmentService,
		ServiceID: service.ServiceID(query.Actor.ID),
	}
	for execID := range candidateExecutions {
		cursor := ""
		for {
			page, err := reader.scanner.Query(ctx, query.Scope, store.ScanQuery{
				Table: actionsTable,
				Equals: map[string]any{
					executionIDColumn: execID,
					"kind":            requestActionKind,
					stateColumn:       runningActionState,
				},
				OrderBy: []store.Order{{Column: idColumn}},
				After:   cursor,
				Limit:   store.MaxQueryLimit,
			})
			if err != nil {
				return false, err
			}
			for _, row := range page.Rows {
				assignmentBytes, err := bytesValue(row, assignmentColumn)
				if err != nil {
					return false, err
				}
				if len(assignmentBytes) == 0 {
					continue
				}
				var assignment request.Assignment
				if err := decodeJSON(assignmentBytes, &assignment, assignmentColumn); err != nil {
					return false, err
				}
				if assignment != wantAssignment {
					continue
				}
				deadline, err := nullableTimeValue(row, deadlineColumn)
				if err != nil {
					return false, err
				}
				if !deadline.IsZero() && !query.Now.IsZero() && !query.Now.Before(deadline) {
					continue
				}
				return true, nil
			}
			if !page.HasMore {
				break
			}
			cursor = page.Next
		}
	}
	return false, nil
}
