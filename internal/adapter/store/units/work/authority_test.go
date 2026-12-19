package work

import (
	"context"
	"testing"

	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// engineerRequires is the grant set every task and pipeline operation in these
// tests requires: an Engineer human or service.
func engineerRequires() authorize.Requires {
	return authorize.Requires{
		HumanRoles:   []tenancy.Role{tenancy.RoleEngineer},
		ServiceRoles: []tenancy.Role{tenancy.RoleEngineer},
	}
}

// membershipRead builds one current-membership authority read.
func membershipRead(scope tenancy.Scope, operation authorize.OperationName, principal id.PrincipalID, required authorize.Requires) authorize.AuthorityRead {
	return authorize.AuthorityRead{
		Operation:   operation,
		Required:    required,
		Check:       authorize.CheckMembership,
		Scope:       scope,
		PrincipalID: principal,
	}
}

// seedMembership inserts one memberships row with the supplied roles.
func (f *fixture) seedMembership(t *testing.T, scope tenancy.Scope, identity, principal string, version uint64, roles ...tenancy.Role) {
	t.Helper()
	encoded, err := jsonColumn(roles)
	if err != nil {
		t.Fatalf("encode membership roles: %v", err)
	}
	if _, err := f.store.Execute(context.Background(), scope, store.Unit{
		Writes: []store.Write{{
			Table:  "memberships",
			ID:     identity,
			Insert: true,
			Values: map[string]any{
				"principal_id": principal,
				"roles":        encoded,
				"version":      int64(version),
				"created_at":   testNow,
			},
		}},
	}); err != nil {
		t.Fatalf("seed membership: %v", err)
	}
}

// setMembershipRoles demotes a membership to the supplied roles at the next
// version, so a unit that read the earlier grant no longer holds it.
func (f *fixture) setMembershipRoles(t *testing.T, scope tenancy.Scope, identity string, version uint64, roles ...tenancy.Role) {
	t.Helper()
	encoded, err := jsonColumn(roles)
	if err != nil {
		t.Fatalf("encode membership roles: %v", err)
	}
	if _, err := f.store.Execute(context.Background(), scope, store.Unit{
		Writes: []store.Write{{
			Table:         "memberships",
			ID:            identity,
			ExpectVersion: version,
			Values:        map[string]any{"roles": encoded},
		}},
	}); err != nil {
		t.Fatalf("demote membership: %v", err)
	}
}

// deleteMembership revokes a membership row.
func (f *fixture) deleteMembership(t *testing.T, scope tenancy.Scope, identity string, version uint64) {
	t.Helper()
	if _, err := f.store.Execute(context.Background(), scope, store.Unit{
		Writes: []store.Write{{
			Table:         "memberships",
			ID:            identity,
			Delete:        true,
			ExpectVersion: version,
		}},
	}); err != nil {
		t.Fatalf("revoke membership: %v", err)
	}
}

// seedServiceWithRoles inserts one services row with the supplied roles.
func (f *fixture) seedServiceWithRoles(t *testing.T, scope tenancy.Scope, identity, state string, version uint64, roles ...tenancy.Role) {
	t.Helper()
	encoded, err := jsonColumn(roles)
	if err != nil {
		t.Fatalf("encode service roles: %v", err)
	}
	if _, err := f.store.Execute(context.Background(), scope, store.Unit{
		Writes: []store.Write{{
			Table:  "services",
			ID:     identity,
			Insert: true,
			Values: map[string]any{
				"name":             identity,
				"state":            state,
				"roles":            encoded,
				"token_nonce":      nil,
				"token_expires_at": nil,
				"version":          int64(version),
				"created_at":       testNow,
			},
		}},
	}); err != nil {
		t.Fatalf("seed service: %v", err)
	}
}

// setServiceRoles demotes a service to the supplied roles at the next version.
func (f *fixture) setServiceRoles(t *testing.T, scope tenancy.Scope, identity string, version uint64, roles ...tenancy.Role) {
	t.Helper()
	encoded, err := jsonColumn(roles)
	if err != nil {
		t.Fatalf("encode service roles: %v", err)
	}
	if _, err := f.store.Execute(context.Background(), scope, store.Unit{
		Writes: []store.Write{{
			Table:         "services",
			ID:            identity,
			ExpectVersion: version,
			Values:        map[string]any{"roles": encoded},
		}},
	}); err != nil {
		t.Fatalf("demote service: %v", err)
	}
}

// commitCounts captures the committed rows a refused authority commit must not
// change.
type commitCounts struct {
	receipts int
	audits   int
	events   int
}

func (f *fixture) commitCounts(t *testing.T, scope tenancy.Scope) commitCounts {
	t.Helper()
	return commitCounts{
		receipts: f.countRows(t, scope, "receipts", nil),
		audits:   f.countRows(t, scope, "audit", nil),
		events:   f.countRows(t, scope, "events", nil),
	}
}

func (f *fixture) requireUnchanged(t *testing.T, scope tenancy.Scope, before commitCounts) {
	t.Helper()
	after := f.commitCounts(t, scope)
	if after != before {
		t.Fatalf("a refused commit changed rows: before %+v, after %+v", before, after)
	}
}

// TestTaskWritePortsRefuseRevokedMembership builds every authority-carrying
// task unit while the membership still holds Engineer, then demotes it before
// the port commits. Every port must re-evaluate the current grant and refuse
// with no row, receipt, audit or event change.
func TestTaskWritePortsRefuseRevokedMembership(t *testing.T) {
	type testCase struct {
		name  string
		setup func(*fixture, tenancy.Scope)
		apply func(*testing.T, *fixture, tenancy.Scope) error
		check func(*testing.T, *fixture, tenancy.Scope)
	}
	cases := []testCase{
		{
			name:  "create",
			setup: func(*fixture, tenancy.Scope) {},
			apply: func(t *testing.T, f *fixture, scope tenancy.Scope) error {
				unit := thread.CreateUnit{
					Owner: scope, ThreadID: testTask, Title: "Fix the build", Initiator: testPrincipal, At: testNow,
					Receipt: f.receipt("thread.create", "auth-create", contentHashA),
					Audit:   []event.Audit{f.audit(scope, "thread.create")},
					Events:  []event.Envelope{f.event(scope, string(testTask), 1)},
				}
				unit.Authority = []authorize.AuthorityRead{membershipRead(scope, "thread.create", testPrincipal, engineerRequires())}
				f.setMembershipRoles(t, scope, "membership-1", 1, tenancy.RoleViewer)
				_, err := f.thread.Create(context.Background(), unit)
				return err
			},
			check: func(t *testing.T, f *fixture, scope tenancy.Scope) {
				if _, ok := f.storedRow(t, scope, "threads", string(testTask)); ok {
					t.Fatal("a refused create committed a task row")
				}
			},
		},
		{
			name: "start",
			setup: func(f *fixture, scope tenancy.Scope) {
				f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
				f.createTask(t, scope, testTask)
			},
			apply: func(t *testing.T, f *fixture, scope tenancy.Scope) error {
				unit := f.startUnit(scope, testTask, testExecution, 1, 1, f.receipt("thread.start", "auth-start", contentHashA))
				unit.Authority = []authorize.AuthorityRead{membershipRead(scope, "thread.start", testPrincipal, engineerRequires())}
				f.setMembershipRoles(t, scope, "membership-1", 1, tenancy.RoleViewer)
				_, err := f.thread.Start(context.Background(), unit)
				return err
			},
			check: func(t *testing.T, f *fixture, scope tenancy.Scope) {
				if _, ok := f.storedRow(t, scope, "executions", string(testExecution)); ok {
					t.Fatal("a refused start committed an execution")
				}
				if versionValue(f.storedTask(t, scope, testTask), "lifecycle_version") != 1 {
					t.Fatal("a refused start advanced the task lifecycle")
				}
			},
		},
		{
			name: "ask",
			setup: func(f *fixture, scope tenancy.Scope) {
				f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
				f.createTask(t, scope, testTask)
				f.startTask(t, scope, testTask, 1, testExecution)
			},
			apply: func(t *testing.T, f *fixture, scope tenancy.Scope) error {
				unit := f.askUnit(t, scope, testTask, 2, f.receipt("thread.ask", "auth-ask", contentHashA))
				unit.Authority = []authorize.AuthorityRead{membershipRead(scope, "thread.ask", testPrincipal, engineerRequires())}
				f.setMembershipRoles(t, scope, "membership-1", 1, tenancy.RoleViewer)
				_, err := f.thread.Ask(context.Background(), unit)
				return err
			},
			check: func(t *testing.T, f *fixture, scope tenancy.Scope) {
				row := f.storedTask(t, scope, testTask)
				if row.Values["question_id"] != nil || textValue(row, "state") != string(thread.StateOpen) {
					t.Fatalf("a refused ask changed the task: %+v", row.Values)
				}
			},
		},
		{
			name: "reply",
			setup: func(f *fixture, scope tenancy.Scope) {
				f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
				f.createTask(t, scope, testTask)
				f.startTask(t, scope, testTask, 1, testExecution)
				if _, err := f.thread.Ask(context.Background(), f.askUnit(t, scope, testTask, 2, f.receipt("thread.ask", "auth-reply-setup", contentHashA))); err != nil {
					t.Fatalf("setup ask: %v", err)
				}
			},
			apply: func(t *testing.T, f *fixture, scope tenancy.Scope) error {
				unit := f.replyUnit(scope, testTask, "execution-2", 3, 1, 1, f.receipt("thread.reply", "auth-reply", contentHashA))
				unit.Authority = []authorize.AuthorityRead{membershipRead(scope, "thread.reply", testPrincipal, engineerRequires())}
				f.setMembershipRoles(t, scope, "membership-1", 1, tenancy.RoleViewer)
				_, err := f.thread.Reply(context.Background(), unit)
				return err
			},
			check: func(t *testing.T, f *fixture, scope tenancy.Scope) {
				if _, ok := f.storedRow(t, scope, "executions", "execution-2"); ok {
					t.Fatal("a refused reply committed an execution")
				}
				if f.storedTask(t, scope, testTask).Values["question_id"] == nil {
					t.Fatal("a refused reply cleared the question")
				}
			},
		},
		{
			name: "cancel",
			setup: func(f *fixture, scope tenancy.Scope) {
				f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
				f.createTask(t, scope, testTask)
				f.startTask(t, scope, testTask, 1, testExecution)
			},
			apply: func(t *testing.T, f *fixture, scope tenancy.Scope) error {
				unit := f.cancelUnit(t, scope, testTask, 2, f.receipt("thread.cancel", "auth-cancel", contentHashA))
				unit.Authority = []authorize.AuthorityRead{membershipRead(scope, "thread.cancel", testPrincipal, engineerRequires())}
				f.setMembershipRoles(t, scope, "membership-1", 1, tenancy.RoleViewer)
				_, err := f.thread.Cancel(context.Background(), unit)
				return err
			},
			check: func(t *testing.T, f *fixture, scope tenancy.Scope) {
				row := f.storedTask(t, scope, testTask)
				if textValue(row, "state") != string(thread.StateOpen) || versionValue(row, "lifecycle_version") != 2 {
					t.Fatalf("a refused cancel changed the task: %+v", row.Values)
				}
				execution, ok := f.storedRow(t, scope, "executions", string(testExecution))
				if !ok || versionValue(execution, "version") != 1 {
					t.Fatalf("a refused cancel changed the execution: %+v", execution.Values)
				}
			},
		},
		{
			name: "edit",
			setup: func(f *fixture, scope tenancy.Scope) {
				f.createTask(t, scope, testTask)
			},
			apply: func(t *testing.T, f *fixture, scope tenancy.Scope) error {
				unit := thread.EditUnit{
					Owner: scope, ThreadID: testTask, Kind: thread.EditContent, ExpectedContentVersion: 1,
					Title: "changed", Receipt: f.receipt("thread.edit", "auth-edit", contentHashA),
				}
				unit.Authority = []authorize.AuthorityRead{membershipRead(scope, "thread.edit", testPrincipal, engineerRequires())}
				f.setMembershipRoles(t, scope, "membership-1", 1, tenancy.RoleViewer)
				_, err := f.thread.Edit(context.Background(), unit)
				return err
			},
			check: func(t *testing.T, f *fixture, scope tenancy.Scope) {
				if title := textValue(f.storedTask(t, scope, testTask), "title"); title != "Fix the build" {
					t.Fatalf("a refused edit changed the title to %q", title)
				}
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			fixture := newFixture(t)
			scope := testScope()
			test.setup(fixture, scope)
			fixture.seedMembership(t, scope, "membership-1", testPrincipal, 1, tenancy.RoleEngineer)
			before := fixture.commitCounts(t, scope)
			mustClass(t, test.apply(t, fixture, scope), fault.Forbidden)
			test.check(t, fixture, scope)
			fixture.requireUnchanged(t, scope, before)
		})
	}
}

// TestTaskStartRefusesRevokedMembership deletes the membership row after the
// start unit was built; the pinned membership lock no longer resolves and the
// commit is refused without any row change.
func TestTaskStartRefusesRevokedMembership(t *testing.T) {
	fixture := newFixture(t)
	scope := testScope()
	fixture.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	fixture.createTask(t, scope, testTask)
	fixture.seedMembership(t, scope, "membership-1", testPrincipal, 1, tenancy.RoleEngineer)
	unit := fixture.startUnit(scope, testTask, testExecution, 1, 1, fixture.receipt("thread.start", "auth-revoked", contentHashA))
	unit.Authority = []authorize.AuthorityRead{membershipRead(scope, "thread.start", testPrincipal, engineerRequires())}
	before := fixture.commitCounts(t, scope)
	fixture.deleteMembership(t, scope, "membership-1", 1)
	mustClass(t, func() error {
		_, err := fixture.thread.Start(context.Background(), unit)
		return err
	}(), fault.Forbidden)
	if _, ok := fixture.storedRow(t, scope, "executions", string(testExecution)); ok {
		t.Fatal("a refused start committed an execution")
	}
	fixture.requireUnchanged(t, scope, before)
}

// TestTaskReplyRefusesChangedPredecessorExecutionVersion proves the reply unit's
// execution_version authority read is pinned: a predecessor whose version
// advanced after the unit was built cannot authorize the reply.
func TestTaskReplyRefusesChangedPredecessorExecutionVersion(t *testing.T) {
	fixture := newFixture(t)
	scope := testScope()
	fixture.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	fixture.createTask(t, scope, testTask)
	fixture.startTask(t, scope, testTask, 1, testExecution)
	if _, err := fixture.thread.Ask(context.Background(), fixture.askUnit(t, scope, testTask, 2, fixture.receipt("thread.ask", "reply-version-setup", contentHashA))); err != nil {
		t.Fatalf("setup ask: %v", err)
	}
	unit := fixture.replyUnit(scope, testTask, "execution-2", 3, 1, 1, fixture.receipt("thread.reply", "reply-version", contentHashA))
	unit.Authority = []authorize.AuthorityRead{{
		Operation:       "thread.reply",
		Required:        engineerRequires(),
		Check:           authorize.CheckExecutionVersion,
		Scope:           scope,
		PrincipalID:     testPrincipal,
		TargetID:        string(testExecution),
		ExpectedVersion: 2,
	}}
	// Advance the cancelled predecessor after the reply unit observed it.
	if _, err := fixture.store.Execute(context.Background(), scope, store.Unit{
		Writes: []store.Write{{
			Table:         "executions",
			ID:            string(testExecution),
			ExpectVersion: 2,
			Values:        map[string]any{"state": "cancelled"},
		}},
	}); err != nil {
		t.Fatalf("advance predecessor: %v", err)
	}
	before := fixture.commitCounts(t, scope)
	mustClass(t, func() error {
		_, err := fixture.thread.Reply(context.Background(), unit)
		return err
	}(), fault.VersionConflict)
	if _, ok := fixture.storedRow(t, scope, "executions", "execution-2"); ok {
		t.Fatal("a refused reply committed a new execution")
	}
	if fixture.storedTask(t, scope, testTask).Values["question_id"] == nil {
		t.Fatal("a refused reply cleared the question")
	}
	fixture.requireUnchanged(t, scope, before)
}

// TestPipelineChangeRefusesDemotedPushServiceAdmin proves the conditional Admin
// read is evaluated at the commit boundary: a principal that still holds
// Engineer but lost Admin cannot apply a push-trigger pipeline change.
func TestPipelineChangeRefusesDemotedPushServiceAdmin(t *testing.T) {
	fixture := newFixture(t)
	scope := testScope()
	fixture.seedPipeline(t, scope, testPipeline, "build", []byte("v1"), 1)
	fixture.seedMembership(t, scope, "membership-1", testPrincipal, 1, tenancy.RoleEngineer, tenancy.RoleAdmin)
	unit := fixture.changeUnit(scope, pipeline.ChangeUpdate, testPipeline, "build", []byte("v2"), 1, fixture.receipt("pipeline.update", "auth-push-admin", contentHashA))
	unit.Authority = []authorize.AuthorityRead{
		membershipRead(scope, "pipeline.update", testPrincipal, engineerRequires()),
		{
			Operation:   "pipeline.update",
			Required:    engineerRequires(),
			Check:       authorize.CheckPushServiceAdmin,
			Scope:       scope,
			PrincipalID: testPrincipal,
		},
	}
	before := fixture.commitCounts(t, scope)
	// Demote to Engineer only: membership still passes, push Admin does not.
	fixture.setMembershipRoles(t, scope, "membership-1", 1, tenancy.RoleEngineer)
	mustClass(t, func() error {
		_, err := fixture.pipelines.Change(context.Background(), unit)
		return err
	}(), fault.Forbidden)
	row, ok := fixture.storedRow(t, scope, "pipelines", string(testPipeline))
	if !ok || versionValue(row, "version") != 1 || string(bytesValue(row, "yaml")) != "v1" {
		t.Fatalf("a refused push-admin change modified the pipeline: %+v", row.Values)
	}
	fixture.requireUnchanged(t, scope, before)
}

// TestAuthorityAnyEnabledServiceForRolelessService proves the work authority
// resolver admits an enabled roleless service for AnyEnabledService operations
// (such as thread.reply) while refusing disabled services and role-gated
// mutations.
func TestAuthorityAnyEnabledServiceForRolelessService(t *testing.T) {
	fixture := newFixture(t)
	scope := testScope()
	fixture.seedServiceWithRoles(t, scope, "service-roleless", serviceStateEnabled, 1)
	fixture.seedServiceWithRoles(t, scope, "service-disabled", "disabled", 1)

	replyOp, ok := authorize.LookupOperation("thread.reply")
	if !ok {
		t.Fatal("thread.reply missing")
	}
	locks, err := authorityLocks(context.Background(), fixture.store, fixture.store, []authorize.AuthorityRead{
		membershipRead(scope, replyOp.Name, "service-roleless", replyOp.Requires),
	}, authorityContext{})
	if err != nil {
		t.Fatalf("authorityLocks enabled roleless service: %v", err)
	}
	if len(locks) != 1 || locks[0].Table != "services" || locks[0].Expect["state"] != serviceStateEnabled {
		t.Fatalf("locks = %+v; want one enabled services lock", locks)
	}

	_, err = authorityLocks(context.Background(), fixture.store, fixture.store, []authorize.AuthorityRead{
		membershipRead(scope, replyOp.Name, "service-disabled", replyOp.Requires),
	}, authorityContext{})
	mustClass(t, err, fault.Forbidden)

	_, err = authorityLocks(context.Background(), fixture.store, fixture.store, []authorize.AuthorityRead{
		membershipRead(scope, "thread.create", "service-roleless", engineerRequires()),
	}, authorityContext{})
	mustClass(t, err, fault.Forbidden)
}

func TestAppendAuthorityLockNeverDropsDifferingGuards(t *testing.T) {
	t.Run("merges compatible Expect maps on tasks without mutating inputs", func(t *testing.T) {
		firstExpect := map[string]any{"lifecycle_version": uint64(2)}
		secondExpect := map[string]any{"state": "open", "lifecycle_version": uint64(2)}
		index := make(map[string][]int)
		var locks []store.Lock
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:  "threads",
			IDs:    []string{"task-1"},
			Expect: firstExpect,
		})
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:  "threads",
			IDs:    []string{"task-1"},
			Expect: secondExpect,
		})
		if len(locks) != 1 {
			t.Fatalf("compatible task locks = %d; want 1 merged lock", len(locks))
		}
		if locks[0].Expect["state"] != "open" || locks[0].Expect["lifecycle_version"] != uint64(2) {
			t.Fatalf("merged task lock = %+v; want both state and lifecycle_version", locks[0])
		}
		if len(firstExpect) != 1 {
			t.Fatalf("first input Expect map was mutated: %v", firstExpect)
		}
	})

	t.Run("keeps conflicting Expect predicates separate", func(t *testing.T) {
		index := make(map[string][]int)
		var locks []store.Lock
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:  "threads",
			IDs:    []string{"task-1"},
			Expect: map[string]any{"lifecycle_version": uint64(1)},
		})
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:  "threads",
			IDs:    []string{"task-1"},
			Expect: map[string]any{"lifecycle_version": uint64(2)},
		})
		if len(locks) != 2 {
			t.Fatalf("conflicting Expect locks = %d; want 2 separate locks", len(locks))
		}
	})

	t.Run("keeps differing ExpectVersion separate", func(t *testing.T) {
		index := make(map[string][]int)
		var locks []store.Lock
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:         "executions",
			IDs:           []string{"exec-1"},
			ExpectVersion: 1,
		})
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:         "executions",
			IDs:           []string{"exec-1"},
			ExpectVersion: 2,
		})
		if len(locks) != 2 {
			t.Fatalf("conflicting ExpectVersion locks = %d; want 2 separate locks", len(locks))
		}
	})

	t.Run("keeps differing TenantWide flags separate", func(t *testing.T) {
		index := make(map[string][]int)
		var locks []store.Lock
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:         "services",
			IDs:           []string{"svc-1"},
			ExpectVersion: 1,
			TenantWide:    false,
		})
		locks = authrow.AppendLock(locks, index, store.Lock{
			Table:         "services",
			IDs:           []string{"svc-1"},
			ExpectVersion: 1,
			TenantWide:    true,
		})
		if len(locks) != 2 {
			t.Fatalf("differing TenantWide locks = %d; want 2 separate locks", len(locks))
		}
		if locks[0].TenantWide || !locks[1].TenantWide {
			t.Fatalf("TenantWide flags were overwritten: %+v", locks)
		}
	})
}
