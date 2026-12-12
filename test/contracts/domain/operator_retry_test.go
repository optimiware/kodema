package domaincontract

// The conditional operator retry grant on thread.start.
//
// KODEMA.md "Conversation handoffs and fresh executions" says an authorized
// operator can start a fresh attempt on a failed open task. The registry
// grants the operator role thread.start ONLY when the task is open and its
// CURRENT execution is failed. The condition is the
// failed_thread_operator_start authority check, re-read atomically with the
// start commit, exactly like the conditional push_service_admin check:
//
//   - the grant stage admits every listed human role, including operator;
//   - the commit-time check is the authority;
//   - admins and engineers are unaffected (the condition is not evaluated for
//     an admin or engineer grant);
//   - an operator gets no pipeline selection beyond the task's existing
//     pipeline;
//   - reviewer/viewer without admin, engineer or operator are refused;
//   - there is no unrestricted operator start and no separate retry operation.

import (
	"testing"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
)

// TestTaskStartOperatorRegistryRow pins the grant set and the
// conditional check. The operator is a human-only grant: service roles stay
// engineer-only because a service is never an operator retry decision.
func TestTaskStartOperatorRegistryRow(t *testing.T) {
	op, ok := authorize.LookupOperation("thread.start")
	if !ok {
		t.Fatal("thread.start is not registered")
	}
	wantHuman := []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer, tenancy.RoleOperator}
	if !sameRolesInOrder(op.Requires.HumanRoles, wantHuman) {
		t.Errorf("thread.start human roles = %v; want %v", op.Requires.HumanRoles, wantHuman)
	}
	wantService := []tenancy.Role{tenancy.RoleEngineer}
	if !sameRolesInOrder(op.Requires.ServiceRoles, wantService) {
		t.Errorf("thread.start service roles = %v; want %v", op.Requires.ServiceRoles, wantService)
	}
	if !hasCheck(op.Authority, authorize.CheckFailedThreadOperatorStart) {
		t.Error("thread.start does not require the conditional failed_thread_operator_start check")
	}
	if !hasCheck(op.Authority, authorize.CheckThreadVersion) ||
		!hasCheck(op.Authority, authorize.CheckPipelineVersion) ||
		!hasCheck(op.Authority, authorize.CheckMembership) {
		t.Error("thread.start dropped a required version/membership authority read")
	}
	if op.Receipt != authorize.ReceiptRequired {
		t.Errorf("thread.start receipt = %q; want required", op.Receipt)
	}
	if !authorize.CheckFailedThreadOperatorStart.Valid() {
		t.Error("failed_thread_operator_start is not a declared authority check")
	}
}

// TestOperatorGetsNoPipelineSelection proves the retry grant adds no
// selection privilege: thread.select_pipeline stays admin/engineer-only and
// thread.create_and_start stays admin/engineer-only.
func TestOperatorGetsNoPipelineSelection(t *testing.T) {
	for _, name := range []authorize.OperationName{"thread.select_pipeline", "thread.create_and_start"} {
		op, ok := authorize.LookupOperation(name)
		if !ok {
			t.Fatalf("%s is not registered", name)
		}
		if !sameRolesInOrder(op.Requires.HumanRoles, []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer}) {
			t.Errorf("%s human roles = %v; want [admin engineer]", name, op.Requires.HumanRoles)
		}
		if hasCheck(op.Authority, authorize.CheckFailedThreadOperatorStart) {
			t.Errorf("%s carries the operator retry check; only thread.start may", name)
		}
	}
}

// TestTaskStartGrantMatrix pins the grant matrix across roles, task states and
// current-execution states. It is the test-side oracle for the rule:
// the operator grant holds only for open+failed; an engineer is unaffected; no
// other role is granted.
func TestTaskStartGrantMatrix(t *testing.T) {
	executionStates := []executionCase{
		{name: "no execution"},
		{name: "failed execution", state: engine.ExecutionFailed, present: true},
		{name: "running execution", state: engine.ExecutionRunning, present: true},
		{name: "succeeded execution", state: engine.ExecutionSucceeded, present: true},
		{name: "cancelled execution", state: engine.ExecutionCancelled, present: true},
	}
	taskStates := []thread.State{thread.StateOpen, thread.StateWaiting, thread.StateDone, thread.StateCancelled}
	roleSets := []struct {
		name  string
		roles []tenancy.Role
	}{
		{name: "operator only", roles: []tenancy.Role{tenancy.RoleOperator}},
		{name: "engineer only", roles: []tenancy.Role{tenancy.RoleEngineer}},
		{name: "engineer and operator", roles: []tenancy.Role{tenancy.RoleEngineer, tenancy.RoleOperator}},
		{name: "admin only", roles: []tenancy.Role{tenancy.RoleAdmin}},
		{name: "admin and operator", roles: []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleOperator}},
		{name: "reviewer only", roles: []tenancy.Role{tenancy.RoleReviewer}},
		{name: "viewer only", roles: []tenancy.Role{tenancy.RoleViewer}},
		{name: "no roles", roles: nil},
	}

	for _, roles := range roleSets {
		for _, state := range taskStates {
			for _, execution := range executionStates {
				got := startGrantAllows(roles.roles, state, execution)
				want := wantStartGrant(roles.roles, state, execution)
				if got != want {
					t.Errorf("%s / task %q / %s: grant = %v; want %v",
						roles.name, state, execution.name, got, want)
				}
			}
		}
	}

	// The exact boundary cases, stated directly so a regression cannot
	// hide behind the table loop.
	operator := []tenancy.Role{tenancy.RoleOperator}
	if !startGrantAllows(operator, thread.StateOpen, executionCase{state: engine.ExecutionFailed, present: true}) {
		t.Error("operator was refused an open task with a failed current execution")
	}
	for _, execution := range []executionCase{
		{name: "running", state: engine.ExecutionRunning, present: true},
		{name: "none"},
	} {
		if startGrantAllows(operator, thread.StateOpen, execution) {
			t.Errorf("operator was admitted to an open task with %s", execution.name)
		}
	}
	for _, state := range []thread.State{thread.StateWaiting, thread.StateDone, thread.StateCancelled} {
		if startGrantAllows(operator, state, executionCase{state: engine.ExecutionFailed, present: true}) {
			t.Errorf("operator was admitted to a %q task", state)
		}
	}
	if startGrantAllows([]tenancy.Role{tenancy.RoleReviewer}, thread.StateOpen, executionCase{state: engine.ExecutionFailed, present: true}) {
		t.Error("reviewer was admitted to thread.start")
	}
	if startGrantAllows([]tenancy.Role{tenancy.RoleViewer}, thread.StateOpen, executionCase{state: engine.ExecutionFailed, present: true}) {
		t.Error("viewer was admitted to thread.start")
	}
	if !startGrantAllows([]tenancy.Role{tenancy.RoleEngineer}, thread.StateOpen, executionCase{state: engine.ExecutionFailed, present: true}) {
		t.Error("engineer lost the unchanged failed-open-task start")
	}

	// Pure operator can read the task (project-scoped read visibility) before
	// retrying a failed open task, while still being denied non-failed starts.
	if !humanGranted(t, operator, "thread.read", projectScope()) {
		t.Error("pure operator was denied thread.read")
	}
	if !humanGranted(t, operator, "thread.inbox", projectScope()) {
		t.Error("pure operator was denied thread.inbox")
	}
}

type executionCase struct {
	name    string
	state   engine.ExecutionState
	present bool
}

// startGrantAllows is the test-side oracle for the grant. It reads the
// compiled registry rather than restating the grant set:
//
//   - the caller must hold a listed human role (operator is listed);
//   - a non-open task is refused for every role by the task-state rule;
//   - an engineer is unaffected and the condition is not evaluated for that
//     grant;
//   - an operator-only caller needs the conditional
//     failed_thread_operator_start check, which holds only when the current
//     execution exists and is failed.
func startGrantAllows(roles []tenancy.Role, state thread.State, execution executionCase) bool {
	op, ok := authorize.LookupOperation("thread.start")
	if !ok {
		return false
	}
	granted := false
	for _, role := range roles {
		if hasRole(op.Requires.HumanRoles, role) {
			granted = true
			break
		}
	}
	if !granted {
		return false
	}
	if state != thread.StateOpen {
		return false
	}
	if hasRole(roles, tenancy.RoleAdmin) || hasRole(roles, tenancy.RoleEngineer) {
		return true
	}
	if hasRole(roles, tenancy.RoleOperator) {
		if !hasCheck(op.Authority, authorize.CheckFailedThreadOperatorStart) {
			return false
		}
		return execution.present && execution.state == engine.ExecutionFailed
	}
	return false
}

// wantStartGrant states the expected matrix directly, independently of the
// registry helper above.
func wantStartGrant(roles []tenancy.Role, state thread.State, execution executionCase) bool {
	if hasRole(roles, tenancy.RoleAdmin) || hasRole(roles, tenancy.RoleEngineer) {
		return state == thread.StateOpen
	}
	if hasRole(roles, tenancy.RoleOperator) {
		return state == thread.StateOpen && execution.present && execution.state == engine.ExecutionFailed
	}
	return false
}

func sameRolesInOrder(got, want []tenancy.Role) bool {
	if len(got) != len(want) {
		return false
	}
	for index := range got {
		if got[index] != want[index] {
			return false
		}
	}
	return true
}
