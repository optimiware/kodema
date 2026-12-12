package authorize_test

import (
	"context"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// TestHumanGrantMatrixAllowsExactlyTheDeclaredRoles walks the whole declared
// 61-operation registry and asserts that a verified human holding exactly one
// role is allowed exactly when that role appears in the operation's human grant
// set. Admin and Reviewer therefore never imply each other, and operations with
// no human grant admit no human.
func TestHumanGrantMatrixAllowsExactlyTheDeclaredRoles(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	operations := authorize.Operations()
	if len(operations) != 74 {
		t.Fatalf("registry has %d operations; want the declared 74", len(operations))
	}

	for _, operation := range operations {
		scope := scopeFor(operation)
		for _, role := range tenancy.Roles() {
			decision, err := matrix.Authorize(ctx, humanPrincipal(role, scope), operation.Name, scope)
			if err != nil {
				t.Fatalf("%s for human %s: unexpected error: %v", operation.Name, role, err)
			}
			if !decision.Valid() {
				t.Fatalf("%s for human %s: decision %q is not a declared decision", operation.Name, role, decision)
			}
			want := containsRole(operation.Requires.HumanRoles, role)
			if got := decision == authorize.DecisionAllow; got != want {
				t.Errorf("%s for human %s: allow = %v, want %v (declared roles %v)",
					operation.Name, role, got, want, operation.Requires.HumanRoles)
			}
		}
	}
}

// TestServiceGrantMatrixAllowsExactlyTheDeclaredServiceRoles asserts a service
// principal is allowed exactly when the operation admits any enabled service
// (including empty roles) or lists one of its current service roles, and never
// for an Admin-only or execution-only operation.
func TestServiceGrantMatrixAllowsExactlyTheDeclaredServiceRoles(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	serviceRoles := tenancy.ServiceRoles()
	if len(serviceRoles) == 0 {
		t.Fatal("service role vocabulary is empty")
	}
	for _, operation := range authorize.Operations() {
		scope := scopeFor(operation)
		for _, role := range serviceRoles {
			decision, err := matrix.Authorize(ctx, servicePrincipal([]tenancy.Role{role}, scope), operation.Name, scope)
			if err != nil {
				t.Fatalf("%s for service %s: unexpected error: %v", operation.Name, role, err)
			}
			want := operation.Requires.AnyEnabledService || containsRole(operation.Requires.ServiceRoles, role)
			if got := decision == authorize.DecisionAllow; got != want {
				t.Errorf("%s for service %s: allow = %v, want %v (anyEnabled=%v declared service roles %v)",
					operation.Name, role, got, want, operation.Requires.AnyEnabledService, operation.Requires.ServiceRoles)
			}
		}

		// Roleless enabled services (roles: []) are admitted iff the operation
		// declares AnyEnabledService (or is principal.whoami).
		decision, err := matrix.Authorize(ctx, servicePrincipal(nil, scope), operation.Name, scope)
		if err != nil {
			t.Fatalf("%s for roleless service: unexpected error: %v", operation.Name, err)
		}
		wantRoleless := operation.Name == "principal.whoami" || operation.Requires.AnyEnabledService
		if got := decision == authorize.DecisionAllow; got != wantRoleless {
			t.Errorf("%s for roleless service: allow = %v, want %v (anyEnabled=%v)",
				operation.Name, got, wantRoleless, operation.Requires.AnyEnabledService)
		}

		// Disabled roleless services are always denied, even for AnyEnabledService.
		disabled := servicePrincipal(nil, scope)
		disabled.Enabled = false
		decision, err = matrix.Authorize(ctx, disabled, operation.Name, scope)
		if err != nil {
			t.Fatalf("%s for disabled roleless service: unexpected error: %v", operation.Name, err)
		}
		if decision != authorize.DecisionDeny {
			t.Errorf("%s admitted a disabled roleless service", operation.Name)
		}
	}
}

// TestServiceNeverReceivesAdmin asserts a service principal carrying the Admin
// role is structurally refused instead of being treated as an administrator,
// and that every Admin-only operation refuses every service role.
func TestServiceNeverReceivesAdmin(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	adminService := servicePrincipal([]tenancy.Role{tenancy.RoleAdmin}, projectScope())
	decision, err := matrix.Authorize(ctx, adminService, "service.create", projectScope())
	wantFaultClass(t, err, fault.InvalidInput, fault.Forbidden)
	if decision == authorize.DecisionAllow {
		t.Fatal("a service principal holding Admin was allowed to administer services")
	}

	for _, operation := range authorize.Operations() {
		if operation.Requires.AnyEnabledService || len(operation.Requires.ServiceRoles) != 0 {
			continue
		}
		scope := scopeFor(operation)
		for _, role := range tenancy.ServiceRoles() {
			decision, err := matrix.Authorize(ctx, servicePrincipal([]tenancy.Role{role}, scope), operation.Name, scope)
			if err != nil {
				t.Fatalf("%s for service %s: unexpected error: %v", operation.Name, role, err)
			}
			if decision != authorize.DecisionDeny {
				t.Errorf("%s admits service role %s although it declares no service grant", operation.Name, role)
			}
		}
	}
}

// TestExecutionGrantMatrixAllowsOnlyTheAdmittedPermission asserts an admitted
// execution is allowed exactly when the operation's declared execution
// permission equals the permission admitted with the execution principal.
// ExecNone never grants anything.
func TestExecutionGrantMatrixAllowsOnlyTheAdmittedPermission(t *testing.T) {
	permissions := authorize.ExecutionPermissions()
	if len(permissions) == 0 {
		t.Fatal("execution permission vocabulary is empty")
	}
	for _, operation := range authorize.Operations() {
		scope := scopeFor(operation)
		for _, permission := range permissions {
			decision, err := authorize.AuthorizeExecution(admittedExecution(permission, scope), operation.Name, scope)
			if err != nil {
				t.Fatalf("%s for execution permission %s: unexpected error: %v", operation.Name, permission, err)
			}
			want := permission != authorize.ExecNone && operation.Requires.Execution == permission
			if got := decision == authorize.DecisionAllow; got != want {
				t.Errorf("%s for execution permission %s: allow = %v, want %v (declared permission %s)",
					operation.Name, permission, got, want, operation.Requires.Execution)
			}
		}
	}
}

// TestExecutionAuthorityNeverCoversAdministrationResolutionOrReply pins the
// operations an execution must never reach even when it presents every
// admitted permission.
func TestExecutionAuthorityNeverCoversAdministrationResolutionOrReply(t *testing.T) {
	neverExecution := []authorize.OperationName{
		"tenant.create",
		"tenant.rotate_key",
		"membership.grant",
		"membership.revoke",
		"resource.binding.register",
		"pipeline.apply",
		"pipeline.delete",
		"secret.metadata.read",
		"service.credential.issue",
		"thread.reply",
		"thread.cancel",
		"thread.complete",
		"execution.request.resolve",
	}
	for _, name := range neverExecution {
		operation := operationNamed(t, name)
		if operation.Requires.Execution != authorize.ExecNone {
			t.Fatalf("%s declares execution permission %s; the test premise is stale", name, operation.Requires.Execution)
		}
		scope := scopeFor(operation)
		for _, permission := range authorize.ExecutionPermissions() {
			decision, err := authorize.AuthorizeExecution(admittedExecution(permission, scope), name, scope)
			if err != nil {
				t.Fatalf("%s for execution permission %s: unexpected error: %v", name, permission, err)
			}
			if decision != authorize.DecisionDeny {
				t.Errorf("%s admitted execution permission %s although executions must never reach it", name, permission)
			}
		}
	}
}

// TestExecutionCannotSatisfyHumanOrServiceGrants asserts execution authority is
// a separate closed vocabulary: no admitted permission substitutes for a human
// or service grant, and a human holding every role cannot satisfy an
// execution-only operation.
func TestExecutionCannotSatisfyHumanOrServiceGrants(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	everyRole := tenancy.Roles()
	for _, name := range []authorize.OperationName{"thread.edit", "event.publish", "model.invoke", "tool.invoke"} {
		operation := operationNamed(t, name)
		scope := scopeFor(operation)
		decision, err := matrix.Authorize(ctx, humanPrincipalWithRoles(everyRole, scope), name, scope)
		if err != nil {
			t.Fatalf("%s for a human holding every role: unexpected error: %v", name, err)
		}
		if decision != authorize.DecisionAllow {
			t.Errorf("%s denied a human holding the declared engineer role", name)
		}
	}

	outputs := operationNamed(t, "execution.action.outputs")
	if outputs.Requires.Execution != authorize.ExecOwnOutputs {
		t.Fatalf("execution.action.outputs declares %s; the test premise is stale", outputs.Requires.Execution)
	}
	scope := scopeFor(outputs)
	decision, err := matrix.Authorize(ctx, humanPrincipalWithRoles(everyRole, scope), outputs.Name, scope)
	if err != nil {
		t.Fatalf("execution.action.outputs for a human holding every role: unexpected error: %v", err)
	}
	if decision != authorize.DecisionDeny {
		t.Error("a human holding every role satisfied an execution-only operation")
	}
	decision, err = matrix.Authorize(ctx, servicePrincipal(tenancy.ServiceRoles(), scope), outputs.Name, scope)
	if err != nil {
		t.Fatalf("execution.action.outputs for a service holding every service role: unexpected error: %v", err)
	}
	if decision != authorize.DecisionDeny {
		t.Error("a service holding every service role satisfied an execution-only operation")
	}
}

// TestAdminAndReviewerRemainDistinct pins the explicit authority split: Admin
// is an operational superset of Engineer/Operator/Viewer, while Reviewer stays
// distinct from Admin (Reviewers cannot administer or mutate pipelines/tasks,
// and Admin grants no Reviewer assignment authority).
func TestAdminAndReviewerRemainDistinct(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	cases := []struct {
		operation authorize.OperationName
		role      tenancy.Role
		want      bool
	}{
		{"membership.grant", tenancy.RoleAdmin, true},
		{"membership.grant", tenancy.RoleReviewer, false},
		{"membership.list", tenancy.RoleAdmin, true},
		{"membership.list", tenancy.RoleReviewer, true},
		{"membership.list", tenancy.RoleEngineer, true},
		{"membership.list", tenancy.RoleOperator, true},
		{"membership.list", tenancy.RoleViewer, true},
		{"pipeline.apply", tenancy.RoleAdmin, true},
		{"pipeline.apply", tenancy.RoleReviewer, false},
		{"pipeline.apply", tenancy.RoleEngineer, true},
		{"thread.edit", tenancy.RoleAdmin, true},
		{"thread.edit", tenancy.RoleReviewer, false},
		{"thread.edit", tenancy.RoleEngineer, true},
		{"thread.comment", tenancy.RoleAdmin, true},
		{"thread.comment", tenancy.RoleEngineer, true},
		{"thread.comment", tenancy.RoleReviewer, true},
		{"thread.comment", tenancy.RoleOperator, true},
		{"thread.comment", tenancy.RoleViewer, false},
		{"thread.inbox", tenancy.RoleReviewer, true},
		{"thread.inbox", tenancy.RoleAdmin, true},
		{"execution.inspect", tenancy.RoleReviewer, true},
		{"execution.logs.read", tenancy.RoleReviewer, true},
		{"thread.read", tenancy.RoleOperator, true},
		{"actor.verify", tenancy.RoleAdmin, false},
		{"actor.verify", tenancy.RoleReviewer, false},
	}
	for _, testCase := range cases {
		operation := operationNamed(t, testCase.operation)
		scope := scopeFor(operation)
		decision, err := matrix.Authorize(ctx, humanPrincipal(testCase.role, scope), testCase.operation, scope)
		if err != nil {
			t.Fatalf("%s for human %s: unexpected error: %v", testCase.operation, testCase.role, err)
		}
		if got := decision == authorize.DecisionAllow; got != testCase.want {
			t.Errorf("%s for human %s: allow = %v, want %v", testCase.operation, testCase.role, got, testCase.want)
		}
	}
}

// TestEngineerSelfServeScopeBoundaries pins that RoleEngineer can self-serve
// projects, project repositories, and project-scoped services/credentials,
// while remaining strictly barred from tenant-scoped service creation and
// credential issuance as well as service lifecycle admin operations.
func TestEngineerSelfServeScopeBoundaries(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	tenantEngineer := humanPrincipal(tenancy.RoleEngineer, tenantScope())
	projectEngineer := humanPrincipal(tenancy.RoleEngineer, projectScope())

	// Allowed: tenant-scoped project.create; project-scoped repository.create,
	// service.create, service.credential.issue.
	allowedCases := []struct {
		name      string
		principal authorize.Principal
		op        authorize.OperationName
		scope     tenancy.Scope
	}{
		{"tenant engineer project.create", tenantEngineer, "project.create", tenantScope()},
		{"project engineer repository.create", projectEngineer, "repository.create", projectScope()},
		{"tenant engineer repository.create in project", tenantEngineer, "repository.create", projectScope()},
		{"project engineer project service.create", projectEngineer, "service.create", projectScope()},
		{"tenant engineer project service.create", tenantEngineer, "service.create", projectScope()},
		{"project engineer project service.credential.issue", projectEngineer, "service.credential.issue", projectScope()},
		{"tenant engineer project service.credential.issue", tenantEngineer, "service.credential.issue", projectScope()},
	}
	for _, tc := range allowedCases {
		decision, err := matrix.Authorize(ctx, tc.principal, tc.op, tc.scope)
		if err != nil || decision != authorize.DecisionAllow {
			t.Errorf("%s: got (%q, %v); want allow", tc.name, decision, err)
		}
	}

	// Denied: tenant-scoped service.create & service.credential.issue;
	// project-scoped engineer attempting project.create; admin-only service ops.
	deniedCases := []struct {
		name      string
		principal authorize.Principal
		op        authorize.OperationName
		scope     tenancy.Scope
	}{
		{"tenant engineer tenant service.create", tenantEngineer, "service.create", tenantScope()},
		{"tenant engineer tenant service.credential.issue", tenantEngineer, "service.credential.issue", tenantScope()},
		{"project engineer tenant service.create", projectEngineer, "service.create", tenantScope()},
		{"project engineer tenant service.credential.issue", projectEngineer, "service.credential.issue", tenantScope()},
		{"project engineer project.create", projectEngineer, "project.create", tenantScope()},
		{"project engineer service.update", projectEngineer, "service.update", projectScope()},
		{"project engineer service.disable", projectEngineer, "service.disable", projectScope()},
		{"project engineer service.credential.rotate", projectEngineer, "service.credential.rotate", projectScope()},
		{"project engineer service.credential.revoke", projectEngineer, "service.credential.revoke", projectScope()},
		{"project engineer resource.binding.register", projectEngineer, "resource.binding.register", projectScope()},
		{"tenant engineer membership.grant", tenantEngineer, "membership.grant", tenantScope()},
	}
	for _, tc := range deniedCases {
		decision, err := matrix.Authorize(ctx, tc.principal, tc.op, tc.scope)
		if err != nil {
			t.Errorf("%s: unexpected error: %v", tc.name, err)
		}
		if decision != authorize.DecisionDeny {
			t.Errorf("%s: got %q; want deny", tc.name, decision)
		}
	}
}

// TestGrantStageAdmitsEveryRoleForAssignedOperations documents that the grant
// stage is not the assignment authority: thread.reply and
// execution.request.resolve admit every human role and every non-Admin service
// role because the in-commit assignment check is the authority.
func TestGrantStageAdmitsEveryRoleForAssignedOperations(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	for _, name := range []authorize.OperationName{"thread.reply", "execution.request.resolve"} {
		operation := operationNamed(t, name)
		scope := scopeFor(operation)
		for _, role := range tenancy.Roles() {
			decision, err := matrix.Authorize(ctx, humanPrincipal(role, scope), name, scope)
			if err != nil {
				t.Fatalf("%s for human %s: unexpected error: %v", name, role, err)
			}
			if decision != authorize.DecisionAllow {
				t.Errorf("%s denied human role %s at the grant stage", name, role)
			}
		}
		for _, role := range tenancy.ServiceRoles() {
			decision, err := matrix.Authorize(ctx, servicePrincipal([]tenancy.Role{role}, scope), name, scope)
			if err != nil {
				t.Fatalf("%s for service %s: unexpected error: %v", name, role, err)
			}
			if decision != authorize.DecisionAllow {
				t.Errorf("%s denied service role %s at the grant stage", name, role)
			}
		}
		decision, err := matrix.Authorize(ctx, servicePrincipal(nil, scope), name, scope)
		if err != nil {
			t.Fatalf("%s for roleless service: unexpected error: %v", name, err)
		}
		if decision != authorize.DecisionAllow {
			t.Errorf("%s denied roleless enabled service at the grant stage", name)
		}
	}
}

// TestUnknownOperationsAreRefused asserts empty and unregistered names never
// authorize, including the separate resource-operation vocabulary.
func TestUnknownOperationsAreRefused(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	for _, name := range []authorize.OperationName{"", "thread.delete", "git.ref.update", "git.ref.read", "TASK.READ", " actor.verify"} {
		scope := projectScope()
		decision, err := matrix.Authorize(ctx, humanPrincipal(tenancy.RoleAdmin, scope), name, scope)
		wantFaultClass(t, err, fault.InvalidInput, fault.Forbidden)
		if decision == authorize.DecisionAllow {
			t.Errorf("unknown operation %q was allowed", name)
		}

		decision, err = authorize.AuthorizeExecution(admittedExecution(authorize.ExecOwnThreadContent, scope), name, scope)
		wantFaultClass(t, err, fault.InvalidInput, fault.Forbidden)
		if decision == authorize.DecisionAllow {
			t.Errorf("unknown operation %q was allowed for an execution", name)
		}
	}
}

// TestMalformedPrincipalsAreRefused asserts a structurally invalid principal is
// an error, never a silent allow or deny.
func TestMalformedPrincipalsAreRefused(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()
	scope := projectScope()

	cases := []struct {
		name      string
		principal authorize.Principal
	}{
		{"empty id", authorize.Principal{Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true}},
		{"unknown role", authorize.Principal{ID: testPrincipal, Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.Role("owner")}, Enabled: true}},
		{"unknown kind", authorize.Principal{ID: testPrincipal, Kind: identity.PrincipalKind("robot"), Scope: scope, Enabled: true}},
		{"human with execution id", authorize.Principal{ID: testPrincipal, Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, ExecutionID: testExecution}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			decision, err := matrix.Authorize(ctx, testCase.principal, "thread.read", scope)
			wantFaultClass(t, err, fault.InvalidInput, fault.Forbidden)
			if decision == authorize.DecisionAllow {
				t.Fatal("malformed principal was allowed")
			}
		})
	}

	// An execution principal carries its permission separately, so the plain
	// authorizer cannot answer for it.
	decision, err := matrix.Authorize(ctx, executionPrincipal(scope), "thread.read", scope)
	wantFaultClass(t, err, fault.InvalidInput, fault.Forbidden)
	if decision == authorize.DecisionAllow {
		t.Fatal("an execution principal was authorized without its admitted permission")
	}
}

// TestScopeContainment pins cross-scope refusal and the one-directional scope
// containment rule.
func TestScopeContainment(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	cases := []struct {
		name      string
		principal authorize.Principal
		operation authorize.OperationName
		scope     tenancy.Scope
		want      authorize.Decision
	}{
		{"same project", humanPrincipal(tenancy.RoleEngineer, projectScope()), "thread.read", projectScope(), authorize.DecisionAllow},
		{"other project in same tenant", humanPrincipal(tenancy.RoleEngineer, projectScope()), "thread.read", otherProjectScope(), authorize.DecisionDeny},
		{"other tenant", humanPrincipal(tenancy.RoleEngineer, projectScope()), "thread.read", otherTenantScope(), authorize.DecisionDeny},
		{"roleless service same project", servicePrincipal(nil, projectScope()), "thread.read", projectScope(), authorize.DecisionAllow},
		{"roleless service other project", servicePrincipal(nil, projectScope()), "thread.read", otherProjectScope(), authorize.DecisionDeny},
		{"roleless service other tenant", servicePrincipal(nil, projectScope()), "thread.read", otherTenantScope(), authorize.DecisionDeny},
		{"roleless service comment same project", servicePrincipal(nil, projectScope()), "thread.comment", projectScope(), authorize.DecisionAllow},
		{"roleless service comment other project", servicePrincipal(nil, projectScope()), "thread.comment", otherProjectScope(), authorize.DecisionDeny},
		{"roleless service comment other tenant", servicePrincipal(nil, projectScope()), "thread.comment", otherTenantScope(), authorize.DecisionDeny},
		{"tenant admin in own tenant", humanPrincipal(tenancy.RoleAdmin, tenantScope()), "project.create", tenantScope(), authorize.DecisionAllow},
		{"tenant admin in another tenant", humanPrincipal(tenancy.RoleAdmin, tenantScope()), "project.create", otherTenantScope(), authorize.DecisionDeny},
		{"tenant admin inside a project of its tenant", humanPrincipal(tenancy.RoleAdmin, tenantScope()), "resource.binding.read", projectScope(), authorize.DecisionAllow},
		{"project-scoped admin at tenant scope", humanPrincipal(tenancy.RoleAdmin, projectScope()), "tenant.create", tenantScope(), authorize.DecisionDeny},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			decision, err := matrix.Authorize(ctx, testCase.principal, testCase.operation, testCase.scope)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if decision != testCase.want {
				t.Fatalf("decision = %q, want %q", decision, testCase.want)
			}
		})
	}

	// Execution scope containment follows the same rule.
	admitted := admittedExecution(authorize.ExecOwnThreadContent, projectScope())
	decision, err := authorize.AuthorizeExecution(admitted, "thread.read", otherProjectScope())
	if err != nil {
		t.Fatalf("cross-project execution check: unexpected error: %v", err)
	}
	if decision != authorize.DecisionDeny {
		t.Fatalf("execution in project %q was allowed in project %q", projectScope().ProjectID, otherProjectScope().ProjectID)
	}
}

// TestDenialMessageExplainsTenantScopeRequirement pins that a project-scoped
// principal denied a tenant-scoped operation inside its own tenant gets an
// actionable scope explanation, while cross-tenant, disabled, and role-denial
// cases stay generic.
func TestDenialMessageExplainsTenantScopeRequirement(t *testing.T) {
	projectAdmin := humanPrincipal(tenancy.RoleAdmin, projectScope())
	for _, op := range []authorize.OperationName{"membership.list", "membership.grant", "project.create"} {
		msg := authorize.DenialMessage(projectAdmin, op, tenantScope())
		for _, want := range []string{"tenant-scoped credential", string(op), string(projectScope().ProjectID), "KODEMA_TENANT_ADMIN_CREDENTIAL_FILE"} {
			if !strings.Contains(msg, want) {
				t.Errorf("DenialMessage(%s) = %q; want %q", op, msg, want)
			}
		}
	}

	// Cross-tenant denial stays generic (no cross-tenant info leak).
	crossTenant := authorize.DenialMessage(projectAdmin, "membership.list", otherTenantScope())
	if strings.Contains(crossTenant, "tenant-scoped credential") {
		t.Fatalf("cross-tenant denial leaked scope detail: %q", crossTenant)
	}

	// Disabled principal stays generic.
	disabled := projectAdmin
	disabled.Enabled = false
	disabledMsg := authorize.DenialMessage(disabled, "membership.list", tenantScope())
	if strings.Contains(disabledMsg, "tenant-scoped credential") {
		t.Fatalf("disabled principal denial leaked scope detail: %q", disabledMsg)
	}

	// Role denial on a project operation stays generic.
	viewer := humanPrincipal(tenancy.RoleViewer, projectScope())
	roleMsg := authorize.DenialMessage(viewer, "pipeline.apply", projectScope())
	if strings.Contains(roleMsg, "tenant-scoped credential") {
		t.Fatalf("role denial reported tenant-scope message: %q", roleMsg)
	}
}

// TestScopeShapeIsRefused asserts an operation is only evaluated against its
// declared scope shape, and an unusable scope is an invalid input.
func TestScopeShapeIsRefused(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	cases := []struct {
		name      string
		principal authorize.Principal
		operation authorize.OperationName
		scope     tenancy.Scope
	}{
		{"project operation with tenant scope", humanPrincipal(tenancy.RoleEngineer, tenantScope()), "thread.read", tenantScope()},
		{"tenant operation with project scope", humanPrincipal(tenancy.RoleAdmin, projectScope()), "project.create", projectScope()},
		{"empty tenant", humanPrincipal(tenancy.RoleEngineer, projectScope()), "thread.read", tenancy.Scope{ProjectID: testProject}},
		{"invalid project", humanPrincipal(tenancy.RoleEngineer, projectScope()), "thread.read", tenancy.Scope{TenantID: testTenant, ProjectID: "bad/project"}},
		{"invalid tenant", humanPrincipal(tenancy.RoleEngineer, projectScope()), "thread.read", tenancy.Scope{TenantID: "bad tenant"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			decision, err := matrix.Authorize(ctx, testCase.principal, testCase.operation, testCase.scope)
			wantFaultClass(t, err, fault.InvalidInput)
			if decision == authorize.DecisionAllow {
				t.Fatal("a malformed scope was allowed")
			}
		})
	}
}

// TestDisabledPrincipalIsDenied asserts a disabled principal holds no current
// grant, without turning the answer into a transport error.
func TestDisabledPrincipalIsDenied(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()
	scope := projectScope()

	human := humanPrincipal(tenancy.RoleEngineer, scope)
	human.Enabled = false
	decision, err := matrix.Authorize(ctx, human, "thread.edit", scope)
	if err != nil {
		t.Fatalf("disabled human: unexpected error: %v", err)
	}
	if decision != authorize.DecisionDeny {
		t.Fatalf("disabled human decision = %q, want deny", decision)
	}

	service := servicePrincipal([]tenancy.Role{tenancy.RoleEngineer}, scope)
	service.Enabled = false
	decision, err = matrix.Authorize(ctx, service, "pipeline.read", scope)
	if err != nil {
		t.Fatalf("disabled service: unexpected error: %v", err)
	}
	if decision != authorize.DecisionDeny {
		t.Fatalf("disabled service decision = %q, want deny", decision)
	}

	admitted := admittedExecution(authorize.ExecOwnThreadContent, scope)
	admitted.Principal.Enabled = false
	decision, err = authorize.AuthorizeExecution(admitted, "thread.read", scope)
	if err != nil {
		t.Fatalf("disabled execution: unexpected error: %v", err)
	}
	if decision != authorize.DecisionDeny {
		t.Fatalf("disabled execution decision = %q, want deny", decision)
	}
}

// TestAdmittedExecutionMustMatchItsPrincipal asserts the admitted execution
// context is validated instead of being trusted.
func TestAdmittedExecutionMustMatchItsPrincipal(t *testing.T) {
	scope := projectScope()

	admitted := admittedExecution(authorize.ExecOwnThreadContent, scope)
	admitted.ExecutionID = "exec-2"
	decision, err := authorize.AuthorizeExecution(admitted, "thread.read", scope)
	wantFaultClass(t, err, fault.InvalidInput)
	if decision == authorize.DecisionAllow {
		t.Fatal("an admitted execution with a mismatched execution id was allowed")
	}

	admitted = admittedExecution(authorize.ExecutionPermission("admin"), scope)
	decision, err = authorize.AuthorizeExecution(admitted, "thread.read", scope)
	wantFaultClass(t, err, fault.InvalidInput)
	if decision == authorize.DecisionAllow {
		t.Fatal("an admitted execution with an unknown permission was allowed")
	}
}

// TestMatrixDoesNotCacheGrants asserts one authorizer instance answers from the
// principal presented on each call, so a previously allowed attempt cannot be
// replayed after the roles change.
func TestMatrixDoesNotCacheGrants(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()
	scope := projectScope()

	principal := humanPrincipal(tenancy.RoleEngineer, scope)
	decision, err := matrix.Authorize(ctx, principal, "thread.edit", scope)
	requireNoError(t, err)
	if decision != authorize.DecisionAllow {
		t.Fatal("engineer was denied thread.edit")
	}

	principal.Roles = []tenancy.Role{tenancy.RoleViewer}
	decision, err = matrix.Authorize(ctx, principal, "thread.edit", scope)
	requireNoError(t, err)
	if decision != authorize.DecisionDeny {
		t.Fatal("a removed engineer role still allowed thread.edit")
	}

	principal.Roles = nil
	decision, err = matrix.Authorize(ctx, principal, "thread.edit", scope)
	requireNoError(t, err)
	if decision != authorize.DecisionDeny {
		t.Fatal("a principal with no roles still allowed thread.edit")
	}
}

// TestPrincipalWhoamiAllowsAnyAuthenticatedPrincipal pins that principal.whoami
// admits humans with zero roles (for example immediately after OIDC login),
// project-scoped services and running executions inside their own tenant while
// still refusing foreign tenants and disabled principals.
func TestPrincipalWhoamiAllowsAnyAuthenticatedPrincipal(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	unassignedHuman := authorize.Principal{
		ID:      testPrincipal,
		Kind:    identity.KindHuman,
		Scope:   tenantScope(),
		Enabled: true,
	}
	decision, err := matrix.Authorize(ctx, unassignedHuman, "principal.whoami", tenantScope())
	requireNoError(t, err)
	if decision != authorize.DecisionAllow {
		t.Fatalf("zero-role human principal.whoami = %q; want allow", decision)
	}
	decision, err = matrix.Authorize(ctx, unassignedHuman, "principal.whoami", tenancy.Scope{TenantID: otherTenant})
	requireNoError(t, err)
	if decision != authorize.DecisionDeny {
		t.Fatalf("foreign-tenant principal.whoami = %q; want deny", decision)
	}

	projectService := servicePrincipal(nil, projectScope())
	decision, err = matrix.Authorize(ctx, projectService, "principal.whoami", tenantScope())
	requireNoError(t, err)
	if decision != authorize.DecisionAllow {
		t.Fatalf("project-scoped service principal.whoami = %q; want allow", decision)
	}

	admitted := admittedExecution(authorize.ExecOwnThreadContent, projectScope())
	decision, err = authorize.AuthorizeExecution(admitted, "principal.whoami", tenantScope())
	requireNoError(t, err)
	if decision != authorize.DecisionAllow {
		t.Fatalf("admitted execution principal.whoami = %q; want allow", decision)
	}
}

// TestTenantScopedServiceAuthorization pins that FamilyService operations
// accept tenant-wide scope only for tenant-wide principals holding the required
// grant (tenant-wide RoleAdmin for mutations, tenant-wide roles or enabled
// tenant service for service.list), while project-scoped principals,
// project-only humans, and non-FamilyService project operations remain refused.
func TestTenantScopedServiceAuthorization(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	serviceAdminOps := []authorize.OperationName{
		"service.create",
		"service.update",
		"service.enable",
		"service.disable",
		"service.credential.issue",
		"service.credential.rotate",
		"service.credential.revoke",
	}

	tenantAdmin := humanPrincipal(tenancy.RoleAdmin, tenantScope())
	projectAdmin := humanPrincipal(tenancy.RoleAdmin, projectScope())
	tenantEngineer := humanPrincipal(tenancy.RoleEngineer, tenantScope())
	projectOnlyHuman := authorize.Principal{
		ID:      testPrincipal,
		Kind:    identity.KindHuman,
		Scope:   tenantScope(),
		Enabled: true,
	}
	tenantService := servicePrincipal([]tenancy.Role{tenancy.RoleViewer}, tenantScope())
	projectService := servicePrincipal([]tenancy.Role{tenancy.RoleViewer}, projectScope())
	foreignTenantAdmin := humanPrincipal(tenancy.RoleAdmin, otherTenantScope())

	for _, op := range serviceAdminOps {
		t.Run(string(op), func(t *testing.T) {
			if decision, err := matrix.Authorize(ctx, tenantAdmin, op, tenantScope()); err != nil || decision != authorize.DecisionAllow {
				t.Fatalf("tenant admin %s at tenant scope = (%q, %v); want allow", op, decision, err)
			}
			for name, denied := range map[string]authorize.Principal{
				"project-scoped admin": projectAdmin,
				"tenant engineer":      tenantEngineer,
				"project-only human":   projectOnlyHuman,
				"tenant service":       tenantService,
				"project service":      projectService,
				"foreign tenant admin": foreignTenantAdmin,
			} {
				decision, err := matrix.Authorize(ctx, denied, op, tenantScope())
				if err != nil {
					t.Fatalf("%s %s at tenant scope returned unexpected error: %v", name, op, err)
				}
				if decision != authorize.DecisionDeny {
					t.Errorf("%s %s at tenant scope = %q; want deny", name, op, decision)
				}
			}
		})
	}

	// service.list at tenant scope admits tenant-wide roles and enabled
	// tenant-wide services, while denying project-scoped principals and
	// project-only humans (zero tenant roles).
	if decision, err := matrix.Authorize(ctx, tenantAdmin, "service.list", tenantScope()); err != nil || decision != authorize.DecisionAllow {
		t.Fatalf("tenant admin service.list at tenant scope = (%q, %v); want allow", decision, err)
	}
	if decision, err := matrix.Authorize(ctx, tenantService, "service.list", tenantScope()); err != nil || decision != authorize.DecisionAllow {
		t.Fatalf("tenant service service.list at tenant scope = (%q, %v); want allow", decision, err)
	}
	for name, denied := range map[string]authorize.Principal{
		"project-scoped admin": projectAdmin,
		"project service":      projectService,
		"project-only human":   projectOnlyHuman,
		"foreign tenant admin": foreignTenantAdmin,
	} {
		decision, err := matrix.Authorize(ctx, denied, "service.list", tenantScope())
		if err != nil {
			t.Fatalf("%s service.list at tenant scope unexpected error: %v", name, err)
		}
		if decision != authorize.DecisionDeny {
			t.Errorf("%s service.list at tenant scope = %q; want deny", name, decision)
		}
	}

	// Non-FamilyService/FamilySecret project operations still refuse tenant scope as invalid_input.
	for _, op := range []authorize.OperationName{"actor.verify", "resource.report", "resource.binding.register", "thread.read"} {
		decision, err := matrix.Authorize(ctx, tenantAdmin, op, tenantScope())
		wantFaultClass(t, err, fault.InvalidInput)
		if decision == authorize.DecisionAllow {
			t.Errorf("%s allowed tenant scope", op)
		}
	}

	// Tenant-scoped secret.write/delete allow tenant admin and deny non-admin engineers.
	if decision, err := matrix.Authorize(ctx, tenantAdmin, "secret.write", tenantScope()); err != nil || decision != authorize.DecisionAllow {
		t.Fatalf("tenantAdmin secret.write at tenant scope = (%q, %v); want allow", decision, err)
	}
	if decision, err := matrix.Authorize(ctx, projectAdmin, "secret.write", tenantScope()); err != nil || decision != authorize.DecisionDeny {
		t.Fatalf("projectAdmin secret.write at tenant scope = (%q, %v); want deny", decision, err)
	}
	if decision, err := matrix.Authorize(ctx, tenantEngineer, "secret.write", tenantScope()); err != nil || decision != authorize.DecisionDeny {
		t.Fatalf("tenantEngineer secret.write at tenant scope = (%q, %v); want deny", decision, err)
	}

	// DenialMessage explains tenant-scoped credential requirement for
	// project-scoped admin attempting tenant-scoped service.create.
	msg := authorize.DenialMessage(projectAdmin, "service.create", tenantScope())
	if !strings.Contains(msg, "tenant-scoped credential") {
		t.Fatalf("DenialMessage(projectAdmin, service.create, tenantScope) = %q; want tenant-scoped credential hint", msg)
	}
}

// TestTaskCommentServiceAuthorization pins that any enabled project-scoped
// service (including roles: []) can post thread.comment in its own project while
// disabled services, foreign-project services, and higher-privilege mutations
// (thread.edit, thread.start, thread.cancel, service.create, membership.grant) stay
// strictly refused.
func TestTaskCommentServiceAuthorization(t *testing.T) {
	matrix := authorize.NewMatrix()
	ctx := context.Background()

	ownSvc := servicePrincipal(nil, projectScope())
	if decision, err := matrix.Authorize(ctx, ownSvc, "thread.comment", projectScope()); err != nil || decision != authorize.DecisionAllow {
		t.Fatalf("enabled roleless service thread.comment in own project = (%q, %v); want allow", decision, err)
	}

	disabledSvc := ownSvc
	disabledSvc.Enabled = false
	if decision, err := matrix.Authorize(ctx, disabledSvc, "thread.comment", projectScope()); err != nil || decision != authorize.DecisionDeny {
		t.Fatalf("disabled service thread.comment = (%q, %v); want deny", decision, err)
	}

	foreignSvc := servicePrincipal(nil, otherProjectScope())
	if decision, err := matrix.Authorize(ctx, foreignSvc, "thread.comment", projectScope()); err != nil || decision != authorize.DecisionDeny {
		t.Fatalf("foreign-project service thread.comment = (%q, %v); want deny", decision, err)
	}

	// Least privilege: roleless service stays barred from mutating task content,
	// lifecycle, or admin operations.
	for _, op := range []authorize.OperationName{"thread.edit", "thread.start", "thread.cancel", "service.create", "service.disable", "membership.grant"} {
		scope := projectScope()
		if op == "membership.grant" {
			scope = tenantScope()
		}
		decision, err := matrix.Authorize(ctx, ownSvc, op, scope)
		if err != nil {
			t.Fatalf("roleless service %s unexpected error: %v", op, err)
		}
		if decision != authorize.DecisionDeny {
			t.Errorf("roleless service %s = %q; want deny", op, decision)
		}
	}
}
