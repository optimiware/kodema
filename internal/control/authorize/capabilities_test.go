package authorize_test

import (
	"context"
	"testing"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

func TestAgentInvokeCapabilityMatrix(t *testing.T) {
	ctx := context.Background()
	tenantScope := tenancy.Scope{TenantID: "tenant-1"}
	projectScope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	otherProject := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-2"}
	otherTenant := tenancy.Scope{TenantID: "tenant-2", ProjectID: "proj-1"}

	cap, ok := authorize.LookupCapability(authorize.CapabilityAgentInvoke)
	if !ok {
		t.Fatal("CapabilityAgentInvoke is not registered")
	}
	if cap.Scope != authorize.ScopeProject {
		t.Fatalf("CapabilityAgentInvoke scope = %q; want project", cap.Scope)
	}
	if cap.Requires.AnyEnabledService || len(cap.Requires.ServiceRoles) != 0 {
		t.Fatalf("CapabilityAgentInvoke must never grant to services: %+v", cap.Requires)
	}
	if cap.Requires.Execution != authorize.ExecNone {
		t.Fatalf("CapabilityAgentInvoke must never grant to executions: %+v", cap.Requires)
	}

	cases := []struct {
		name      string
		principal identity.Principal
		scope     tenancy.Scope
		want      authorize.Decision
		wantErr   fault.Class
	}{
		{
			name: "human project engineer allowed",
			principal: identity.Principal{
				ID:      "alice",
				Kind:    identity.KindHuman,
				Scope:   projectScope,
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionAllow,
		},
		{
			name: "human tenant admin allowed in child project",
			principal: identity.Principal{
				ID:      "admin",
				Kind:    identity.KindHuman,
				Scope:   tenantScope,
				Roles:   []tenancy.Role{tenancy.RoleAdmin},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionAllow,
		},
		{
			name: "human reviewer denied",
			principal: identity.Principal{
				ID:      "rev",
				Kind:    identity.KindHuman,
				Scope:   projectScope,
				Roles:   []tenancy.Role{tenancy.RoleReviewer},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "human operator denied",
			principal: identity.Principal{
				ID:      "op",
				Kind:    identity.KindHuman,
				Scope:   projectScope,
				Roles:   []tenancy.Role{tenancy.RoleOperator},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "human viewer denied",
			principal: identity.Principal{
				ID:      "viewer",
				Kind:    identity.KindHuman,
				Scope:   projectScope,
				Roles:   []tenancy.Role{tenancy.RoleViewer},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "disabled human engineer denied",
			principal: identity.Principal{
				ID:      "alice",
				Kind:    identity.KindHuman,
				Scope:   projectScope,
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: false,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "service with engineer role denied",
			principal: identity.Principal{
				ID:      "bot",
				Kind:    identity.KindService,
				Scope:   projectScope,
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "execution principal denied",
			principal: identity.Principal{
				ID:          "exec-p",
				Kind:        identity.KindExecution,
				ExecutionID: "exec-1",
				Scope:       projectScope,
				Enabled:     true,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "human engineer in different project denied",
			principal: identity.Principal{
				ID:      "alice",
				Kind:    identity.KindHuman,
				Scope:   otherProject,
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "human engineer in different tenant denied",
			principal: identity.Principal{
				ID:      "alice",
				Kind:    identity.KindHuman,
				Scope:   otherTenant,
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: true,
			},
			scope: projectScope,
			want:  authorize.DecisionDeny,
		},
		{
			name: "tenant scope rejected as invalid input",
			principal: identity.Principal{
				ID:      "admin",
				Kind:    identity.KindHuman,
				Scope:   tenantScope,
				Roles:   []tenancy.Role{tenancy.RoleAdmin},
				Enabled: true,
			},
			scope:   tenantScope,
			want:    authorize.DecisionDeny,
			wantErr: fault.InvalidInput,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decision, err := authorize.AuthorizeCapability(ctx, tc.principal, authorize.CapabilityAgentInvoke, tc.scope)
			if tc.wantErr != "" {
				if class, ok := fault.ClassOf(err); !ok || class != tc.wantErr {
					t.Fatalf("AuthorizeCapability err = %v (class=%q); want %q", err, class, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("AuthorizeCapability unexpected err = %v", err)
			}
			if decision != tc.want {
				t.Fatalf("AuthorizeCapability = %q; want %q", decision, tc.want)
			}
		})
	}

	// Unknown capability fails closed with invalid_input.
	if _, err := authorize.AuthorizeCapability(ctx, identity.Principal{
		ID:      "admin",
		Kind:    identity.KindHuman,
		Scope:   projectScope,
		Roles:   []tenancy.Role{tenancy.RoleAdmin},
		Enabled: true,
	}, authorize.CapabilityName("unknown.cap"), projectScope); err == nil {
		t.Fatal("unknown capability unexpectedly succeeded")
	}
}
