package server

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/control/secret"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/server/bridges"
)

func TestFirstAdminSeedIsIdempotentAndStoreOnly(t *testing.T) {
	clock := newFakeClock()
	memoryStore := memory.NewWithClock(clock.Now)
	cipher := newTestCipher(t)
	bootstrap := &Bootstrap{
		TenantID:       "tenant-1",
		TenantName:     "Tenant One",
		ProjectID:      "project-1",
		ProjectName:    "Project One",
		AdminPrincipal: "admin-1",
		AdminRoles:     []string{"admin"},
	}
	for attempt := range 2 {
		if err := seedFirstAdmin(context.Background(), memoryStore, memoryStore, bridges.NewSecureIDs(), cipher, "installation-1", secret.MinKeyVersion, bootstrap, clock); err != nil {
			t.Fatalf("seed attempt %d: %v", attempt, err)
		}
	}

	tenantScope := tenancy.Scope{TenantID: "tenant-1"}
	projectScope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "project-1"}
	if _, err := memoryStore.Read(context.Background(), tenantScope, "tenants", "tenant-1"); err != nil {
		t.Fatalf("seeded tenant read: %v", err)
	}
	if _, err := memoryStore.Read(context.Background(), tenantScope, "projects", "project-1"); err != nil {
		t.Fatalf("seeded project read: %v", err)
	}
	tenantMemberships, err := memoryStore.Query(context.Background(), tenantScope, store.ScanQuery{
		Table:   "memberships",
		Equals:  map[string]any{"principal_id": "admin-1"},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   10,
	})
	if err != nil {
		t.Fatalf("tenant membership query: %v", err)
	}
	if len(tenantMemberships.Rows) != 1 {
		t.Fatalf("tenant-wide admin memberships = %d; want exactly 1", len(tenantMemberships.Rows))
	}
	projectMemberships, err := memoryStore.Query(context.Background(), projectScope, store.ScanQuery{
		Table:   "memberships",
		Equals:  map[string]any{"principal_id": "admin-1"},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   10,
	})
	if err != nil {
		t.Fatalf("project membership query: %v", err)
	}
	if len(projectMemberships.Rows) != 0 {
		t.Fatalf("seed created %d project memberships; want the service-owned mutation to remain absent", len(projectMemberships.Rows))
	}
}

func TestFirstAdminSeedDefaultAndOverrideRoles(t *testing.T) {
	t.Run("default AdminRoles seeds admin plus operational roles", func(t *testing.T) {
		clock := newFakeClock()
		memoryStore := memory.NewWithClock(clock.Now)
		cipher := newTestCipher(t)
		bootstrap := &Bootstrap{
			TenantID:       "tenant-default",
			TenantName:     "Tenant Default",
			ProjectID:      "project-default",
			ProjectName:    "Project Default",
			AdminPrincipal: "admin-default",
			// AdminRoles intentionally omitted.
		}
		if err := seedFirstAdmin(context.Background(), memoryStore, memoryStore, bridges.NewSecureIDs(), cipher, "installation-1", secret.MinKeyVersion, bootstrap, clock); err != nil {
			t.Fatalf("seedFirstAdmin: %v", err)
		}
		rows, err := memoryStore.Query(context.Background(), tenancy.Scope{TenantID: "tenant-default"}, store.ScanQuery{
			Table:   "memberships",
			Equals:  map[string]any{"principal_id": "admin-default"},
			OrderBy: []store.Order{{Column: "id"}},
			Limit:   10,
		})
		if err != nil {
			t.Fatalf("membership query: %v", err)
		}
		if len(rows.Rows) != 1 {
			t.Fatalf("memberships = %d; want 1", len(rows.Rows))
		}
		var got []tenancy.Role
		raw, ok := rows.Rows[0].Values["roles"].([]byte)
		if !ok {
			t.Fatalf("roles value type = %T; want []byte", rows.Rows[0].Values["roles"])
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal roles: %v", err)
		}
		want := []tenancy.Role{
			tenancy.RoleAdmin,
			tenancy.RoleEngineer,
			tenancy.RoleReviewer,
			tenancy.RoleOperator,
			tenancy.RoleViewer,
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("default bootstrap roles = %v; want %v", got, want)
		}
	})

	t.Run("explicit AdminRoles override is respected verbatim", func(t *testing.T) {
		clock := newFakeClock()
		memoryStore := memory.NewWithClock(clock.Now)
		cipher := newTestCipher(t)
		bootstrap := &Bootstrap{
			TenantID:       "tenant-explicit",
			TenantName:     "Tenant Explicit",
			ProjectID:      "project-explicit",
			ProjectName:    "Project Explicit",
			AdminPrincipal: "admin-explicit",
			AdminRoles:     []string{"admin"},
		}
		if err := seedFirstAdmin(context.Background(), memoryStore, memoryStore, bridges.NewSecureIDs(), cipher, "installation-1", secret.MinKeyVersion, bootstrap, clock); err != nil {
			t.Fatalf("seedFirstAdmin: %v", err)
		}
		rows, err := memoryStore.Query(context.Background(), tenancy.Scope{TenantID: "tenant-explicit"}, store.ScanQuery{
			Table:   "memberships",
			Equals:  map[string]any{"principal_id": "admin-explicit"},
			OrderBy: []store.Order{{Column: "id"}},
			Limit:   10,
		})
		if err != nil {
			t.Fatalf("membership query: %v", err)
		}
		if len(rows.Rows) != 1 {
			t.Fatalf("memberships = %d; want 1", len(rows.Rows))
		}
		var got []tenancy.Role
		raw, ok := rows.Rows[0].Values["roles"].([]byte)
		if !ok {
			t.Fatalf("roles value type = %T; want []byte", rows.Rows[0].Values["roles"])
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal roles: %v", err)
		}
		want := []tenancy.Role{tenancy.RoleAdmin}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("explicit bootstrap roles = %v; want %v", got, want)
		}
	})
}
