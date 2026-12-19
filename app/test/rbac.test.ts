import assert from "node:assert/strict";
import test from "node:test";
import {
  canListProjectMemberships,
  getEffectiveProjectRoles,
  getThreadRoleCapabilities,
  hasRoleForAssignment,
  type WhoamiLike,
} from "../src/lib/rbac.js";

const projectAdmin: WhoamiLike = {
  principal_id: "oidc-admin",
  kind: "human",
  project_id: "tenant-qa",
  roles: ["admin", "engineer", "reviewer", "operator", "viewer"],
  memberships: [
    {
      project_id: "tenant-qa",
      roles: ["admin", "engineer", "reviewer", "operator", "viewer"],
    },
  ],
};

// Real server shape for a tenant-scoped human who ALSO holds per-project memberships:
// tenant-wide roles live in top-level `roles` with `project_id: ""`, while `memberships`
// lists per-project rows only.
const tenantAdminWithProjectMemberships: WhoamiLike = {
  principal_id: "oidc-tenant-admin",
  kind: "human",
  project_id: "",
  roles: ["admin"],
  memberships: [{ project_id: "proj-a", roles: ["reviewer"] }],
};

// Real server shape for a project-only OIDC human (no tenant-wide roles):
// `project_id: ""`, `roles: []`, and populated per-project `memberships`.
const projectOnlyOidcHuman: WhoamiLike = {
  principal_id: "oidc-proj-only",
  kind: "human",
  project_id: "",
  roles: [],
  memberships: [{ project_id: "proj-a", roles: ["engineer"] }],
};

const projectPinnedNoMemberships: WhoamiLike = {
  principal_id: "svc-or-human",
  kind: "human",
  project_id: "proj-a",
  roles: ["engineer"],
};

const engineer: WhoamiLike = {
  principal_id: "oidc-eng",
  kind: "human",
  project_id: "tenant-qa",
  roles: ["engineer"],
  memberships: [{ project_id: "tenant-qa", roles: ["engineer"] }],
};

const reviewer: WhoamiLike = {
  principal_id: "oidc-rev",
  kind: "human",
  project_id: "tenant-qa",
  roles: ["reviewer"],
  memberships: [{ project_id: "tenant-qa", roles: ["reviewer"] }],
};

const operator: WhoamiLike = {
  principal_id: "oidc-ops",
  kind: "human",
  project_id: "tenant-qa",
  roles: ["operator"],
  memberships: [{ project_id: "tenant-qa", roles: ["operator"] }],
};

test("Build and Explore require the scoped human grant; service roles never grant human review", () => {
  const service = { ...projectAdmin, kind: "service" };
  for (const actor of [reviewer, operator, service, null]) {
    const caps = getThreadRoleCapabilities(actor, "tenant-qa");
    assert.equal(caps.canBuild, false);
    assert.equal(caps.canExplore, false);
  }
  assert.equal(
    hasRoleForAssignment(service, "tenant-qa", "role/reviewer"),
    false,
  );
  assert.ok(getThreadRoleCapabilities(projectOnlyOidcHuman, "proj-a").canBuild);
  assert.ok(
    !getThreadRoleCapabilities(projectOnlyOidcHuman, "proj-b").canBuild,
  );
});

test("canListProjectMemberships matches server ScopeTenant rules across real whoami shapes", () => {
  assert.equal(canListProjectMemberships(null), false);
  assert.equal(canListProjectMemberships(projectAdmin), false);
  assert.equal(canListProjectMemberships(engineer), false);
  assert.equal(canListProjectMemberships(reviewer), false);
  assert.equal(canListProjectMemberships(operator), false);
  assert.equal(canListProjectMemberships(projectOnlyOidcHuman), false);
  assert.equal(canListProjectMemberships(projectPinnedNoMemberships), false);
  assert.equal(canListProjectMemberships(tenantAdminWithProjectMemberships), true);
});

test("getEffectiveProjectRoles unions tenant-wide roles with matching project memberships without leaking across projects", () => {
  // Tenant admin + proj-a reviewer: gets admin+reviewer in proj-a, and admin in proj-b
  assert.deepEqual(
    Array.from(getEffectiveProjectRoles(tenantAdminWithProjectMemberships, "proj-a")).sort(),
    ["admin", "reviewer"],
  );
  assert.deepEqual(
    Array.from(getEffectiveProjectRoles(tenantAdminWithProjectMemberships, "proj-b")).sort(),
    ["admin"],
  );

  // Project-only OIDC human: engineer in proj-a, empty in proj-b
  assert.deepEqual(
    Array.from(getEffectiveProjectRoles(projectOnlyOidcHuman, "proj-a")),
    ["engineer"],
  );
  assert.equal(getEffectiveProjectRoles(projectOnlyOidcHuman, "proj-b").size, 0);

  // Project-pinned principal without memberships array: never leaks roles into another project
  assert.deepEqual(
    Array.from(getEffectiveProjectRoles(projectPinnedNoMemberships, "proj-a")),
    ["engineer"],
  );
  assert.equal(getEffectiveProjectRoles(projectPinnedNoMemberships, "proj-b").size, 0);
});

test("getThreadRoleCapabilities reflects control-plane RBAC across all four personas", () => {
  const engCaps = getThreadRoleCapabilities(engineer, "tenant-qa");
  assert.equal(engCaps.canCreateThread, true);
  assert.equal(engCaps.canStartPipeline, true);
  assert.equal(engCaps.canCompleteThread, true);
  assert.equal(engCaps.canCancelThread, true);
  assert.equal(engCaps.canAskQuestion, true);

  const revCaps = getThreadRoleCapabilities(reviewer, "tenant-qa");
  assert.equal(revCaps.canCreateThread, false);
  assert.equal(revCaps.canStartPipeline, false);
  assert.equal(revCaps.canCompleteThread, false);
  assert.equal(revCaps.canCancelThread, false);
  assert.equal(revCaps.canRetryFailedRun, false);
  assert.equal(revCaps.canAskQuestion, false);
  assert.equal(revCaps.canComment, true);

  const opsCaps = getThreadRoleCapabilities(operator, "tenant-qa");
  assert.equal(opsCaps.canCreateThread, false);
  assert.equal(opsCaps.canStartPipeline, false);
  assert.equal(opsCaps.canRetryFailedRun, true);
  assert.equal(opsCaps.canCompleteThread, true);
  assert.equal(opsCaps.canCancelThread, true);
  assert.equal(opsCaps.canAskQuestion, false);
  assert.equal(opsCaps.canComment, true);

  // Unknown project yields empty role set for project-scoped principal
  assert.equal(getEffectiveProjectRoles(engineer, "other-proj").size, 0);
  // Tenant-scoped admin applies to any project even when memberships has other projects
  assert.equal(
    getThreadRoleCapabilities(tenantAdminWithProjectMemberships, "proj-b").canStartPipeline,
    true,
  );
});

test("hasRoleForAssignment checks role/<role> against effective project roles", () => {
  assert.equal(hasRoleForAssignment(reviewer, "tenant-qa", "role/reviewer"), true);
  assert.equal(hasRoleForAssignment(engineer, "tenant-qa", "role/reviewer"), false);
  assert.equal(hasRoleForAssignment(operator, "tenant-qa", "role/reviewer"), false);
  assert.equal(hasRoleForAssignment(projectAdmin, "tenant-qa", "role/reviewer"), true);
  // Tenant admin holds reviewer in proj-a, NOT in proj-b (admin grants no implicit reviewer authority)
  assert.equal(hasRoleForAssignment(tenantAdminWithProjectMemberships, "proj-a", "role/reviewer"), true);
  assert.equal(hasRoleForAssignment(tenantAdminWithProjectMemberships, "proj-b", "role/reviewer"), false);
});
