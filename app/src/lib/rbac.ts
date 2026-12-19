import type { components } from "@kodema/sdk";

export type WhoamiLike = Pick<
  components["schemas"]["PrincipalWhoamiResult"],
  "principal_id" | "kind" | "project_id" | "roles" | "memberships"
>;

export interface ThreadRoleCapabilities {
  canBuild: boolean;
  canExplore: boolean;
  canCreateThread: boolean;
  canCompleteThread: boolean;
  canCancelThread: boolean;
  canStartPipeline: boolean;
  canRetryFailedRun: boolean;
  canAskQuestion: boolean;
  canComment: boolean;
  roles: string[];
}

function normalizeRole(raw: string): string {
  return raw.trim().toLowerCase().replace(/^role\//, "");
}

/**
 * Computes the effective role set held by `whoami` in `projectId`, matching
 * `internal/server/ops/scan.go` (`principal.whoami`) and
 * `internal/control/tenancy/contract_membership.go`:
 *
 * - Top-level `whoami.roles` apply tenant-wide when `whoami.project_id` is empty,
 *   or strictly to `whoami.project_id` when project-pinned.
 * - Per-project `whoami.memberships` rows are unioned for any row with empty
 *   `project_id` or `project_id === projectId`.
 */
export function getEffectiveProjectRoles(
  whoami: WhoamiLike | null | undefined,
  projectId: string | null | undefined,
): Set<string> {
  const roles = new Set<string>();
  if (!whoami) return roles;

  const cleanProject = projectId?.trim() || "";
  const topProject = (whoami.project_id ?? "").trim();

  if (!topProject || (cleanProject && topProject === cleanProject)) {
    for (const r of whoami.roles ?? []) {
      const norm = normalizeRole(r);
      if (norm) roles.add(norm);
    }
  }

  const memberships = whoami.memberships;
  if (Array.isArray(memberships)) {
    for (const m of memberships) {
      const mProj = (m.project_id ?? "").trim();
      if (!mProj || (cleanProject && mProj === cleanProject)) {
        for (const r of m.roles ?? []) {
          const norm = normalizeRole(r);
          if (norm) roles.add(norm);
        }
      }
    }
  }

  return roles;
}

/**
 * Returns true only when the caller holds a tenant-scoped human role (no
 * `project_id` restriction), which is required by `membership.list` (`ScopeTenant`).
 * Project-scoped principals (including project-only admins and project-only OIDC
 * users with empty `whoami.roles`) receive 403 on `/api/v1/projects/{project}/memberships`.
 */
export function canListProjectMemberships(
  whoami: WhoamiLike | null | undefined,
): boolean {
  if (!whoami) return false;
  if (whoami.kind && whoami.kind.trim().toLowerCase() !== "human") {
    return false;
  }
  const hasTenantTopRoles =
    !(whoami.project_id ?? "").trim() && (whoami.roles?.length ?? 0) > 0;
  if (hasTenantTopRoles) {
    return true;
  }
  const memberships = whoami.memberships;
  if (Array.isArray(memberships) && memberships.length > 0) {
    return memberships.some(
      (m) => !(m.project_id ?? "").trim() && (m.roles?.length ?? 0) > 0,
    );
  }
  return false;
}

/**
 * Checks whether `whoami` holds the role required to answer a request or
 * waiting question assigned to `assignment` (e.g. `role/reviewer`).
 */
export function hasRoleForAssignment(
  whoami: WhoamiLike | null | undefined,
  projectId: string | null | undefined,
  assignment: string | null | undefined,
): boolean {
  if (!whoami || !assignment) return false;
  const trimmed = assignment.trim().toLowerCase();
  if (!trimmed) return false;
  if (trimmed.startsWith("role/")) {
    if (whoami.kind !== "human") return false;
    const needed = normalizeRole(trimmed);
    const roles = getEffectiveProjectRoles(whoami, projectId);
    return roles.has(needed);
  }
  if (trimmed.startsWith("service/")) {
    const targetSvc = trimmed.slice("service/".length);
    return (
      whoami.kind?.trim().toLowerCase() === "service" &&
      whoami.principal_id.trim().toLowerCase() === targetSvc
    );
  }
  return false;
}

/**
 * Derives UI affordance capabilities matching the control plane's RBAC rules
 * in `internal/control/authorize/contract_operations.go`.
 *
 * Note: UI affordances are strictly advisory — the control plane remains the
 * sole source of authorization truth.
 */
export function getThreadRoleCapabilities(
  whoami: WhoamiLike | null | undefined,
  projectId: string | null | undefined,
): ThreadRoleCapabilities {
  const roleSet = getEffectiveProjectRoles(whoami, projectId);
  const isAdmin = roleSet.has("admin");
  const isEngineer = roleSet.has("engineer");
  const isOperator = roleSet.has("operator");
  const isReviewer = roleSet.has("reviewer");

  return {
    canBuild: whoami?.kind === "human" && (isAdmin || isEngineer),
    canExplore: whoami?.kind === "human" && (isAdmin || isEngineer),
    canCreateThread: isAdmin || isEngineer,
    canCompleteThread: isAdmin || isEngineer || isOperator,
    canCancelThread: isAdmin || isEngineer || isOperator,
    canStartPipeline: isAdmin || isEngineer,
    canRetryFailedRun: isAdmin || isEngineer || isOperator,
    canAskQuestion: isAdmin || isEngineer,
    canComment: isAdmin || isEngineer || isOperator || isReviewer,
    roles: Array.from(roleSet),
  };
}
