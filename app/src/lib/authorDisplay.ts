export interface AuthorDisplay {
  /** Human-readable display label ("You", "alice", "opencode-pomodoro", "oidc-aff8ee50"). */
  label: string;
  /** Two-character avatar initials derived from the meaningful name segment. */
  initials: string;
  /** Full raw principal/author string suitable for a tooltip title attribute. */
  title: string;
  /** True when the author is an opaque hashed OIDC principal (`oidc-<hex>`), so UI avatars should render a user glyph instead of hex digits. */
  isOpaqueId?: boolean;
}

const AUTHOR_PREFIX_RE = /^(human|service|execution|user|agent|svc)[:/]/i;
const OPAQUE_OIDC_RE = /^oidc-([0-9a-f]{8})[0-9a-f]*$/i;

function stripAuthorPrefix(raw: string): string {
  return raw.trim().replace(AUTHOR_PREFIX_RE, "").trim();
}

export function isOpaqueOidcPrincipal(raw: string): boolean {
  const stripped = stripAuthorPrefix(raw);
  return OPAQUE_OIDC_RE.test(stripped);
}

export function isSamePrincipal(
  raw: string,
  currentPrincipalId?: string | null,
): boolean {
  if (!currentPrincipalId) return false;
  const trimmedRaw = raw.trim();
  const trimmedCurrent = currentPrincipalId.trim();
  if (!trimmedRaw || !trimmedCurrent) return false;
  if (trimmedRaw === trimmedCurrent) return true;
  if (trimmedRaw === `human/${trimmedCurrent}`) return true;
  if (stripAuthorPrefix(trimmedRaw) === stripAuthorPrefix(trimmedCurrent)) {
    return true;
  }
  return false;
}

export function initialsForAuthor(raw: string): string {
  const withoutPrefix = stripAuthorPrefix(raw);
  if (OPAQUE_OIDC_RE.test(withoutPrefix)) {
    return "U";
  }
  const withoutOidc = withoutPrefix.replace(/^oidc-/i, "").trim();
  const source = withoutOidc || withoutPrefix;
  const parts = source.split(/[\s._:/-]+/).filter(Boolean);
  if (parts.length >= 2) {
    return `${parts[0]![0]}${parts[1]![0]}`.toUpperCase();
  }
  return source.slice(0, 2).toUpperCase() || "??";
}

/**
 * Formats a raw Kodema author/principal identifier (such as
 * `human/oidc-aff8ee509f51141aeaba2f12433f7740` or `service/opencode-web`)
 * into a compact human-readable label with initials and full-ID tooltip.
 */
export function formatAuthorDisplay(
  raw: string,
  currentPrincipalId?: string | null,
): AuthorDisplay {
  const title = raw.trim();
  if (!title) {
    return { label: "unknown", initials: "??", title: "" };
  }

  const opaque = isOpaqueOidcPrincipal(title);
  const self = isSamePrincipal(title, currentPrincipalId);
  if (self) {
    return {
      label: "You",
      initials: opaque ? "U" : initialsForAuthor(title),
      title,
      ...(opaque ? { isOpaqueId: true } : {}),
    };
  }

  const stripped = stripAuthorPrefix(title);
  const oidcMatch = OPAQUE_OIDC_RE.exec(stripped);
  if (oidcMatch) {
    return {
      label: `oidc-${oidcMatch[1]}`,
      initials: "U",
      title,
      isOpaqueId: true,
    };
  }

  return {
    label: stripped || title,
    initials: initialsForAuthor(title),
    title,
  };
}

const REQUEST_RESOLVED_BODY_RE =
  /^Request\s+(act-[0-9a-fA-F-]+)\s+resolved:\s+(pass|revise|fail)\s+by\s+([^\s:]+)(?::\s*([\s\S]*))?$/i;

function verdictVerbForDecision(decision: string): string {
  switch (decision.trim().toLowerCase()) {
    case "pass":
    case "approve":
    case "approved":
      return "Approved";
    case "revise":
      return "Revision requested";
    case "fail":
    case "reject":
    case "rejected":
      return "Rejected";
    default:
      return "Resolved";
  }
}

/**
 * Cleans up raw control-plane governance decision bodies (which embed full
 * 32-char `act-...` and `oidc-...` IDs) into concise human-readable summaries
 * while preserving the user's decision note.
 */
export function formatGovernanceDecisionBody(
  rawBody: string,
  _meta?: Record<string, string>,
  currentPrincipalId?: string | null,
): string {
  const trimmed = rawBody.trim();
  if (!trimmed) return "";

  const resolvedMatch = REQUEST_RESOLVED_BODY_RE.exec(trimmed);
  if (resolvedMatch) {
    const decision = resolvedMatch[2]!;
    const rawActor = resolvedMatch[3]!;
    const note = resolvedMatch[4]?.trim() || "";
    const actorLabel = formatAuthorDisplay(rawActor, currentPrincipalId).label;
    const verb = verdictVerbForDecision(decision);
    return note ? `${verb} by ${actorLabel} — ${note}` : `${verb} by ${actorLabel}.`;
  }

  // Fallback: shorten any raw 32-hex OIDC/action IDs embedded in other governance notes.
  return trimmed
    .replace(/\boidc-([0-9a-f]{8})[0-9a-f]{16,}\b/gi, (full) =>
      formatAuthorDisplay(full, currentPrincipalId).label,
    )
    .replace(/\b(act-[0-9a-f]{8})[0-9a-f]{16,}\b/gi, "$1…");
}
