export interface AuthorDisplay {
  /** Human-readable display label ("You", "alice", "opencode-pomodoro", "oidc-aff8ee50"). */
  label: string;
  /** Two-character avatar initials derived from the meaningful name segment. */
  initials: string;
  /** Full raw principal/author string suitable for a tooltip title attribute. */
  title: string;
  /** Whether this author matches the currently authenticated principal. */
  isSelf: boolean;
}

const AUTHOR_PREFIX_RE = /^(human|service|execution|user|agent|svc)[:/]/i;

function stripAuthorPrefix(raw: string): string {
  return raw.trim().replace(AUTHOR_PREFIX_RE, "").trim();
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
    return { label: "unknown", initials: "??", title: "", isSelf: false };
  }

  const self = isSamePrincipal(title, currentPrincipalId);
  if (self) {
    return {
      label: "You",
      initials: initialsForAuthor(title),
      title,
      isSelf: true,
    };
  }

  const stripped = stripAuthorPrefix(title);
  const oidcMatch = /^oidc-([0-9a-f]{8})[0-9a-f]+$/i.exec(stripped);
  if (oidcMatch) {
    return {
      label: `oidc-${oidcMatch[1]}`,
      initials: oidcMatch[1]!.slice(0, 2).toUpperCase(),
      title,
      isSelf: false,
    };
  }

  return {
    label: stripped || title,
    initials: initialsForAuthor(title),
    title,
    isSelf: false,
  };
}
