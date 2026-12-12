#!/usr/bin/env bash
# changed.sh prints the Go packages changed since the merge base with HEAD,
# one package pattern per line, for the Makefile's `baseline` target.
#
#   tools/baseline/changed.sh                 # default base selection (master)
#   tools/baseline/changed.sh --base master   # explicit base
#
# Files below a testdata directory count for the package that owns it.
# Packages whose files are all behind build tags are excluded: `go list` under
# the default tags reports no Go files for them, and the tagged vet steps plus
# the real suites cover them.
set -euo pipefail

die() {
	printf 'baseline: %s\n' "$*" >&2
	exit 2
}

base=""
while [ "$#" -gt 0 ]; do
	case "$1" in
	--base)
		[ "$#" -ge 2 ] || die "--base needs a revision"
		base="$2"
		shift 2
		;;
	*)
		die "usage: changed.sh [--base <revision>]"
		;;
	esac
done

root="$(git rev-parse --show-toplevel 2>/dev/null)" || die "not inside a git repository"
cd "$root"

head="$(git rev-parse -q --verify 'HEAD^{commit}')" || die "HEAD is not a commit"

go_bin="${GO:-go}"
command -v "$go_bin" >/dev/null 2>&1 || die "the Go toolchain ($go_bin) is not available"
module="$("$go_bin" list -m 2>/dev/null)" || die "cannot read the Go module path; run changed.sh from the repository root"

# changed_since prints the packages whose files differ between the given base
# revision and the working tree (committed, staged, unstaged and untracked).
changed_since() {
	local revision="$1"
	{
		# A move changes both packages; rename detection lists only the destination.
		git diff --no-renames --name-only "$revision" --
		git ls-files --others --exclude-standard
	} |
		awk '{ p = $0; if (p ~ /(^|\/)testdata\//) sub(/\/?testdata\/.*$/, "", p); else if (p ~ /\//) sub(/\/[^\/]*$/, "", p); else p = ""; print (p == "" ? "." : "./" p) }' |
		sort -u |
		xargs -r "$go_bin" list -e -f '{{if or .GoFiles .CgoFiles .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' |
		sed -e "s|^${module}\$|.|" -e "s|^${module}/|./|" -e '/^$/d'
}

ref="${base:-master}"
if ! commit="$(git rev-parse -q --verify --end-of-options "$ref^{commit}" 2>/dev/null)"; then
	[ -n "$base" ] || die "cannot resolve base ref master; set BASE=<revision> or CHANGED=<packages> (CHANGED= skips the race step explicitly)"
	die "BASE=$base is not a commit; set BASE to a revision or CHANGED (CHANGED= skips the race step explicitly)"
fi
merge_base="$(git merge-base "$commit" "$head" 2>/dev/null)" || die "no merge base between ${base:+BASE=}$ref and HEAD; set BASE to a revision with common history or CHANGED (CHANGED= skips the race step explicitly)"
packages="$(changed_since "$merge_base")"
if [ -n "$packages" ]; then
	printf '%s\n' "$packages"
elif [ -n "$base" ]; then
	printf 'baseline: no changed Go packages against BASE=%s; the race step will be skipped\n' "$base" >&2
else
	die "no changed Go packages against master; set BASE=<revision> or CHANGED=<packages> (CHANGED= skips the race step explicitly)"
fi
