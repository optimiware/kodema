# S03 — Pipeline definitions and immutable admission

Source: [core model](../../KODEMA.md#core-model), [ordered flow](../../KODEMA.md#ordered-flow), [push triggers](../../KODEMA.md#pipeline-push-triggers-and-independent-services). Owners: K01, P04, P08, P20. AC: 2, 11, 13, 14, 18.

## 1. Authoring boundary

Pipelines have a stable ID, project-unique name, optimistic version, and exact YAML bytes. Only authorized API writes create/update them. Repository files can be posted by a client; Control never discovers or synchronizes definitions on push.

Control decodes YAML into the Engine's typed definition. The Engine validates structural semantics without importing a YAML library. Decode rejects duplicate/unknown keys, malformed types, unsafe names/paths, unsupported tags/alias expansion, and bounded-size/depth violations. C01 fixes exact parser limits and literal policy with test vectors; implementations cannot silently coerce ambiguous YAML into different values.

Compile-time `uses:` templates (`kodema/*@v1` built-ins, CLI-offline local `./` files, and tenant-scoped `git://<repo>/<path>@<ref>` or multi-segment `git://<repo>//<path>@<ref>` templates) expand before storage (`pipeline.apply`, `pipeline.update`), preview (`POST /api/v1/projects/{project}/pipelines/render`), or inline admission (`pipeline.start`) into canonical flat Kodema YAML, while plain pipelines without `uses:` preserve their exact authored bytes. `git://` template references require an explicit `@<ref>` (40-hex SHA, `refs/heads/...`, `refs/tags/...`, or unambiguous short branch/tag name), reject `admin`/`admin/...` and `.git` segments, enforce a 64 KiB per-file limit, resolve relative `./`/`../` sub-templates strictly inside the same `<repo>@<resolved-40-hex-sha>` (never reading local workstation files), and enforce max depth <= 4, cycle detection across canonical `(repo, path, resolved_sha)` keys, max 256 actions, and max 100,000 expanded YAML nodes through the consumer-owned `GitTemplateFetcher` port. Single-action and multi-action templates may declare `scripts:` (as well as caller `uses:` overrides); inside a `git://` template, entries omitting `repository`/`ref` (such as `{path: bin}` or `{}`) auto-pin to that template's `<repo>` and exact resolved 40-hex commit SHA, while external repositories or non-`git://` templates require explicit `repository` and `ref`. Template `scripts:` attach only to container actions, merge and deduplicate with pipeline/action `scripts:`, and enforce the 4-mount container cap.

| Location | Supported fields |
|---|---|
| Pipeline | `inputs` (string keys or `{key|name, kind?, required?|optional?, default?}` specs), literal `env`, optional `scripts`, optional `budget`, ordered `actions`; optional `repository`, `service`, `on.push`, `writes_work_ref` (default `true`), `settles_thread` (and legacy `completes_thread`; contradictory values rejected) |
| Container action | `name`, `image`, `commands`, literal `env`, `secrets`, `timeout`, optional `outputs`, optional `caches`, optional `scripts`, optional bounded `resources` (`memory`, `cpu`), optional `budget` |
| Request action | `name`, `request`, `subject`, `timeout`, optional response `outputs` |

String-only `inputs` entries are required string inputs with no default. Structured input items declare `{key, kind?, required?, default?}` (with mutually exclusive aliases `name` for `key` and `optional` for `!required`); `kind` defaults to `string`, `required` defaults to `false`, and `default` must match `kind` and be non-null. Required inputs without a default fail admission if omitted; inputs with a default fill in their default value when omitted (explicit caller values, including empty string `""`, override defaults); optional inputs without a default remain absent from the admitted snapshot when omitted.

Stored coding pipelines may declare [bound inputs, `publishes_revision` and `checks_revision`](thread-continuity-contract.md#authoring). Resolve `from: thread.*` from the admitted [WorkOrder](#work-order) before subject activation. The generic `auto` resolver cannot establish a coding pin.

Exactly one action kind is present. Actions are nonempty and uniquely named; no condition, parallel action, dependency declaration, loop, join, skipped state, or dynamic request insertion is supported. Runtime requirements from the admitted model must be supported by the selected adapter; C01 records their exact supported encoding rather than inventing ad hoc YAML extensions.

Environment values are literals. Action values override pipeline defaults; neither can shadow `KODEMA_URL`, `KODEMA_EXECUTION`, `KODEMA_ACTION`, or `KODEMA_THREAD`. Secret name `KODEMA_TOKEN` is reserved. Paths/slugs/keys cannot escape their materialization roots.

## 2. Subject references

A subject is a bounded object of literals or direct lookups:

```yaml
operation: git.ref.update
resource: {from: inputs.repository}
candidate: {from: build.outputs.candidate}
```

The reference object contains exactly `from`. Supported paths are `inputs.<declared-key>` and `<earlier-action>.outputs.<declared-key>`. Unknown, self, forward, malformed, and mixed literal/reference forms are refused. There is no interpolation, transformation, template expansion, or arbitrary JSON-path evaluation.

Admission verifies declarations and order. Activation resolves from immutable inputs and earlier **succeeded** outputs. Declaring an output does not prove it was submitted; missing required inputs or missing earlier outputs fail the request before it is answerable. When a subject field references an optional input with no default that was omitted at admission, resolution omits that field cleanly from the resolved subject rather than failing or emitting an empty string (failing closed if no subject fields remain). Resolution persists the immutable subject once and never rebinds it after a pipeline edit.

## 3. Admission sequence

For a receipt-bearing command, follow [CMD-01](04-persistence.md#cmd-01) first. This sequence admits **new** work.

1. Authenticate and authorize the start operation in the owning project.
2. Select an existing pipeline's exact current YAML, or authorized inline YAML for a task-free run.
3. Decode and validate declaration/input/reference/schema/runtime constraints, applying declared input defaults for omitted inputs while leaving omitted optional inputs without defaults absent.
4. For generic admission only, when the resolved `expected_base` input is `auto` or `auto:<ref>` (whether supplied directly, via CLI `--expected-base-from-ref <ref>`, or via a pipeline input default), resolve the project's registered Git repository binding strictly within `(tenant_id, project_id)`—honoring explicit `resource_id`, `repository`, `resource`, or `repo_path` inputs and top-level `repository:` first, and otherwise auto-resolving the project's default non-admin Git repository binding (excluding reserved `admin` / `git-admin` bindings: selecting the sole non-admin Git binding, or the unique binding whose repository name matches `project_id` when multiple exist, failing closed with `not_found` if none exist or `invalid_input` if multiple repositories are ambiguous)—and query the target ref HEAD to its exact non-zero 40- or 64-char commit SHA, snapshotting that pinned SHA into the admitted inputs (replacing `"auto"`). When a Git companion is configured, admission queries the Git companion over authenticated HTTP (`POST /_kodema/ref-head`, verifying `resource_id` against the tenant's trusted `conf/git.conf` before reading the live ref) and never falls back to potentially stale `git.ref.updated` events when the companion reports a ref is unborn or deleted; only when no Git companion is configured does admission fall back to committed verified `git.ref.updated` events in the durable store. Unborn, deleted, unregistered, ambiguous, or cross-scope repositories fail closed at admission.
5. Resolve image references to immutable digests through the registry port; reject unsupported/unresolvable images.
6. When a pipeline or container action declares `scripts:` (shorthand `repo`, `repo@ref`, `repo@<40-hex-sha>`, or `{repository, ref, path}`; merged pipeline-then-action and deduplicated up to 4 mounts per container), authorize read (`R`) permission for the caller against the tenant's committed `admin/conf/git.conf` through the `ScriptResolver` port, pin every mount to an exact lowercase 40-hex commit SHA (and discovered path), and refuse unconfigured resolvers (`dependency_unavailable`), unauthorized repositories (`forbidden`), missing refs/paths (`not_found`), symlinks/gitlinks/`.git`/`kodema` names, path collisions, or aggregate bounds above 64 files or 512 KiB before execution starts.
7. Resolve timeout durations from declarations or the configured default; all are finite and within 1 minute–30 days.
8. Construct a snapshot with exact YAML bytes, SHA-256 of those **bytes**, pinned images and script mounts, resolved inputs and binding sources, declared secret **names**, runtime requirements, `writes_work_ref` (default `true`), the effective [settlement policy](#adm-01), and the [WorkOrder](#work-order) for thread runs.
9. In the admission transaction, recheck current authority and relevant selection/thread/resource versions. Apply [THR-01](06-shell-lifecycles.md#thr-01) to writer acquisition, supersession and parallel readers. Derive the queued execution and ordered actions from the same validated snapshot. A coding WorkOrder must name the thread that owns the execution. Commit these rows, thread changes if any, receipt, audit, and events atomically.

Registry and other network calls run before the transaction. If versions changed, rebuild/revalidate rather than commit a mismatched definition. Action deadlines remain unset until activation. Secret values are never resolved or stored in the admission snapshot.

No definition blob store, pipeline version table, canonicalized YAML hash or mutable image reference is needed. Commits, refs, and artifact digests are ordinary values to the Engine. Edits do not change an admitted run.

### Work order

Create-and-start, start, restart and a reply with a selected pipeline use one admission path. The WorkOrder freezes the brief and explicit references; it never imports the room transcript. Keep the caller's explicit instruction separate from the effective brief so a later answer can take precedence over a description fallback.

Resolve each declared key once in a common namespace. Ordinary keys accept a supplied value, including `""`, or their declared default. Bound keys read the WorkOrder only; reject caller overrides even when equal. Record the source of an omitted optional binding so a continuation cannot turn it into an ordinary input. Validate required values, types, text and request subject limits before any action starts.

The snapshot owns the consistency checks for the WorkOrder, thread identity, effective brief and bound values. At persistence and recovery, independently verify the YAML digest and compare the coding declaration inventory against those exact bytes. Reject missing or extra keys, changed sources even with identical values, and altered producer or check declarations. Never reapply defaults or consult live dependencies to repair a stored snapshot.

- **Generic thread:** use explicit instruction → handoff answer → description. An operator retry repeats the original brief, even if empty. A trigger may supply its source repository, ref and commit as context only.
- **Coding thread:** use the [authorized pin](thread-continuity.md#tc-02) in full, including a confirmed absence. Build uses the same instruction precedence; stage and delivery omit the description fallback. Derive inputs only from the [declared sources](thread-continuity-contract.md#authoring). A continuation supplies ordinary inputs and re-resolves bound sources.
- **Thread-free:** no WorkOrder, message snapshot or thread files.

**Input migration:** ordinary keys named `instruction`, `repository_resource_id`, `work_ref` or `work_commit` remain available as inputs or metadata. New admissions never promote them into the brief or repository state. Supply `--instruction` for a brief and use explicit Build with `from: thread.*` for managed work. Stored generic orders retain their original values at the [file boundary](07-runtime-secrets.md#1-preparation).

### ADM-01

**One settlement policy per admission.** Resolve whether success of the current execution completes an open thread in this order:

1. Reject contradictory YAML aliases (`settles_thread` and legacy `completes_thread`), even when the caller supplies an override.
2. Use the explicit per-start `completes_thread` override when present, including `false`. A handoff uses the interrupted execution's effective value.
3. Otherwise use the declared YAML value, defaulting to `true` if neither spelling is present.

Persist one effective boolean. The original YAML remains evidence, not another policy source. For older snapshots read the resolved `completes_thread` field first, then `settles_thread`, then `true`. Use the same decoder for inspection, recovery, handoff and completion. Never reinterpret a terminal outcome. The flag grants no right to complete a thread from a parallel or superseded execution.

## 4. Push definitions

`repository` selects a registered resource and its trusted reporting service. `service` selects the automatic-start principal. These may be different service accounts. `on.push` contains exact anchored refs (such as `refs/heads/main`) or anchored ref prefixes ending in `/` with at least two slashes (such as `refs/heads/work/`, `refs/heads/`, or `refs/tags/`); bare `refs/`, `..`, globs, regular expressions, and input mappings are refused. Declared inputs can only require values supplied from `repository`, `ref`, `commit`, `previous_commit`.

Configuration requires pipeline-management authority and Admin authority to bind/change the automatic principal. Invocation rechecks service enablement, scope, event-read, and current start authority. Push triggers derive canonical topics (`git.change` for feature branches, quiet `ci.branch` for default branches) from trusted `(resource_id, canonical_ref, pipeline_id)` and freeze any attached topic `thread_id` into the first selection receipt so replay always targets the original thread even after settlement. Trigger handling and immutable first selection are specified in S08.

## 5. Unit verification

| ID | Required cases |
|---|---|
| A-PARSE | Unknown/duplicate fields; mixed kinds; unsupported syntax; malformed YAML; bounded aliases/depth/bytes |
| A-REFERENCE | Every literal/direct form; unknown/self/forward reference; absent successful output |
| A-SNAPSHOT | Byte-distinct equivalent YAML yields distinct hashes; definition edits cannot mutate snapshots; image tags become digests |
| A-INPUT | Missing/extra/type-invalid inputs per frozen schema; task-free inline run; opaque non-Git values |
| A-TIME | Default and explicit boundary durations; invalid/infinite durations; no admission-time deadline |
| A-ENV | Override precedence; reserved variables/secrets; path traversal and invalid name rejection |
| A-ATOMIC | Fake registry failure and version/authority changes prevent admission; no secret values in snapshot |
| A-PUSH | Exact refs and trailing-`/` ref prefixes/input set; binding authority; no Git-to-pipeline synchronization |

Unit tests fake registry/store/authorization collaborators. Real digest lookup, transaction races, API parity, and trigger replay are verified after G2.
