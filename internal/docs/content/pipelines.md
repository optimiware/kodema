# Kodema Pipelines

Pipelines are ordered sequences of actions executed one at a time inside a single execution.

## Execution rules

- Actions execute strictly in declaration order, with at most one active action per execution.
- There are **no** `when` conditions, loops, backward jumps, parallel branches, DAGs, joins, or YAML anchors/aliases. Put branching logic inside container scripts or choose a different pipeline.
- Every action has a finite timeout (Go duration from `1m` to `720h` / 30 days, defaulting to the installation default).
- Admission snapshots exact YAML bytes and resolves container images to immutable digests; later edits to the pipeline do not change an admitted execution.
- Only succeeded actions produce downstream outputs. Action failure stops the execution and cancels remaining actions with `upstream_failed`; explicit cancellation cancels remaining actions with `requested`.
- By default, a thread's execution succeeding marks an open thread `done`. Set top-level `completes_thread: false` (or pass `--completes-thread=false` / `--no-complete` on `thread run`/`thread start`/`thread restart`) for intermediate SDLC stages so the thread stays `open` until explicit `thread.complete` (or a final stage with `completes_thread: true`).

## Schema

```yaml
inputs: [repo_path, resource_id, target_ref, expected_base]
completes_thread: false
budget:
  max_tokens: 250000
  max_cost_usd: 5.0
env:
  LOG_LEVEL: info

actions:
  - name: implement
    image: registry.example.com/coding-agent:1
    timeout: 30m
    caches: [go-mod, go-build]
    outputs: [candidate, summary_key]
    secrets: [BUILD_REGISTRY_AUTH]
    budget:
      max_tokens: 200000
    env:
      AGENT_MODE: batch
      GOMODCACHE: /kodema/cache/go-mod
      GOCACHE: /kodema/cache/go-build
    resources:
      memory: 4Gi
      cpu: "2"
    commands:
      - git clone "$KODEMA_GIT_URL/$(cat /kodema/inputs/repo_path)" /workspace/repo
      - cd /workspace/repo && kodema harness exec -- opencode run "Implement /kodema/thread/spec.json and run tests"
      - git -C /workspace/repo rev-parse HEAD > /kodema/outputs/implement/candidate
      - git -C /workspace/repo diff --stat "$(cat /kodema/inputs/expected_base)"..HEAD | kodema kv put --content-type text/plain > /kodema/outputs/implement/summary_key

  - name: review
    request: role/reviewer
    timeout: 72h
    outputs: [notes]
    subject:
      operation: git.ref.update
      resource: {from: inputs.resource_id}
      ref: {from: inputs.target_ref}
      candidate: {from: implement.outputs.candidate}
      expected_base: {from: inputs.expected_base}
      summary_key: {from: implement.outputs.summary_key}

  - name: integrate
    image: registry.example.com/git-tools:1
    timeout: 5m
    commands:
      - |
        git -C /workspace/repo push origin \
          "$(cat /kodema/outputs/implement/candidate):$(cat /kodema/inputs/target_ref)"
```

## Top-level fields

- `actions` (required): ordered non-empty list of container or request actions.
- `inputs` (optional): declared admission inputs. Each item is either a legacy required string name (for example `repository`) or a structured mapping `{key, kind?, required?, default?}` (mutually exclusive aliases `name` for `key` and `optional` for `!required`), where `kind` is `string` (default), `number`, or `boolean`, `required` defaults to `false`, and `default` provides a typed fallback when omitted. Omitted optional inputs without a `default` stay absent from `/kodema/inputs/` and are cleanly omitted from resolved request `subject` maps rather than failing or emitting empty strings. Setting `expected_base` to `auto` or `auto:<ref>` (directly, via a pipeline input `default: auto`, or via CLI `--expected-base-from-ref <ref>`) resolves the target ref HEAD on the project's registered Git repository at admission time—using `resource_id`, `repository`, `resource`, or `repo_path` inputs or top-level `repository:` when provided, and otherwise auto-resolving the project's default non-admin Git repository binding (the sole non-admin Git repository, or the unique binding named `<project_id>` when multiple exist; projects with multiple non-matching repositories require an explicit `repository` or `resource_id` input, and projects with none fail closed with `not_found`). Admission queries the configured Git companion live (with `resource_id` verified against `conf/git.conf`), falling back to committed verified `git.ref.updated` events only when no Git companion is configured, and snapshots that exact commit SHA into the admitted execution inputs so approvals stay strictly SHA-pinned (failing closed if the ref is unborn/deleted or the repository is unregistered/out of scope).
- `env` (optional): pipeline-level literal string environment variables inherited by container actions.
- `scripts` (optional): pipeline-level Git-backed script mounts inherited by every container action (merged and deduplicated with action-level `scripts:`, up to 4 total mounts per container; see [Git-backed script mounts](#git-backed-script-mounts-scripts)).
- `completes_thread` (optional boolean, default `true`): when `false`, succeeding leaves an associated open task `open` so later stages can run on the same task before explicit `thread.complete`.
- `budget` (optional): execution-level active LLM budget with at least one of `max_tokens` (positive integer, up to `1000000000`) or `max_cost_usd` (positive finite number, up to `1000000.0`). Combined with installation defaults (stricter limit wins) and enforced live by the LLM proxy before upstream calls (`429` / `budget_exceeded`). Cost budgets match pricing rates from `budgets.pricing` in `models.json` by exact model, `provider/*`, or `*`; `kodema up` (and `deploy/k3s/values.yaml`) seeds conservative local estimate rates by default (while preserving explicit `--models-file` verbatim), whereas production fails closed (`501` / `unsupported_capability`) until explicit pricing is configured.
- `repository`, `service`, `on.push` (optional): Git push trigger binding (see below).

## Container actions

- Required: `name`, `image`, `commands`.
- Optional:
  - `env`: string literals only; action values override pipeline-level `env`.
  - `secrets`: declared secret names resolved at activation.
  - `outputs`: declared UTF-8 keys (up to 8 keys, 4 KiB max each at submission; store larger payloads in the project KV store via `kodema kv put` and pass the `kv:sha256:...` key as an output).
  - `caches`: up to 8 lowercase cache slugs (`^[a-z0-9][a-z0-9._-]{0,62}$`) mounted writable at `/kodema/cache/<name>`, scoped strictly per `(tenant, project, cache_name)` and persisted across executions. Caches are explicitly **non-authoritative** (never a source of security or verification truth).
  - `scripts`: Git-backed script mounts merged with top-level `scripts:` (up to 4 total mounts per container) projected read-only at `/kodema/scripts` on `PATH` after `/kodema/bin`.
  - `budget`: per-action active LLM budget (`max_tokens` and/or `max_cost_usd`), enforced alongside execution and task budgets.
  - `timeout`: action duration (`1m` to `720h`).
  - `resources`: `memory` and/or `cpu`.
- Exit code `0` succeeds; nonzero fails. Commands run in `/workspace` with `/kodema/bin` (and `/kodema/scripts` when `scripts:` are mounted) appended to `PATH`.
- `KODEMA_URL`, `KODEMA_EXECUTION`, `KODEMA_ACTION`, `KODEMA_THREAD` and secret name `KODEMA_TOKEN` are reserved and refused at apply. Runtime-supplied `KODEMA_CA_FILE`, `KODEMA_GIT_URL`, `KODEMA_LLM_<PROVIDER>_BASE_URL`, and `GIT_CONFIG_COUNT` / `GIT_CONFIG_KEY_*` / `GIT_CONFIG_VALUE_*` cannot be shadowed when configured by the installation. Secrets owned by configured LLM proxy providers cannot be mounted into containers via `secrets: [...]`; workloads authenticate to `/llm/<provider>/*` with `/kodema/secrets/KODEMA_TOKEN` (or `kodema harness exec`).

## Request actions

- Required: `name`, `request` (`role/<role>` or `service/<id>`), `subject`.
- Optional: `timeout` (defaults to the installation default), `outputs` (declared response keys provided by the responder). Request actions cannot declare `caches`, `scripts`, `budget`, `commands`, `env`, `secrets`, or `resources`.
- Runs **no container** and revokes the execution credential while waiting, while retaining `/workspace` for subsequent actions.
- `subject` values must be literals or direct lookups only: `{from: inputs.<key>}` or `{from: <earlier-action>.outputs.<key>}`. No string interpolation, self-references, or forward references. When `{from: inputs.<key>}` references an optional input without a default that was omitted at admission, that field is omitted cleanly from the resolved subject map (while missing required inputs or earlier outputs still fail closed).
- Resolution accepts three decisions: `pass`, `revise`, and `fail`:
  - `pass` succeeds the action, advances the execution, and mints an immutable `decision_id` (returned by `execution.request.resolve` and visible on `execution.inspect`) that can authorize cross-execution merges (`-o kodema.decision_id=<id>` or `service/merge-coordinator`).
  - `revise` fails the action with domain revision feedback (`needs_revision`), appends the reviewer note to the task conversation, and keeps the task open **without** escalating to the `role/operator` failure inbox.
  - `fail` rejects the action, fails the execution, and surfaces the failed task to `role/operator`.
- For approval-guarded effects (such as `git.ref.update`), include `operation`, `resource` (the registered resource ID, e.g. `git-shop-web`), and the exact effect parameters (`ref`, `candidate`, `expected_base`) in `subject`. Extra subject fields (such as `summary_key`) act as immutable display context for the reviewer and are ignored during verification matching.

## Push triggers (`on.push`)

- Declaring `on.push` requires `repository` (a registered resource ID) and `service` (a service account ID; binding requires Admin authority).
- Refs match **exact** full ref names (for example `refs/heads/main`) or **trailing-slash prefixes** (for example `refs/heads/work/`), with no globs or regexes.
- Push pipelines may only declare inputs from `repository` (the registered resource ID), `ref`, `commit`, and `previous_commit`; no other inputs (even optional) may be declared, and only declared keys are populated.
- Ref deletions and execution-originated pushes never trigger `on.push` (preventing push loops).

```yaml
repository: git-shop-web
service: svc-ci
on:
  push: [refs/heads/main, refs/heads/work/]
inputs: [repository, ref, commit, previous_commit]
actions:
  - name: verify
    image: registry.example.com/ci:1
    commands:
      - git clone "$KODEMA_GIT_URL/shop/web" /workspace/repo
      - git -C /workspace/repo checkout --detach "$(cat /kodema/inputs/commit)"
```

## Git-backed script mounts (`scripts:`)

Pipelines and container actions may mount reusable executables and helper libraries directly from tenant Git repositories without installing `git` or baking custom container images:

- **Declaration scopes:** Declare `scripts:` at the pipeline top level (inherited by every container action) and/or on individual container actions. Pipeline-level and action-level mounts merge and deduplicate in declaration order. Request actions cannot declare `scripts:`.
- **Syntax:** Each entry is either a shorthand string `<repo>[@<ref>]` (where omitted `@<ref>` defaults to `refs/heads/main`, bare `<ref>` normalizes to `refs/heads/<ref>`, and explicit `refs/heads/...`, `refs/tags/...`, or 40-hex commit SHAs are accepted) or a mapping `{repository, ref?, path?}` (where `path` selects a subdirectory inside the repository; omitted `path` follows the discovery order `bin/` → `scripts/` → `.kodema/bin/` → executable regular root files). The reserved `admin` repository is always refused.
- **Admission authorization & SHA pinning:** At execution admission, the server authorizes the starting actor for read (`R`) access on each repository against committed `admin/conf/git.conf` rules and resolves every ref to an exact lowercase 40-hex commit SHA stored on the admitted execution—so retries and restarts always materialize the exact same tree.
- **Container projection & `PATH`:** Materialized files are mounted read-only at `/kodema/scripts` (preserving nested subdirectories and executable file modes) and `/kodema/scripts` is appended to `PATH` strictly **after** `/kodema/bin` (so mounted scripts can never shadow `kodema` or base image binaries).
- **Hard bounds:** At most **4** script mounts per container action, **64** materialized files total across all mounts in a container, and **512 KiB** total unpacked bytes across all mounts in a container. Symlinks, traversal paths, and reserved `kodema` top-level entries are refused.

```yaml
scripts:
  - platform/toolkit@refs/tags/v1
actions:
  - name: deploy
    image: registry.example.com/alpine@sha256:49f756463ad9dcfb9b6ade54d7d6f15476e7214f46a65b4b0c55d46845b12f70
    scripts:
      - repository: platform/release-tools
        ref: refs/tags/v2.1.0
        path: scripts/deploy
    commands:
      - release-check      # resolved from /kodema/scripts on PATH
```

## Compile-time templates (`uses:`)

Actions may invoke reusable compile-time templates with `uses:` and `with:` plus action-level overrides (`timeout`, `env`, `secrets`, `caches`, `scripts`, `resources`, `budget`, `outputs`, `subject`). Templates expand strictly at compile/apply time into canonical flat Kodema YAML before storage or admission; there is no runtime template evaluation, no external third-party network fetching, and expansion depth is bounded to 4 with cycle rejection.

- **Built-in templates (`kodema/*@v1`):** `kodema/verify-go@v1`, `kodema/verify-node@v1`, `kodema/opencode@v1`, `kodema/review-gate@v1`, and `kodema/merge-main@v1`. Inspect offline with `kodema pipeline templates` and `kodema pipeline templates show <ref>`. Server-side `pipeline.apply`, `pipeline.update`, and inline `pipeline.start` expand built-ins into canonical flat YAML before storage or admission.
- **Local templates (`./<path>`):** Relative paths confined strictly to the pipeline file's directory (no `..`, absolute paths, or symlink escapes). Expand offline with `kodema pipeline render <file>` or pre-render automatically with `kodema pipeline apply <file|dir>` and `kodema run <file>`. Server-side APIs refuse local `./` paths with `invalid_input`.
- **Tenant Git templates (`git://<repo>/<path>@<ref>` and multi-segment `git://<repo>//<path>@<ref>`):** Reusable plugin templates stored in tenant Git repositories (explicit `@<ref>` required: branch, tag, `refs/heads/...`, `refs/tags/...`, or 40-hex commit SHA; `admin` is refused; max 64 KiB per file). Authorized against committed `admin/conf/git.conf` read (`R`) rules for the caller on the server during `pipeline.apply`, `pipeline.update`, inline `pipeline.start`, and `kodema pipeline render <file>` (`POST /api/v1/projects/{project}/pipelines/render`). Relative `./` and `../` sub-template references inside a `git://` template resolve strictly within that same `<repo>@<resolved-40-hex-sha>` and never read local workstation files.
- **Template-declared `scripts:`:** Single-action and multi-action templates may declare `scripts:` attached to expanded container actions (deduplicated with pipeline/action `scripts:` up to the 4-mount container cap). Inside a `git://` template, relative entries omitting `repository`/`ref` (such as `{path: bin}` or `{}`) automatically bind to that template's repository and exact resolved 40-hex commit SHA.
- **Interpolation:** `{{ params.<name> }}` performs scalar interpolation inside strings and native YAML node substitution (preserving lists, maps, booleans, and integers) when a scalar node's entire value is `{{ params.<name> }}`.

```yaml
inputs: [resource_id, target_ref, expected_base]
actions:
  - name: implement
    uses: kodema/opencode@v1
    with:
      image: registry.example.com/opencode@sha256:49f756463ad9dcfb9b6ade54d7d6f15476e7214f46a65b4b0c55d46845b12f70
      prompt: "Implement /kodema/thread/spec.json and verify unit tests pass."

  - name: verify
    uses: kodema/verify-go@v1
    with:
      image: registry.example.com/golang@sha256:6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b
      from: implement
      command: "go test -race ./..."

  - name: review
    uses: kodema/review-gate@v1
    with:
      resource: {from: inputs.resource_id}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      candidate: {from: implement.outputs.commit}
    subject:
      test_log: {from: verify.outputs.test_log}

  - name: merge
    uses: kodema/merge-main@v1
    with:
      image: registry.example.com/git-tools@sha256:d4735e3a265e16eee03f59718b9b5d03019c07d8b6c51f90da3a666eec13ab35
      from: implement
      rebase: true
```

## Applying and managing pipelines

- Scaffold the Reference SDLC starter offline: `kodema pipeline init [--dir <path>] [--project <id>] [--repo <name>] [--resource-id <id>] [--image <ref>] [--branch <name>] [--force] [--output table|json]` (generates `coding-build.yaml`, `coding-verify.yaml`, `coding-delivery.yaml`, `implement.yaml`, `verify-and-merge.yaml`, `build-and-publish.yaml`, and `README.md` with same-execution review + rebase/merge by default).
- Inspect built-in templates offline: `kodema pipeline templates [--output table|json]` and `kodema pipeline templates show <ref> [--yaml] [--output table|json]`.
- Render compile-time templates to canonical flat YAML: `kodema pipeline render <file> [--project <id>]` (100% offline for `kodema/*@v1` and `./`; uses the server render endpoint when `git://` templates are referenced).
- Store/update named pipelines: `kodema pipeline apply <file-or-dir>` (pre-renders `uses:` templates locally, then calls `pipeline.apply`; each pipeline's name is derived from its filename without `.yaml`/`.yml`, for example `build.yaml` applies as `build`).
- List, inspect, and delete stored pipelines: `kodema pipeline list`, `kodema pipeline show <name|id> [--yaml]`, and `kodema pipeline delete <name|id>`.
- Run a local YAML file inline without storing it: `kodema run <file> [--input k=v] [--expected-base-from-ref <ref>] [--detach]` (pre-renders `uses:` templates locally, then calls `pipeline.start`).
- Create and start a task on a stored pipeline: `kodema thread run --title "..." --pipeline <name|id> [--input k=v] [--expected-base-from-ref <ref>] [--completes-thread=false|--no-complete]`.

## Coding pipeline bindings

Use the generated coding recipes with stored pipeline IDs and explicit intent.
For Build, set `writes_work_ref: true`, `settles_thread: false`, and exactly one
`publishes_revision: {commit: commit}` on `kodema/opencode@v1` with `coding: true`
and a pinned OpenCode + Git image. A fixed `service/<id>` request may instead
map its declared outputs via `publishes_revision: {commit: candidate, summary: summary_key}`.
A same-run verifier selects that exact output via `checks_revision: {from: implement.outputs.candidate}`
and `kodema step checkout /workspace/check --coding --from implement`.
A separate non-producing stage binds `{key: candidate, from: thread.work_commit, required: true}`
and checks `inputs.candidate` without `--from`. Delivery also binds `thread.expected_base`
for protected review and `kodema/merge-main@v1` with `coding: true`.
