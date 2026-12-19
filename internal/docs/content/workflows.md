# Kodema Workflows

## Coding threads

Discuss with `thread post <id> --kind chat "..."` without mentions. Explore with
`thread prompt <id> "..." --mode plan`. Neither starts a Build. Generate recipes
with `kodema pipeline init`, supply an OpenCode + Git image, apply the coding files
and use stored IDs from `kodema pipeline list`. A project Admin can replace defaults:

```sh
kodema project coding-defaults read
kodema project coding-defaults set --expected-version "$CONFIG_VERSION" --pipeline "$BUILD"
kodema thread create --title 'Empty cart'
kodema thread build "$T" 'Handle empty carts' --watch
kodema thread show "$T" --output json
kodema thread start "$T" --intent stage --pipeline "$VERIFY" --watch
kodema thread start "$T" --intent delivery --pipeline "$DELIVER" --watch
kodema revise "$D1" --reason 'Add a regression test'
kodema thread build "$T" 'Address the review' --pipeline "$SECOND_BUILD" \
  --expected-work-commit "$C1" --expected-work-revision "$R1"
```

T is the created thread, D1 the delivery execution. Inspect C1/R1 in `thread show`
and re-run verification and delivery for each new revision. Review `kodema inspect`
before approval. Only a fresh matching decision covers that exact candidate and target.
`--allow-stale` only acknowledges a moved base. `project coding-defaults clear`
requires the latest config version. The first Build can specify `--repository-resource-id`
and `--target-ref`; subsequent Builds restore the binding. `--agent-service-id`
asserts the fixed service of the pipeline. `--reference` passes ordered KV pointers.
`--stdin` preserves newlines. `thread run --intent build --title ... --instruction ...`
creates and admits atomically. Only `thread restart` supersedes work; operator retry
uses `thread start` without overrides. An implicit coding restart guards the
observed thread revision even when the interrupted execution began on an older
commit. On bound threads `--input-from-output` requires an explicitly selected
generic read-only, non-completing stage. `--watch` prints the committed IDs
first (one JSON record per line with `--output json`). If watching fails,
resume with `kodema watch <execution-id>` instead of submitting work again.

On uncertain delivery replay identical input, `--expected-version`, both guards
(`none` and `0` before publication) and `--idempotency-key`. On stale candidate
inspect the changed revision before deliberately resubmitting with a new key.
Wait for an active writer. On `revision_drift`, inspect the exact observed full
SHA in Git and compare with `thread show`. Human Engineer/Admin with repository
access: stop writers and reconcile pending receives, then choose **one** repair
on the open bound thread. Supply all recorded guards without refreshing them:

```sh
kodema thread adopt-revision "$T" --expected-version "$LIFECYCLE" \
  --repository-resource-id "$RESOURCE" --repository-binding-version "$BINDING_VERSION" \
  --work-ref "$WORK_REF" --expected-work-revision "$R1" --expected-work-commit "$C1" \
  --observed-work-commit "$OBSERVED" --reason 'Inspected and accepted interrupted patch'
```

Adoption accepts even divergent history as a human revision. Instead use
`reset-revision` with the same guards to retain the checkout on a fresh unborn
ref, preserving the old branch. Confirmed deletion uses `--observed-work-commit none`
and reset only. Neither repair proves action success. If observation changed,
inspect again. For an occupied first ref or partial legacy binding use a new thread.


## 1. Planned approval gates & 3-way review decisions (`pass | revise | fail`)

Use a `request` action in pipeline YAML when human or service sign-off is part of the planned flow:

1. An earlier container action builds, tests, pushes a candidate branch/commit, stores large diffs or review reports in KV (`kodema kv put`), and writes outputs (for example `/kodema/outputs/implement/candidate`).
2. The `request` action (`request: role/reviewer` or `request: role/operator` or `request: service/<id>`) resolves its immutable `subject`, revokes the execution token, keeps `/workspace`, and appears in the role inbox.
3. A responder inspects the inbox and settles the request with one of three decisions:
   ```sh
   kodema inbox
   # Approve (mints immutable decision_id; --note is an alias for --comment):
   kodema approve <execution-id> [--candidate <sha>] [--comment|--note "..."] [--output key=val]
   # Request domain revision (appends feedback to task messages; does NOT alert role/operator inbox):
   kodema revise <execution-id> --reason "Handle nil pointer on empty cart" [--output key=val]
   # Hard rejection (fails execution and surfaces failed task to role/operator):
   kodema reject <execution-id> --reason "Security policy violation" [--decision fail|revise]
   ```
   When a verified `git.ref.updated` event moves the target ref past the request's `expected_base` while the request is pending, `kodema inbox` flags the item as `STALE` with the superseding commit and reason. `kodema approve` refuses stale requests by default (pass `--allow-stale` to override explicitly when disjoint-rebase approval is enabled, or `--candidate <sha>` to confirm the exact candidate commit being approved).
4. **Outcomes:**
   - **`pass`** advances the **same execution**, reuses `/workspace` with a fresh execution token, and mints an immutable **`decision_id`** (returned by `execution.request.resolve` and visible on `execution.inspect`). That `decision_id` can authorize either an in-execution push or a separate merge stage (`-o kodema.decision_id=<id>` or `service/merge-coordinator`).
   - **`revise`** records a domain revision rejection (`needs_revision`), atomically appends the feedback note to the task's conversation messages, and keeps the task `open` **without** escalating it to the `role/operator` failure inbox. The next implement/revise execution reads the feedback directly from `/kodema/thread.json`.
   - **`fail`** or timeout fails the execution and surfaces the task in the `role/operator` failed-task inbox.

## 2. Unplanned conversation handoffs (fresh execution)

Use `thread.ask` / `thread.reply` when an agent needs clarification or a human decision that wasn't planned as a pipeline gate:

1. **Persist context durably first** — push a commit to a work branch, store a report in KV (`kodema kv put`), or publish an artifact digest. Never reference disposable `/workspace` paths or process-local session IDs because `/workspace` is discarded on ask.
2. **Ask on the task:**
   ```sh
   kodema thread ask --question "Should we migrate existing rows or backfill lazily?" \
     --to role/engineer \
     --ref "commit=$(git rev-parse HEAD)"
   ```
   This atomically appends the question, marks the task `waiting`, cancels the current execution, and revokes its credential.
3. **Human/service replies:**
   ```sh
   kodema inbox --kind waiting_thread
   kodema thread reply <task-id> --answer "Backfill lazily in a separate job."
   ```
   Replying atomically appends the answer, reopens the task, and queues a **fresh execution** starting at action 1 with the updated conversation in `/kodema/thread.json`.
4. **Restore in the fresh execution:** the first action reads `/kodema/thread.json`, checks out the referenced commit/KV key/digest, and continues. Missing referenced context should fail visibly.

## 3. Multi-stage SDLC tasks, decoupled completion, hierarchy, and KV handoffs

For generic unbound workflows only: keep an entire feature lifecycle tied to one durable task across multiple pipelines (for example `plan` -> `implement` -> `verify-and-review` -> `merge`):

- **Decoupled task completion (`completes_thread: false` + `thread.complete`):** Declare `completes_thread: false` at the top of intermediate pipeline YAMLs (or pass `--completes-thread=false` / `--no-complete` on `kodema thread run`, `kodema thread start`, or `kodema thread restart`). Succeeding leaves the task `open` instead of prematurely marking it `done`. When all stages finish, close the task explicitly:
  ```sh
  kodema thread complete <task-id> --reason "Verified, approved, and merged to main"
  ```
- **Task hierarchy (`parent_id`):** Link subtasks to an epic or parent feature task in the same project with `--parent <parent-task-id>` on `kodema thread create` / `kodema thread run`, and list children with `kodema thread list --parent <parent-task-id>`.
- **Project KV handoff artifacts (`kv:sha256:...`):** Action outputs are capped at 8 keys x 4 KiB. Store larger specs, architecture plans, test logs, or review reports in Kodema's project-scoped, write-once immutable KV store (up to 16 MiB per object) and pass the short `kv:sha256:<64-hex>` key through task inputs, action outputs, or request subjects:
  ```sh
  # Put from file or stdin (CLI or MCP kv_put):
  SPEC_KEY="$(kodema kv put spec.md --content-type text/markdown)"
  # Retrieve exact bytes (CLI or MCP kv_get):
  kodema kv get "$SPEC_KEY" --out /workspace/spec.md
  ```
- **Attach string metadata at creation:** `kodema thread run --title "..." --pipeline implement --meta ticket=ENG-42 --meta priority=high` (or `--metadata k=v`). Metadata is immutable per execution and materialized at `/kodema/thread/metadata.json` and `/kodema/thread/spec.json`.
- **Chain the next pipeline stage atomically:** switch pipelines and pass outputs forward on the same task:
  ```sh
  kodema thread start <task-id> \
    --pipeline verify-and-review \
    --no-complete \
    --input-from-output branch=implement.branch \
    --input-from-output candidate=implement.candidate
  ```
- **Supersede a running or waiting execution cleanly:** when a branch is updated or a pending approval is stale, atomically cancel the active execution (marked `superseded`) and start a fresh attempt:
  ```sh
  kodema thread restart <task-id> \
    [--pipeline <name|id>] \
    [--input k=v] \
    [--input-from-output k=action.output] \
    [--reason "rebased onto latest main"]
  ```

## 4. Shared task threads & interactive agent loop

A Kodema task doubles as a shared, durable conversation thread between teammates, coding-agent services (`opencode`, `claude`, `codex`, `pi`), and container executions:

- **Post durable comments & references:** `kodema thread comment <task-id> [<body> | --stdin] [--ref <uri>...] [-p|--project <id>]` appends a message to the task's chronological conversation via `thread.comment` (auto-fetching `content_version` with optimistic-concurrency retry when `--expected-version` is omitted). Humans (`admin`, `engineer`, `reviewer`, `operator`), active executions, and project-scoped services can all participate.
- **Inspect chronological threads & inline KV payloads:** `kodema thread show <task-id> [--expand-refs] [-p|--project <id>] [--output text|table|json]` renders task metadata plus its chronological thread (`[timestamp] <author>: <body>` and indented `refs:`). Pass `--expand-refs` to fetch and print referenced `kv://` payloads inline.
- **Single-turn interactive prompt:**
  ```sh
  kodema thread prompt <task-id> "Outline the migration plan" \
    [--service <svc>] [--mode chat|plan] \
    [--repo <repo>] [--base-ref <ref>] \
    [--session fresh|reuse] [--no-watch]
  ```
  Explore sends one read-only Turn per mentioned agent and shows the submission-time checkout SHA on a bound thread. `--no-watch` returns immediately. Migrate `thread prompt --pipeline` and former `implement`/`fix` conversational modes to `thread build`; use `thread start` for generic execution.
- **Multi-turn interactive thread loop:**
  ```sh
  kodema thread chat <task-id> [--service <svc>] [--mode chat|plan] [--repo <repo>] [--base-ref <ref>] [--session fresh|reuse] [--watch]
  ```
  Displays the existing thread, streams live teammate messages and agent turn deltas/activity over SSE (read-only with `--watch`), and accepts interactive commands:
  - `<message>` or `@<service> <msg>` — post one durable prompt frame mentioning `service/<service>` to queue a disposable read-only turn (supports concurrent agents and queued follow-ups without a global busy gate)
  - `/steer <msg>` / `/pause [msg]` — send an authorized targeted `turn.control` directive to the active agent turn
  - `/note <msg>` — post a human comment only without starting a turn
  - `/mode <chat|plan>` — switch the active conversational turn mode
  - `/build <instruction>` — start a Build against the displayed revision. `/draft` shows a refused instruction; `/status` explicitly refreshes guards.
  - `/run <pipeline> [k=v...]` — start a governed stored pipeline execution on the thread and tail progress
  - `/status` — refresh thread, execution, and branch status
  - `/quit` — close the SSE stream and exit cleanly
- **Compact turn replies & thread retention:** Disposable turn replies carry redacted compact `tool_summaries` (≤8 KiB) materialized atomically by the server on `turn.complete` without creating immutable KV chat transcripts. Live rooms in NATS JetStream (`KODEMA_THREADS`) keep `MaxAge=0` with explicit backpressure (`DiscardNew`) so old open rooms survive; settled rooms remain read-only and replayable for 30 days after `settled_at` before the idempotent retention sweeper purges room frames and disposable turns while preserving metadata, plans, executions, approvals, and `model_usage`. Legacy historical `thread_archive_refs` KV archives remain readable.

## 5. From interactive PM/Orchestrator to 24/7 automation

Start by orchestrating tasks and pipelines interactively from your user harness (Claude Code, Codex, OpenCode, Cursor connected via `kodema mcp install`):

- Your harness collaborates with you to write specs (`kv_put`), create tasks (`thread_create`), run isolated implementation/verification pipelines (`thread_create_and_start` / `thread_start`), inspect logs (`execution_logs_read`), iterate on `revise` feedback, and close tasks (`thread_complete`)—without touching your laptop's local build toolchain.
- When ready for 24/7 hands-off delivery, attach the exact same pipelines to:
  - A `kodsvc.` service account dispatcher watching the project event stream,
  - A per-project harness service (`kodema services --kind opencode --mode worktree`, `--mode sandbox` with `kodema sandbox serve`, or `--kind claude|codex|pi`; see `kodema://docs/agentic-services`), and
  - Optionally, for high-concurrency merge queues across separate executions, a serialized merge coordinator (`kodema services --kind merge_coordinator`) that serializes pushes to `target_ref`, forwards `-o kodema.decision_id=<id>`, automatically rebases onto a fast-forwarded `target_ref` with `-o kodema.approved_base=<sha> -o kodema.approved_candidate=<sha>` when `option approve-rebase.<ref> = disjoint` is configured in `kodema git serve`, wakes on live SSE events, and resolves confirmed pre-push or `pre-receive` rejections as `fail` without wedging subsequent queued merges. (Most teams start with same-execution `kodema/review-gate@v1` + `kodema/merge-main@v1` generated by `kodema pipeline init`, which requires no merge coordinator.)

## 6. Delivery, artifacts, and promotion

- Artifacts are digest-pinned output strings (`registry.example.com/org/app@sha256:...`), not Kodema database entities.
- Build publishes image bytes to the external registry, then submits the immutable digest as a declared output.
- Test consumes `{from: build.outputs.image}` (read from `/kodema/outputs/build/image`) without rebuilding.
- Promotion updates `<tenant>/<project>/deploy` on a work branch, requests `role/operator` approval for that exact `git.ref.update`, and fast-forwards the protected ref after approval.
- Rollback is a new promotion execution targeting an older digest.

## 7. Live monitoring, inbox waiting, and multi-action logs

- **Stream project events:** `kodema events [--project <id>] [--type <type>...] [--since <cursor>] [--limit <n>] [--follow] [--output table|json]` reads committed events or live-streams decoded project events over `GET /api/v1/projects/{project}/events/stream` (`text/event-stream`, `Last-Event-ID` cursor resume, zero gaps/duplicates, NDJSON in `--follow --output json`).
- **Watch an execution or project:** `kodema watch <execution-id> [--until request] [--output table|json]` polls one execution until completion—or exits 0 immediately when an active unresolved request action pauses the execution if `--until request` is passed. `kodema watch --project <id> [--until request] [--output table|json]` prints an initial active snapshot (tasks, executions, pending inbox) and streams live transitions across the project, exiting 0 with `--until request` as soon as a pending assigned request or waiting task question needs human attention.
- **Block until inbox work arrives:** `kodema inbox --wait [--project <id>] [--kind <kind>] [--output table|json]` exits immediately if an actionable item is already present, or waits on the live project event stream until an assigned request, waiting question, or failed task appears.
- **Follow logs across actions:** `kodema logs --follow <execution-id>` (without `--action`) follows sequential container actions in order with `==> action <name> (<id>) <==` headers (or pure NDJSON with `--output json`), drains each completed action before advancing, skips non-container request actions, and pauses cleanly with a stderr status note if the execution waits on a `request` action. Pass `--action <name|id>` to follow one specific action.

## 8. Inspecting and recovering failed work

- Inspect status, `decision_id`, `model_usage`, and action diagnostics (including `OOMKilled` and cleanup status): `kodema inspect <execution-id>`
- Read retained logs: `kodema logs <execution-id> --action <name> --stream stderr`
- Follow a single execution to completion (with failed-action stderr tail) or until its next request gate: `kodema watch <execution-id> [--until request]`
- Retry a failed open task (as Engineer or Operator): `kodema thread start <task-id>` (starts a fresh execution while preserving failed history).
- Cancel work: `kodema cancel <execution-id>` or `kodema thread cancel <task-id>`.
