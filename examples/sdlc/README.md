# Kodema Reference SDLC

## Coding Build → verify → revise → another agent

Use a new thread, a live Git companion with managed receives and retained commits,
a seeded repository, and a reviewer-protected target. The starter's Alpine Git
image is enough for verification and delivery. For [coding-build.yaml](coding-build.yaml)
**replace its image** (or scaffold with `--image`) with a digest-pinned image
containing Git with a commit identity and OpenCode configured for your model.
Enable the model gateway. For a second agent apply the repository example
`examples/agentic-sdlc/coding-service.yaml` with the actual fixed project agent
ID. Confirm the starter and both producers have their own required grants.

From the scaffold directory, apply and record the stored IDs as BUILD, VERIFY,
DELIVER and SERVICE_BUILD (use `kodema pipeline list`). Set the active project
first. A human project Admin can configure the default once:

```sh
kodema pipeline render coding-build.yaml
kodema pipeline apply coding-build.yaml
kodema pipeline apply coding-verify.yaml
kodema pipeline apply coding-delivery.yaml
kodema project coding-defaults read
kodema project coding-defaults set --expected-version "$CONFIG_VERSION" --pipeline "$BUILD" \
  --repository-resource-id "$RESOURCE_ID" --target-ref refs/heads/main
```

Use the binding's **resource ID**. Omit it for a sole eligible repository.
Set replaces the whole tuple. `project coding-defaults clear --expected-version <v>`
removes it. Without defaults pass `--pipeline "$BUILD"` on Build. First Build
pins the target and repository; later defaults cannot redirect them.

```sh
# Alice. Set T to the returned thread ID. --watch stops at a request or terminal state.
kodema thread run --intent build --title 'Empty cart' --instruction 'Handle empty carts' \
  --expected-work-commit none --expected-work-revision 0 --watch
kodema thread show "$T"
# Use the full work_commit and work_revision just inspected as C1 and R1.
kodema thread start "$T" --intent stage --pipeline "$VERIFY" --watch \
  --expected-work-commit "$C1" --expected-work-revision "$R1"
kodema thread start "$T" --intent delivery --pipeline "$DELIVER" --watch \
  --expected-work-commit "$C1" --expected-work-revision "$R1"
# Reviewer: inspect the actual request. D1 is the delivery execution ID.
kodema inspect "$D1"
kodema revise "$D1" --reason 'Cover the empty cart in a regression test.'
# Bob: resume even after unrelated successes. SERVICE_BUILD names a different producer.
kodema thread show "$T"
kodema thread build "$T" 'Add the regression test and address review' --pipeline "$SERVICE_BUILD" \
  --agent-service-id opencode-shop --expected-work-commit "$C1" --expected-work-revision "$R1"
kodema watch "$B2"  # returned Build execution ID; wait through the service requests
kodema thread show "$T"
# Inspect C2/R2, run the checks again, then obtain a fresh review.
kodema thread start "$T" --intent stage --pipeline "$VERIFY" --watch \
  --expected-work-commit "$C2" --expected-work-revision "$R2"
kodema thread start "$T" --intent delivery --pipeline "$DELIVER" --watch \
  --expected-work-commit "$C2" --expected-work-revision "$R2"
kodema inspect "$D2"
kodema approve "$D2" --candidate "$C2"
kodema watch "$D2"
```

`thread build "$T" 'Continue'` is the ordinary one-shot command. It reads
lifecycle and both candidate guards once. To retry uncertain delivery supply the
original `--expected-version`, guards, instruction, references and `--idempotency-key`.
On a stale candidate inspect again and decide anew. Only `thread restart` explicitly
supersedes. `--candidate` compares the immutable subject; `--allow-stale` only
acknowledges target movement. Neither transfers approval. [Delivery](coding-delivery.yaml)
fast-forwards the exact pair, so a moved target can require a new Build and review.

The producer uses `/kodema/thread/work_order.json` v2, including matching feedback,
and a guarded push. Publication requires verified settlement. Same-run checks select
`implement.outputs.commit`; the [reader](coding-verify.yaml) binds the recorded SHA.
The supplied Git integrity check is advisory; add your project tests. Coding Build
and verify use `settles_thread: false`. Artifact publication is a separate operation.

## Generic workflows (unbound threads only)

Inputs stay in `/kodema/inputs/`; metadata stays in `/kodema/thread/metadata.json`. For a new run, pass `--instruction` rather than relying on an input of the same name to populate the WorkOrder. To resume a published change, use the coding pipelines above.

A generic, out-of-the-box 3-pipeline Software Development Life Cycle covering
**implement -> verify -> review -> rebase/merge -> build -> publish** using
idiomatic Kodema primitives.

## Why 3 pipelines?

Almost every project needs six SDLC steps (`implement`, `verify`, `review`,
`rebase/merge`, `build`, `publish`). Grouping them into **3 small, composable
pipelines** keeps each stage independently re-runnable while eliminating
unnecessary infrastructure:

```mermaid
flowchart LR
  Task["Task + optional Spec<br/>(kv:sha256:...)"] --> S1["Stage 1: implement.yaml<br/>completes_thread: false"]
  S1 -->|"branch, candidate,<br/>summary_key"| S2V["Stage 2: verify-and-merge.yaml<br/>1. verify (tests -> report_key)"]
  S2V --> S2R{"2. review<br/>(kodema/review-gate@v1)"}
  S2R -- "pass (same execution)" --> S2M["3. merge<br/>(kodema/merge-main@v1<br/>rebase: true)"]
  S2R -- "revise (task feedback,<br/>no operator alert)" --> S1
  S2R -- "fail (escalates)" --> Ops["role/operator inbox"]
  S2M -->|"merged commit on<br/>main"| S3["Stage 3: build-and-publish.yaml<br/>build -> [optional gate] -> publish<br/>completes_thread: true"]
```

### Same-execution review + rebase/merge (no `service/merge-coordinator`)

Because `review` (`kodema/review-gate@v1`) and `merge` (`kodema/merge-main@v1`)
execute inside the **same execution**:

- Approving the review gate (`kodema approve <exec>`) immediately authorizes
  `@execution` to push to protected `refs/heads/main`—no
  `service/merge-coordinator` and no manual `decision_id` plumbing are required.
- Repositories created by `kodema init` / `kodema repo create` enable
  `option approve-rebase.refs/heads/main = disjoint` by default, so
  `kodema step merge --rebase` cleanly handles both fast-forward merges and
  disjoint rebases onto a moved `main`.
- Need a high-concurrency serialized merge queue across separate executions
  later? Graduate to `service/merge-coordinator` (see
  `examples/agentic-sdlc/pattern-a-merge.yaml`).

## Pipeline inventory

| Stage | File | `completes_thread` | Actions | Key outputs |
|---|---|---|---|---|
| 1. Implement | [`implement.yaml`](implement.yaml) | `false` | `implement` | `branch`, `candidate`, `summary_key` |
| 2. Verify, Review & Merge | [`verify-and-merge.yaml`](verify-and-merge.yaml) | `false` | `verify` -> `review` (`kodema/review-gate@v1`) -> `merge` (`kodema/merge-main@v1`) | `verify.{branch,candidate,report_key}`, `merge.commit` |
| 3. Build & Publish | [`build-and-publish.yaml`](build-and-publish.yaml) | `true` | `build` -> (`approve-release`, optional) -> `publish` | `build.artifact` |

## Quickstart & dry run

Preview the compile-time template expansion of Stage 2 offline:

```sh
kodema pipeline render verify-and-merge.yaml
```

Apply the bundle to your project (each pipeline name comes from its
filename without `.yaml`):

```sh
kodema pipeline apply .
```

Run a complete dry run against your project (`myapp`):

```sh
# 1. Stage 1 — Implement (leaves the task open because completes_thread: false)
kodema thread run \
  --title "SDLC dry-run" \
  --pipeline implement \
  --input repository=myapp

# 2. Stage 2 — Verify, Review, and Same-Execution Rebase & Merge
kodema thread start <task-id> \
  --pipeline verify-and-merge \
  --input repository=myapp \
  --input resource_id=git-myapp \
  --input-from-output branch=implement.branch \
  --input-from-output candidate=implement.candidate \
  --input-from-output summary_key=implement.summary_key

# 3. Settle the 3-way review gate
kodema inbox
kodema approve <stage2-exec-id>                                # approves & merges immediately
# Or request revisions (appends feedback to task; re-run Stage 1):
#   kodema revise <stage2-exec-id> --reason "Add edge-case test"
# Or hard-reject (escalates to role/operator):
#   kodema reject <stage2-exec-id> --reason "Policy violation"

# 4. Stage 3 — Build once & Publish immutable artifact (completes the task)
kodema thread start <task-id> \
  --pipeline build-and-publish \
  --input repository=myapp \
  --input-from-output commit=merge.commit
```

## Customizing for your project

1. **Swap container images:** Replace the default Alpine + git image
   (`docker.io/alpine/git:2.49.1@sha256:c0280cf9572316299b08544065d3bf35db65043d5e3963982ec50647d2746e26`) with digest-pinned toolchain or harness images (e.g.
   `golang`, `node`, `python`, or Kaniko) using immutable `@sha256:...` digests.
2. **Connect a coding agent in Stage 1 (`implement.yaml`):**
   - *In-container agent:* Uncomment `budget:` / `caches:` and run
     `kodema harness exec -- opencode run ...` (or `claude -p ...`).
   - *Persistent local agent:* Launch `kodema agent up --kind opencode|claude|codex|pi`
     and either replace Stage 1 with `request: service/opencode-myapp`
     or iterate directly with `kodema thread prompt` / `kodema thread chat`.
3. **Add tests, caches, and build/publish commands:**
   - Replace the placeholder command in `verify-and-merge.yaml` with `go test -race ./...`,
     `npm ci && npm test`, or `pytest` and uncomment `caches:`.
   - Replace the placeholders in `build-and-publish.yaml` with your real build
     (writing an immutable digest to `/kodema/outputs/build/artifact`) and
     publish steps (uncommenting `secrets: [DEPLOY_TOKEN]` and the optional
     `approve-release` `role/operator` gate as needed).
4. **Automate post-merge Continuous Delivery:** Uncomment the `on.push` header in
   `build-and-publish.yaml` (and flip `verify-and-merge.yaml` to
   `completes_thread: true`) once you want every merge to `refs/heads/main` to
   trigger builds and deployments automatically.

## Reference docs

Run `kodema docs pipelines`, `kodema docs workflows`, or
`kodema docs agentic-services` offline from any terminal.
