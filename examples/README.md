# Kodema Examples

A curated, contract-tested catalog of Kodema pipelines, Agentic SDLC patterns,
delivery recipes, and context-repository knowledge files.

Every pipeline YAML in this directory is decoded against Kodema's real admission
parser, checked for digest-pinned container images (`@sha256:...`), verified
against real `kodema` CLI subcommands, and scanned for credential leaks by
`go test ./examples/...`.

```mermaid
flowchart LR
  Task["Task + Spec<br/>(kv:sha256:...)"] --> Impl["1. Implement<br/>(implement.yaml)"]
  Impl --> Verify["2. Verify<br/>(verify-and-merge.yaml)"]
  Verify --> Review{"3. Human Review<br/>(kodema/review-gate@v1)"}
  Review -- "pass (same execution)" --> Merge["4. Rebase & Merge<br/>(kodema/merge-main@v1)"]
  Review -- "revise (task feedback)" --> Impl
  Review -- "fail (alert)" --> Ops["role/operator inbox"]
  Merge --> Deliver["5. Build & Publish<br/>(build-and-publish.yaml)"]
```

## Quick guide: which pattern should I use?

| Need | Start here | Why |
|---|---|---|
| Continue a coding thread with another agent | [Build, verify, revise and re-review](sdlc/README.md) | [Container](sdlc/coding-build.yaml) or [fixed service](agentic-sdlc/coding-service.yaml); pinned [verification](sdlc/coding-verify.yaml) and [delivery](sdlc/coding-delivery.yaml). |
| **Bootstrap a full 3-pipeline SDLC in minutes** | [`sdlc/README.md`](sdlc/README.md) (or `kodema pipeline init`) | Canonical **implement → verify → review → same-execution rebase/merge → build → publish** boilerplate — zero `service/merge-coordinator` required. |
| Understand the simplest thread-free run | [`pipelines/plain.yaml`](pipelines/plain.yaml) | Ordinary container action with zero inputs or tasks. |
| Run a coding agent in an ephemeral container | [`pipelines/external-harness.yaml`](pipelines/external-harness.yaml) | Uses `kodema harness exec -- <cmd>` (rotation-safe loopback LLM proxy, zero CA boilerplate, active budgets). |
| Mount reusable Git helper scripts on `PATH` | [`pipelines/scripts-mount.yaml`](pipelines/scripts-mount.yaml) | Top-level & action-level `scripts:` mounts at `/kodema/scripts`, `expected_base: auto`, and `kodema step` helpers. |
| Pause for human sign-off (keep `/workspace`) | [`pipelines/planned-review.yaml`](pipelines/planned-review.yaml) | Planned `request: role/reviewer` gate with immutable subject bindings. |
| Ask a human an unplanned question mid-run | [`pipelines/thread-handoff.yaml`](pipelines/thread-handoff.yaml) | Persists durable context, calls `thread.ask` (cancelling the run), resumes in a fresh execution after `thread.reply`. |
| Run advanced Agentic SDLC patterns & merge queues | [`agentic-sdlc/README.md`](agentic-sdlc/README.md) | Patterns A (in-container + optional high-concurrency `service/merge-coordinator` queue), B (worktree harness services + `kodema agent up` / `thread chat`), and C (polyglot MCP sandboxes). |
| Build, test, promote, and roll back OCI images | [`delivery/README.md`](delivery/README.md) | Digest-pinned external-registry delivery without rebuilding on promote, retry, or rollback. |
| Compose pipelines from reusable templates | [`templates/README.md`](templates/README.md) | Compile-time `uses:` templates (built-in `kodema/*@v1`, local `./`, and tenant Git `git://<repo>/<path>@<ref>` with auto-pinned `scripts:`). |
| Share company/project rules and skills with agents | [`knowledge/README.md`](knowledge/README.md) | Markdown conventions and slug-named skills pulled via `kodema context pull`. |

---

## Catalog

### 1. Coding and generic SDLC starters ([`sdlc/`](sdlc/README.md))

Generate a customized copy offline into any repository with `kodema pipeline init` (backed by the exact same embedded templates):

| File | Stage | Highlights |
|---|---|---|
| [`sdlc/README.md`](sdlc/README.md) | Methodology & walkthrough | Coding Build and generic delivery, same-execution review + rebase/merge (no `service/merge-coordinator`), dry-run & customization guide |
| [`sdlc/implement.yaml`](sdlc/implement.yaml) | Stage 1 of 3 (`completes_thread: false`) | Work branch checkout/resume, optional KV spec, agent swap-in guide, pushes `refs/heads/work/$KODEMA_THREAD` |
| [`sdlc/verify-and-merge.yaml`](sdlc/verify-and-merge.yaml) | Stage 2 of 3 (`completes_thread: false`) | `verify` (`kodema step capture`) → `review` (`kodema/review-gate@v1`, `expected_base: auto`) → same-execution `merge` (`kodema/merge-main@v1`, `rebase: true`) |
| [`sdlc/build-and-publish.yaml`](sdlc/build-and-publish.yaml) | Stage 3 of 3 (`completes_thread: true`) | Build once → optional `role/operator` gate → publish immutable artifact; includes commented `on.push` CD header |

### 2. Core pipeline primitives ([`pipelines/`](pipelines/))

| Pipeline | Demonstrates | Flow |
|---|---|---|
| [`plain.yaml`](pipelines/plain.yaml) | Thread-free container work, pipeline `env`, unshadowable `KODEMA_*` vars | `inspect` |
| [`push-test.yaml`](pipelines/push-test.yaml) | `on.push` exact-ref Git trigger and exact push input set | `test` |
| [`planned-review.yaml`](pipelines/planned-review.yaml) | Planned `role/reviewer` gate referencing an earlier output | `build` → `review` |
| [`thread-handoff.yaml`](pipelines/thread-handoff.yaml) | Unplanned conversation ask (`thread.read` + `thread.ask`) with durable commit/digest refs | `persist` → `ask` |
| [`service-response.yaml`](pipelines/service-response.yaml) | Delegating a request action to an explicit `service/<id>` with declared outputs | `respond` |
| [`external-harness.yaml`](pipelines/external-harness.yaml) | In-container coding agent wrapped with `kodema harness exec`, caches, and LLM budgets | `prepare` → `harness` |
| [`scripts-mount.yaml`](pipelines/scripts-mount.yaml) | Git-backed `scripts:` mounts (`/kodema/scripts` on `PATH`), `expected_base: auto`, and `kodema step` helpers | `check` → `review` |

### 3. Multi-stage & Agentic SDLC workflows ([`agentic-sdlc/`](agentic-sdlc/README.md))

| File | Pattern | Highlights |
|---|---|---|
| [`implement-stage.yaml`](pipelines/implement-stage.yaml) | Two-stage task (Stage 1) | `plan` → `code` → `push` with `completes_thread: false` |
| [`integrate-stage.yaml`](pipelines/integrate-stage.yaml) | Two-stage task (Stage 2) | `rebase` → `build` → `review` → `merge` (`merge_coordinator`) → `deploy` |
| [`pattern-a-implement.yaml`](agentic-sdlc/pattern-a-implement.yaml) | Pattern A (Stage 1) | In-container `kodema harness exec`, KV spec/summary, caches, budgets |
| [`pattern-a-verify-review.yaml`](agentic-sdlc/pattern-a-verify-review.yaml) | Pattern A (Stage 2) | Deterministic `go test -race`, KV test report, 3-way `role/reviewer` gate |
| [`pattern-a-merge.yaml`](agentic-sdlc/pattern-a-merge.yaml) | Advanced: High-concurrency merge queue | Optional cross-execution `decision_id` handoff to `service/merge-coordinator` (only needed when serializing many concurrent merges; most teams use same-execution `kodema/merge-main@v1` from [`sdlc/verify-and-merge.yaml`](sdlc/verify-and-merge.yaml)) |
| [`pattern-b-worktree-sdlc.yaml`](agentic-sdlc/pattern-b-worktree-sdlc.yaml) | Pattern B (Option 1) | Persistent per-project worktree service (`kodema agent up`, `kodema step`, `expected_base: auto`, no `engineer` role) |
| [Backend](agentic-sdlc/pattern-c-backend.yaml) and [frontend](agentic-sdlc/pattern-c-frontend.yaml) | Managed Pattern C | Two guarded Builds with exact producer-output review |
| [`pattern-c-sandbox-polyglot.yaml`](agentic-sdlc/pattern-c-sandbox-polyglot.yaml) | Legacy Pattern C (Option 2) | OpenCode service (`--mode sandbox`) + ephemeral Go & Node `kodema sandbox serve` pods |
| [`opencode-sandbox-values.yaml`](agentic-sdlc/opencode-sandbox-values.yaml) | Kubernetes isolation | Helm values overlay for tenant/project-scoped OpenCode + sandbox NetworkPolicies |

### 4. Delivery, unprivileged OCI builds & promotion ([`delivery/`](delivery/README.md))

| Pipeline | Stage | Highlights |
|---|---|---|
| [`build.yaml`](pipelines/build.yaml) | Build | Publishes bytes to external registry and emits digest-pinned `image` output |
| [`oci-build.yaml`](pipelines/oci-build.yaml) | Unprivileged OCI build | Rootless Kaniko `Containerfile` build with no Docker/Podman socket or `/dev/fuse` |
| [`test.yaml`](pipelines/test.yaml) | Test | Consumes forwarded `image` digest without rebuilding |
| [`promote.yaml`](pipelines/promote.yaml) | Promote | Writes deploy candidate → `role/reviewer` approval on `deploy-repo-1` → integrates |
| [`rollback.yaml`](pipelines/rollback.yaml) | Rollback | Promotes an older digest through the exact same `deploy-repo-1` approval gate |
| [`readiness.yaml`](pipelines/readiness.yaml) | Readiness | Observes post-rollout health explicitly and emits a `ready` output |

### 5. Compile-time pipeline templates ([`templates/`](templates/README.md))

| File | Purpose |
|---|---|
| [`templates/README.md`](templates/README.md) | Built-in `kodema/*@v1`, local `./`, and tenant Git `git://<repo>/<path>@<ref>` + auto-pinned `scripts:` guide |
| [`templates/ci-templated.yaml`](templates/ci-templated.yaml) | SDLC pipeline composing built-in `kodema/*@v1` templates with `./templates/local-lint.yaml` |
| [`templates/templates/local-lint.yaml`](templates/templates/local-lint.yaml) | Reusable local single-action `go vet` template kept in a subdirectory so `kodema pipeline apply examples/templates/` applies only pipeline files |

### 6. Context-repository knowledge ([`knowledge/`](knowledge/README.md))

| File | Purpose |
|---|---|
| [`knowledge/README.md`](knowledge/README.md) | Context repository structure and `kodema context pull` / `list` / `show` usage |
| [`knowledge/conventions.md`](knowledge/conventions.md) | Durable project-wide rules (references, KV keys, secret hygiene) |
| [`knowledge/skills/build-and-test.md`](knowledge/skills/build-and-test.md) | Reusable skill for digest-pinned image builds and tests |
| [`knowledge/skills/promote-and-verify.md`](knowledge/skills/promote-and-verify.md) | Reusable skill for promotion, rollback, and readiness checks |

### 7. Admission negative fixtures ([`testdata/invalid/`](testdata/invalid/))

Minimal single-fault YAML documents proving Kodema's admission parser refuses
unsupported constructs (`unknown-field`, `forward-reference`,
`undeclared-input-reference`, `both-kinds`, `push-glob-ref`, `reserved-env`,
`reserved-secret`, `interpolated-subject`, `duplicate-action`, `no-actions`,
`yaml-alias`) with `invalid_input`.

---

## Conventions & verification

- **Immutable image references:** Shipped pipeline examples pin every container
  image to `registry.example.com/.../@sha256:<64-hex>` to demonstrate digest
  pinning. Replace image references with digests in your own registry (or a
  local image pulled with `podman pull`) before running on `kodema up`.
- **Secrets by name only:** Examples declare secret names in `secrets: [...]`
  and never embed credential values. LLM provider keys stay in Kodema's control
  plane (`kodema secret set`) and are never mounted into containers.
- **Run the example contract suite locally:**

```sh
go test -v ./examples/...
```

## Further reading

- [Quickstart: local Kodema with `kodema up`](../docs/runbooks/quickstart.md)
- [Native LLM proxy, coding harnesses, and agentic services](../docs/runbooks/llm-proxy-harnesses.md)
- [Unprivileged OCI container builds & workload limits](../docs/runbooks/unprivileged-oci-builds.md)
- [Documentation index](../docs/README.md)
