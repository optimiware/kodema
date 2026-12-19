# Agentic SDLC Examples

A tested, end-to-end suite of SDLC pipelines and Kubernetes NetworkPolicy
values — starting from the **canonical Reference SDLC**
([`examples/sdlc/`](../sdlc/README.md), scaffoldable offline via
`kodema pipeline init`) and graduating to specialized agent execution patterns
(Patterns A, B, and C) and high-concurrency merge queues.

Every pipeline YAML here is decoded and validated against Kodema's real
admission parser, service subject contracts, and hermetic multi-stage
lifecycles by [`examples/sdlc_test.go`](../sdlc_test.go) and
[`examples/agentic_sdlc_test.go`](../agentic_sdlc_test.go).

## Continue a coding thread

Apply `kodema pipeline apply examples/agentic-sdlc/coding-service.yaml` after
setting both assignments to the actual enabled, agent-capable project service.
Follow the [Build → verify → revise → another agent walkthrough](../sdlc/README.md).
The [service producer](coding-service.yaml) inspects its assigned WorkOrder, restores
`checkout_commit` with a fresh session, and uses the exact admitted Git lease.
The server verifies the managed update and `candidate` before publication. AI
review explicitly checks that output. Switch agents by selecting a different
stored producer pipeline; `--agent-service-id` only asserts the fixed assignment.
For a sandbox producer bind the child to its parent request using `work_attempt`.

## Generic SDLC (legacy unbound threads)

Most teams should start with the generic 3-pipeline starter covering all six
SDLC steps (**implement → verify → review → rebase/merge → build → publish**)
without running a separate merge service:

```sh
# Scaffold a customized 3-pipeline SDLC offline into .kodema/pipelines/:
kodema pipeline init
kodema pipeline render .kodema/pipelines/verify-and-merge.yaml
kodema pipeline apply .kodema/pipelines
```

```mermaid
flowchart LR
  Spec["Task + optional Spec<br/>(kv:sha256:...)"] --> S1["Stage 1: implement.yaml<br/>completes_thread: false"]
  S1 --> S2V["Stage 2: verify-and-merge.yaml<br/>1. verify (deterministic checks)"]
  S2V --> Rev{"2. review<br/>(kodema/review-gate@v1)"}
  Rev -- "pass (same execution)" --> S2M["3. merge<br/>(kodema/merge-main@v1<br/>rebase: true)"]
  Rev -- "revise (task feedback)" --> S1
  Rev -- "fail (escalates)" --> Ops["role/operator inbox"]
  S2M --> S3["Stage 3: build-and-publish.yaml<br/>build -> [optional gate] -> publish<br/>completes_thread: true"]
```

**Why same-execution review + rebase/merge by default?**
In [`examples/sdlc/verify-and-merge.yaml`](../sdlc/verify-and-merge.yaml),
`review` (`kodema/review-gate@v1`) and `merge` (`kodema/merge-main@v1`,
`rebase: true`) run in the **same execution**. Passing `role/reviewer`
automatically authorizes `@execution` to push to protected `refs/heads/main`,
and repositories created by `kodema init` / `kodema repo create` enable
`option approve-rebase.refs/heads/main = disjoint` by default—so clean
fast-forwards and disjoint rebases work with **zero `service/merge-coordinator`**
and **zero manual `decision_id` plumbing**. See
[`examples/sdlc/README.md`](../sdlc/README.md) for the full methodology and
dry-run walkthrough.

---

## Choosing an agent execution pattern (Patterns A, B, C)

Once your 3-pipeline SDLC is running, choose how Stage 1 (`implement`) runs
coding agents:

| Dimension | Pattern A — In-container harness | Pattern B — Option 1 worktree service | Pattern C — Option 2 sandbox mode |
|---|---|---|---|
| **Pipelines** | [`pattern-a-implement.yaml`](pattern-a-implement.yaml), [`pattern-a-verify-review.yaml`](pattern-a-verify-review.yaml) (+ optional [`pattern-a-merge.yaml`](pattern-a-merge.yaml)) | [`pattern-b-worktree-sdlc.yaml`](pattern-b-worktree-sdlc.yaml) | [`pattern-c-sandbox-polyglot.yaml`](pattern-c-sandbox-polyglot.yaml) + [`opencode-sandbox-values.yaml`](opencode-sandbox-values.yaml) |
| **Execution model** | Ephemeral container Job per stage (`kodema harness exec`) | Persistent per-project harness service (`kodema agent up --kind opencode\|claude\|codex\|pi` or `kodema services --kind ...`) | Persistent OpenCode v2 reasoning pod (`--mode sandbox`) + ephemeral `kodema sandbox serve` Jobs |
| **Session persistence** | Stateless per action (handoffs via Git + KV) | Durable `thread_id -> session_id` across turns + automatic KV transcript write-back | Durable `thread_id -> opencode_session_id` across turns |
| **Toolchains** | Any custom harness image | Local toolchain inside the service host/pod | Stock upstream images per stage (`golang:1.24`, `node:22`, `python:3.12`) |
| **Service-account roles** | None (execution token `kodex.*` only) | **No `engineer` role** (`roles: []`; provisioned repos auto-grant `@service` on `refs/heads/work/`) | **Requires `engineer` role** (inline sandbox `pipeline.start` / `execution.cancel` / ephemeral token secrets) |
| **Concurrency** | Unlimited (Kubernetes Jobs / Podman) | `--max-concurrency 4` by default for `claude`/`codex`/`pi`; `1` for stock `opencode serve` (`> 1` with `--per-turn-proxy-routing` + `X-OpenCode-Session` plugin) | `--max-concurrency 1` per OpenCode v2 server instance |
| **Best fit** | Maximum isolation, zero long-lived agent pods | Fast iterative multi-turn coding & shared task threads (`kodema thread chat`) | Polyglot repos & strict blast-radius separation on Kubernetes |

---

## Starting point: zero-config local setup & shared task threads

Start a local Podman Kodema instance, bootstrap a project and governed
repository with `kodema init`, launch a local harness agent with
`kodema agent up`, and converse on shared task threads (or connect your user
harness over MCP as **PM & Orchestrator**):

```sh
kodema up
source ~/.kodema/instances/default/env.sh
kodema init shop                         # creates project + governed repo "shop" and sets active context
printf '%s' "$ANTHROPIC_API_KEY" | kodema secret set ANTHROPIC_API_KEY --stdin   # or OPENAI_API_KEY / OPENCODE_API_KEY, or --value-file <path>

# Option 1: Launch a local agent and collaborate in a live task thread:
kodema agent up --kind claude --model claude-sonnet-4-6   # or --kind opencode|codex|pi
kodema thread create --title "Add checkout validation"
kodema thread prompt <task-id> "Outline the approach" --mode plan --repo shop
kodema thread chat <task-id> --mode plan --repo shop

# Option 2: Connect your everyday harness over MCP as PM & Orchestrator:
kodema mcp install claude                # or codex, opencode, cursor
kodema docs install --target agents      # or claude, opencode, all
```

Collaborate via `kodema thread chat` / `kodema thread prompt` or over MCP to store
specs in KV (`kv_put`), apply these pipelines (`pipeline_apply`), create and
drive multi-stage tasks (`thread_create`, `thread_start`, `execution_inspect`,
`execution_logs_read`), iterate through 3-way review gates
(`execution_request_resolve` with `pass`, `revise`, or `fail`), and close tasks
(`thread_complete`).

---

## Pattern A: In-container harness SDLC

Best when you want each coding or verification stage to run as an isolated,
stateless container Job with zero long-lived agent pods:

1. **Stage 1 — Implement ([`pattern-a-implement.yaml`](pattern-a-implement.yaml)):**
   - Wraps the agent with `kodema harness exec -- opencode run ...` (rotation-safe
     loopback LLM proxy, zero CA boilerplate, automatic OpenCode v2
     `OPENCODE_CONFIG_CONTENT`, zero raw provider keys in containers).
   - Mounts non-authoritative named caches (`caches: [go-mod, go-build]`) at
     `/kodema/cache/go-mod` and `/kodema/cache/go-build`.
   - Enforces active execution and action LLM budgets (`budget.max_tokens` and
     `budget.max_cost_usd`).
   - Reads the spec from KV (`kodema kv get`) and publishes a diff summary to KV
     (`kodema kv put`), setting `completes_thread: false` so the task stays `open`.
2. **Stage 2 — Verify and 3-way review ([`pattern-a-verify-review.yaml`](pattern-a-verify-review.yaml)):**
   - Runs deterministic `go test -race ./...` in a separate toolchain image and
     uploads the report to KV (`report_key`).
   - Waits at `request: role/reviewer`:
     - `kodema approve <exec>` (`pass`) mints an immutable **`decision_id`**.
     - `kodema revise <exec> --reason "..."` (`revise`) appends feedback to the
       task conversation and keeps the task `open` without escalating to
       `role/operator`.
     - `kodema reject <exec> --reason "..."` (`fail`) fails the execution and
       alerts `role/operator`.
3. **Optional — Advanced: High-Concurrency Serialized Merge Queue ([`pattern-a-merge.yaml`](pattern-a-merge.yaml)):**
   - **When to use it:** Most teams merge directly inside Stage 2 using
     `kodema/merge-main@v1` with `rebase: true` (as in
     [`examples/sdlc/verify-and-merge.yaml`](../sdlc/verify-and-merge.yaml)),
     which needs no extra service or `decision_id` plumbing. Graduate to
     `service/merge-coordinator` (`kodema services --kind merge_coordinator`)
     when you have **high merge concurrency** (many parallel tasks competing to
     land on `refs/heads/main`) or want a dedicated cross-execution serialized
     merge queue.
   - Passes the minted `decision_id` from Stage 2 to `service/merge-coordinator`,
     which serializes pushes to `target_ref`, forwards
     `-o kodema.decision_id=<id>`, and automatically rebases disjoint changes
     onto a moved `target_ref` using `-o kodema.approved_base=<sha>
     -o kodema.approved_candidate=<sha>` when `option approve-rebase.<ref> =
     disjoint` is configured in `kodema git serve`.
   - Closes the task explicitly with `kodema thread complete <task-id>` (or hands
     off to Stage 3 `build-and-publish.yaml` with `completes_thread: true`).

```sh
kodema pipeline apply examples/agentic-sdlc/pattern-a-implement.yaml
kodema pipeline apply examples/agentic-sdlc/pattern-a-verify-review.yaml
kodema pipeline apply examples/agentic-sdlc/pattern-a-merge.yaml

SPEC_KEY="$(kodema kv put ./spec.md --content-type text/markdown)"
kodema thread run --title "Add checkout validation" \
  --pipeline pattern-a-implement \
  --input repository=shop/web \
  --input base_ref=refs/heads/main \
  --input "spec_key=$SPEC_KEY"
```

---

## Pattern B: Option 1 per-project worktree service (`--mode worktree`)

[`pattern-b-worktree-sdlc.yaml`](pattern-b-worktree-sdlc.yaml) dispatches
`plan`, `implement`, and `ai_review` turns to a persistent per-project harness
service (`service/opencode-shop`, or swap in `service/claude-shop`,
`service/codex-shop`, or `service/pi-shop`), followed by deterministic
verification using `kodema step checkout` + `kodema step capture` and a human
`role/reviewer` gate with optional input defaults (`target_ref: refs/heads/main`,
`expected_base: auto`):

- **Minimal privileges & zero-config Git access:** Requires **no `engineer`
  role** (`roles: []`). Repositories created via `kodema init` or
  `kodema repo create` automatically grant project-scoped `@service` principals
  `RW+` on `refs/heads/work/`; use `kodema repo grant` only for custom refs.
- **One-command local bootstrap:** Start the service locally with
  `kodema agent up --project shop --model openai/gpt-5` (or
  `--kind claude|codex|pi`), inspect it offline with `kodema agent status` /
  `kodema agent logs -f`, and interact via `kodema thread chat <task-id>` or
  `kodema thread prompt <task-id> "..."`.
- **Session & worktree isolation:** Reuses one durable session per `thread_id`
  across `plan`, `implement`, `revise`, and `ai_review`, isolates each thread in
  its own local Git worktree (`refs/heads/work/<thread-id>`), uploads
  secret-redacted transcripts to project KV, and publishes a single `#140`
  `agent` frame referencing `kv://sha256:<hex>` directly to the thread timeline.
- **Attributed LLM proxy:** Routes LLM calls through Kodema's attributed
  `kodsvc.` proxy with `X-Kodema-Execution` and `X-Kodema-Action` headers,
  enforcing pipeline/task budgets and aborting turns immediately on execution
  cancellation.

<details>
<summary>Manual / server launch command for Option 1 worktree service (OpenCode v2)</summary>

Provision the service account and credential (`0600` atomic write, omitting
plaintext from stdout), start `opencode serve --hostname 127.0.0.1 --port 4096`
with isolated `XDG_DATA_HOME` / `XDG_CONFIG_HOME` (so
`~/.local/share/opencode/opencode.db` credentials never collide with the local
proxy key) and the server password from `/var/run/kodema/opencode-server.password`,
then launch the Kodema service:

```sh
kodema service create opencode-shop --project project-local
kodema service credential issue opencode-shop \
  --project project-local \
  --ttl 30d \
  --rotate-if-present \
  --out /var/run/kodema/opencode-shop-cred

XDG_DATA_HOME=/var/lib/kodema/opencode-shop/xdg-data \
XDG_CONFIG_HOME=/var/lib/kodema/opencode-shop/xdg-config \
  opencode serve --hostname 127.0.0.1 --port 4096

kodema services --kind opencode \
  --mode worktree \
  --service opencode-shop \
  --tenant tenant-local \
  --project project-local \
  --base-url "$KODEMA_URL" \
  --ca-file "$KODEMA_CA_FILE" \
  --credential-file /var/run/kodema/opencode-shop-cred \
  --state-dir /var/lib/kodema/opencode-shop \
  --git-url "${KODEMA_GIT_URL:-${KODEMA_URL}/git}" \
  --opencode-url http://127.0.0.1:4096 \
  --opencode-password-file /var/run/kodema/opencode-server.password \
  --llm-proxy-listen 127.0.0.1:18080 \
  --max-concurrency 1
```

To run concurrent turns (`--per-turn-proxy-routing --max-concurrency 4`), load
an OpenCode v2 plugin that sets `x-opencode-session` via
`ctx.session.hook("http.request", (e) => { e.request.headers.set("x-opencode-session", e.sessionID) })`
(see [`docs/runbooks/llm-proxy-harnesses.md`](../../docs/runbooks/llm-proxy-harnesses.md)).
Optional `--model providerID/modelID#variant` selects both model and variant
via OpenCode v2's session model API (note that `#variant` is honored on
`agents.<name>.model` and the session model API, not root `model` in
`opencode.json`).

</details>

---

## Pattern C: Option 2 Sandbox mode (`--mode sandbox` + `kodema sandbox serve`)

For managed coding, apply [backend](pattern-c-backend.yaml) and
[frontend](pattern-c-frontend.yaml) separately. Each Build has exactly one
sandbox writer and a confined read-only AI review of its settled candidate
output. Configure the service's Git origin and detached read-only checkout
support for review. The Git companion verifies each sandbox child against its
assigned parent request. The Go and Node images must include Git.

```sh
kodema thread build "$T" 'Implement cart validation in Go' --pipeline "$BACKEND"
kodema watch "$BACKEND_EXECUTION"
kodema thread show "$T"   # inspect published backend SHA and revision
kodema thread build "$T" 'Wire validation into the Node frontend' --pipeline "$FRONTEND" \
  --expected-work-commit "$BACKEND_SHA" --expected-work-revision "$BACKEND_REVISION"
kodema watch "$FRONTEND_EXECUTION"
```

Frontend requires the published candidate and checks out that exact SHA. If
another writer advances it, inspect and decide again. Verify and deliver the
frontend revision as in the [coding walkthrough](../sdlc/README.md).

The [legacy single-run example](pattern-c-sandbox-polyglot.yaml) passes backend
and frontend candidate outputs directly into subsequent subjects, but generic
sandbox checkout can still reuse a live work branch. Use it only for unbound
workflows without coding publication or pinned-check guarantees.

- Inside each ephemeral sandbox, `/kodema/bin/kodema sandbox serve` exposes
  `os.Root`-jailed `/workspace` MCP tools (`read_file`, `write_file`,
  `edit_file`, `glob`, `grep`, `bash`) behind constant-time Bearer auth.
- **Role requirement:** Unlike Option 1 worktree mode, Option 2 sandbox mode's
  service account **requires the `engineer` role** so
  `KodemaExecutionSandboxManager` can start inline sandbox executions
  (`pipeline.start`), cancel them on teardown (`execution.cancel`), and manage
  ephemeral per-sandbox Bearer credentials (`secret.write` / `secret.delete`).
- **OpenCode v2 concurrency:** Because OpenCode v2 runtime MCP attachment
  (`/api/experimental/mcp/{server}`) is location-scoped, sandbox mode enforces
  `--max-concurrency 1` per OpenCode v2 server instance; run separate OpenCode
  v2 instances for parallel sandbox turns.
- **Kubernetes isolation:** Apply [`opencode-sandbox-values.yaml`](opencode-sandbox-values.yaml)
  with the Kodema Helm chart (`deploy/charts/kodema`) to render strict
  tenant/project-scoped OpenCode service and sandbox NetworkPolicies.

<details>
<summary>Launch command for Option 2 sandbox mode (OpenCode v2)</summary>

Provision the service account with `--role engineer` and issue its credential (`0600` atomic write, omitting plaintext from stdout), start `opencode serve --hostname 127.0.0.1 --port 4096` with the server password from `/var/run/kodema/opencode-server.password`, then launch the Kodema service:

```sh
kodema service create opencode-shop --project project-local --role engineer --capability agent
kodema service credential issue opencode-shop \
  --project project-local \
  --ttl 30d \
  --rotate-if-present \
  --out /var/run/kodema/opencode-shop-cred

kodema services --kind opencode \
  --mode sandbox \
  --service opencode-shop \
  --tenant tenant-local \
  --project project-local \
  --base-url "$KODEMA_URL" \
  --git-url "${KODEMA_GIT_URL:-${KODEMA_URL}/git}" \
  --ca-file "$KODEMA_CA_FILE" \
  --credential-file /var/run/kodema/opencode-shop-cred \
  --state-dir /var/lib/kodema/opencode-shop \
  --opencode-url http://127.0.0.1:4096 \
  --opencode-password-file /var/run/kodema/opencode-server.password \
  --llm-proxy-listen 127.0.0.1:18080 \
  --max-concurrency 1 \
  --sandbox-default-image docker.io/library/golang:1.24 \
  --sandbox-caches go-mod,go-build \
  --sandbox-port 8090 \
  --sandbox-memory 2Gi \
  --sandbox-cpu 2
```

</details>

---

## Further reading

- [Examples catalog](../README.md)
- [Single-command local quickstart](../../docs/runbooks/quickstart.md)
- [Native LLM proxy, coding harnesses, and agentic services](../../docs/runbooks/llm-proxy-harnesses.md)
- [Product specification (`KODEMA.md`)](../../KODEMA.md)
