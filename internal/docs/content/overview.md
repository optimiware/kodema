# Kodema Overview

Kodema is an API-first, multi-tenant software factory that runs coding agents, container pipelines, and agentic services on Kubernetes (or local Podman).

## Fastest path

You do not need Kubernetes or local app builds to deliver software with Kodema:

1. **Start Kodema locally with Podman:**
   ```sh
   kodema up
   source ~/.kodema/instances/default/env.sh
   ```
   This starts the local control plane, Git companion, LLM proxy, and Podman container runtime with zero Kubernetes setup.
2. **Bootstrap a project, default repo, and active context:**
   ```sh
   kodema init myapp                      # pass --open for unprotected main while prototyping
   ```
   Creates project `myapp`, provisions its default repository `myapp` (protected `main` by default), and sets `myapp` as the active project (`kodema use`).
3. **Configure LLM provider key(s) in the control plane:**
   ```sh
   printf '%s' "$ANTHROPIC_API_KEY" | kodema secret set ANTHROPIC_API_KEY --stdin
   # or OPENAI_API_KEY / OPENCODE_API_KEY, or --value-file <path>
   ```
   Workload containers and agentic services call Kodema's LLM proxy (`/llm/<provider>/*`) and never hold raw provider API keys.
4. **Drive delivery via the CLI agent/pipeline loop or a connected MCP harness:**
   - **Local agent CLI & pipelines:** Start a local worktree agent with `kodema agent up --kind opencode --model <provider/model>` (or `--kind claude|codex|pi`), create a task (`kodema thread create`), iterate with `kodema thread build <task-id> "..."` (configure a coding pipeline first) or `kodema thread chat <task-id>`, and review/merge branches with built-in templates (`kodema pipeline templates`, `kodema/review-gate@v1`, `kodema/merge-main@v1`, `kodema inbox`, `kodema approve`).
   - **Connected user harness (MCP PM & Orchestrator mode):** Install MCP and embedded docs/skills:
     ```sh
     kodema mcp install claude              # or codex, opencode, cursor (--print to preview)
     kodema docs install --target agents    # or claude, opencode, all
     ```
     Do **not** write application code directly on the user's laptop or run local builds/tests to deliver features. Collaborate with the user to clarify requirements, store specs or plans in the project KV store (`kv_put` -> `kv:sha256:...`), create/manage tasks (`thread_create`, `thread_create_and_start`, `thread_start`), apply pipelines (`pipeline_apply`), inspect executions and logs (`execution_inspect`, `execution_logs_read`), answer questions (`thread_reply`), resolve review gates (`execution_request_resolve` with `pass | revise | fail`), and close tasks (`thread_complete`). All coding, testing, verification, review, and protected Git merges run inside isolated Kodema containers or project-scoped agentic services.
5. **Graduate smoothly to 24/7 automation:** The exact same tasks, KV artifacts, and pipelines scale from local worktree agents (`kodema agent up`) and interactive MCP orchestration to 24/7 production/server deployments running `kodema services --kind opencode --mode worktree|sandbox` (or `--kind claude|codex|pi`) and `kodema services --kind merge_coordinator` backed by scoped `kodsvc.` service accounts.

## Core model

> A **pipeline** is an ordered list of **actions**; an action runs a container or requests an answer; an **execution** runs a pipeline once; a **task** is a conversation that starts executions.

Hierarchy:

- **Tenant** — isolated organization (row-level security, dedicated derivation key, isolated Kubernetes namespace/network policy, isolated Git workers).
- **Project** — unit of visibility and configuration inside a tenant (pipelines, tasks, executions, KV objects, resource bindings, secrets, service accounts).
- **Resource binding** — registered external resource (such as a Git repository) owned and enforced by a service.
- **Pipeline** — named YAML definition managed strictly through the API (`pipeline.apply`, `pipeline.update`, `pipeline.delete`). Kodema never auto-syncs pipelines from Git pushes. Supports optional top-level `completes_thread: false` (keeping tasks open across multi-stage pipelines) and `budget` limits.
- **Execution** — one immutable run of a pipeline (stored or inline YAML). Admission snapshots exact YAML bytes, resolves images to immutable digests, and captures inputs, budgets, caches, and any task conversation.
- **Action** — one step in an execution: either a **container action** or a **request action** (`role/<role>` or `service/<id>`).
- **Task** — persistent conversation with title, Markdown description, optional `parent_id` hierarchy, messages, userland JSON `metadata`, selected pipeline/inputs, and execution history. States: `open`, `waiting`, `done`, `cancelled`. Multi-stage tasks using `completes_thread: false` close via explicit `thread.complete`.
- **KV store** — project-scoped, write-once, content-addressed immutable object store (`kv:sha256:<64-hex>`, up to 16 MiB via `kv.put` / `kv.get` or `kodema kv put` / `kodema kv get`) for specs, plans, review reports, and handoff artifacts.
- **Decision ID** — immutable approval identity (`decision_id`) minted when a `request: role/<role>` resolves with `pass`, verifiable across executions via `POST /api/v1/verify` and Git push option `-o kodema.decision_id=<id>`.
- **Service account** — project-scoped automation principal (`kodsvc.*`) with non-admin roles.

## Identity and roles

Five roles exist per tenant/project:

- `admin` — tenant/project configuration, memberships, resource bindings, service accounts. **Grants no review authority.**
- `engineer` — repositories, pipelines, tasks, starting/cancelling executions, and managing project secrets.
- `reviewer` — answering `role/reviewer` requests (`pass`, `revise`, or `fail`).
- `operator` — runtime operations, answering `role/operator` requests, retrying failed tasks.
- `viewer` — read-only project operational visibility.

Every project member and enabled project service account can read non-secret operational state (`execution.*`, `thread.*`, `pipeline.*`, `kv.get`, `resource.binding.*`, `repository.list`, `secret.metadata.*`, `service.list`, `event.read`, `event.subscribe`). Secret values are never readable through management APIs. Tenant-wide secrets (`kodema secret set|list|delete --tenant-wide`, `/api/v1/secrets...`) are writable/deletable strictly by tenant `admin` and act as a fallback when a project does not define an override of the same name.

## Projects, repositories, and pipelines

- **One-command bootstrap & active context:** `kodema init <name> [--no-repo] [--no-use] [--open]` creates project `<name>`, provisions its 1-to-1 default repository `<name>` (default branch `main`, unless `--no-repo`), and sets `<name>` as the active project context (skip with `--no-use` when provisioning secondary projects). Switch or inspect the active project at any time with `kodema use <project>`, `kodema use`, or `kodema use --clear` (alias `kodema use -`). Project-scoped commands resolve the project in order: `-p`/`--project` > `KODEMA_PROJECT` > `kodema use` > `KODEMA_DEFAULT_PROJECT` (exported by `env.sh`, so `kodema init` / `kodema use` take effect immediately without unsetting anything). Tenant-scoped commands (such as `kodema member` or `kodema secret --tenant-wide`) require explicit scope and never inherit `KODEMA_PROJECT`, `kodema use`, or `KODEMA_DEFAULT_PROJECT`.
- **Unified CLI & MCP auth precedence:** Client commands and `kodema mcp install` resolve credentials in one consistent order: explicit flags (`--credential-file` / `--session`) > mounted execution token (`/kodema/secrets/KODEMA_TOKEN`) > `KODEMA_TOKEN` > ambient `KODEMA_CREDENTIAL_FILE` vs human OIDC session (`~/.config/kodema/session.json`, with a stderr warning when an ambient credential shadows a human session).
- **Projects:** `kodema project create <id> [--name <name>] [--copy-members-from <project>]` (or MCP `project_create`) creates a project in the caller's tenant (project IDs and display names must be unique within a tenant) and initializes creator or copied project memberships automatically; `kodema project list` (or MCP `project_list`) defaults `tenant_id` from the caller's authenticated tenant.
- **Repositories:** `kodema repo create <name> [--project <id>] [--path <explicit>] [--open]` (or MCP `repository_create`) provisions a Git repository over HTTP and registers its project resource binding in one step. Inside project `<project>`, a bare `<name> != <project>` without `/` is auto-namespaced as `<project>/<name>` (resource `git-<project>-<name>`) to avoid global collisions across projects; `<name> == <project>`, explicit slash paths (`org/repo`), and `--path <explicit>` use the exact path. `kodema repo list [--project <id>]` (or MCP `repository_list`) lists registered Git repositories.
- **Pipelines:** `kodema pipeline apply <file-or-dir>` (deriving pipeline names from filenames without `.yaml`/`.yml`), `kodema pipeline list`, `kodema pipeline show <name|id> [--yaml]`, and `kodema pipeline delete <name|id>`.

## API and MCP conventions

- REST (`/api/v1/...`) and MCP (`/mcp`) dispatch through one shared router and authorizer with 1:1 operation parity.
- Live project events stream over HTTP Server-Sent Events at `GET /api/v1/projects/{project}/events/stream` (`text/event-stream`, supporting `since`/`after`, repeatable `type`, and `Last-Event-ID` reconnect) using the same Bearer auth, membership, scope boundary, and credential-expiry rules as `event.subscribe` and `event.read`.
- In MCP, tool names use underscores (for example `thread_create_and_start`, `kv_put`, `kv_get`, `thread_complete`) and accept either flat top-level arguments or the wrapped `{"input": {...}, "expected_version": ..., "idempotency_key": ...}` envelope.
- State-changing operations require caller-supplied `idempotency_key` (retries with identical input converge; changed input fails with `changed_idempotency_content`).
- Versioned mutations require `expected_version` (stale versions fail with `version_conflict`; re-read the entity and retry).
- Discover every operation offline with `kodema call --list` and inspect its input JSON Schema with `kodema call --schema <operation>`.

## Further reading

- `kodema://docs/quickstart` (`kodema docs quickstart`) — concise day-1 local walkthrough: `kodema up`, `init`, secrets, agents or MCP harness, and review/merge
- `kodema://docs/pipelines` (`kodema docs pipelines`) — pipeline YAML schema, caches, budgets, `completes_thread`, and execution rules
- `kodema://docs/workload` (`kodema docs workload`) — container contract, `/kodema/*` files, `kodema harness exec`, caches, budgets, KV, and `kodema sandbox serve`
- `kodema://docs/git-rules` (`kodema docs git-rules`) — Git service, `admin/conf/git.conf`, Decision IDs, and disjoint rebase approval
- `kodema://docs/workflows` (`kodema docs workflows`) — 3-way reviews (`pass|revise|fail`), multi-stage tasks, KV handoffs, and recovery
- `kodema://docs/context` (`kodema docs context`) — shared company/project Git context repos and skills
- `kodema://docs/agentic-services` (`kodema docs agentic-services`) — Option 1 OpenCode worktree mode, Option 2 sandbox mode, attributed `kodsvc.` LLM proxy, and Helm NetworkPolicies
