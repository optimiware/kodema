# Quickstart: a local Kodema with `kodema up`

`kodema up` starts a complete Kodema on one machine, and `kodema run` runs a
pipeline file on it. This is the shortest way to try Kodema.

It is **not a production installation**: one host, a local keyfile, and a
built-in sign-in that asks for no password. For production, see the
[production deployment guide](production-deployment.md).

## Prerequisites

- Linux with rootless Podman 5 or newer and its user API socket:
  `systemctl --user enable --now podman.socket`, and `podman info` succeeds.
  Docker is not supported, because Kodema starts workloads through the Podman
  API.
- Or macOS with a running Podman machine of Podman 5 or newer:
  `podman machine start`.
- `curl` and `tar`, for the installer.
- Port 8443 free.

## Start

```sh
curl -fsSL https://raw.githubusercontent.com/optimiware/kodema/master/install.sh | sh
kodema up
source ~/.kodema/instances/default/env.sh
kodema whoami
```

[`install.sh`](../../install.sh) installs `kodema` into `~/.local/bin`, which
must be on your `PATH`. It is one binary: the client, the local installation
and the server. The script downloads the archive of the latest release for
your operating system and architecture, and installs nothing unless it matches
the release's `SHA256SUMS`. `KODEMA_VERSION` names
another release (0.2.1 or newer) and `KODEMA_INSTALL_DIR` another directory.
Run it again to upgrade.

`kodema up` pulls the container image of its own version.

### From a checkout

With Go (the version in [`.go-version`](../../.go-version)), `git` and `make`:

```sh
git clone https://github.com/optimiware/kodema && cd kodema
make build image
bin/kodema up
source ~/.kodema/instances/default/env.sh
```

`make build` builds `bin/kodema`. `make image` builds the container image of
the same version, which is the image `kodema up` starts. The command below is
then `bin/kodema`.

## What `kodema up` does

The command is safe to run again. It:

1. Starts PostgreSQL, NATS, the Kodema server and the Git service as
   containers, and a gateway on `https://127.0.0.1:8443` that serves the API,
   MCP (`/mcp`), sign-in (`/auth/`) and Git (`/git/`).
2. Creates a local CA and certificates, the tenant `tenant-local` and the
   project `project-local`.
3. Gives the four built-in personas their project roles: `admin` (every role),
   `engineer`, `reviewer` and `operator`.
4. Writes `env.sh`, which points `kodema` at this installation as the
   tenant-scoped `admin` (matching `kodema login` as `admin`) with
   `KODEMA_DEFAULT_PROJECT=project-local` as the lowest-precedence default
   project (so `kodema init` and `kodema use` switch projects immediately).

Everything is kept in `~/.kodema/instances/default`. `whoami` should answer
with tenant scope (`tenant-local`), tenant role `admin`, and project
memberships for `project-local`.

## Run a first pipeline

The runtime never pulls an image. Pull the one the pipeline names first:

```sh
podman pull docker.io/library/alpine:3.24

cat > hello.yaml <<'EOF'
actions:
  - name: hello
    image: docker.io/library/alpine:3.24
    timeout: 2m
    commands:
      - echo "hello from a Kodema workload"
EOF

kodema run hello.yaml
```

```text
execution execution-… started
hello from a Kodema workload
execution execution-… succeeded
```

`kodema run` starts the file, waits for the execution to end and prints the
output of its actions. It exits 0 when the execution succeeded and 1 when it
failed, with the reason the server reports. The output appears when the
execution ends, not while it runs.

## Ask for an approval

An action can ask a role for a decision instead of running a container:

```sh
cat > review.yaml <<'EOF'
actions:
  - name: prepare
    image: docker.io/library/alpine:3.24
    timeout: 2m
    commands:
      - echo prepared
  - name: review
    request: role/reviewer
    subject:
      operation: local.approve
      resource: local-demo
    timeout: 10m
EOF

kodema run review.yaml
```

`run` stops when the execution waits for a person and names the execution. It
exits 1 then, as the execution has not succeeded. Answer it from the inbox:

```sh
kodema inbox
kodema approve <execution-id>      # or: kodema reject <execution-id> --reason "…"
kodema watch <execution-id>
kodema logs <execution-id> --action prepare
```

## Store a pipeline and start it from a task

`run` stores nothing. To keep a pipeline in the project and start it from a
task:

```sh
kodema pipeline apply hello.yaml          # prints the pipeline id
kodema thread run --title "First task" --pipeline <pipeline-id>
kodema thread list
```

## Sign in as a person

`env.sh` exports `KODEMA_CREDENTIAL_FILE` pointing at the administrator token
that `kodema up` wrote. Both CLI commands and `kodema mcp install` share one
credential precedence order (`--credential-file` / `--session` > mounted
execution token > `KODEMA_TOKEN` > ambient `KODEMA_CREDENTIAL_FILE` vs saved
human session, printing a stderr warning whenever an ambient credential shadows
your human session). To act as one of the personas, unset it and sign in:

```sh
unset KODEMA_CREDENTIAL_FILE
kodema login            # or: kodema login --device, without a browser
kodema whoami
```

If you run `kodema login` in a fresh shell without sourcing `env.sh`, pass the
server URL and the installation's CA bundle explicitly:

```sh
kodema --server https://127.0.0.1:8443 \
  --ca-file ~/.kodema/instances/default/tls/ca.crt \
  login                 # or: login --device
```

Because `kodema up` generates a local self-signed CA that browsers do not trust
by default, browser-based `kodema login` hits a self-signed certificate warning
on `https://127.0.0.1:8443/auth/...`. Accept the local certificate prompt once
to continue to the persona picker, or use `kodema login --device` (alias
`--no-browser`) in headless or CLI-only environments.

The sign-in page offers the four personas and asks for no password. It answers
this machine only.

Because `env.sh` already exports the tenant-scoped `admin` token
(`KODEMA_CREDENTIAL_FILE` points to `tenant-admin-token`, matching
`kodema login` as `admin`), project and membership administration work out of
the box (pass `--project` explicitly to `kodema member` commands; they never
inherit `KODEMA_PROJECT`, `KODEMA_DEFAULT_PROJECT`, or `kodema use`):

```sh
kodema member list --project project-local
```

`KODEMA_TENANT_ADMIN_CREDENTIAL_FILE` and `admin-token` remain available for
backward compatibility.

## Git

The tenant's admin repository is served under `/git/`. Configure Git once for
this installation's origin, with `kodema` as its only credential helper and
the installation's CA:

```sh
origin=https://127.0.0.1:8443
git config --global --replace-all "credential.$origin.helper" ''
git config --global --add "credential.$origin.helper" \
  "!kodema --trusted-origin $origin --credential-file ~/.kodema/instances/default/tenant-admin-token git credential"
git config --global "http.$origin.sslCAInfo" ~/.kodema/instances/default/tls/ca.crt

git clone https://127.0.0.1:8443/git/admin
```

The first line empties the helper list of that origin. Without it a system
helper, such as the macOS keychain, keeps the token Git used and offers it
again after it has expired: the next Git command is then refused once. To act
as a persona instead of the administrator, sign in with `kodema login` and
leave `--credential-file` out. `kodema down --purge` does not remove these
three settings; remove them with `git config --global --unset-all`.

## Add a project and repository (zero-config)

Bootstrap a new project together with its governed default 1-to-1 Git
repository (seeded with an initial root commit on `main`, automatic `@service`
access on `refs/heads/work/`, and disjoint-rebase protection on `main`) and
active CLI context using `kodema init`, then manage repositories declaratively
with `kodema repo`:

```sh
kodema init pomodoro                     # creates project + governed repo "pomodoro" and sets active project
kodema init staging --no-use             # provision another project without switching active context
kodema repo create api                   # creates "pomodoro/api" (resource git-pomodoro-api)
kodema repo create proto --open          # prototype repo without a default-branch approval gate
kodema repo protect pomodoro/proto --branch main --reviewer reviewer
kodema repo grant pomodoro/api --service merge-coordinator --refs refs/heads/main --perm RW
kodema repo create --path shared-utils   # escape hatch for an explicit un-namespaced path
# kodema use project-local               # switch active project context at any time
```

`kodema repo create` initializes the bare repository, commits its
`admin/conf/git.conf` stanza (with `option resource = <resource-id>`,
`RW+ refs/heads/work/ = @admin @engineer @execution @service`, and
`option approve-rebase.refs/heads/main = disjoint`), and registers the project
resource binding in one HTTP call. Push a branch and work with it right away:

```sh
git clone https://127.0.0.1:8443/git/pomodoro
git -C pomodoro commit --allow-empty -m "first commit"
git -C pomodoro push origin HEAD:refs/heads/work/first
```

<details>
<summary>Advanced: manual repository provisioning inside the Git container</summary>

For low-level recovery or custom bootstrapping without the HTTP companion
endpoint, you can still provision a bare repository inside the Git container
and register its binding manually (the local Git service discovers newly
provisioned repositories without restarting):

```sh
podman exec kodema-default-git kodema git provision-repository \
  --tenant tenant-local --storage-root ~/.kodema/instances/default/git/repos \
  --repository demo --resource git-demo

kodema call resource.binding.register --idempotency-key=bind-git-demo --input='{
  "project_id": "project-local", "binding_id": "git-demo", "resource_id": "git-demo",
  "enforcing_service": "git",
  "trusted_origins": ["https://127.0.0.1:8443", "https://host.containers.internal:8443"],
  "operations": ["git.read", "git.ref.update"], "reportable_events": ["git.ref.updated"]}'
```

</details>

## Compose pipelines with compile-time templates (`uses:`)

Instead of repeating checkout, capture, review, and merge boilerplate in every
pipeline, compose actions with compile-time `uses:` templates:

- **Built-in templates (`kodema/*@v1`):** `kodema/opencode@v1`,
  `kodema/verify-go@v1`, `kodema/verify-node@v1`, `kodema/review-gate@v1`, and
  `kodema/merge-main@v1`.
- **Local templates (`./<path>`):** relative template files confined to the
  pipeline's directory.
- **Tenant Git templates (`git://<repo>/<path>@<ref>`):** shared plugin
  templates stored in tenant Git repositories (with multi-segment
  `git://<repo>//<path>@<ref>` syntax and optional auto-pinned template
  `scripts:`).

Inspect built-in templates offline and preview the canonical flat YAML before
applying:

```sh
kodema pipeline templates
kodema pipeline templates show kodema/verify-go@v1
kodema pipeline render examples/templates/ci-templated.yaml
kodema pipeline apply examples/templates/
```

See [examples/templates/README.md](../../examples/templates/README.md) for a
complete local and `git://` template walkthrough.

## Use Git, step helpers, and outputs in a pipeline

Every container action has the `kodema` binary at `/kodema/bin` on its `PATH`
(including `kodema step in|out|checkout|capture|push-work|merge`), plus any
Git-backed `scripts:` mounts at `/kodema/scripts`, and Git already configured
for this installation: a clone or push to `$KODEMA_GIT_URL` authenticates as
the execution with no credential in the pipeline. An action that declares
outputs writes each one to a file named for its key in
`/kodema/outputs/<its name>` (or via `kodema step out`); later actions read the
same path (or `kodema step in`).

```sh
cat > outputs.yaml <<'EOF'
actions:
  - name: source
    image: docker.io/library/alpine:3.24
    timeout: 5m
    outputs: [commit]
    commands:
      - apk add --no-cache git >/dev/null
      - kodema step checkout /workspace/repo --repo pomodoro --branch work/first
      - kodema step out commit "$(git -C /workspace/repo rev-parse HEAD)"
  - name: report
    image: docker.io/library/alpine:3.24
    timeout: 2m
    commands:
      - echo "work/first is at $(kodema step in source.commit)"
EOF

kodema run outputs.yaml
```

After the last command of `source` has succeeded, Kodema runs
`kodema output push`, which submits the files of its output directory with one
trailing newline removed from each value. A refused value fails the action;
its message is in `kodema logs <execution-id> --action source --stream stderr`.
Commands start in `/workspace`, which the actions of one execution share.

## From manual handoffs to coding threads

Follow the [tested SDLC recipe](../../examples/sdlc/README.md) to apply the
producer, verifier and delivery definitions. Use a seeded repository with
[managed receive and retention](managed-receive.md). As project Admin read
`kodema project coding-defaults read`, then replace the tuple with
`kodema project coding-defaults set --expected-version "$CONFIG_VERSION" --pipeline "$BUILD" --repository-resource-id "$RESOURCE_ID" --target-ref refs/heads/main`.
The repository may be omitted for a sole eligible binding. Clearing defaults
does not detach existing threads.

```sh
kodema thread run --intent build --title 'Empty cart' --instruction 'Handle empty carts' --watch
# On Bob's machine, use the returned thread ID and his own login.
kodema thread show "$T"
kodema thread build "$T" 'Address review' --pipeline "$SECOND_BUILD"
```

Replace cross-run `--input-from-output` forwarding with declared `thread.*`
inputs. Use `--intent stage` for advisory verification and `--intent delivery`
for protected review and integration. The ordinary Build resolves the coding
default again. It does not reuse delivery. After a lost reply retry the exact
request and key. On a stale candidate inspect again before resubmitting;
on [drift](managed-receive.md#recovering-drift-after-an-interrupted-push)
inspect both commits before explicit adoption or reset. Neither grants approval.
For a partial legacy binding start a new thread with durable references.
Standalone executions, generic threads and push triggers need no conversion.

## Zero-config agent & interactive task threads

Start a local project agent in one command, converse with it on a shared task
thread, and approve its proposed changes from the inbox:

1. **Store LLM provider key(s) in Kodema's control plane** so workload
   containers and agentic services call Kodema's LLM proxy without ever holding
   raw provider API keys:

   ```sh
   printf '%s' "$ANTHROPIC_API_KEY" | kodema secret set ANTHROPIC_API_KEY --stdin
   # Or store once tenant-wide as a fallback for all projects (tenant admin only):
   printf '%s' "$ANTHROPIC_API_KEY" | kodema secret set ANTHROPIC_API_KEY --stdin --tenant-wide
   # or OPENAI_API_KEY / OPENCODE_API_KEY, or --value-file <path>
   ```

2. **Bootstrap a local project agent (`opencode`, `claude`, `codex`, or `pi`):**
   `kodema agent up` creates or reuses the project-scoped `<kind>-<project>`
   service account (`roles: []`, relying on the default `@service` grant on
   `refs/heads/work/`), writes a `0600` credential, and launches the agent
   strictly on `127.0.0.1`:

   ```sh
   kodema use pomodoro
   kodema agent up --kind claude --model claude-sonnet-4-6   # or --kind opencode|codex|pi
   kodema agent status --all                                 # offline status (table or --output json)
   kodema agent logs --kind claude -f                        # offline log tail/follow
   ```

3. **Ask for a read-only plan.** Use the ID printed by `thread create` below.

   ```sh
   kodema thread create --title "Add Pomodoro timer endpoint"
   kodema thread prompt <thread-id> "Outline the API and tests" --mode plan --repo pomodoro
   kodema thread chat <thread-id> --repo pomodoro
   ```

   `chat` and `plan` contribute replies and compact tool summaries. They
   neither start an execution nor save an automatic KV transcript. Put
   any plan the pipeline needs in an explicit input or durable reference.

4. **Start governed work explicitly.** For a local demonstration, apply the
   [review pipeline](#ask-for-an-approval) in a second terminal in this project
   with `kodema pipeline apply review.yaml`. In the chat session type
   `/run <pipeline-id>` using the returned ID. This example asks for a local
   decision. For a real change, use a configured [implementation and review
   pipeline](../../examples/agentic-sdlc/README.md) with its required inputs.

   In the second terminal, inspect the execution and its request subject
   before answering as the assigned reviewer:

   ```sh
   kodema inbox
   kodema inspect <execution-id>
   kodema approve <execution-id> --note "LGTM"   # or: kodema revise / kodema reject
   kodema watch <execution-id>
   kodema agent down --kind claude               # offline clean shutdown when done
   ```

   A pass settles the request. For protected Git integration, confirm the
   actual target ref and the `git.ref.updated` report after the push.

## Onboard your AI harness as PM & Orchestrator (zero local app builds)

You can also connect your everyday user harness (**Claude Code**, **Codex**,
**OpenCode**, or **Cursor**) to your local `kodema up` instance over MCP and
collaborate with it as your **PM & Orchestrator**:

1. **Connect your harness via MCP and install Kodema's embedded docs skill:**

   ```sh
   kodema mcp install claude              # or cursor, codex, opencode (--print to preview)
   kodema docs install --target agents    # or claude, opencode, all
   ```

   Connecting over MCP automatically provides Kodema PM/Orchestrator
   instructions during `initialize`, plus version-locked guides via MCP
   resources (`kodema://docs/*`) and prompts (`kodema-docs`, `kodema-workload`,
   `kodema-pipelines`, `kodema-agentic-services`, ...).

2. **Collaborate with your harness without local app builds:**
   Instead of writing application code on your laptop or running local builds,
   work with your harness to clarify requirements and orchestrate delivery
   through Kodema MCP tools:
   - Store specs and design plans in the project KV store (`kv_put` / `kv_get`,
     returning immutable `kv:sha256:...` keys).
   - Apply pipelines (`pipeline_apply`) and create/start multi-stage tasks
     (`thread_create`, `thread_create_and_start`, `thread_start` with
     `completes_thread: false`).
   - Inspect runs, token usage, and logs (`execution_inspect`,
     `execution_logs_read`), answer agent questions (`thread_reply`), resolve
     review gates (`execution_request_resolve` with `pass`, `revise`, or
     `fail`), and close finished work (`thread_complete`).

3. **Graduate smoothly to 24/7 automation:**
   The exact same tasks, KV keys, and pipelines transition directly from
   interactive orchestration to always-on `kodsvc.` services:
   - Per-project harness services (Option 1 — isolated Git worktrees):
     `kodema services --kind opencode --mode worktree` (or `--kind claude|codex|pi`)
   - Sandbox mode (Option 2 — ephemeral stock-image MCP sandboxes):
     `kodema services --kind opencode --mode sandbox` + `kodema sandbox serve`
   - Serialized merge coordinator with cross-execution Decision IDs:
     `kodema services --kind merge_coordinator`

See [LLM proxy & agentic harnesses](llm-proxy-harnesses.md), the
[examples catalog](../../examples/README.md), and the tested
[Agentic SDLC examples](../../examples/agentic-sdlc/README.md) for ready-to-run
pipelines.

## Embedded docs and shared company context

Read Kodema's embedded documentation offline (including inside container steps) or install it as a portable Agent Skill:

```sh
kodema docs                                 # list topics
kodema docs workload                        # container action contract
kodema docs agentic-services                # Option 1 worktree & Option 2 sandbox mode
kodema docs install --target agents         # or claude, opencode, all
```

Pull shared tenant/project Git context repositories (`<tenant>/context`, `<tenant>/<project>/context`) inside container actions or on a workstation, validating skills and Markdown docs for symlinks and secret leaks:

```sh
kodema context pull --repo context --repo myproject/context --target agents --include-kodema-docs
kodema context list --dir ./path/to/context
```

## Operate

```sh
kodema status
kodema up              # again: renews the credentials below
kodema down            # stops it and keeps the state
kodema down --purge    # removes the containers, volumes and state
```

- The administrator token in `env.sh` lasts 24 hours and the Git service
  credential 30 days. Run `kodema up` again to renew both.
- `kodema up --name <name>` runs a second installation; give it another
  `--listen` port.
- `kodema up` finds the Podman socket itself: your user's on Linux, the
  running Podman machine's on macOS. `--socket <path>` or `KODEMA_SOCKET`
  names another; `status` and `down` then use it without either.
- Workloads default to 2 GiB memory and 2 CPUs (max 4 GiB / 4 CPUs). Override
  with `--workload-memory`, `--workload-cpus`, `--workload-max-memory`, and
  `--workload-max-cpus`. See
  [unprivileged OCI builds and workload limits](unprivileged-oci-builds.md) for
  per-action `resources`, `OOMKilled` diagnostics, and building container images
  without a host Docker/Podman socket.

## Limits

- The containers of the installation that mount its state directory or the
  Podman socket (PostgreSQL, the server, Git) run with SELinux labeling
  disabled (`label=disable`): a confined container may read neither. Workloads
  keep their label.
- One host, one tenant, a local keyfile. Anyone who can use this machine can
  sign in as any persona.
- On Linux the gateway listens on every address, because containers reach the
  host on its outward address. It refuses every peer that is not this machine,
  so the installation is not reachable from another host.
- Podman only. `kodema run` prints a workload's output when the execution
  ends; live output is not shown.
- The [Podman bundle](podman-quickstart.md) (`deploy/podman/install.sh`) is a
  second single-host installation, with a separate identity provider. The
  release smoke test runs on it.
