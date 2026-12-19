# Kodema Quickstart

Go from zero to a local Kodema stack, a project repo, a coding agent, and a governed review/merge on `main`.

## 1. Start the local stack

```sh
kodema up
source ~/.kodema/instances/default/env.sh
```

Starts the local control plane, Git companion, LLM proxy, and Podman runtime with zero Kubernetes setup.

## 2. Bootstrap a project and repo

```sh
kodema init myapp              # pass --no-use to keep your current active project
```

Creates project `myapp`, provisions default repo `myapp` (`main`), and sets the active project (`kodema use`, unless `--no-use`). `main` is protected by default (execution + reviewer approval); pass `--open` for an unprotected `main` while prototyping (upgrade later with `kodema repo protect myapp`).

## 3. Set an LLM provider key

```sh
printf '%s' "$ANTHROPIC_API_KEY" | kodema secret set ANTHROPIC_API_KEY --stdin
# Share across all projects in your tenant (tenant admin only):
printf '%s' "$ANTHROPIC_API_KEY" | kodema secret set ANTHROPIC_API_KEY --stdin --tenant-wide
# Alternatives: OPENAI_API_KEY or OPENCODE_API_KEY (or --value-file <path>)
```

Containers and agents call Kodema's LLM proxy (`/llm/<provider>/*`) and never hold raw provider keys. Project secrets override tenant-wide secrets of the same name.

## 4. Drive work: local agent CLI or MCP harness

**Local agent CLI loop** (`--kind opencode|claude|codex|pi` — read-only Explore; Build uses an admitted producer):

```sh
kodema agent up --kind opencode --model <provider/model>
kodema thread create --title "Add health endpoint"
kodema thread prompt <thread-id> "Plan /healthz tests" --mode plan
# After configuring a coding pipeline (see kodema docs workflows):
kodema thread build <thread-id> "Implement /healthz with tests"
kodema thread post <thread-id> --kind chat "Check edge cases"
kodema thread watch <thread-id> --expand-refs
kodema thread chat <thread-id>            # interactive thread alternative
```

**Connected user harness (MCP PM & Orchestrator):**

```sh
kodema mcp install claude              # or opencode, codex, cursor (--print to preview)
kodema docs install --target agents    # or claude, opencode, all
```

## 5. Scaffold a coding or generic SDLC or review & merge `work/<task-id>` to protected `main`

Generate the Reference SDLC (`coding-build.yaml`, `coding-verify.yaml`, `coding-delivery.yaml`, `implement.yaml`, `verify-and-merge.yaml`, `build-and-publish.yaml`, `README.md`) offline in one command:

```sh
kodema pipeline init                         # writes to .kodema/pipelines/ using active project defaults
kodema pipeline render .kodema/pipelines/verify-and-merge.yaml
kodema pipeline apply .kodema/pipelines
```

For coding Build supply an OpenCode + Git image and follow the generated README. For generic workflows inspect built-in templates offline (`kodema pipeline templates` / `kodema pipeline templates show <ref>`), including `kodema/review-gate@v1` (`resource`, `candidate`, `ref`, `expected_base`) and `kodema/merge-main@v1` (`image`, `branch`/`commit`/`from`, `target_ref`, `rebase`) — running `review` and `merge` in the **same execution** requires no `service/merge-coordinator`:

```yaml
# review-merge.yaml
inputs: [resource_id, repository, candidate, expected_base]
actions:
  - name: review
    uses: kodema/review-gate@v1
    with:
      resource: {from: inputs.resource_id}
      ref: refs/heads/main
      expected_base: {from: inputs.expected_base}
      candidate: {from: inputs.candidate}
  - name: merge
    uses: kodema/merge-main@v1
    with:
      image: <digest-pinned-git-image>
      branch: work/<task-id>
      rebase: true
```

Run the pipeline and approve the waiting review gate:

```sh
kodema run review-merge.yaml --detach --expected-base-from-ref main \
  --input resource_id=git-myapp --input repository=myapp --input candidate=<commit-sha>
kodema inbox
kodema approve <execution-id>
```

## 6. Useful day-1 commands

```sh
kodema status                   # Local stack status and endpoints
kodema agent status             # Local agent process status (offline)
kodema agent logs -f            # Stream local agent logs (offline)
kodema logs <execution-id> -f   # Stream decoded execution container logs
kodema down                     # Stop local stack (add --purge to wipe state & volumes)
```

Next: `kodema docs overview`, `kodema docs pipelines`, `kodema docs agentic-services`.
