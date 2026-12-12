# S07 — Runtime adapters, materialization, secrets, and logs

Source: [container actions](../../KODEMA.md#container-actions), [files](../../KODEMA.md#environment-and-materialized-files), [secrets](../../KODEMA.md#secret-custody), [model access](../../KODEMA.md#model-and-tool-access), [environments](../../KODEMA.md#execution-environments). Owners: K03, P09, P14–P17. AC: 1, 6, 7, 9, 10, 11.

## 1. Preparation

One `Prepare(action)` materializes an activation snapshot and attaches the execution's existing writable `/workspace`. Immutable files live outside the workspace, are read-only to the workload, and readable by its configured user:

| Path | Data |
|---|---|
| `/kodema/inputs/<key>` | Admitted input string bytes |
| `/kodema/outputs/<action>/<key>` | Earlier succeeded outputs only |
| `/kodema/thread.json` | Bounded admitted thread handoff/message snapshot (no automatic JetStream room dump); absent when thread-free |
| `/kodema/thread/title` | Admitted thread title (UTF-8 text); absent when thread-free |
| `/kodema/thread/description` | Admitted thread description (UTF-8 text); absent when thread-free |
| `/kodema/thread/metadata.json` | Admitted thread metadata (deterministic JSON object, `{}` when empty); absent when thread-free |
| `/kodema/thread/spec.json` | Admitted thread `WorkOrder` / specification JSON (`id`, `title`, `description`, `metadata`, `repository_resource_id`, `work_ref`, `work_commit`, `plan_ref`, `plan_revision`, `instruction`, `handoff_answer`, explicit `references`); absent when thread-free |
| `/kodema/secrets/<NAME>` | Declared activation-time values after policy check |
| `/kodema/secrets/KODEMA_TOKEN` | Current execution credential; only mutable mounted file |
| `/kodema/bin/kodema` | The toolbox: the control plane's own static `kodema` binary, read-only and executable (Podman and Kubernetes) |
| `/kodema/scripts/<path>` | Admitted Git-backed script files (max 64 files, 512 KiB total; `0555` if executable else `0444`), mounted read-only from a content-addressed `0555` host directory on Podman or a dedicated immutable ConfigMap on Kubernetes, and appended to `PATH` strictly after `/kodema/bin` |
| `/kodema/outputs/<this action>/` | Writable and initially empty, only when the action declares outputs; never read by the Control Plane |
| `$KODEMA_CA_FILE` | Optional installation CA bundle mounted read-only at `/etc/kodema/ca/ca.crt` on both Podman and Kubernetes |

Do not append newlines or reinterpret strings. Apply explicit file modes/ownership and path confinement; defend traversal, symlinks, name collisions, and partial preparation. Preparation failure prevents start. Secret material and mounts are not copied into the shared workspace or log output. Workspace disappearance is a failure, not permission to create a replacement.

Reserved environment: `KODEMA_URL`, `KODEMA_EXECUTION`, `KODEMA_ACTION`, and optional `KODEMA_THREAD`. When configured models or LLM proxy providers are enabled for the execution's scope, activation also injects unshadowable `KODEMA_LLM_<NORMALIZED_PROVIDER>_BASE_URL` for every enabled provider (for example `KODEMA_LLM_OPENAI_BASE_URL=<KODEMA_URL>/llm/openai/v1`, `KODEMA_LLM_ANTHROPIC_BASE_URL=<KODEMA_URL>/llm/anthropic`, `KODEMA_LLM_OPENCODE_BASE_URL=<KODEMA_URL>/llm/opencode/v1`, and custom providers); when a CA bundle is configured, `KODEMA_CA_FILE` names its path on either container runtime so `NODE_EXTRA_CA_CERTS`, `SSL_CERT_FILE`, `CURL_CA_BUNDLE`, and `GIT_SSL_CAINFO` can trust private/local TLS directly. When the installation configures a workload Git URL (`KODEMA_WORKLOAD_GIT_URL`; in production `{tenant}` stands for the execution's tenant), the adapter exposes it as `KODEMA_GIT_URL` and adds `GIT_CONFIG_COUNT` with `GIT_CONFIG_KEY_<n>`/`GIT_CONFIG_VALUE_<n>` pairs that set, for that origin only, `credential.<origin>.helper` first to the empty string, which resets the helper list so no helper of the image is asked for or keeps the execution credential, then to `/kodema/bin/kodema git credential` restricted to that origin, sets `safe.directory` to `/workspace` (for non-root images on Kubernetes PVCs where `/workspace` is owned by UID `0`), and, with a CA bundle, `http.<origin>.sslCAInfo` to its path. A pipeline's own `GIT_CONFIG_COUNT`, `GIT_CONFIG_KEY_<n>` and `GIT_CONFIG_VALUE_<n>` entries are dropped when this configuration is present. Merge pipeline/action literal environment with action precedence, then reserved context. Thread-free runs omit thread context. Context values never replace credential validation.

## 2. Script and process behavior

Replace the container entrypoint with a fail-fast script using the image's shell/tools. No tracing by default and no Kodema process that supervises the commands: the Engine renders the script unchanged and knows nothing of the toolbox. Nonzero command exits stop subsequent commands under the documented shell semantics; do not assume a nonportable shell feature exists. Preserve command bytes/order and test quoting/multiline behavior.

The container runtimes start the script through one shared launcher owned by the workspace contract (`workspace.Entrypoint`), identical on Podman and Kubernetes, with `WorkingDir` always set to `/workspace`. The image's shell is the container's first process and runs, in order:

1. the Engine's script, in `/workspace`, with `/kodema/bin` (when the toolbox is mounted) and `/kodema/scripts` (only when admitted `scripts:` are mounted, always strictly after `/kodema/bin`) appended to the image's own `PATH` (never replacing it, and never leading with an empty element);
2. only when the action declares outputs and the script exited zero, `/kodema/bin/kodema output push`, replacing the shell.

The exit status is the script's when it failed and the push's otherwise, so a refused submission fails the action through the ordinary exit-status rule. An action that declares no outputs runs step 1 alone. The Process adapter mounts no toolbox and runs the script as before.

`kodema output push` reads regular files directly inside `/kodema/outputs/$KODEMA_ACTION`, in name order. The file name is the output key and the content the value, with exactly one trailing line feed removed; an empty file is the empty string. It refuses more than eight entries, links, special files, subdirectories, invalid UTF-8 and oversized values before any request. With no file it exits zero and sends nothing. Otherwise it reads the execution for its action ID and version, submits one map with an idempotency key derived from the execution, the action and the values, and on `version_conflict` reads again and retries with the same key, a bounded number of times. Validation of keys and values stays with the operation (S02 §4).

The toolbox is the binary the control plane itself runs, so its version is the installation's. Podman bind-mounts one installation copy read-only; Kubernetes copies it from the control plane's image, pinned by digest, with an init container into a volume the workload mounts read-only. That init container runs no pipeline command, holds no execution credential and mounts neither the workspace nor the activation files, and its termination is never stop evidence for the workload.

On Kubernetes the chart supplies `KODEMA_TOOLBOX_IMAGE=<image.repository>@<image.digest>` in `production` (strictly digest-pinned); in the non-production `test` profile, when `image.digest` is empty, the chart and Kubernetes adapter allow a well-formed `repository:tag` toolbox reference (`AllowUnpinnedToolbox`) while still enforcing digest pinning for every workload image and for any toolbox reference that carries `@`. Use a multi-architecture index if tenant nodes have different architectures. The installer mounts only its pod-local toolbox volume. The workload mounts it read-only, with a separate memory-backed volume limited to 1 MiB for its own outputs. The chart derives the Git endpoint from the per-tenant Git Service when enabled; `config.workloadGitURL` overrides it.

Runtime exit zero is success, nonzero failure. Outputs/custom observations are optional. Images may contain an external agent and ordinary build tools; they need no Kodema software. The Control Plane does not clone Git or inspect container filesystems for outputs.

## 3. Adapter matrix and container-runtime parity

| Adapter | Environment | Required implementation |
|---|---|---|
| Process | Development | Explicit process executor/observer, host temp resources, process-group stop, log streams; no isolation claim |
| Podman | Test | Pinned containers, stable labels/IDs, retained workspace volume, isolated secret mount, exit/stop evidence |
| Kubernetes | Test, Production | Native Jobs, restart policy preventing replay, no automatic command retries, tenant namespace/limits/network isolation, retained workspace volume |

All implement one workload contract: capabilities, `Prepare`, `Start`, `Observe`, `Logs`, `Stop`, `Remove`, `RefreshCredential`. Requests never invoke a special runtime adapter. Each adapter documents evidence needed to confirm stop under transport loss, object deletion, node disconnect, and controller restart. Kubernetes Job deletion alone cannot prove the process stopped; uncertainty remains visible and blocks handoff.

Persist workload/resource identity before effect, observe after crash, and retry launch only on affirmative nonexecution evidence. Idempotent deletion must not collapse absent-object evidence into confirmed stop. Credential refresh updates the mounted file without restarting the command and is recoverable after a lost update response.

### Container-runtime parity and state ownership

Podman and Kubernetes are sibling container runtimes and **MUST** share one container-runtime core rather than reimplementing separate state machines:

- **No local disk state machines:** PostgreSQL and the runtime backend are the sole durable lifecycle authorities. Container adapters **MUST NOT** maintain local disk retention markers, preparation mini-databases, start-attempt markers requiring directory scans, or unbounded removal tombstones. Where Podman uses the host filesystem because libpod lacks a ConfigMap/Secret object, host storage is limited strictly to the read-only activation mount, a separate `0700`-confined host secrets parent directory whose `0755` child is bind-mounted read-only at `/kodema/secrets` (preserving host confinement while allowing non-root container users to read `0444` secret files per §1), and optional shared read-only CA/toolbox files.
- **Aligned observation semantics:** An absent container or Job reports `absent`—never inferred `never_started` from missing local markers. A created container whose start state is not confirmed reports `unknown` conservatively; `Stop` may confirm termination of a `created` Podman container via non-forced removal (`DELETE` without force, which libpod refuses if the container started concurrently).
- **Shared container assembly and enforcement:** Both runtimes share one activation snapshot/digest builder, final environment builder, canonical CA bundle mount path (`/etc/kodema/ca/ca.crt`), `WorkingDir: /workspace`, launcher entrypoint, page-level log redaction and cursor encoding, ref-counted keyed locking, and workspace-ownership checks across `Prepare`, `Start`, `Observe`, `Stop`, and `Remove`.
- **Shared fresh-only workspace provisioning:** Composition uses one generic fresh-only workspace provisioning decorator guarded by persisted execution activation, parameterized by the backend's volume/claim creation call. When a tenant-scoped claim template is configured (Kubernetes), the decorator also enforces durable tenant ownership before provisioning; single-host Podman installations carry no per-tenant namespace or `kodema.dev/tenant` label boundary.
- **Driver-specific scope only:** Only backend object models (K8s `ConfigMap`/`Secret`/`PVC`/`Job` vs. Podman bind mounts/volumes/containers), stop barriers (`SuspendJob` + pod termination vs. `StopContainer` + cgroup stop), and multi-tenant network isolation differ between drivers.

## 4. Secret custody and key providers

Public secret management (`secret.write`, `secret.metadata.read`, `secret.metadata.list`, `secret.delete`) supports both project scope (`/api/v1/projects/{project}/secrets...`) and tenant-wide scope (`/api/v1/secrets...`, via `--tenant-wide` in the CLI). Tenant-scoped writes and deletes strictly require tenant `RoleAdmin`, while project-scoped mutations allow project Engineers/Admins. The `secrets` table retains `(id, tenant_id, nullable project_id, name, ciphertext, wrapped_key, key_ref, created_at, updated_at)`, unique per scope. Writes replace current values; deletion removes. Management reads return metadata, not plaintext.

Envelope encryption authenticates installation and scoped identity as associated data. C02 freezes the exact byte encoding, cryptographic suite, key-wrapping contract, and key-version handling with tamper tests. Tenant derivation keys use Control Plane-only encrypted storage separate from workload-declared secrets.

At activation, authorize each declared name against the server's workload secret-name policy (`Config.SecretRules` / `KODEMA_SECRET_RULES_FILE`) and resolve the current project value (with internal tenant-wide fallback only when no project row exists). Workload name policy is deny-by-default when unconfigured and `production` accepts exact secret names only (refusing wildcard `allow_all` rules); local `kodema up` stacks configure a tenant-scoped `allow_all` rule by default (overridable via `--allow-project-secrets` / `--allow-secret`) while continuing to block `KODEMA_TOKEN`, nonexistent secrets, and other scopes. Missing/denied/unreadable values fail preparation, and a missing value or a policy denial names the specific secret without revealing allowed rule names or secret material. Mounted values stay fixed for the workload; later writes affect later activations only. Requests resolve none. Gateway/proxy use upstream secrets inside the Control Plane on demand.

External coding harnesses (`OpenCode`, `Claude Code`, `Codex`, `Pi`) stream native provider protocols through `/llm/{provider}/{upstream_path...}` (`POST /llm/anthropic/v1/messages`, `POST /llm/openai/v1/responses`, `POST /llm/openai/v1/chat/completions`, `POST /llm/opencode/v1/chat/completions`, or custom OpenAI-compatible providers) without ever mounting raw `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `OPENCODE_API_KEY`, or custom provider keys into the workload container. Secret names owned by configured LLM proxy providers are strictly excluded from workload secret materialization even when local workload secret rules include `allow_all`. Container workloads present `/kodema/secrets/KODEMA_TOKEN` via `Authorization: Bearer <token>` or `x-api-key: <token>` against the injected `KODEMA_LLM_<PROVIDER>_BASE_URL`; independent harness services (`kodsvc.`) attribute proxy calls either to an active assigned request (`X-Kodema-Execution` + `X-Kodema-Action`) or to a claimed running conversational turn (`X-Kodema-Turn` + `X-Kodema-Turn-Claim`, verified against the turn's SHA-256 claim proof). Before opening any upstream connection, the Control Plane verifies the active principal/turn/action deadline and atomic cross-replica `budget_reservations`, strips both `Authorization` and `x-api-key`, resolves the configured provider secret through the gateway secret policy, refuses HTTP redirects, flushes SSE `text/event-stream` chunks immediately, and attributes usage to `model_usage` (`thread_id`, nullable `turn_id` or `execution_id`); turn/execution cancellation or deadline expiry terminates in-flight streams.

Key adapters: ephemeral for development, keyfile for test, and one explicitly selected AWS/GCP/Scaleway cloud KMS in production. Preflight refuses a key reference outside the declared key adapter family, including an explicit development reference, and from C-ADAPTER r17 it validates the AWS and GCP provider grammars: an AWS reference is `aws-kms:arn:<partition>:kms:<region>:<account>:key/<key-id>`, `aws-kms:arn:<partition>:kms:<region>:<account>:alias/<alias-name>` or `aws-kms:alias/<alias-name>` (the alias form needs an explicit configured region, and an ARN whose region disagrees with that configuration fails before credential acquisition), and a GCP reference is `gcp-kms:projects/<project>/locations/<location>/keyRings/<ring>/cryptoKeys/<key>`. Bare AWS ids, incomplete GCP key rings, `cryptoKeyVersions` references, traversal, escapes, query strings and fragments are refused. References are not normalized or rewritten into a different persisted identity, and an alias reassignment is not KEK rotation. The `scw-kms` structural grammar stays reserved as r16 and is unchanged here. Production requires TLS on the broker (`tls://` without userinfo or a fragment) and `sslmode=verify-full` on all four PostgreSQL DSNs (runtime, controller, publisher, auth). Bootstrap database/KMS access is installation configuration, not recursive use of the secret store. Fake provider clients prove adapter behavior before G2; actual provider compatibility is qualified later.

### BUD-01

**Reserve exactly what was checked.** The model gateway and streaming proxy MUST use the same reservation rule before contacting a provider. An execution call counts against its applicable action, execution and thread limits. A conversational call counts against its turn and thread limits. The thread window (default 30 days) includes both kinds, including prior attempts.

1. Compute one proposed hold. Use the server's positive token estimate or, if absent, 1,024 tokens. For a cost limit, pin the model and applicable price rates, price the estimated input and output (use the higher rate for unclassified tokens), and round the hold up to integer microdollars. Missing pricing refuses the call with `unsupported_capability`.
2. In a single transaction across replicas, check **each** applicable scope and dimension: `recorded usage + active holds + proposed hold ≤ limit`. Include outstanding holds even if their start falls outside the rolling window. An exact fit is allowed. On any excess, create no hold, return `429 budget_exceeded` and record the refusal. Otherwise persist exactly that hold before dispatch. No database transaction spans provider I/O.
3. Release a hold on proven non-dispatch. While streaming, renew it before lease expiry. If renewal fails, stop forwarding. After possible dispatch, cancellation, a missing usage trailer or lease expiry is not proof of zero spend. Atomically replace the hold with reported usage or an attributed uncertain charge of at least the held amount. Reconcile late usage against the same call ID and pinned rates; never count both the hold and its replacement or charge the call twice.

This limits **reservations**, not provider invoices. Record actual usage even when it exceeds the estimate. Refuse further calls against an exhausted limit. Only claim a hard spending cap when the provider enforces a bound covering all billable usage.

## 5. Logs and cleanup

Runtime exposes stdout/stderr chunks with stable stream identity and offsets/sequence information. The Control Plane retains bounded logs and publishes live chunks; broker failure cannot block workload observation/progression. Readers have scope checks, bounded pagination/ranges, and explicit truncation/retention behavior.

No automatic command tracing or credential logging. Test configured redaction of known credential/secret values, but do not claim arbitrary workload output can always be sanitized; workload logs are authorized sensitive data. Raw model/tool content is separately opt-in.

Cleanup tracks owned resource IDs, attempts, last error, and next retry/blocked reason. Terminal outcome is immutable even if cleanup is pending. Stop confirmation precedes safe workspace release; request waits keep workspace resources, while task handoffs clean up the cancelled execution.

## 6. Unit and delayed real proof

Before G2, use temporary files and fake process/Podman/Kubernetes/KMS clients. Test generated scripts/manifests/API requests, failure classification, mount snapshots, renewal recovery, path confinement, declared-secret resolution, logs/backpressure, and stop/cleanup schedules. Unit tests do not start `sh`, Git, containers, or cloud services.

After G2, run the same behavior fixtures through real Process/Podman/Kubernetes adapters. Confirm file permissions, shared workspace through request/controller restart, no replay, actual termination, token replacement, tenant network separation, and lost-resource behavior. Real keyfile/cloud envelope round trips and provider errors also require later evidence.
