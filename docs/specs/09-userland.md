# S09 — Apps, Git, agents, and optional capabilities

Source: [Apps and workloads](../../KODEMA.md#4-apps-workloads-and-software-delivery). Owners: P10, P11, P22–P27. AC: 5, 8, 10, 14, 20.

## 1. Public client and CLI

`client` depends on public DTOs, not internal domain packages. It supports caller-supplied idempotency keys, expected versions, context cancellation, bounded responses, consistent errors, and current credential sourcing. Never automatically retry an ambiguous mutation with a new key.

The client commands of `kodema` expose served operations, pipeline apply, inspect/watch, thread/turn/request commands, login, `kodema service create|update --capability` and `kodema agent up` (explicitly provisioning `capabilities: ["agent"]` for new harness services and diagnosing missing `"agent"` capability on existing services without altering unrelated roles or permissions), `kodema thread prompt`/`chat` (grouped multi-agent mentions sent once with stable retry ID, actual room reply retrieval including delayed delivery, stream reconnect with `after_seq` + `turn.list` reconciliation, ambiguity rejection on multi-mention `/steer`/`/pause`, and targeted `/cancel`), the Git credential helper, and `output push` (S07 §2). They are linked into the one `kodema` binary and keep the Apps import boundary of S01 §3: `internal/apps/cli` reaches the product only through `client` and the public schema. CLI logic accepts injected client/session/filesystem/output ports for unit tests. Human sessions and mounted execution tokens are separate sources; service automation uses its own service credential.

`kodema git credential <get|store|erase>` speaks Git's credential-helper protocol: Git passes the operation as the argument and the request attributes (`protocol`, `host`, `path`) on standard input; a URL argument replaces that request. Helper requests are restricted to registered trusted Git origins/paths; `store` and `erase` do nothing; a refusal is an empty answer, so Git falls through to its next helper; credentials are absent from diagnostics.

Dispatch is by command name. A name the control plane owns (`serve`, `up`, `down`, `status`, `git serve`, `git hook`, `git provision-tenant`, `git provision-repository`, `auth`, `services`, `sandbox serve`, `migrate`, `bootstrap-admin`, and native container-run `agent --thread ...`) never reads the client configuration or a human session; `agent up|status|logs|down` and every other name is a client command (using unified `cli.ResolveAuthPrecedence`: explicit flags > mounted execution token > `KODEMA_TOKEN` > ambient `KODEMA_CREDENTIAL_FILE` vs human session) and never opens a store or a listener. `server` remains accepted for `serve`.

## 2. Independent Git service

`kodema git serve` owns Git binaries, smart HTTP, provisioning, hooks, access rules, storage, durable receive journal, reporting, retention and backups. Its code cannot import Shell/Kernel or access the factory DB/tenant keys. It authenticates as a service and uses public verification/report/query contracts.

Configuration is flags with environment defaults. Required: `--tenant` (`KODEMA_GIT_TENANT`), `--storage-root` (`KODEMA_GIT_STORAGE_ROOT`), `--journal-dir` (`KODEMA_GIT_JOURNAL_DIR`), `--base-url` (`KODEMA_BASE_URL`), `--credential-file` (`KODEMA_CREDENTIAL_FILE`). Optional: `--listen` (`KODEMA_GIT_LISTEN`, default `127.0.0.1:8081`), `--timeout` (`KODEMA_GIT_TIMEOUT`), repeatable `--resource repository=resource-id`. There is no `--policy` flag or `KODEMA_GIT_POLICY`: the access policy is the committed `conf/git.conf` of the tenant's `admin` repository. Native Git runs in an isolated environment: inherited `GIT_*` variables are dropped and global/system configuration is disabled.

Smart HTTP verifies actor and applies read rules. The managed `pre-receive` hook verifies every exact ref update of the whole push batch immediately before acceptance (no `update` hook is installed); after-the-fact webhooks are insufficient. Tenant workers and durable volumes are isolated; execution containers never mount repository storage. Repositories may bind their registered resource identity through `option resource = <resource-id>` in `admin/conf/git.conf` (with on-demand bare-repository and hook initialization on first authenticated access, without restarting `git serve`), or through startup `--resource` pins and `kodema git provision-repository`.

`POST /_kodema/repositories/export-scripts` (authenticated with the same constant-time `provisionToken` boundary as `POST /_kodema/repositories`) serves admission-time resolution (`resolve_only: true`) and activation-time export (`resolve_only: false`) for Git-backed `scripts:` mounts. It authorizes the caller identity for read (`R`) against committed `admin/conf/git.conf` within the tenant (refusing `admin`, cross-tenant requests, and unauthorized callers with `403`), resolves refs to exact 40-hex commit SHAs using bare-repository `git` plumbing (`rev-parse`, `ls-tree`, `cat-file`, with no working-tree checkout), discovers `bin/` -> `scripts/` -> `.kodema/bin/` -> executable regular root files (ignoring dotfiles) when `path` is omitted, and refuses symlinks (`120000`), gitlinks (`160000`), `.git` segments, top-level `kodema` filenames, more than 64 files, or more than 512 KiB of unpacked content before reading blob bodies.

`POST /_kodema/repositories/export-template` (sharing the exact same constant-time `provisionToken` boundary and `admin/conf/git.conf` read `R` check) serves compile-time `uses: git://` template reads using bare-repository `git` plumbing (`show-ref`, `rev-parse`, `ls-tree`, `cat-file`) with `--` separators and no working-tree checkout. It requires an explicit actor identity, refuses `admin`, cross-tenant requests, unauthorized callers (`403`), ambiguous short refs, symlinks (`120000`), gitlinks (`160000`), trees/non-blobs, `.git` segments, non-`.yaml`/`.yml` paths, missing files (`404`), and files exceeding 64 KiB before reading blob bodies, and returns the exact lowercase 40-hex resolved commit SHA alongside base64-encoded template bytes.

### Native Git minimum version

`git serve` requires Git **2.44.0** or newer. It probes the exact executable it will serve and run hooks with (`git --version`) at startup, before installing hooks, creating the journal or opening a listener, and refuses a missing, failed or unparsable probe. 2.44.0 is the first release that carries `rev-parse --show-ref-format` ([v2.44.0 `builtin/rev-parse.c`](https://github.com/git/git/blob/v2.44.0/builtin/rev-parse.c)); the option is absent from 2.43.0 ([v2.43.0 `builtin/rev-parse.c`](https://github.com/git/git/blob/v2.43.0/builtin/rev-parse.c)), and tenant and repository provisioning both use it to verify the files ref backend of the repositories they publish. Vendor suffixes such as `2.44.0.windows.1` and `2.45.1 (Apple Git-155)` are accepted; the numeric major/minor/patch components decide the comparison.

### Tenant provisioning

`kodema git provision-tenant --tenant <id> --storage-root <dir> --journal-dir <dir>` creates the tenant's trusted `admin` repository. It runs independently of `git serve`, requires the same Git minimum, and probes the executor before any filesystem effect. It builds the repository in a private sibling staging directory with the files ref backend, `main` HEAD, managed `pre-receive`/`post-receive` hooks (no `update` hook) and exactly one parentless commit whose `conf/git.conf` is `repo admin` / `RW = @admin`; the receive-journal directory is prepared empty. The complete, flushed directory is published by one same-filesystem rename.

Provisioning is idempotent and never repairs. A missing admin repository or trusted ref means "not provisioned"; an existing valid repository is validated and preserved byte-for-byte (`Created=false`), while an existing empty, damaged, symlinked or foreign-hook destination is refused without reseeding. A failure before publication leaves no canonical repository; a failure after publication reports uncertainty and keeps the repository, and a retry validates it. The committed repository, not a marker file or local store, is the durable provisioning state. The tenant directory is made private (0700) to the provisioning user; run the Git worker as that user.

Decision 31(a) records the multi-role limit of the initial `RW = @admin` policy: because evaluation is ordered first-match-wins, a human holding admin plus another role can still be locked out of the policy ref when an earlier rule denies that other role.

### Rule evaluator

Rules live in tenant `admin/conf/git.conf`. Repository names are tenant-relative. Principals are current scoped roles, `@execution`, `@service` (matching only enabled service principals explicitly scoped to the repository's owning tenant and project; never matching disabled services, tenant-scoped services, other projects/tenants, or the `admin` repository), `@all`, or explicit service IDs.

| Permission | Effect |
|---|---|
| `R` | Read |
| `RW` | Create or fast-forward ref |
| `RW+` | Also rewind/delete |
| `-` | Deny |

Evaluate in order: first ref/principal match whose permission covers the attempt allows; matching deny refuses; no match refuses. Ref-less rule covers all refs; other refs match exactly or by prefix only when ending `/`. No regex or implicit Admin bypass.

`option resource = <resource-id>` binds the repository stanza to its registered Kodema resource identity (required for every non-`admin` stanza without a static `--resource` pin, refusing duplicate `option resource` lines in the same stanza and refusing any mismatch against a static `--resource` pin).

`option approve.<ref> = <role>` additionally requires human approval matching `git.ref.update`, resource, exact `ref`, `expected_base` (treat `""` and Git's all-zero null OID equivalently for unborn ref creation), and `candidate`. Apply the [actor/evidence matrix](05-identity-authorization.md#4-verification-protocol). A service needs both a covering write rule and a valid explicit `-o kodema.decision_id=<id>` tied to its active assignment. The default `@service` work-branch grant does not grant default-branch access. Humans cannot directly update guarded refs. Changes to `admin` apply on the next attempt.

Provision defaults follow KODEMA.md: append-only Admin `admin` history; repository provisioning seeds an initial empty root commit on the default branch by default (opt out via `init: false` / `--empty`) and commits `option resource = <resource-id>`, repository read for `@all`, work-branch `RW+` for `@admin`, `@engineer`, `@execution`, and `@service`, and default-branch `RW` for `@execution` with `reviewer` approval and `disjoint` rebase (`policy: "governed"`). The optional `policy: "open"` (`--open`) preset grants `@admin`, `@engineer`, and `@execution` default-branch `RW` without approval gates for rapid prototyping; Admins can upgrade branches to governed protection via `repository.protect` (`POST /_kodema/repositories/protect`) or add declarative per-ref grants via `repository.grant` (`POST /_kodema/repositories/grant`) atomically under the tenant lock.

### Receive/recovery sequence

1. Verify current actor and effect, evaluate current rules and required approval.
2. Persist intent with stable source-event ID, effect verification ID and [protected-update evidence](#git-01) when applicable; never the forwarded credential.
3. Atomically update only if current ref equals expected base; require fast-forward unless `RW+`.
4. Observe Git result and durably record acceptance.
5. Report verified `git.ref.updated`; retry report with identical identity/content.

Uncertain mutation is reconciled from repository/journal evidence before any retry. A failed response is not permission to push again. Serialization is service-owned; Kodema has no cross-store transaction. Retain commits referenced by retained executions and their approval evidence. Use durable references, including retention refs, rather than relying on event delivery.

For [managed work refs](thread-continuity-contract.md#managed-push), both container and assigned-service producers restore the recorded SHA, use the admitted exact lease and require an applied report. A push can succeed before [publication](thread-continuity.md#tc-03); preserve unrecorded work through [explicit repair](thread-continuity.md#tc-04).

The [managed push client](../../internal/apps/kit/gitwork/push.go) uses the exact old tip, including absence after reset. Only the expected creation or fast-forward for the exact source and destination confirms a client update. A successful exit with “up to date” is insufficient. Publication separately requires the [applied report](thread-continuity.md#tc-03).

### GIT-01

**Explain a protected update from its accepted report.** The Git service MUST journal intent and the evidence below before mutation, then record the observed result before reporting. Keep the evidence reachable by the report's stable source-event ID for the report's retention period, including after journal compaction.

| Question | Evidence |
|---|---|
| What was reviewed? | Resource, ref, reviewed base and candidate, required role, approval verification ID and its matched request or explicit decision ID |
| What landed? | Actual old and new OIDs, effect verification ID, observed ref result |
| Why was it allowed? | Actor, committed `admin` policy revision, exact-match or disjoint mode, and the equivalence result for a rebase |
| What was tested? | References to candidate-bound checks when available; otherwise record that evidence is absent |

For an exact match one verification can serve both purposes. For a [disjoint rebase](../../KODEMA.md#git-access-rules), verify the reviewed pair, prove equivalence locally, then verify the **same actor** for the actual pair. Preserve both verification IDs. The `git.ref.updated` report uses the **effect** verification ID and actual pair; it must never claim the reviewer saw the rebased commit. A retry after acceptance repeats only the report with the original identity and content.

Patch equivalence does not establish test equivalence. If delivery policy requires a passing check on the final candidate, a check on the pre-rebase candidate alone cannot satisfy it. Display-only request fields and a workload's `test_result` string cannot establish independent verification.

Unit seams include native-command executor, verification/report client, durable journal storage, ref observer and clock. Test rules, compare-and-swap intent, journal crash boundaries, reporting-only retry, retention, and no credential persistence using fakes. Actual Git protocol/hooks/ref atomicity require I03 after G2.

## 3. Agents and durable sessions

Container and service producers restore the selected plan, published summary, explicit KV references and review reports from the same WorkOrder. Check project, key, size and digest before using bytes. A missing or mismatched report stops restoration. The container context labels review attachments `review_report` and keeps the associated decision in `feedback_data`. Opaque question pointers stay inert.

External harnesses run as ordinary container commands. Native `kodema agent` adds planning/decomposition, tools, review/validation, Git operations, knowledge/Markdown skills, and usage/outcome/session records. No agent gets extra authority or a private execution engine.

P24 defines versioned external checkpoint references and restoration errors. Disposable conversational agent turns claim work via `turn.claim`, attribute LLM proxy calls via `X-Kodema-Turn` + `X-Kodema-Turn-Claim`, and submit bounded replies plus compact redacted `tool_summaries` (≤8 KiB) via `turn.complete` (never writing KV chat transcripts or KV room archives; `kv_objects` stores intentional artifacts, plans, and summaries, while legacy historical transcript pointers remain readable). Native agent checkpoint files live in Userland-controlled storage. P25 uses fake model/tool/client/checkpoint ports before integration; provider protocol/version and resource bounds freeze in C03.

Planned decisions use declared requests. For unplanned input: save durable context → ask with references → exit/cancelled execution → assigned reply → fresh execution → restore from thread snapshot. No live agent process is preserved across waits. Missing context fails the restoring action. Neither session history nor implicit approval carries over.

Raw model/tool content is off by default; authorized opt-in retention starts at seven days. Always record attributable usage/outcomes without leaking credentials. Deterministic model fixtures gate correctness; live model quality is separate qualification.

## 4. Independent service examples

Email/webhook/timer adapters call public APIs with stable keys. Request responders combine current-request scans, retained events, and new notifications; no missed earlier event may strand an assignment. Services answer only their explicit service-ID assignments.

A merge coordinator owns durable per-repository/ref serialization and uncertain-effect recovery. A broadcast/reservation is neither exclusive proof nor approval. Do not release an uncertain operation solely on lease expiry; reconcile it. Responses describe observed merge/rebase results and cannot satisfy human-role review. Factory database access and command-over-NATS remain forbidden.

## 5. Optional Shell gateways

Model gateway and external MCP proxy are Shell capabilities calling the same authorizer. Resolve upstream credentials internally on use; never return them to callers. Model forwarding implements the frozen OpenAI-compatible subset and streaming `/llm/{provider}/*` proxy (supporting `kodex.` workloads, `X-Kodema-Execution` + `X-Kodema-Action` requests, and `X-Kodema-Turn` + `X-Kodema-Turn-Claim` disposable turns), allowlists, request/token bounds, atomic cross-replica `budget_reservations`, cancellation, streaming limits, and usage attribution. MCP proxy enforces configured upstream servers/tools under current caller authority.

The Kodema MCP edge exposes Kodema operations; the external proxy invokes outside tools. Neither is an engine or required for plain pipelines. Unit-test protocol errors, denied models/tools, scope, credential redaction, usage, upstream failure and stream cancellation through fake transports.

## 6. Delivery recipes and artifacts

Artifacts are strings referencing external registry bytes. There is **no artifact table, registration API, catalog package, or Shell artifact owner**. Build publishes bytes first, then submits a digest-pinned declared output; lost output response retries the same value without rebuilding. OCI indexes represent multi-platform images.

Recipes test the exact candidate/image they claim, pass digest forward, write a deploy-repository work-branch candidate, request approval of exact ref/base/candidate, and integrate that protected update. Later action/GitOps rollout verifies readiness. Split build/promotion to retry promotion without rebuild; rollback is a new promotion of an older digest, not automatic data rollback.

P27 validates examples with parser fixtures/static expectations in isolation. End-to-end publication, testing, promotion and readiness proofs wait for I06/Q01. An output proves submission attribution, not independently confirmed publication or healthy deployment.
