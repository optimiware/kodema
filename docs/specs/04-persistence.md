# S04 — Persistence, atomicity, and idempotency

Source: [core model](../../KODEMA.md#core-model), [tasks](../../KODEMA.md#tasks-and-role-inbox), [events](../../KODEMA.md#events-and-operations), [operations](../../KODEMA.md#public-operations). Owners: P07, P12, P13 and consuming capabilities. AC: 3, 4, 7, 12, 17, 18.

## 1. Relational model

Use ordinary SQL and explicit transactions. The following are record families, not a target table count; C02 freezes migrations, foreign keys, indexes, and transaction ports.

| Family | Required facts |
|---|---|
| Tenants/projects/memberships | Relational ownership, current human roles, versions; tenant encrypted derivation key |
| Services | Tenant/project scope, enabled state, roles excluding Admin, explicit `capabilities` (e.g. `["agent"]` for conversational agent invocation), nullable current nonce/expiry |
| Resource bindings | Stable ID, scope, enforcing service, trusted origins, allowed operations/events, version, metadata |
| Pipelines | Stable ID, project-unique name, current exact YAML, version |
| Executions | Scope, optional `thread_id`/pipeline links, initiating principal, exact YAML/hash/snapshot, state/version, nonce/expiry, workspace/effect references |
| Actions & approval decisions | Execution+ordered index+slug+kind, state/version, timeout/deadline, immutable request subject/assignment, outputs/staging, decision metadata (`pass|revise|fail`), and cross-execution `approval_decisions` records (`decision_id`) |
| Threads (`threads`, `thread_messages`, `thread_handoffs`) | Content/metadata version, lifecycle version, optional `parent_id`, `settled_at`/`settled_reason`/`last_activity_at`, optional paired `topic_kind`/`topic_key` (scoped partial unique open-topic index `threads_open_topic`), `repository_resource_id`/`work_ref`/`plan_ref`/`summary_ref`, `writer_execution_id`, legacy `thread_archive_refs` (historical KV NDJSON archive pointers; no new archives created), selected pipeline/inputs/initiator, current execution, structured handoffs (`thread_handoffs`), legacy/projected message author/time/refs (renamed from `tasks` in migration `0012`, extended in migrations `0013`–`0014`) |
| Disposable turns & deliveries (`turns`, `thread_deliveries`, `budget_reservations`) | Scoped disposable read-only conversational agent turns (`mode: chat|plan`, per-`(thread,service)` FIFO queue with partial unique running lane `turns_running_lane`, SHA-256 claim token hash, lease/deadline/steer fields), PostgreSQL-first short-lived room publication intents (`thread_deliveries`, cleared on JetStream ack), and persistent cross-replica LLM spend reservations (`budget_reservations`) alongside `model_usage` (`thread_id`, nullable `turn_id`, no cascading FK so cost history survives turn purge) |
| Immutable KV (`kv_objects`) | Project-scoped, write-once SHA-256 content-addressed payloads (`kv:sha256:<64-hex>`, up to 16 MiB) for handoff artifacts, intentional plans/summaries, and legacy historical transcripts/archives |
| Events/audit | Stable IDs, ownership, subject/version, source/causation, committed publication intent |
| Receipts | Scoped operation/key, content fingerprint, selected snapshot where applicable, durable result |
| Verification | Calling service, actor identity, execution/action, binding/resource/operation/subject, requested approval and result |
| Secrets | Exact fields in KODEMA.md; current encrypted value and scope-unique name (project-scoped or tenant-wide) |
| Resources/cleanup | Stable identities, durable intents, observation evidence, pending reason/attempt bookkeeping |

Requests stay action rows (with immutable passed decisions recorded in `approval_decisions`). Artifacts stay output values or bounded project-scoped `kv_objects` (for intentional handoff artifacts, plans, and summaries, plus read-only legacy historical transcripts/archives; conversational agent turns store compact redacted `tool_summaries` ≤8 KiB on turn replies and settled rooms remain in JetStream until 30-day purge without creating KV chat transcripts or KV room archives). Queued executions are dispatch records; no separate start-intent lifecycle. Git journals, access rules, and large external registry artifacts remain owned outside the factory database.

Ownership and queryable states are relational. JSON may store snapshots, output objects, metadata, and bounded envelopes. Composite foreign keys/uniqueness enforce tenant/project ownership so an ID from another scope cannot be attached accidentally.

## 2. Transaction boundaries

| Commit unit | Atomic contents and checks |
|---|---|
| Admission/start | Current authority/version, exact snapshot including [ADM-01](03-admission.md#adm-01), queued execution and actions, [thread ownership](06-shell-lifecycles.md#thr-01) and history, receipt, audit/events |
| Kernel transition | Expected versions, state/output promotion or discard, effect intent, token revocation where required, audit/events |
| Request activation | Stop evidence, resolved subject/assignment/deadline, running state, token clearing, `action.requested` |
| Request resolve | Current assignment authority, live state/version/deadline, response validation, decision/actor/time, settlement/outputs, receipt/events |
| Thread ask | Open thread/version, question/assignee, bound selection or explicit absence, waiting state, current nonterminal execution cancellation and credential clearing, receipt/events |
| Thread reply | Question/thread version, assigned responder, answer/open, receipt/events; only for a bound pipeline: current initiator start authority, admission checks and one queued execution/new snapshot |
| Thread cancel | Thread lifecycle/version, handoff closure, cancellation and token clearing for all nonterminal executions, decision revocation, receipt/events |
| Token issue/rotate/revoke | Eligible principal state, nonce/expiry replacement/clearing, audit/events; delivery follows commit |
| Binding/config mutation | Admin/current authority, expected version, metadata change, audit/event |
| Verified report | Current service/binding, verification linkage, source-ID/content dedupe, causation and event |
| Thread frame + turn admission | Current authority (`agent.invoke` for mentions), enabled project service with `capabilities: ["agent"]`, durable `thread_deliveries` intent, per-`(thread,service)` FIFO queued `turns` rows (cap 5 queued), idempotent frame retry receipt |
| Turn lifecycle (`claim`/`heartbeat`/`complete`/`fail`/`cancel`/`control`) | Partial unique `turns_running_lane`, SHA-256 `kodturn.` claim proof fencing, lease/deadline checks, compact `tool_summaries` (≤8 KiB), `thread_deliveries` reply intent, independent of thread lifecycle/executions |
| Push selection/result | Unique `(pipeline_id, event_id)` receipt, first definition/service/input selection, derived `topic_kind`/`topic_key` and frozen `thread_id` (from `threads_open_topic` for feature branches), terminal result or recoverable transient state |
| Proposed coding continuity | [Pin and first admission](thread-continuity.md#tc-02) together; [publish](thread-continuity.md#tc-03) in the container transition or service resolution transaction; [repair](thread-continuity.md#tc-04) by separately authorized CAS. Use the [tuple](thread-continuity-contract.md#snapshot) and [upgrade rules](thread-continuity.md#rollout). |

External registry/KMS/runtime/NATS/Git calls cannot be held inside these transactions. Internal transition callbacks may use only already-available data and transaction-local reads. Authorization-sensitive records/versions must be checked at the commit boundary; a previously calculated allow is not durable permission.

C02 defines a consistent lock order for affected task/execution/action/authority/receipt records and tests deadlock/conflict behavior. Kernel settlement and Shell operations share the same action serialization; separate locks in independent repositories are insufficient.

## 3. Optimistic versions and retries

State transitions compare expected versions. Task content has its own optimistic version; content edits cannot implicitly advance lifecycle, replace execution, or answer a question. A stale state command returns a stable conflict result without partial changes.

### CMD-01

**Recover a committed result before attempting new admission.** REST and MCP use the same order for receipt-bearing commands, including `pipeline.start`, `thread.start`, `thread.restart`, `thread.create_and_start` and `thread.reply`:

1. Authenticate, establish the owning scope, validate the envelope and typed command, and check the caller's current authority to receive the operation result. Revocation still applies. Never replay an authorization or verification check.
2. Look up `(tenant, project or absent, principal, operation, caller key)`. Compare the fingerprint of the **caller’s command** including route-derived target, supplied inputs and expected version, before applying mutable defaults or resolving dependencies. JSON object order and whitespace do not matter. Preserve distinctions the schema makes between omission and explicit values; compare byte fields exactly. The admitted YAML hash is a different fact.
3. **Committed hit:** return the original durable result, including execution ID, or `changed_idempotency_content` on mismatch. Do not recheck first-use conditions such as “still waiting” or “current execution failed”, re-resolve images, or emit another domain transition. A credential issuance/rotation replay returns metadata only, never a token.
4. **Miss:** validate fresh-work preconditions, resolve dependencies outside the transaction, then recheck receipt, authority and versions at commit. Concurrent misses must converge on one winner. If preparation fails while a competing attempt commits, check for that winner before returning the preparation error. An unfinished push selection follows [S08](08-operations-events.md#4-push-processor), not the committed-hit path.

Receipts survive until project deletion; tenant-level operations need an equivalent lifecycle. A failed optimistic check that committed nothing does not consume the key. If the response was lost, retry the original command unchanged before deciding whether to submit new work. Optional live fields may disappear (for example, a resolved `thread.ask` question ID); a replay must never substitute a later question's ID.

## 4. PostgreSQL isolation

- Runtime uses a non-owner role without RLS bypass. Force RLS on scoped tables.
- Scope is established transaction-locally from verified caller context and reset by transaction completion; pool reuse cannot leak prior scope.
- Queries are parameterized. Project authority is checked in addition to tenant RLS.
- Constraints defend cross-tenant/project references, unique action order/names, valid state shape, and nonce/expiry pair consistency.
- Migrations are reviewed sequential changes with one P13 owner; never rewrite an applied migration.
- Outbox/event writes share the business transaction. Broker publication is a separate retrying reader.

The memory adapter implements one shared atomic unit with version/conflict/rollback semantics, not unrelated per-capability maps with independent locks. It is a development adapter and conformance fixture, not evidence of PostgreSQL RLS or isolation behavior.

## 5. Verification split

Before G2: SQL/query/argument/transaction ordering tests through a narrow database seam; rollback and conflict injection; migration/static constraint inspection; memory conformance; adversarial cross-scope command cases. SQL mocks must assert required behavior, not every incidental query spelling.

After G2: execute all migrations on real PostgreSQL; use the actual runtime role; test RLS, pooled-connection scope, constraints, commit rollback, concurrent settle/output/reply/cancel races, crash-after-commit receipts, and event atomicity. Mock success is never reported as database proof.
