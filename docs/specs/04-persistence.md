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
| Admission/start | Current authority/version, exact snapshot, queued execution and actions, task update, receipt, audit/events |
| Kernel transition | Expected versions, state/output promotion or discard, effect intent, token revocation where required, audit/events |
| Request activation | Stop evidence, resolved subject/assignment/deadline, running state, token clearing, `action.requested` |
| Request resolve | Current assignment authority, live state/version/deadline, response validation, decision/actor/time, settlement/outputs, receipt/events |
| Task ask | Task version/open state, question/assignee, waiting state, active execution cancellation, token clearing, receipt/events |
| Task reply | Question/task version, assigned responder, current initiator start authority, answer/open, one queued execution/new snapshot, receipt/events |
| Task cancel | Task lifecycle/version, execution cancellation and token clearing, receipt/events |
| Token issue/rotate/revoke | Eligible principal state, nonce/expiry replacement/clearing, audit/events; delivery follows commit |
| Binding/config mutation | Admin/current authority, expected version, metadata change, audit/event |
| Verified report | Current service/binding, verification linkage, source-ID/content dedupe, causation and event |
| Thread frame + turn admission | Current authority (`agent.invoke` for mentions), enabled project service with `capabilities: ["agent"]`, durable `thread_deliveries` intent, per-`(thread,service)` FIFO queued `turns` rows (cap 5 queued), idempotent frame retry receipt |
| Turn lifecycle (`claim`/`heartbeat`/`complete`/`fail`/`cancel`/`control`) | Partial unique `turns_running_lane`, SHA-256 `kodturn.` claim proof fencing, lease/deadline checks, compact `tool_summaries` (≤8 KiB), `thread_deliveries` reply intent, independent of thread lifecycle/executions |
| Push selection/result | Unique `(pipeline_id, event_id)` receipt, first definition/service/input selection, derived `topic_kind`/`topic_key` and frozen `thread_id` (from `threads_open_topic` for feature branches), terminal result or recoverable transient state |

External registry/KMS/runtime/NATS/Git calls cannot be held inside these transactions. Internal transition callbacks may use only already-available data and transaction-local reads. Authorization-sensitive records/versions must be checked at the commit boundary; a previously calculated allow is not durable permission.

C02 defines a consistent lock order for affected task/execution/action/authority/receipt records and tests deadlock/conflict behavior. Kernel settlement and Shell operations share the same action serialization; separate locks in independent repositories are insufficient.

## 3. Optimistic versions and retries

State transitions compare expected versions. Task content has its own optimistic version; content edits cannot implicitly advance lifecycle, replace execution, or answer a question. A stale state command returns a stable conflict result without partial changes.

Receipt identity is `(tenant, project, principal, operation, caller key)` with explicit handling of tenant-scoped operations. Equal normalized request content returns the original result; changed content returns an idempotency conflict. Normalization is for operation content identity, never the exact-YAML execution hash. C01/C03 freeze treatment of JSON ordering, omitted/default values, and binary content.

Authenticate and recheck applicable current authority before exposing a receipt result. This does not repeat the effect. Authorization and verification themselves are never satisfied from cached receipts. Request-specific duplicate handling may return a previously committed answer to an authorized retry despite now-terminal state; it cannot accept a replacement or authorize another effect.

Receipts survive until project deletion; tenant-level operations need a documented equivalent lifecycle. A crash after commit/before response must converge on the same result, including execution ID. No partial answer without admission and no admitted execution without the corresponding task update/receipt.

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
