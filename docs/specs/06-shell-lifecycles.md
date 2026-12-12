# S06 — Control-plane executions, requests, tasks, and configuration

Source: [Control-plane capabilities](../../KODEMA.md#3-control-plane-capabilities). Owners: P01, P04–P06. AC: 2, 4, 16–18.

## 1. Execution operations

Start accepts an authorized project pipeline or eligible task-free inline YAML and uses immutable admission. The queued execution is the durable dispatch record. Cancellation atomically stops future work and clears authority, then Kernel reconciliation handles stopping/cleanup. Inspection exposes state, actions, recorded outputs/decisions, deadlines, and pending resource/cleanup reasons.

Container output submission targets exact execution/action and expected eligible state. It validates the current execution credential, action kind, declared schema, staging identity, and serialized settlement rules in S02. Custom events can never settle an action.

Shell passes Kernel transitions through transaction ports that couple state to credential clearing, audit, and events. It must not implement another execution state machine or advance on broker delivery.

## 2. Request resolution

An activated request is a running action with fixed subject, assignment and deadline, no workload, and no execution credential. It leaves the execution running and any task open. The inbox is a query over this state, not an independently mutable request entity.

Resolution contains exact execution/action, expected action version, `decision: pass|revise|fail`, optional reviewer `note`, declared response object, and idempotency identity. In one transaction:

1. Validate the current authenticated respondent and owning scope.
2. Validate running execution/action, kind, version, and authoritative time before deadline.
3. For `role/<role>`, require a human currently holding that role. For `service/<id>`, require that exact enabled service.
4. Validate response schema and immutable retry identity.
5. Apply Kernel settlement; record decision, actor/time, output data, receipt, audit/events (and for `pass` on a human-role request, persist an immutable `approval_decisions` row with a `decision_id`; for `revise`, append the feedback note to the owning thread and keep the thread open without escalating to the operator failure inbox).

Pass advances the same execution/workspace after the stop barrier. Revise records a domain revision rejection (`needs_revision`) without operator escalation. Fail keeps the rejected answer inspectable and fails execution; timeout/cancel record no answer. Cancel an active request by cancelling its execution. Duplicate identical authorized retry returns the recorded result; replacements fail.

## 3. Thread model and transitions

Thread content includes title, Markdown description/messages, optional same-project `parent_id`, bounded metadata, `settled_at`/`settled_reason`/`last_activity_at`, optional paired `topic_kind`/`topic_key`, `repository_resource_id`/`work_ref`/`plan_ref`/`summary_ref`, `writer_execution_id`, legacy `thread_archive_refs` (historical settled KV NDJSON pointers; new settlements keep read-only JetStream rooms until 30-day purge instead of writing new KV archives), selected pipeline/inputs, initiating principal, execution history, current execution, and structured handoffs (`thread_handoffs`). Metadata is opaque Userland state; the Shell versions/snapshots/publishes it without interpreting labels or workflow stages.

| Operation | Preconditions | Atomic result |
|---|---|---|
| Create | Current create authority (optional valid same-project `parent_id`) | Open thread, no execution |
| Edit/comment | Content version and authority | Content/message update only (comment projected onto thread room) |
| Select pipeline | Explicit versioned operation and authority | Selection/inputs plus start-authority principal recorded |
| Start/create-and-start | Open thread (or completed stage transitioning pipelines); current authority; an operator-only start also requires a failed current execution; refuses a second concurrent writer (`writes_work_ref: true`) with `version_conflict` naming the active `writer_execution_id` while allowing parallel `writes_work_ref: false` readers; honors `settles_thread` / legacy `completes_thread` | Queued execution snapshot (immutable `WorkOrder`, no automatic JetStream room dump), `writer_execution_id` acquisition for writers, current pointer/history, receipt/events |
| Restart | Open thread; current authority; optional reason/pipeline/inputs | Atomically cancels active execution as `superseded` and queues a fresh replacement execution |
| Ask | Open thread; authorized human or its current execution; expected thread version | Question/assignment + `thread_handoffs` row, waiting state, cancel nonterminal execution (reason `requested`, as an explicit cancel), revoke credential |
| Reply | Matching outstanding question/version and assigned respondent; when a pipeline is selected, initiator still authorized to start | Answer + `thread_handoffs` update, reopen, and (when a pipeline is selected) one fresh queued execution with updated work order; pipeline-less threads reopen with `execution_id: ""` |
| Complete | Open thread; versioned current authority; optional reason | Done/settled (`settled_at`, `settled_reason`; room remains read-only in JetStream for 30 days before sweeper purge) |
| Cancel | Versioned current authority | Cancelled thread and nonterminal execution, credential revocation, `writer_execution_id` cleared guarded by matching ID |
| Current execution succeeds | Thread still open and current pointer matches | Clears `writer_execution_id` (if matching); settles/completes thread if `settles_thread` / `completes_thread` is true, otherwise remains `open` |
| Current execution fails | Thread open | Clears `writer_execution_id` (if matching); remains open for operator follow-up |

States are `open`, `waiting`, `done`, `cancelled`, and `settled`. A waiting thread cannot use ordinary start. Stale replies cannot reopen cancelled/settled work. Edits/comments and conversational room frames (`POST .../frames`) cannot answer requests, start or replace executions, change pipeline selection implicitly, or steer/cancel governed runs.

Disposable conversational **turns** (`queued` -> `running` -> `done | failed | cancelled | expired`) run concurrently alongside governed executions under the [five core primitives](thread-rooted-primitives.md): at most one `running` turn and five `queued` turns per `(thread, service)` lane, claimed in submission order via `turn.claim` with SHA-256 `kodturn.` claim-proof fencing, steered/paused strictly via `turn.control` (`steer`/`pause`), and cancelled individually via `turn.cancel` without affecting sibling turns or executions. A turn never mutates the thread's selected pipeline, inputs, initiator, `current_execution`, `execution_history`, or lifecycle state.

Besides the caller-supplied task version, ask and cancel are bound to the current execution's version, and a reply to the version of the execution it replaces: a concurrent execution commit refuses them with `version_conflict`, nothing is committed, and the caller re-reads the task and retries with the same idempotency key.

A replacement writer execution may be admitted and queued while the predecessor is still nonterminal (via `restart`); it becomes the active writer and dispatches only after **all prior writer workloads are confirmed stopped**, while isolated read-only executions (`writes_work_ref: false`) run in parallel without blocking on writer stop barriers. Reply/stop confirmation may arrive in either order. Use durable predecessor/resource evidence; do not rely on the last NATS message or a lease timeout.

## 4. Handoff semantics

Ask cancels the current execution and discards any staged outputs. It creates a conversation message, not a request action and not approval evidence. Before asking, the workload saves context in a durable external store and references it in the question. Disposable paths and process-local IDs cannot be restoration sources.

Ask refuses a `done` or `cancelled` task with `version_conflict` before it reads the current execution or reaches the commit. A `waiting` task is not refused up front, because it may be a retry of an ask whose response was lost: the commit resolves the receipt first, so an equal idempotency key replays the stored result, and any other ask fails the commit's `open`-state guard with `version_conflict`.

Reply checks current assignment and the initiating principal's current start authority; response authority grants no execution permissions or pipeline choice. Failure to authorize/admit rolls back the reply and state change. One receipt returns the same new execution ID on duplicate retry.

The new execution starts at the first action with new workspace/credential/deadlines and its own decisions. Admitted thread-rooted executions receive an immutable bounded `WorkOrder` (`title`, `description`, `metadata`, `repository_resource_id`, `work_ref`, `work_commit`, `plan_ref`, `plan_revision`, `instruction`, `handoff_answer`, explicit `references`) materialized read-only under `/kodema/thread/` (`title`, `description`, `metadata.json`, `spec.json`) plus bounded handoff messages in `/kodema/thread.json` (≤64 KiB, never an automatic JetStream chat dump). The Userland restoring action loads referenced context; a missing reference fails **that action**, rather than silently starting from incomplete context. Kernel does not understand agent checkpoints.

## 5. Progress and inbox

Task progress combines task state with a rebuildable execution/action view. It cannot maintain a divergent task `running`/`failed` progress field. Only current execution success while open marks done. Older events cannot overwrite waiting/cancelled state or newer work.

Inbox query applies current scope/roles and returns active human-assigned requests, waiting human-assigned tasks, and failed open tasks for authorized operators. Services see only explicitly service-assigned questions/requests. Stable pagination and authoritative state prevent stale events from stranding a request.

## 6. Configuration capabilities

Admin operations manage tenants/projects/memberships, service enablement/roles/credentials, and resource bindings. Binding mutation increments a version and commits audit/event with the metadata change. A binding contains scope, enforcing service, trusted endpoint origins, verifiable operations, reportable events, and bounded metadata. Registration does not provision resources or store service access rules/bytes.

Scope comes from ownership, not caller body assertions. Stored secret management reads expose metadata only. All configuration operations share the router, authorizer, versions, receipts where required, and event pattern.

## 7. Unit scenarios

- **S-REQUEST:** exact assignment, stale version, deadline equality, pass/fail/timeout/cancel races; rejected answers not downstream.
- **S-START:** create does not start; one current execution; atomic create-and-start; duplicate receipt returns one execution.
- **S-HANDOFF:** ask/cancel conflict, staged-output discard, reply rollback on admission/authority failure, reply/stop ordering.
- **S-PROGRESS:** older success ignored; current failure remains open; retry preserves history; waiting/cancelled never overwritten.
- **S-EDIT:** content-version conflict and separation from state/pipeline operations.
- **S-INBOX:** current role removal, explicit service assignment, operator failures, stable pagination.
- **S-CONFIG:** tenant/project mismatch, service Admin rejection, binding version/event, origin validation.

Use fake transaction/authority/admission ports and inspect complete commit units. Real atomicity and API/Kernel composition wait for G2.
