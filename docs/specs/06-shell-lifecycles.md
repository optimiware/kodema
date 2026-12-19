# S06 — Control-plane executions, requests, threads, and configuration

Source: [Control-plane capabilities](../../KODEMA.md#3-control-plane-capabilities). Owners: P01, P04–P06. AC: 2, 4, 16–18, 21.

## 1. Execution operations

Start accepts an authorized project pipeline or eligible task-free inline YAML and uses immutable admission. The queued execution is the durable dispatch record. Cancellation atomically stops future work and clears authority, then Kernel reconciliation handles stopping/cleanup. Inspection exposes state, actions, recorded outputs/decisions, deadlines, and pending resource/cleanup reasons.

Container output submission targets exact execution/action and expected eligible state. It validates the current execution credential, action kind, declared schema, staging identity, and serialized settlement rules in S02. Custom events can never settle an action.

Shell passes Kernel transitions through transaction ports that couple state to credential clearing, audit, and events. It must not implement another execution state machine or advance on broker delivery.

## 2. Request resolution

An activated request is a running action with fixed subject, assignment and deadline, no workload, and no execution credential. It leaves the execution running and any task open. The inbox is a query over this state, not an independently mutable request entity.

Resolution contains exact execution/action, expected action version, `decision: pass|revise|fail`, optional reviewer `note`, declared response object, and idempotency identity. After [receipt lookup](04-persistence.md#cmd-01), apply a fresh resolution in one transaction:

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
| Select pipeline | Open; selection authority and expected version; no nonterminal current execution | Record selection, inputs and initiating principal together |
| Start/create-and-start | Open; current authority; operator-only start requires a failed current execution | Queue immutable snapshot, apply [THR-01](#thr-01), append history, receipt/events |
| Start another stage | Unpurged `done` with a different pipeline, or unpurged `settled`; same start and selection checks | Reopen and clear settlement markers in the start transaction |
| Restart | Open; restart, start, cancellation and applicable selection authority | Use the same admission as start. Supersede the active writer or current execution and queue its replacement atomically. The optional reason is audit text. |
| Ask | Open; authorized human or current writer; expected thread version | Bind question, assignment and selection; enter `waiting`, cancel current nonterminal execution (`requested`), revoke its credential |
| Reply | Waiting; matching question/version, assigned respondent; for bound work, initiator still authorized to start | Record answer and reopen; queue exactly one fresh execution for bound work, otherwise omit `execution_id` (empty Go value) |
| Complete | Open; versioned current authority; completion barrier below | Enter `done` with optional reason |
| Cancel | Open or waiting; versioned current authority | Enter `cancelled`, close any question, revoke decisions, cancel all nonterminal executions and revoke their credentials; clear only the matching writer |
| Current execution succeeds | Open, current ID matches, [effective policy](03-admission.md#adm-01) true and completion barrier satisfied; coding work requires [current delivery](thread-continuity.md#tc-05) | Enter `done`; otherwise do not complete |
| Current execution fails | Open | Remain open; operator follow-up except for `needs_revision` |
| Idle settlement | Open for 30 days since last substantive activity; no active executions, turns, handoffs or pending deliveries | Enter `settled` |
| Room purge | Still closed 30 days after `settled_at`; same settlement generation | Mark purged and remove disposable room data per [retention](../../KODEMA.md#thread-rooted-runs-and-disposable-agent-turns); never reopen |

`done`, `settled` and `cancelled` close the room to new input and record `settled_at` and `settled_reason`. A stale purge must not delete a reopened room. While `waiting`, only reply or cancellation may settle the handoff. Edits, comments and room frames cannot answer a request, start or replace executions, change pipeline selection implicitly, or steer/cancel governed runs.

**Completion barrier:** neither manual completion nor success may close a thread with a nonterminal execution, queued/running turn or open handoff. Refuse manual completion with `version_conflict`; defer automatic completion and recheck the current ID, success and policy when the barrier clears. A turn finishing is never itself evidence of execution success.

Disposable conversational **turns** (`queued` -> `running` -> `done | failed | cancelled | expired`) run concurrently alongside governed executions under the [five core primitives](thread-rooted-primitives.md): at most one `running` turn and five `queued` turns per `(thread, service)` lane, claimed in submission order via `turn.claim` with SHA-256 `kodturn.` claim-proof fencing, steered/paused strictly via `turn.control` (`steer`/`pause`), and cancelled individually via `turn.cancel` without affecting sibling turns or executions. A turn never mutates the thread's selected pipeline, inputs, initiator, `current_execution`, `execution_history`, or lifecycle state.

In addition to the caller-supplied lifecycle version, guard ask against the current execution's version, reply against the interrupted execution's version, and cancel against every affected nonterminal execution's version. Cancel and Complete both pin the observed current execution and writer. An operator retry also pins the failed execution's thread owner and the thread's current execution ID. A competing commit yields `version_conflict` with no partial changes. Re-read the thread before retrying.

### THR-01

**Keep the current execution and its selection together.** The current execution owns thread progress. The writer ID serializes writers. Execution history records every admission. These three facts serve different purposes.

- A writer (`writes_work_ref: true`, the default) becomes current and acquires `writer_execution_id` in its admission transaction. A second ordinary writer start fails with `version_conflict` naming the active writer. Only explicit restart may supersede that writer.
- A reader (`writes_work_ref: false`) can be current when started alone. An ordinary reader start alongside a nonterminal current execution is a parallel admission. Record its own snapshot, inputs, principal, results and history. It **MUST NOT** replace the current ID, writer ID, selected pipeline, inputs, initiator or effective settlement policy. A new writer may become current alongside a reader. Finishing a reader never promotes it from history.
- Check ownership and execution state in the same transaction as admission. If the observed owner changes before commit, return `version_conflict` rather than silently turning a parallel start into a stage change.
- On every terminal transition, clear the writer ID only if it still matches. Queuing a replacement does not prove stop: dispatch the next writer only after **all prior writer workloads are confirmed stopped**. Readers do not wait on that barrier.

## 4. Handoff semantics

Ask cancels the current nonterminal execution, if any, and discards its staged outputs. It creates a conversation message, not a request action and not approval evidence. Before asking, the workload saves context in a durable external store and references it in the question. Disposable paths and process-local IDs cannot be restoration sources.

Apply [CMD-01](04-persistence.md#cmd-01) before fresh-state checks. A committed ask can replay while waiting and a committed reply can replay after reopening. On a receipt miss, ask requires `open` and reply requires `waiting` with the exact question and assignment. A wrong-state command cannot reach admission.

Bind the handoff to the interrupted execution's selection (pipeline ID, exact YAML hash, ordinary inputs, binding sources, initiating principal and effective settlement policy). If there is no interrupted execution, bind the explicit thread selection and definition at ask time, or record that no pipeline was selected. Do not infer a selection from the most recent history entry.

Reply checks current assignment; response authority grants no execution permissions or pipeline choice. For a bound pipeline, recheck the initiator's current start authority and run fresh admission with the bound inputs and updated conversation. Pin the checked definition version at commit. A different YAML hash yields `version_conflict`, not silent substitution. On failure leave the question outstanding and commit no answer or execution. Restore the selected definition before retrying, or cancel and start new work. An identical authorized retry of a committed reply returns the same result even after the pipeline changes.

The new execution starts at the first action with new workspace/credential/deadlines and its own decisions. [Materialize](07-runtime-secrets.md#1-preparation) thread content, the admitted `work_order.json` when present and bounded handoff messages in `/kodema/thread.json` (≤64 KiB, never an automatic JetStream chat dump). The Userland restoring action loads referenced context; a missing reference fails **that action**, rather than silently starting from incomplete context. Kernel does not understand agent checkpoints.

For coding runs, use [TC-01](thread-continuity.md#tc-01) to bind ordinary inputs separately from server-derived values and recheck the original initiator on reply. [TC-05](thread-continuity.md#tc-05) restricts automatic completion to eligible delivery.

## 5. Progress and inbox

Thread progress combines thread state with a rebuildable execution/action view. It cannot maintain a divergent thread `running`/`failed` progress field. Only the current execution can cause automatic completion. Older events cannot overwrite waiting/cancelled state or newer work.

Inbox queries apply current scope/roles and return active human-assigned requests, waiting human-assigned threads, and open threads whose current execution failed (except `needs_revision`) for authorized operators. Services see only explicitly service-assigned questions/requests. Stable pagination and authoritative state prevent stale events from stranding a request.

## 6. Configuration capabilities

Admin operations manage tenants/projects/memberships, service enablement/roles/credentials, and resource bindings. Binding mutation increments a version and commits audit/event with the metadata change. A binding contains scope, enforcing service, trusted endpoint origins, verifiable operations, reportable events, and bounded metadata. Registration does not provision resources or store service access rules/bytes.

Scope comes from ownership, not caller body assertions. Stored secret management reads expose metadata only. All configuration operations share the router, authorizer, versions, receipts where required, and event pattern.

## 7. Unit scenarios

- **S-REQUEST:** exact assignment, stale version, deadline equality, pass/revise/fail/timeout/cancel races; rejected answers not downstream; only `revise` appends revision feedback and suppresses failure escalation.
- **S-START:** create does not start; one current execution despite parallel readers; atomic create-and-start; duplicate receipt returns one execution.
- **S-HANDOFF:** ask/cancel conflict, staged-output discard, reply rollback on admission/authority failure, reply/stop ordering.
- **S-PROGRESS:** older success ignored; current failure remains open; retry preserves history; waiting/cancelled never overwritten.
- **S-EDIT:** content-version conflict and separation from state/pipeline operations.
- **S-INBOX:** current role removal, explicit service assignment, operator failures, stable pagination.
- **S-CONFIG:** tenant/project mismatch, service Admin rejection, binding version/event, origin validation.

Use fake transaction/authority/admission ports and inspect complete commit units. Real atomicity and API/Kernel composition wait for G2.
