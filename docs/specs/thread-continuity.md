# Thread continuity

Use the [wire contract](thread-continuity-contract.md) for fields and fixtures and the [acceptance matrix](11-verification.md#thread-continuity) for required proof.

## Decision

After Alice disconnects, Bob can inspect her published change and give another authorized agent one instruction. The latest successful execution might be a verifier. The live branch might contain an **unpublished** push. Neither is a safe checkpoint.

The [thread](thread-rooted-primitives.md) owns the published revision. Each execution freezes its starting point in one [WorkOrder](03-admission.md#work-order). Control verifies Git observations and decides whether to publish. Git owns objects, access rules, atomic ref writes, retention and the receive journal. The Engine orders container and request actions. Reconstruct work from these durable facts after losing the worktree, container, session or credential.

### TC-01

**Intent and authority travel separately.** Discuss writes a message. Explore admits read-only turns. Build is one authorized `thread.start` or `thread.create_and_start` with `intent: build`. Never infer it from a mention, metadata, input/output spelling, selected stage or `writes_work_ref` (default true). Creating a thread alone needs no Git, pipeline or compute.

| Command | Selection and authority |
|---|---|
| Fresh Build | Current actor needs unconditional start and applicable create/selection grants; record that actor as `started_by` and next initiator even for the same pipeline. Explicit eligible pipeline, else project coding default. Fresh inputs plus definition defaults only. No implicit cancellation. |
| Explicit `stage` / `delivery` | Named stored pipeline on a bound thread; consume the recorded candidate. Verification, review and delivery never change the project default. Apply [THR-01](06-shell-lifecycles.md#thr-01) even when a reader finishes last. |
| No intent | Use the explicit or selected generic pipeline. Generic create-and-start requires an explicit pipeline. Never consult coding defaults. A coding definition requires explicit intent or a bound continuation. A generic stage on a bound thread cannot write its reserved ref, publish or complete it. |
| `thread.restart` | Requires start, cancel and applicable selection authority. Explicit intent selects afresh as above. With no new selection, repeat the interrupted coding selection, hash, ordinary inputs, intent and effective policy, allowing explicit replacement instruction/references. Record current starter; `reason` is cancellation audit only. Atomically supersede only the observed current run; dispatch a writer after **all** predecessor writers stop. |
| Operator-only `thread.start` | Failed current execution only. Retry that exact selection, intent, instruction, references, inputs, hash and effective policy with fresh admission and operator attribution; no overrides or default lookup. Recheck the failure and current grants. Conditional retry authority never suffices for Build or a reply's initiator. |
| Standalone, inline, push or topic | Preserve existing selection and receipts; no coding admission, thread bindings or producer declaration. A trigger's source ref is never a writable thread binding. |

Selection uses `thread.select_pipeline` authority whenever selecting or overriding pipeline/inputs. Apply [current start and selection grants](../../internal/control/authorize/contract_operations.go) (human Admin/Engineer or scoped Engineer service for unconditional starts). Fixed service requests use assigned-request authority, distinct from `agent.invoke` for human-initiated Explore. Verify service enablement, actor access and scope again after a harness change. Each consumer authenticates for its own reads and effects.

Fresh Builds and explicit or resumed stages guard the same pipeline version, YAML hash and fixed producer at commit. Only a fresh selection that used project defaults depends on their version. Changing defaults cannot redirect or invalidate a continuation.

**Bound reply.** In [ask](06-shell-lifecycles.md#4-handoff-semantics), persist the interrupted [Continuation](thread-continuity-contract.md#snapshot) in `question_selection`. Bind the current work tuple at ask, including any publication since admission. If idle, bind the explicit selection and definition then, or explicit absence. Never search history. Cancel/revoke as today.

Before a coding `ask` can interrupt a writer or bind a writer continuation, fence its work ref against receives as in [TC-04](#tc-04). Check the live tip against the **current** committed expectation, including absence. An unresolved receive, unavailable fence or unmatched tip must leave the thread open, with no question, cancellation, revocation or receipt. Report `revision_drift` on a confirmed mismatch; disclose observations only to an authorized caller. Hold the fence through the handoff transaction, rechecking the work tuple and writer. If ask wins, a queued receive must reverify the now-cancelled producer and fail. If the push wins, settle it first or stop the writer and explicitly repair while still open. Never require a repair inside `waiting`.

`thread.reply` accepts only the existing question ID/version, answer and thread/version under the current assignment. Recheck the **bound initiator's** unconditional start, pipeline, agent and repository access, definition hash and work fence. Re-resolve `thread.*` from one fresh admission (including a new target observation when requested); do not submit resolved server values as caller inputs. Preserve ordinary values including empty strings and already resolved legacy `auto`. Use original explicit instruction → answer → description, keep `handoff_answer` separate, append question references after bound references.

On failure, including revocation, drift, changed definition or overflow, leave the question waiting with no answer or execution. Success commits answer, reopen, one new execution under the initiator, receipt and events together. Without a selection, reopen only (`execution_id` absent on wire). New workspace, credentials, deadlines and first action; same stop barriers. A planned request instead retains the execution and workspace.

### TC-02

**One admission, one pin.** Follow [CMD-01](04-persistence.md#cmd-01) before dependency resolution. Resolve the [selection and binding](thread-continuity-contract.md#selection) using current authority. On first Build allocate `refs/heads/work/<thread_id>`; check ownership, namespace, an existing target commit and **confirmed absence** of that work ref. Pin the target once as `base_commit`. Commit binding and admission together. An existing tip is drift, never implicit adoption.

| State | `work_revision` | `work_commit` | `checkout_commit` | Expected Git old tip |
|---|---:|---|---|---|
| Unbound | 0 internally | absent | absent | none |
| Bound, unborn | 0 | absent | B0 | absent |
| Published | 1 | C1 | C1 | C1 |
| After reset to a fresh ref | 1 | C1 | C1 | absent |
| Next publication | 2 | C2 | C2 | C2 |

`base_commit` stays B0 even if the target advances to B1. `expected_base` is a **separate** live target observation B1 at admission when requested. It is neither the checkout nor the work lease. Every writer (including restart, retry and reply) compares the live work tip to the recorded expectation. Readers keep the recorded pin even during drift. Never fall back to HEAD, metadata, old events, cache contents or a previous provider session.

Resolve external facts **before** SQL. In the same scoped transaction check receipt, actor/grant versions, any config used, definition, service, binding, lifecycle, current/writer IDs, predecessor state, work tuple **and revision**, plan revision and snapshot source versions. Rebuild a coherent observation or conflict; never refresh a caller guard. Write snapshot, resolved inputs, history, writer ownership, lifecycle, receipt, audit and outbox atomically. Independent content edits cannot change a work revision. Concurrent first writers cannot both bind.

Explore freezes one context per **frame submission** under the room sequence and work/plan fences. All mentioned services share it. A queued claim or reclaim after C2 still reads C1.

- Bound thread: use the published checkout or its original base at revision zero. Refuse conflicting metadata.
- Before Build: for repository-backed Explore, resolve the project binding and requested branch (otherwise its default) with the invoking human's current Git read authority. Retain the exact commit through admission and store it on the turn. Do not create a work ref, publish or bind the thread. A missing tip or unavailable companion fails admission. Repository-free turns need no Git.
- Claim and reclaim only lease the turn. Workers never resolve a mutable ref or patch context. A plan proposal can update only the selected plan via authorized CAS on the pinned plan **and** work tuple. Preserve FIFO, claim fencing and independent cancellation.

### TC-03

**Two different comparisons protect publication.** Git enforces the exact admitted old tip (including absence), ancestry and actor at the effect. SQL compares the admitted revision as well as SHA, ref and owner at action success. A SHA alone misses C1 → C2 → C1. Neither store can commit the other.

Publication, adoption and reset derive the event pin and any repair receipt from the same revision change as the thread write. Guard the observed plan revision and plan ref together through commit. A lost commit reply leaves the outcome uncertain; it does not prove rollback.

1. Reserve the producer expectation at admission. Use the [managed push protocol](thread-continuity-contract.md#managed-push) for a new candidate. Before SQL, Control requires a live matching retained commit, strict descent from the admitted checkout, an **applied** update linked to this producer, and any supplied summary validated in the same project. An output, pre-receive permission, observed tip or custom event alone proves none of this.
2. Use one publication plan at **both** success boundaries below. Derive tenant/project and thread from the persisted execution, with a narrow transaction grant, never a general controller thread write. Recheck binding, work revision/commit/ref and absence bit, active writer, exact admitted mapping, execution/action identity, versions, attempt, eligible state, current authority/assignment, proof identity, staged values and `now < deadline`. Competing cancellation, timeout, restart or repair cannot leave partial success.
3. Commit success, promoted outputs, ordinary progression, applicable receipt/transition identity, new commit, revision +1, producer, replacement summary (clear if omitted), audit and durable event **together**. Release a terminal writer only by matching ID. Later failure, `revise`, cancellation or cleanup never rolls back a publication. The original WorkOrder stays immutable.

| Path | First success | Duplicate or refusal |
|---|---|---|
| Container via `Engine.Commit` adapter | Runtime-confirmed exit zero and exact staged output promotion. Output PUT has its own staging receipt only. | Replay the committed transition without Git. Permanent invalid publication fails the action (`runtime`, reason `invalid_publication`), discards staging and blocks successors. |
| Fixed `service/<id>` via `Store.Resolve` | Authorized first `pass` and validated response on that active request. No running container required. | Authorized identical retry returns the recorded result. Invalid `pass` returns an error, no answer, receipt or advancement; service may correct before deadline or `fail`. |

No publication on failed/staged-only output, `fail`, `revise`, timeout, supersession, human decision or reader success. **No-op:** only an already published SHA equal to the admitted and live populated tip, with no push or summary, may settle unchanged. Validate the retained pin and owner; no revision, provenance, summary or publication event change. Returning the base on an unborn ref is not a publication and fails validation.

On proof lag, retry observation with bounded backoff until cancellation or deadline; retain runtime stop/result evidence, never rerun a command. Service clients retry the unchanged resolution. A crash after Git but before SQL leaves the old revision readable. Only recovery of the **same still-eligible success** with complete evidence may finish settlement. Otherwise surface drift on the next writer. Late reports never resurrect a writer. A committed reply, admission or settlement survives a lost response and subsequent Git outage.

### TC-04

**Recovery is a separate human decision.** [Adopt or reset](thread-continuity-contract.md#repair) only on an open, bound, unpurged thread, with no writer, unresolved receive or unconfirmed predecessor stop. Require human project Admin or Engineer with current start/selection and Git read/write authority. Reobserve under Git receive serialization, preserve the observed object if present, then check the supplied observation and every SQL fence. Keep the managed refs fenced against receives through this decision; no network calls inside SQL. A changed observation or lost fence fails closed.

- **Adopt** the exact verified live commit, including a first publication after a crash. A human may explicitly accept divergent history. Increment work revision once, clear summary and producer IDs, and record human provenance. Absence cannot be adopted.
- **Reset** by rotating to `refs/heads/work/recovery.<32 lowercase hex>` (server-generated, unique, authorized, expected absent). Keep the recorded checkout, revision, producer and summary. Set `work_ref_unborn=true` and retire the old ref from managed writes. Preserve it and its observed SHA in the recovery lineage; never delete, overwrite or push on reset. The next real publication creates the new ref from the recorded checkout. This also works for a deleted ref and at revision zero.

Both increment lifecycle once and atomically write the binding change, audit, event and receipt. The changed ref and lifecycle fence pre-reset requests even at the same work revision. A lost response replays the original ref; unused provisional protections can expire only after reconciliation. Neither operation grants approval, manufactures action success or settles a thread.

### TC-05

**Evidence names its subject.** Project [checks and feedback](thread-continuity-contract.md#evidence) from committed facts. In the same execution a successor must explicitly consume the succeeded producer's output to test/review C2 rather than its admission pin C1. Advisory reader reports and human passes in readers cannot authorize `git.ref.update`. Keep protected review in a governed writer. Block obsolete candidate passes even with `allow_stale`; this flag acknowledges only a moved target on a still-current, authorized pass. It never rewrites the subject or relaxes Git policy.

Apply [S05's actor and decision matrix](05-identity-authorization.md#4-verification-protocol) to the exact operation, resource ID, target ref, expected base and candidate. Check the coding subject's published revision at resolution and again at verification, including implicit and cross-execution decisions. Require current assignment, role, scope, expiry and revocation checks as applicable, with no fallback on an invalid explicit decision. Only the configured [disjoint equivalent-rebase exception](09-userland.md#git-01) permits a different applied pair after Git verifies the reviewed pair, equivalence and the same actor for the actual effect. Preserve both pairs and verification IDs; never transfer test results.

Resolve [ADM-01](03-admission.md#adm-01) once, then enforce eligibility: Build, intermediate stages and readers must stay open. Only designated delivery success with current ownership and the [completion barrier](06-shell-lifecycles.md#3-thread-model-and-transitions), or authorized explicit completion, enters `done`. At **both immediate and deferred** automatic completion, atomically compare the delivery's admitted repository binding/version, target, work ref, unborn bit, work revision and commit to the current tuple as well as checking the current ID, state, success and effective policy. Adoption or ref rotation invalidates the old delivery even if the current execution ID or candidate SHA did not change. Keep that historical success; require a fresh eligible delivery or explicit completion.

`revise` leaves work open with `needs_revision`; `fail` retains operator handling. Keep idle settlement, cancellation and purge rules. A different pipeline may reopen unpurged `done`; `settled` also allows the same pipeline. Reopen retains the published pin.

## Compatibility

Historical turn snapshots remain readable. Workers may use a stored checkout; a repository turn without a recorded commit must be resubmitted. Older callers must omit `pinned_context` on claim.

Existing projects start without coding defaults. Preserve admitted snapshots, receipt fingerprints and results, event cursors, waiting selections and effective completion flags. An older unbound question without `question_selection` can recover the interrupted execution's selection. An explicitly empty selection stays empty. A missing selection on a bound thread is a conflict.

Only the first Build on an unbound, non-topic thread may bind. Never backfill a pin from metadata, inputs, partial rows, topic refs, branch tips or successful runs. Preserve a partial binding or occupied initial ref and start a new thread with explicit context. Coding work requires an authorized Git companion, managed writes and retained commits; generic pipelines can still run without Git.
