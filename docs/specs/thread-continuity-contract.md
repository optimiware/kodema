# Thread continuity — implementation contract

**WorkOrder v2 · API v1.** [Decision and invariants](thread-continuity.md) · [verification](11-verification.md#thread-continuity). Names below are JSON/YAML spellings. `?` means omittable, not nullable. Reject unknown/duplicate fields, wrong types, invalid UTF-8, unpaired surrogates and NUL. Preserve exact text bytes, including newlines; reject overflow, never clip a value.

| Type | Wire rule |
|---|---|
| `ID`, `Key`, `Action` | `[A-Za-z0-9_-]{1,128}`; `[a-z][a-z0-9_-]{0,63}`; lowercase kebab-case starting with a letter, ≤64 bytes, no doubled/trailing hyphen |
| `Revision`, `Version`, `Time` | JSON nonnegative integer ≤2⁵³−1 (reject exhaustion, never wrap); version strictly positive; RFC3339 UTC string |
| `OID`, `Tip` | Full nonzero lowercase `[0-9a-f]{40}` or `[0-9a-f]{64}` of the repository's object format; verify commit type. `Tip` also accepts `""` for confirmed absence. Only Git protocol adapters translate null OIDs. |
| `Ref`, `Repository` | Literal `refs/heads/` + [ValidBranchName](../../api/repository.go), also valid under `git check-ref-format`; no short refs, normalization, revision syntax or symbolic alias. Tenant-relative `ValidRepositoryName` (≤128 bytes), excluding admin, `.git` segments and URLs. |
| `KV`, `References` | `kv:sha256:` + 64 lowercase hex. At ingress accept [ParseKVRef](../../api/kv.go) key/URI forms without whitespace; normalize to key after fingerprinting. Run references: ordered array of ≤16 KV pointers, ≤512 bytes each before normalization. `[]` explicitly clears on replacement. Message and question pointers retain their [opaque limits](../../api/thread_ops.go); see handoff below. |

## Selection

Use [api.Request / Result](../../api/types.go) and [existing routes](../../api/routes.go). REST supplies path IDs; MCP includes them in `input`. These mutations require `idempotency_key` (1–128 `[A-Za-z0-9._:-]`). Envelope `expected_version` is the required lifecycle version on start, restart, ask, reply and repair, never a work or content revision. Create-and-start has no lifecycle precondition: preserve both omission and the existing Go envelope's `expected_version: null` as the same absent value for decoding and receipt identity. This exception never applies to a candidate guard in `input`. Start, restart and create-and-start accept these fields:

| Field | Type and meaning |
|---|---|
| `intent?` | `build`, `stage` or `delivery` per [TC-01](thread-continuity.md#tc-01); create-and-start allows `build` or omission for a generic pipeline |
| `instruction?`, `references?` | Nonblank string ≤48 KiB and `References`. A fresh Build uses instruction else description (require nonblank result); no previous run fallback. Other runs can omit both. Never derive intent from these fields. |
| `pipeline_id?`, `inputs?`, `completes_thread?` | Existing ID, map of Key → string, boolean. ID optional on coding create-and-start. Explicit `stage`/`delivery` require ID. Reject an ineligible effective completion value, never silently coerce it. |
| `repository_resource_id?`, `target_ref?` | ID and Ref, first Build only. No caller clone path or work ref. On a bound thread reject either field, even if equal. |
| `agent_service_id?` | ID, Build only, assertion of the selected pipeline's **fixed** service producer. Switch harness via one-shot `pipeline_id`; no dynamic assignee substitution. |
| `expected_work_commit?`, `expected_work_revision?` | Independently present `Tip` and `Revision`. Omitted = no client comparison; `""` asserts **no published candidate**, not absent branch. `0` is significant. Compare both if supplied. Clients observing a candidate send both to detect ABA; SHA-only compares value only. Unbound compares as `("",0)`. Server CAS always includes revision. |

Use presence-aware decoding, including `""`, `0`, `false` and `[]`; no `null` shortcut. A no-intent coding restart preserves absent overrides; changing pipeline, inputs or policy requires explicit intent. Only guards may accompany an operator retry. Generic runs may snapshot explicit instruction/references without coding opt-in; reject coding selectors or guards in a generic context. [CMD-01](04-persistence.md#cmd-01) fingerprints submitted fields, list order, presence and route IDs before normalization/selection. Authenticate and authorize result visibility on every retry. A committed hit needs no live pin/config lookup; recheck a concurrent winner after failed preparation. No key consumed on rollback.

| Operation | REST under `/api/v1/projects/{project}/coding-defaults` | Input besides `project_id: ID` | Result |
|---|---|---|---|
| `project.coding_defaults.read` | GET | none | `CodingDefaultsResult` |
| `project.coding_defaults.set` | PUT | `coding_defaults: CodingDefaults` | same |
| `project.coding_defaults.clear` | DELETE | none | same, defaults absent |

`CodingDefaultsResult` = `project_id: ID`, `coding_defaults_version: Version` (initial 1), `coding_defaults?: CodingDefaults`. Both project list paths expose the tuple when set; the dedicated read always returns the version, including after clear. Project operational read; write only by a human Admin in project scope, independent of tenant rename. Set replaces all defaults; omitted optional members clear them. Clear removes the tuple even if a named dependency was deleted. Both CAS envelope `expected_version` against the dedicated config version, increment once, audit and emit an event. Rename preserves defaults. Neither starts work.

`CodingDefaults` = `default_coding_pipeline_id: ID`, `default_repository_resource_id?: ID`, `default_target_ref?: Ref`, `default_agent_service_id?: ID`. Validate references at set and again at use. Use explicit pipeline or default, never `selected_pipeline`; explicit pipeline ignores the default agent assertion. A service producer must be enabled, project-scoped, agent-capable and authorized for the starter. Container producers take no agent selector. Missing, deleted, disabled, incompatible or ambiguous selections fail; never substitute another agent.

Resolve first repository by explicit ID → configured ID → **sole** eligible project Git binding. Exclude admin and `git-admin`. Scope all IDs by tenant **and** project, even when the caller belongs to both projects. Resolve target by explicit Ref → default Ref → binding's default branch as full Ref. Reject work/internal targets, protected work refs, aliases and collisions. Pin ID, binding version and path; a changed binding conflicts, never silently redirects. Subsequent Builds ignore changed repository/target defaults. A caller's Git read grant and the producer's own effective Git grants are independent.

## Snapshot

`turn.claim` takes the turn ID and optional retry nonce only. `pinned_context` is output-only. On repository Explore before the first Build, the server records `repository_resource_id`, `repository`, `work_ref` (source branch), `work_commit` (checkout) and the observed plan. These fields do not establish a coding binding. On a bound thread use the full pin below.

`CodingPin` is a **flat field set** shared by `ThreadReadResult`, `TurnPinnedContext` (`pinned_context`) and `ExecutionWorkOrder` (`work_order`). Emit all required fields when bound, including zeros. `base_commit` with the complete tuple identifies a binding; a legacy partial row is not one. Store ownership, binding/version, pins, revision and producer relationally on the thread. Derive checkout, never accept it from a caller.

| Field | Type | Constraint |
|---|---|---|
| `repository_resource_id`, `repository_binding_version`, `repository` | ID, Version, Repository | Policy identity, observed binding version, clone path respectively |
| `target_ref`, `base_commit`, `work_ref` | Ref, OID, Ref | Initial target/base immutable; work ref changes only on reset |
| `work_revision`, `work_commit?`, `checkout_commit`, `work_ref_unborn` | Revision, OID, OID, boolean | [TC-02 table](thread-continuity.md#tc-02); commit absent iff revision zero. Unborn true initially and after reset, false on publish/adopt. |
| `work_origin?`, `work_actor?`, `work_at?` | `producer` or `adoption`, `Actor`, Time | All present iff a published commit exists. `Actor` = `{kind: human/service/execution, id: ID}`. Adoption requires human. |
| `work_execution_id?`, `work_action_name?` | ID, Action | Present together only for `producer`, scoped to this thread and exact succeeded action. Separate from transient `writer_execution_id?` on thread reads. |
| `plan_revision`, `plan_ref?`, `summary_ref?` | Revision, KV, KV | Plan CAS independent of work. Summary valid only for this `(resource, work_revision, work_commit)`; no summary at zero or on adoption. |

`ExecutionWorkOrder` v2 = `CodingPin` plus the following. `execution.inspect.work_order` and read-only `/kodema/thread/work_order.json` represent the **same** object. Snapshot once, deep-copy all maps/lists, encode file deterministically (compact UTF-8 JSON, sorted map keys, HTML escaping off, no trailing LF, ≤256 KiB). Reject oversize at admission. Preserve [legacy materialization](07-runtime-secrets.md#1-preparation): nil → no WorkOrder file; unversioned historical inspect and file v1 remain legacy. Never upgrade in flight or interpret an unknown version as legacy.

| Additional field | Type and limit |
|---|---|
| `version`, `thread_id`, `parent_id?`, `intent` | Integer `2`, ID, ID, admitted intent |
| `title`, `description`, `metadata` | Required nonempty title ≤4 KiB; string ≤48 KiB; string map ≤16 KiB encoded (`{}` if empty) |
| `instruction?`, `handoff_answer?`, `references?` | Each text ≤48 KiB. [Bound reply](thread-continuity.md#tc-01) uses exact answer. Preserve ordered run then question pointers, duplicates included; combined ≤16 entries of ≤512 bytes each on coding handoffs. Accept opaque nonempty question refs as data only; normalize KV forms, reject malformed KV, credentials and local session/worktree pointers. Validate this budget before ask. |
| `expected_base?`, `feedback?` | OID only when target observed for a declared input; `RevisionFeedback[]` below. No transcript. |

The [Continuation](../../internal/control/thread/types.go) records the selected pipeline ID and YAML hash, initiator and kind, ordinary inputs, effective completion policy, intent, agent, explicit instruction, references, input bindings and optional pin. Compare the pin's binding/work fields on reply and refresh the plan independently. `ThreadReplyRequest` cannot change the selection. See [handoff semantics](06-shell-lifecycles.md#4-handoff-semantics) and [historical selections](thread-continuity.md#compatibility).

In `turn.complete`, selection requires `plan_ref: KV` plus `expected_plan_revision` equal to the stored pin's plan revision. Compare both fences in [TC-02](thread-continuity.md#tc-02). Return `TurnResultView.plan_selected?: boolean` on a selection attempt: `true` with committed `plan_revision` on success, `false` without a claimed revision on a stale proposal. A stale proposal remains a read-only reply.

Read selected plan, summary and KV inputs through project-authorized `kv.get` (≤16 MiB per object). Verify presence, scope and digest; a missing required pointer fails the restoring action. Never dereference arbitrary URLs automatically. Restore a clean detached `checkout_commit` from the verified origin, check actual HEAD, refuse dirty/unavailable/mismatched state. Use fresh sessions. Keep same-execution workspace semantics and explicitly select succeeded output SHAs for successors.

## Authoring

Stored thread pipelines declare [structured inputs](03-admission.md#1-authoring-boundary) with `from: thread.<field>`. Exactly these scalar sources are allowed:

| Fields after `thread.` | Admitted string |
|---|---|
| `repository`, `repository_resource_id`, `target_ref`, `work_ref` | Exact pin strings |
| `base_commit`, `checkout_commit`, `work_commit`, `expected_base` | OID; work commit absent at zero. Requesting expected base requires live target lookup even for an optional declaration. |
| `work_revision`, `plan_revision`, `work_ref_unborn` | Unsigned base-10 without padding, or lowercase `true` / `false` |
| `instruction`, `plan_ref`, `summary_ref` | Exact text or canonical KV key, absent when unavailable |

Use `kind: string` only, default `required: false` per S03. No default with `from`, unknown paths, interpolation, mixed aliases, duplicate keys or caller value for a bound key (even empty/equal). Reject conflicting repository aliases (`resource_id`, `repository`, `resource`, `repo_path`, top-level `repository`) and shadowing of trusted context; spelling alone never supplies a value. Keep generic `expected_base: auto` behavior; on coding runs use `thread.expected_base` for the target, reject competing `auto` resolution. Missing required source → `invalid_input` naming the key; optional absence omits the input, file and corresponding subject member. Subjects still use only literals, `inputs.*` and earlier succeeded `*.outputs.*` (≤4 KiB per value). Apply/render/expanded templates and admission use one grammar.

`RevisionMapping` = `{commit: Key, summary?: Key}` on **one** action as `publishes_revision`. Require distinct declared outputs on that action, a writer and a container or fixed service request. No human, reader, second producer or implicit `candidate` mapping. Build requires exactly one producer and non-completing YAML and effective policy. `stage`/`delivery` require `thread.work_commit` marked required, no producer; only `delivery` may complete and requires a completing writer. Persist mapping alongside the Control snapshot, not in Engine semantics. Expose `ExecutionAction.publishes_revision?`, `ExecutionInspectResult.input_bindings?: map[Key]string` (every declared bound key → full source including absent values), `completes_thread?: boolean`, and ordinary resolved `inputs` including present bindings. Filter by the binding map in continuations, never by key heuristics.

`ExecutionAction.checks_revision?: {from: string}` mirrors the optional check declaration on a container or fixed-service verifier. Reuse direct lookup syntax only: `inputs.<key>` must name a required `thread.work_commit` binding on a stage or delivery; `<action>.outputs.<key>` must name the **earlier** declared producer's mapped commit output on a Build. Reject other sources, human requests, self/forward references and a verifier that also publishes. Freeze the mapping in Control at admission. Attribute the check to the admission pin or that producer's committed result (including the unchanged pin on a no-op), never to the live thread at projection time. Without the declaration and matching source evidence, report no passing check. Do not parse shell commands, action names or arbitrary outputs. Check results are advisory, never approval evidence.

## Managed push

1. The `GitObservation` port sends the [companion ref-head](../../internal/apps/git/smarthttp.go) request with `tenant_id, project_id: ID`, `repository_binding_version: Version`, `actor: Actor` and current `roles: string[]` from Control. Echo and verify scope, binding version and existing `resource_id: ID` (= `repository_resource_id`), `repository: Repository`, `ref: Ref`. Check current Git `R` under committed policy; infrastructure authentication alone is insufficient. Only a confirmed existing repository may return HTTP 200 with `found:false` and no `commit` (port `tip: ""`); otherwise require `found:true, commit: OID` or a refusal. A generic ref lookup or event cannot substitute for this observation.
2. `WorkAttempt` = `{execution_id: ID, action_id: ID, expected_action_version: Version}` of the active **parent producer** before output submission. This is a locator, not proof. Snapshot reserves `(thread, binding, work_revision, work_ref, old_tip, checkout_commit, producer action)` for that execution. One activation per action; fresh attempts have new execution/action identities. Persist exact proposed SHA and expectation before pushing. Send `-o kodema.work=<execution_id>:<action_id>:<expected_action_version>` and **one** exact refspec `<candidate>:<work_ref>` with `--force-with-lease=<work_ref>:<old_tip>` (trailing colon for absence). No refreshed tracking lease, delete, rewind, multi-ref update or retry after an ambiguous response.
3. Git passes the locator as `VerifyRequest.work_attempt?` on `actor.verify`. Verify the actual old/new pair via the existing typed `git.ref.update` subject (`operation`, `resource`, `ref`, `expected_base` = **old work tip**, `candidate`, all string). Independently resolve the reserved ref, active writer, current action/attempt, assignment, grants and deadline. Require actor = that running execution, exact enabled assigned service, or its verified sandbox child. Reject forged IDs, stale attempts, readers, retired refs and missing linkage even under broad `RW+`. No change to unrelated refs.
4. For managed writes require `VerifyResponse.work_push: VerifiedWorkPush` = `work_attempt: WorkAttempt`, `repository_binding_version: Version`, `work_revision: Revision`, `old_tip: Tip`, `checkout_commit: OID`, all from the admitted reservation. Git compares the actual old OID to `old_tip`, enforces policy and strict ancestry from `checkout_commit`, persists verified intent, and preserves receive-pack's atomic ref comparison. Even an unexpected fast-forward fails. Only after confirmed application send [`resource.report`](../../api/verification.go) with original `source_event_id`, `verification_id`, actual subject and `git.ref.updated`. Preserve trusted actor kind. Deduplicate by service/source ID; mismatched replay conflicts. Reconcile journal ambiguity before releasing the ref; retry only reporting. No reliance on delivery order.
5. `AppliedWorkUpdate` lookup by scoped reservation + candidate returns `work_attempt: WorkAttempt`, `actor: Actor`, `repository_resource_id: ID`, `repository_binding_version: Version`, `work_ref: Ref`, `work_revision: Revision`, `old_tip: Tip`, `candidate: OID`, `verification_id, source_event_id, event_id: ID` from matching verification **and accepted applied report**. Link sandbox actor to parent; staging may advance action version but cannot replace the activation. Absent/lagging proof is not success. Use [TC-03](thread-continuity.md#tc-03) for both settlements.

**Trigger exclusion:** persist the verified parent producer execution separately from the actual actor at verification. For **every** managed update (container, assigned service or sandbox), [report ingress](../../internal/control/verify/report.go) derives `correlation_id` from that parent execution and `causation_id` from the verification, including late reports and replays. Never accept either from the reporter. Keep the actual actor kind/ID and the reporting Git service distinct. Refuse incomplete linkage; [trigger matching](../../internal/control/trigger/matching.go) must exclude the report even if a project's `on.push` matches the ref. Ordinary human pushes retain existing trigger semantics.

**Sandbox:** `PipelineStartRequest.work_attempt?: WorkAttempt` only on a service-started inline sandbox. Verify the live parent assignment/version at child admission, include in receipt fingerprint, bind one current child ID to that parent server-side, recheck both at effect, fence replaced children. No thread selection or publication right for the child. `work_actor` names the settling parent service; keep the actual child actor on the verification and applied update.

**Retention:** verify commit type/ancestry and obtain durable retention before relying on pins. Protect base and work through thread purge and any surviving execution, turn, approval or recovery pin until its last retention source expires. Coordinate pin creation with GC, keep partial scans non-destructive and allow authorized cold fetch by SHA without exposing internal keep refs.

## Repair

`thread.adopt_revision` / `thread.reset_revision`: POST `/api/v1/threads/{thread}/adopt-revision` / `reset-revision`. `RevisionRepairRequest` requires `thread_id: ID`, `repository_resource_id: ID`, `repository_binding_version: Version`, `work_ref: Ref`, `expected_work_revision: Revision`, `expected_work_commit: Tip`, `observed_work_commit: Tip`, `reason: nonblank string ≤4096 bytes`, plus key and lifecycle version. Compare recorded candidate, **not** checkout; observation must differ from expected Git tip. Apply [TC-04](thread-continuity.md#tc-04). `RevisionRepairResult` = `thread_id: ID`, `lifecycle_version: Version` and updated flat `CodingPin`. Reauthorize result and repository access on replay; no second repair.

## Evidence

| Projection | Fields and derivation |
|---|---|
| `RevisionFeedback` | `work_commit: OID`, `work_revision: Revision`, `author: Actor`, `execution_id: ID`, `action_name: Action`, `at: Time`, `decision: "revise"`, `note?: string ≤4096 bytes`, `references?: KV[]` (one validated declared `report_key` response if supplied). Last 8 matching decisions in ascending `(at, execution_id, action_name)` order, once per action. Match thread, resource, candidate and revision from frozen subject/verified producer, not room text. |
| `ThreadReadResult.checks?` | ≤32 newest `CandidateCheck` by `(at, execution_id, action_name)` descending. `kind: check/review/delivery`, `status: pending/passed/failed/missing`, `current: boolean`, `repository_resource_id: ID`, `work_commit: OID`, `work_revision: Revision`, `execution_id: ID`, `action_name: Action`, `at: Time`, `target_ref?: Ref`, `expected_base?: OID`, `reviewed_candidate?: OID`, `applied_candidate?: OID`, `decision_id?: ID`, `stale_reason?: string` below. Derive only from pinned verifier actions or exact succeeded producer output chains, request subjects and verified Git reports. Unknown/missing evidence never passes; historical results retain status with `current=false`. |
| `InboxItem` and `ExecutionAction` for coding reviews | `stale?: boolean`, `stale_reason?: stale_candidate/target_moved/superseded/unavailable`, `current_ref_commit?: OID` on stale target only; retain immutable typed subject. Server checks again on pass. [TC-05](thread-continuity.md#tc-05) governs approval; display status is not authority. |
| `ThreadReadResult.revisions?` | ≤32 newest `RevisionChange` (below), descending committed project cursor; older facts via scoped event/history reads. Never reconstruct from client timeline order. |

Use [S08 envelopes and cursors](08-operations-events.md#evt-01); event data ≤64 KiB. `project.coding_defaults.set` / `project.coding_defaults.cleared` events carry `CodingDefaultsResult`. `thread.workspace.bound`, `thread.revision.published`, `thread.revision.adopted`, `thread.revision.reset` carry `RevisionChange`: `kind: bound/published/adopted/reset`, `thread_id: ID`, `actor: Actor`, `at: Time`, `lifecycle_version: Version`, `previous_work_revision: Revision`, `previous_work_commit: Tip`, `previous_work_ref?: Ref`, `observed_work_commit?: Tip` (repair), `verification_id?, source_event_id?: ID` (publication), `pin: CodingPin`. Initial previous pair `0,""`. Subject version is config or lifecycle version respectively; cursor orders multiple facts at the same version. Audit additionally retains operation, old/new values, reason, initiator, execution/action/attempt and report linkage where applicable. No token, raw context or unverified event as proof. Use stable IDs, invalidate/refetch on replay and reconnect.

## Refusals

[api.Error](../../api/types.go) carries optional `details: ContinuityErrorDetails`. `reason: string` as below, `field?: string` (≤128 bytes), `writer_execution_id?: ID`, `work_ref?: Ref`, `work_revision?: Revision`, `recorded_work_commit?: Tip`, `observed_work_commit?: Tip`, `current_ref_commit?: OID`. Never use absence for an unknown observation. Authorize **before** disclosing protected details; no repository, tip or existence oracle for unauthorized actors. REST and MCP preserve the same body. Keep the [one-code-per-status mapping](../../api/http.go).

| HTTP / `code` | `details.reason` or behavior |
|---|---|
| 400 `invalid_input` | `invalid_field`, `missing_input`, `ambiguous_repository`, `missing_defaults`, `ineligible_pipeline`; include `field` as applicable |
| 401 `unauthenticated`, 403 `forbidden`, 404 `not_found` | Bad credential, insufficient grant, hidden foreign scope or missing dependency respectively. No details on denial. |
| 409 `version_conflict` | `stale_candidate` (recorded pair), `lifecycle_changed`, `writer_active` (writer ID), `selection_changed`, `binding_changed`, `target_moved`, `stale_observation`, `superseded` |
| 412 `revision_drift` | `work_ref_mismatch`: authorized recorded pair, ref and live observed tip including `""` for deletion. Different from a stale caller or a moved target. |
| 422 `changed_idempotency_content` | Key reused for a different command, including a changed guard |
| 408 `deadline_expired`, 502 `uncertain_external_effect`, 503 `dependency_unavailable` | Deadline reached, outcome ambiguous, companion/proof unavailable or malformed. No guessing absence. |

On a receipt miss, compare lifecycle, supplied candidate guards and writer eligibility before live drift. Refusals leave no partial admission, publication, repair, feedback or outbox fact. After a changed guard or drift, retain the draft and require intentional resubmission with a new key.

## Documentation fixtures

- [Journey](fixtures/thread-continuity/journey.json): ordered scenario with actual `request` envelopes (MCP route IDs included); `expect` objects are assertions on projections, not response wrappers. [WorkOrder](fixtures/thread-continuity/work-order.json) is the complete reply pin, pretty-printed for comparison as JSON. [Managed update](fixtures/thread-continuity/managed-update.json) links the service push to the C1 pin.
- Pipeline IDs map to [service](fixtures/thread-continuity/service.yaml), [container](fixtures/thread-continuity/container.yaml), [verify](fixtures/thread-continuity/verify.yaml) and [delivery](fixtures/thread-continuity/delivery.yaml). Commands are illustrative workload tools.
- [Conflicts](fixtures/thread-continuity/conflicts.json) are independent negatives, with `error` matching a public error or `expect` matching internal observations. [Repairs](fixtures/thread-continuity/repairs.json) branch independently from the same recorded C1. OIDs are synthetic; test owners substitute real objects preserving ancestry and scope.
