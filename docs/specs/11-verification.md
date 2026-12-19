# S11 — Verification strategy and acceptance trace

**Unit-test every functional package before integrating any real component.** Unit completion and system qualification are distinct evidence states.

## 1. Test levels and gates

| Level | Allowed proof | Environment |
|---|---|---|
| U0 | Format/vet, compile, imports, ownership, contract hashes, static fixture and Markdown/JSON/config checks | Checkout |
| U1 | Pure rules, deterministic fakes, temp filesystem, in-process transport messages, fuzz seed/property cases | Hermetic |
| U2 | Race detector and deterministic concurrent port/transaction schedules | Hermetic |
| R1 | Real PostgreSQL/NATS/Process/Podman/Git/OIDC/registry/KMS component contracts | Actual adapter dependency |
| R2 | Composed Control Plane, Engine and public clients, cross-boundary races and outages | Integration installation |
| A1 | End-to-end product ACs and optional-capability independence | Installed product |
| O1 | Production isolation, provider qualification, resilience, restore/retention objectives | Qualified deployment |

Use `make docs-check` for documentation links and anchors, `make openapi-check` for generated schema drift and `make check` for the full local baseline. The [infrastructure suite](../runbooks/unified-test-suite.md) runs real dependencies separately. A deterministic fake can demonstrate a bad schedule, but cannot qualify PostgreSQL isolation, container behavior or a cloud deployment.

## 2. Required fixtures

- Fake clock with explicit advance; no time-based sleeps.
- Versioned atomic fake state with conflict/rollback injection, snapshots that survive a new controller instance.
- Runtime fake with stable resources, never-started proof, unknown/absent/running/exited evidence, lost response before/after effect, stop barriers and workspace loss.
- Principal/authority/key/registry/broker/HTTP/command fakes driven by frozen contracts.
- Immutable input fixtures for token encoding, approval matching, operation envelopes and definition parser behavior.
- Barrier-controlled concurrency schedules, seeds and minimal reproduction for fuzz failures.

Fakes implement only their contract. They must not return success for every effect or import real implementations to conceal missing boundaries. Builders can propose stronger cases; weakening a frozen expected invariant requires contract review.

## 3. Acceptance map

Every AC requires both its local cases and the later real proof.

| AC | Unit cases / owning packages | Delayed system proof |
|---|---|---|
| 1 Kernel independence | K-INDEPENDENT, K-ORDER; Kernel/script/runtime adapters | I02, I04 ordinary images/logs, no supervising process, no toolbox/Shell dependency in Kernel |
| 2 Immutable admission | A-PARSE/SNAPSHOT/INPUT; P04/P20 | I04 API-only/inline runs and edit immunity |
| 3 Idempotency | S-START, E-RECEIPT/PUSH; P05–P08/P12/P13 | I02, I04, I06 duplicate interfaces/events/config-edit replay |
| 4 Request settlement | K-REQUEST/DEADLINE, S-REQUEST; P03/P05 | I02, I04 real assignment/version/deadline races and restart |
| 5 Protected integration | Exact approval matrix, Git rules/journal; P03/P23 | I03, I05 forbidden evidence, rules, atomic ref updates |
| 6 Recovery | K-RECOVER/STOP/WORKSPACE; runtime adapters | I02, I04, Q02 real uncertainty, restart, missing workspace |
| 7 Identity | MAC/OIDC/current-authority/origin/broker cases; P02/P03/P18/P19/P22 | I02, I03, Q02 live invalidation and tenant isolation |
| 8 Delivery evidence | Output retries/recipe fixtures; K03/P27 | I06, Q01 digest publication/test/promotion without rebuild |
| 9 Cleanup | K-CLEANUP; P14–P16/P28 | I02, Q02/Q03 attributable pending cleanup and recovery |
| 10 Optional capabilities | Public-only imports/disabled-capability configs; P10/P11/P22–P28 | I06, Q01 plain/Git-free/gateway-free, external/native agents |
| 11 Materialization | A-ENV/runtime/secret snapshots, launcher and Git configuration; P09/P14–P17 | I02, I04, Q02 real files/permissions/renewal/isolation, toolbox on `PATH` |
| 12 Outputs | K-OUTPUT, output operation races, `output push` file rules; K03/P05/P13/P22 | I02, I04 HTTP versus settlement, file outputs and success-only visibility |
| 13 Ordered flow | K-ORDER/DEADLINE, A-PARSE/REFERENCE; K01/K02/P04 | I04 unsupported syntax/preparation errors, persisted deadlines |
| 14 Integrations | E-INGRESS/PUSH/BROKER, service fixtures; P07/P08/P18/P26 | I03, I06 scopes, delayed reports, trigger exclusions/queue |
| 15 Broker independence | Fake-outage domain scenarios; K05/P07/P08/P18 | I04, I06, Q02 broker down during progression/reply/deadline/trigger |
| 16 Planned waits | K-REQUEST/WORKSPACE, S-REQUEST/INBOX | I04, I05 no workload/credential, same workspace/execution |
| 17 Handoffs | S-HANDOFF, checkpoint restoration; P06/P24/P25 | I04, I06 atomic reply/queue, stop ordering, missing refs |
| 18 Task progress | S-PROGRESS/EDIT; P06/P12/P13 | I04 old-event immunity and operator retry history |
| 19 Authorization/verification | Operation matrix, exact matching, secrecy; P03/P21 | I03, I05, Q02 local/remote parity and fresh revocation |
| 20 Independent Git | Import boundary, rules, journal/retention; P23 | I03, I05, Q03 real journal replay/retention/restore, including `refs/kodema/keep/<sha>` |
| 21 Installed thread workflow | Thread materialization, stage transition, restart and cursor cases | [TestE2E_AC21V06Capabilities](../../test/e2e/ac_v06_test.go): discovery, files, multi-stage handoff, supersession and SSE resume |
| 22 Thread continuity | Service and container producers, cold restoration, evidence and protected delivery | [TestE2E_AC22ThreadWorkspace](../../test/e2e/ac_thread_workspace_test.go) and `TestReleaseSmoke/ReverseWorkspace` |

### Cross-operation scenarios

These are **required target cases**, not a list of passing tests. The [portable suite inventory](../../test/suite/selection.go) names existing proofs. An AC number alone does not establish coverage of every interleaving below.

| Invariant · AC | Schedule | Required observation | Proof |
|---|---|---|---|
| [THR-01](06-shell-lifecycles.md#thr-01) · 17, 18, 21 | Alice starts a writer for `shop/web`. Bob inspects `shop/docs` in a parallel reader. Ask, then reply before and after writer stop. Vary when the reader finishes. | One fresh writer for `shop/web` under Alice's authority; no early dispatch. Revoking Alice before reply leaves the question open. Editing the definition cannot redirect it. | U2 + R2 |
| [ADM-01](03-admission.md#adm-01) · 2, 18 | Admit `settles_thread: false` with a true start override; reverse both. Restart the controller and exercise a handoff. | Inspection, recovery and completion agree with the override. Contradictory YAML aliases fail before admission. Repeat with historical snapshots. | U1 + R2 |
| [CMD-01](04-persistence.md#cmd-01) · 3 | Lose a successful REST `thread.start` response. Add a required input to the pipeline, take the registry offline, retry the original command through MCP. | Same execution ID, no registry call, second execution or duplicate event. A changed target conflicts; a revoked caller cannot obtain the result. Race two first submissions too. | U2 + R2 |
| [EVT-01](08-operations-events.md#evt-01) · 14, 15, 21 | Hold transaction A open after event allocation. Let B attempt to commit. Read, finish A, then resume via `Last-Event-ID`. Repeat with rollback, filtering and NATS down. | Either B cannot overtake A or replay positions reflect visibility. Combined pages contain each matching committed fact once, no rolled-back fact and no late gap. Use barriers, not sleeps. | R1 PostgreSQL + R2 SSE |
| [BUD-01](07-runtime-secrets.md#bud-01) · 10 | Two replicas request unestimated calls against 1,500 thread tokens. Hold the first stream past its lease; cancel after dispatch without a usage trailer. | Only one 1,024-token hold fits; refused call never reaches provider. No free window on lease expiry or double charge on late usage. Also test exact fit, cost rounding and missing pricing. | U2 + R2 with PostgreSQL and a controlled provider |
| [GIT-01](09-userland.md#git-01) · 5, 19, 20 | Review and test `B→C`. Advance the target to `B′`. Integrate permitted disjoint `B′→C′`; crash after ref mutation before reporting. | One accepted report links both pairs and verifications; no second push, no claim that `C′` passed tests of `C`. Refuse an expired ID, ended service assignment or missing write grant on a new attempt. | R2 with real Git |
| [TRG-01](08-operations-events.md#trg-01) · 14 | Stall tenant A's registry and submit B's healthy push. Grow the completed event history and repeat. | B starts while A is still deferred. A recovers once with its frozen selection. Record rows examined per pass, query count and time to admission. | R2 |
| [OPS-01](10-production.md#ops-01) · 7, 20 | Restore PostgreSQL from before a protected push and revocation, with a newer Git journal. | No repeat push or reuse of uncertain authority. Prove reconciliation and resumed service, or report dispatch still fenced and the drill unsuccessful. | O1 |

### Thread continuity

The [continuity fixtures](thread-continuity-contract.md#documentation-fixtures) are test vectors, not passing tests. Each [#170](https://github.com/optimiware/kodema/issues/170) implementation owner below translates its cases into executable proof. Exercise both stores for transactional changes. AC22 and the reversed smoke case share the installed journey.

| Invariant | Shortest adverse schedule → required observation | Test owner · proof |
|---|---|---|
| [TC-01](thread-continuity.md#tc-01) | Apply specialized delivery, then Build without a pipeline. Race default replacement. → One authorized config and fresh inputs, never sticky delivery. Foreign project repo even with dual membership → no lookup disclosure, binding or execution. | #175 configuration, #180 admission · U2 + R1 PostgreSQL |
| [TC-01](thread-continuity.md#tc-01) | Alice starts, Bob selects the same agent, ask, revoke Bob, assigned reviewer replies. → No answer or run. Restore authority, change defaults, reply twice → one fresh run under Bob, original intent, fresh bound values, no dispatch before stop. Operator tries new intent → denied. | #176 intent, #180 admission · U2 + R2 REST/MCP |
| [TC-01](thread-continuity.md#tc-01), [TC-04](thread-continuity.md#tc-04) | Race ask against a managed receive. → Pending receive or unpublished push prevents handoff without cancellation; ask winning fences late push. No waiting thread stranded by its own writer. | #180 handoff, #181 receive fence · R2 Git/PostgreSQL |
| [TC-01](thread-continuity.md#tc-01), [TC-02](thread-continuity.md#tc-02) | Lose a response; retry with Git offline, then change absent guard to `""`. → Original result, then changed-content error. Round-trip zero, Unicode limits and negative codes. Chat/Explore must not Build. | #174 public API/SDK, #187 CLI/recipes, #188 desktop · U1 + R2 |
| [TC-02](thread-continuity.md#tc-02) | Upgrade partial, waiting, topic and active rows twice. Race two first writers, then move target and cycle C1→C2→C1. → No invented pin, one binding, B0 remains base, stale revision loses with no partial writes. | #173 schema, #180 admission · U2 + R1 migration/RLS |
| [TC-02](thread-continuity.md#tc-02) | Verify at zero, spoof a bound key, edit definition after admission. → Missing/override errors, immutable inspect/files, no synthesized value or producer. Queue two agents at B0, publish C1, reclaim and submit stale plan. → Both see B0, plan CAS loses. | #177 compiler/files, #178 turns · U2 + R1 |
| [TC-02](thread-continuity.md#tc-02), [TC-03](thread-continuity.md#tc-03) | Move/delete public ref, GC, remove checkout and session. → Cold restore retained SHA or fail explicitly; no unauthorized fetch, dirty cache or fallback. Race creator and unexpected fast-forward after admission. → Exact old-tip compare wins once, stale/forged service and sandbox push denied. | #179 Git retention, #181 effects, #185 toolbox, #186 harness · R1 Git + R2 sandbox |
| [TC-03](thread-continuity.md#tc-03) | Stage C2 then fail; report verification only; race actual success with cancel/restart/timeout. Repeat with assigned `pass`, duplicate reports and lost SQL response. → One complete settlement or none, no unverified successor, no repeat push. Later `revise` preserves published work. | #181 reports, #182 both settlements · U2 + R2 Git/PostgreSQL |
| [TC-03](thread-continuity.md#tc-03) | Deliver an assigned service or sandbox push report after the parent exits; replay with matching `on.push`. → Parent correlation, actual actor retained, zero trigger starts. Ordinary matching human push still starts once. | #181 verified reports · U2 + R2 Git |
| [TC-04](thread-continuity.md#tc-04) | Crash after push, lose success proof. → Reader sees C1, writer sees drift. Move observed tip or revoke repairer → no adoption/reset. Repair and replay → one human adoption or one rotation retaining divergent work, no approval. | #183 repair · R2 Git/PostgreSQL |
| [TC-05](thread-continuity.md#tc-05) | Revise C1 twice, publish C2, pass stale C1 with base override, try reader decision. → One C1 note, no C2 inheritance or authorization. Prove [GIT-01](09-userland.md#git-01); hold a sibling active through delivery → no early close. | #184 evidence/lifecycle · U2 + R2 Git |
| [TC-05](thread-continuity.md#tc-05) | A command named `test` succeeds without a check declaration. → No passing evidence. With a declared earlier producer output, attribute to C2, not input C1. Defer C1 delivery behind a sibling, adopt C2 or rotate ref, then drain sibling. → Old delivery cannot close repaired work. | #177 declarations, #183 repair, #184 evidence/completion · U2 + R1 PostgreSQL |
| [TC-01 through TC-05](thread-continuity.md) | Replay [Alice → Bob](fixtures/thread-continuity/journey.json) across restart, reverse producers, inject [conflicts](fixtures/thread-continuity/conflicts.json) and [drift](fixtures/thread-continuity/repairs.json), deliver and reopen. → Both clients agree; legacy standalone, trigger and noncoding runs still work. | #189 installed fixtures, #190 integrated acceptance · A1 live companion, Git, PostgreSQL, two harnesses |

## 4. Evidence and gate validity

For each claim record the invariant and AC, source revision, test name, level, environment/toolchain, exact command and exit status, observed result and remaining proof. Mark each required level **passed**, **failed** or **unverified**. Missing or skipped tests are unverified. Contract or implementation changes invalidate affected evidence. Keep earlier results tied to their original revisions.

## 5. Efficiency

During builds, run targeted U0/U1/U2. Run the full available unit/static baseline and required race checks on each candidate source before landing on `master`; gates additionally validate aggregate evidence and their required suites. Repeat only for changed code/contracts/base, failures or unresolved concerns. Share reviewed conformance vectors, not mutable test state. Shard independent package/scenario families; use isolated resource namespaces for real tests later.

Cache toolchains and dependencies. Never trade a missing negative/race/recovery case for a coverage percentage. Deterministic unit checks target seconds per package; measure actual time rather than weakening correctness to meet an arbitrary budget.
