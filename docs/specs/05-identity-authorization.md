# S05 — Identity, authority, and verification

Source: [authorization](../../KODEMA.md#authorization-and-verification), [human identity](../../KODEMA.md#human-identity), [tokens](../../KODEMA.md#bearer-token-security-model). Owners: P01–P03, P17–P19, P22. AC: 5, 7, 19.

## 1. Principals and grants

Principals are verified humans, enabled services, or eligible executions. URL IDs, environment variables, body roles, network location, and correlation strings are not proof of identity. Resource scope comes from relational ownership; creation scope comes from the owning tenant/project.

One `Authorize(principal, operation, resource)` implementation serves Shell capabilities and public edges. C01 freezes an explicit operation/grant matrix with all unknown operations/resources refused. The **Project** is the read/visibility boundary for non-secret operational state: every human project member (holding any membership role in scope) and every enabled service in that project (including `roles: []`) is authorized for project-scoped operational reads (`execution.inspect/list/logs.read`, `thread.read/list/history/inbox`, `turn.list/read`, `pipeline.read/list`, `kv.get`, `resource.binding.read/list`, `secret.metadata.read/list`, `service.list`, `event.read/subscribe`), while roles strictly gate mutations, approvals, `agent.invoke` (human `Admin`/`Engineer` only), and administration. Baseline semantics:

| Principal | Authority |
|---|---|
| Human Admin | Configuration/membership administration (including tenant-scoped secrets) plus operational superset of Engineer, Operator, and Viewer (including `agent.invoke`, `turn.control`, `turn.cancel`); no implicit Reviewer authority |
| Human Engineer | Authorized project pipelines, threads, execution mutations, `agent.invoke`, `turn.control`, `turn.cancel`, self-serve project/repository/project-service creation (and initial project-service credential issuance), project secrets, and read visibility (including `membership.list`) |
| Human Reviewer | Project and team read visibility (`membership.list`), thread comments/frames (no `agent.invoke`), KV writes, and current assigned human-role decisions in scope |
| Human Operator | Project and team read visibility (`membership.list`), thread comments/frames (no `agent.invoke`), operational inbox, and authorized runtime follow-up/retry/cancel |
| Human Viewer | Read-only membership (project reads and `membership.list`) holding no mutation, `agent.invoke`, or approval role |
| Service | Project read visibility, project `kv.put`, and project `thread.comment`/frames for any enabled service (including `roles: []`); enabled project-scoped services explicitly declaring `capabilities: ["agent"]` may be targeted by `agent.invoke` and execute `turn.claim`/`turn.heartbeat`/`turn.complete`/`turn.fail` with claim-proof fencing; other mutation authority only from current scoped roles excluding Admin; never invokes agents, never creates services or issues credentials; answers only explicit `service/<id>` assignments |
| Execution | Current running container's admitted permissions: thread content/metadata, project thread creation, own-thread ask, own outputs/events, configured models/tools |

Execution authority excludes request resolution, assigned task replies, membership/pipeline/binding administration, and plaintext secret-management reads. Enforcing services decide their own resource access using returned facts.

### Membership at commit

Principal reads, grant evaluation and enablement use the [same scoped observation](../../internal/adapter/store/units/authrow/lookup.go). Reject an actor matching more than one principal kind. A named service target is resolved only as a service; it does not replace the caller. Platform execution guards pin the running state and credential nonce, and pin the execution version only when explicitly requested. Ordinary progress can advance that version without rotating the credential.

For live Git reads, derive the roles sent to Git and the transaction guards from the same scoped rows. Confirm the caller and enforcing service before access and again before disclosing a result or refusal. A service caller must belong to the project; the enforcing service may be tenant-wide. An authenticated service or execution needs a current credential; an internal parent settlement instead requires the running writer and its live container action.

Evaluate the union of the tenant grant and the exact project grant. Tenant operations consider only the tenant grant. Compare previously observed targets before accepting the current roles: a changed identity, scope, version or absence is a version conflict; unchanged targets without the grant are forbidden. Service roles never confer Admin.

Resolve [effective membership](../../internal/control/authorize/membership.go) once per scoped observation. Principal roles, the diagnostic version, grant checks and commit targets come from that same result. A present row with no roles is distinct from an absent row. Never reuse the result across transactions.

KV, secret mutations and commit adapters share the [membership lock planner](../../internal/control/store/guard/membership.go). Guard a present row by identity, scope, version and observed roles; also guard the principal on membership rows and enabled state on services. An absent membership is guarded by `(tenant_id, project_id, principal_id)` with explicit `NULL` for a tenant grant. Service IDs are unique within the tenant. Execution credentials use the operation's declared execution permission or separate running-action guards, never a membership role.

## 2. Human verification

OIDC/OAuth access tokens must match configured issuer, signature algorithm/key, Kodema audience, and expiry. Resolve current memberships on every authorized call. Test stale/unknown keys, rotated keys, bad issuer/audience, malformed claims, expiry and current role removal. Identity-provider disablement is bounded by short access-token lifetime; do not claim instantaneous IdP revocation unless implemented by the provider.

Hosted authority/entitlement checks use the configured Platform contract. Failure refuses hosted authorization; no fallback to standalone grants. Cached discovery/key material may improve availability within its declared bounds but cannot replace current Kodema membership/service/execution state.

## 3. Derived tokens

```text
kodex.<execution-id>.<base64url-no-padding(HMAC-SHA256(tenant-key,
  encode("kodema-execution-v1", tenant-id, execution-id, nonce, expiry)))>

kodsvc.<service-id>.<base64url-no-padding(HMAC-SHA256(tenant-key,
  encode("kodema-service-v1", tenant-id, service-id, nonce, expiry)))>
```

C01 freezes an unambiguous canonical binary encoding and exact test vectors, including lengths/time representation. IDs are lookup hints until constant-time MAC verification. Wrong token kind/domain, missing nonce/expiry, malformed encoding, expired token, and inactive principal are refused.

Each tenant key and principal nonce has at least 256 random bits. The Shell stores an encrypted tenant derivation key and one current nullable nonce/expiry pair per execution/service; it stores neither token plaintext nor token hashes. Plaintext exists only for delivery/use, with redacted formatting and no serialization into events/receipts.

| Lifecycle event | Required behavior |
|---|---|
| Container activation | Issue if absent/expired; TTL ≤8 hours and ≤ action deadline |
| Consecutive container | Reuse still-valid token; current action/deadline governs authority |
| Long-running renewal | Atomically replace nonce/expiry, then replace mounted file; retry delivery without restarting workload |
| Request entry | Clear fields; workload has no authority during wait |
| Pass then next container | New eligible credential in same execution |
| Cancel/terminal/task handoff | Clear fields atomically with state transition |
| Service issue/rotate | Explicit configured expiry; replace fields; securely return new token |
| Service revoke/disable | Clear fields and invalidate established connections |
| Tenant key rotation | Immediately invalidate that tenant's tokens; replace eligible execution mounts; service owner reissues |

Authentication checks current nonce/key/expiry, principal state, scope, running container, and action deadline. Credential refresh never revives terminal executions. NATS connections/subscriptions enforce changes and expiry, not just initial authentication. For disposable conversational agent turns, `turn.claim` mints a short-lived unguessable `kodturn.` claim proof (persisted only as its SHA-256 hash on the `turns` row and bound to the claiming service, turn, and attempt); workers present `kodsvc.` Bearer auth together with `X-Kodema-Turn` and `X-Kodema-Turn-Claim` to attribute LLM proxy calls to the claimed running turn.

## 4. Verification protocol

`POST /api/v1/verify` authenticates the **calling service**, then independently authenticates the **actor credential**. The service binding must cover the resource and attempted operation. Service permissions never substitute for actor authority.

Input names the actor credential, registered resource, typed operation/effect subject, and optional `approval: role/<role>`. Output contains verified principal, current roles in resource scope, approval fact when requested, and a verification record ID. It is not an access decision or bearer grant.

Approval requires a `pass` by a human authorized at resolution for exactly the required `role/<role>`. Match scope, operation, resource and every supplied effect field against the immutable request subject. The actor must also qualify by **one** evidence path:

| Actor | Without `decision_id` | With explicit `decision_id` |
|---|---|---|
| Eligible execution | Earlier succeeded request in this execution only | Decision from this execution or another execution on the same nonempty thread |
| Enabled service | Never | Currently holds an active request assigned to that exact service on the decision's execution or same nonempty thread |
| Human | Never | Never |

An explicit ID must identify a decision in the same tenant and project, unrevoked, with `now < expires_at` (default lifetime 72 hours, maximum 30 days). Thread cancellation revokes its decisions. Reject a missing or cancelled owning thread for a thread-bound decision. An invalid supplied ID never falls back to implicit evidence. Neither a service assignment nor a role held by a service mints a human decision.

For `git.ref.update`, refuse a reader execution as actor or as the source of an explicit decision (`writes_work_ref: false`). Approval does not grant Git write access. The Git service checks [disjoint rebases](09-userland.md#git-01) locally; verification never treats different commit IDs as equal.

For coding continuity, [work writes](thread-continuity-contract.md#managed-push) also require the exact active producer, including parent binding for sandbox children. [Review freshness](thread-continuity.md#tc-05) and [handoff authority](thread-continuity.md#tc-01) are separate checks; an answer to a question is never a decision.

Extra request subject fields are immutable display context, not verified facts, and are ignored by matching. C01 fixes typed equality; do not stringify unequal JSON types or compare only a caller-supplied digest of selected fields.

The verification record captures service, actor, execution/action, resource, operation/subject, requested approval, result, and time. It excludes the forwarded credential. Every new attempt/retry rechecks current state. A previous verification ID can link a report to an accepted effect but cannot authorize a new effect.

## 5. Transport and trust boundaries

Tokens use HTTPS Bearer. Git helper supplies a current token as password for username `kodema` only to registered trusted Git origins/paths. Reject origin/path confusion, insecure redirects, and unregistered targets. Tokens never enter URLs, repository configuration, logs, task metadata, or upstream providers. Read the mounted token file for each authentication so renewal takes effect.

## 6. Unit test obligations

- Golden MAC vectors; tampering, wrong kind/tenant, absent fields, expired token, deterministic replacement/rotation.
- Every operation's allow/deny matrix and cross-scope combinations; Admin is an operational superset of Engineer/Operator/Viewer but is never Reviewer; Engineers can self-serve projects, project repositories, and project-scoped services/initial credentials while remaining strictly barred from tenant-scoped service administration, service lifecycle mutations, and RoleAdmin; project-scoped operational reads admit all human project roles and any enabled service (`roles: []`), `membership.list` admits all human tenant roles, and roleless enabled services answer only explicit `service/<id>` assignments.
- Concurrent revocation/renewal and request-wait/terminal lifecycle preconditions through fake atomic state.
- Separate service and actor identities; unknown binding/operation; no service impersonation.
- Prior execution with and without explicit proof, unrelated or absent thread, expired decision at equality, service assignment ending, wrong role, failed/revised/cancelled request, wrong resource/operation/candidate/base, forged output strings, display-field handling.
- Current role removal/cancellation/service disablement invalidates a previously allowed attempt.
- Redaction and secret-bearing field rejection across verification journals/log serializers.
- Trusted-origin helper and live broker invalidation state-machine cases with fake transports.

Real OIDC transport, NATS connections, Git forwarding, database races and tenant isolation are delayed integration obligations, not substitutes for these unit cases.
