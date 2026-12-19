# S08 — Operations, public edges, events, and push starts

Source: [events](../../KODEMA.md#events-and-operations), [push](../../KODEMA.md#pipeline-push-triggers-and-independent-services), [public operations](../../KODEMA.md#public-operations). Owners: P07, P08, P18, P21, P22. AC: 3, 14, 15, 19, 21.

## 1. One operation router

Every application operation has one typed schema, authorization rule, shared handler binding, result schema, and error mapping. REST and MCP JSON-RPC decode into the same operation invocation. The client commands of `kodema` use REST through `client`. NATS never submits operations.

The [route registry](../../api/routes.go) defines the canonical operations and alternate REST bindings. Each canonical operation has one MCP tool. Derive the inventory from the registry and check the [generated OpenAPI 3.1 contract](../../api/openapi.yaml) with `make openapi-check`. Standalone HTTP surfaces such as SSE and template rendering are outside this parity count. Required families:

- Tenant/project/membership, authenticated `principal.whoami` discovery, project listing (defaulting `tenant_id` from the caller's tenant), resource binding administration/listing, and managed Git repository onboarding/listing/policy management (`repository.create`, `repository.list`, `repository.grant`, `repository.protect`).
- Pipeline apply/read/list/update/delete and immutable execution start (plus `POST /api/v1/projects/{project}/pipelines/render` for compile-time template rendering).
- Secret metadata read/list, write and delete (project-scoped and tenant-scoped alternate routes `/api/v1/secrets...`); service account create/list/update/enable/disable and credential lifecycle.
- Thread create/read/list/edit/comment/select/start/restart/create-and-start/ask/reply/complete/cancel/history/inbox, live thread room frames (`POST /api/v1/projects/{project}/threads/{thread}/frames`, returning `delivery_status` and per-target `turns` admission outcomes) and SSE stream (`GET /api/v1/projects/{project}/threads/{thread}/stream`), and disposable conversational agent turns (`turn.list`, `turn.read`, `turn.claim`, `turn.heartbeat`, `turn.complete`, `turn.fail`, `turn.cancel`, `turn.control`).
- Project immutable KV store (`kv.put`, `kv.get`).
- Execution inspect/list/cancel, action outputs and request resolution (`pass|revise|fail`), retained logs.
- Actor/approval verification, custom event publication, verified resource reporting, authorized event reads/subscription setup.
- Optional configured model/tool surfaces with the same authorizer.

Product-fixed endpoints:

| Method/path | Meaning |
|---|---|
| `GET /api/v1/projects/{project}/coding-defaults` | `project.coding_defaults.read`: current configuration and its independent version |
| `PUT /api/v1/projects/{project}/coding-defaults` | `project.coding_defaults.set`: replace the complete configuration |
| `DELETE /api/v1/projects/{project}/coding-defaults` | `project.coding_defaults.clear`: remove the configuration |
| `PUT /api/v1/executions/{execution}/actions/{action}/outputs` | Stage container outputs |
| `POST /api/v1/executions/{execution}/actions/{action}/resolve` | Settle assigned request |
| `POST /api/v1/threads/{thread}/ask` | Atomic conversation handoff |
| `POST /api/v1/threads/{thread}/reply` | Reply and queue fresh execution (when a pipeline is selected) |
| `POST /api/v1/projects/{project}/threads/{thread}/frames` | Publish durable thread frame (admitting authorized mentioned turns and returning `delivery_status` + `turns`) or ephemeral live pulse |
| `GET /api/v1/projects/{project}/threads/{thread}/stream` | Stream thread room frames and live pulses over SSE |
| `GET /api/v1/threads/{thread}/turns` | List disposable agent turns (`active_only=false` returns active and terminal states) |
| `GET /api/v1/turns/{turn}` | Read one disposable agent turn (`turn.read`) |
| `POST /api/v1/turns/{turn}/{claim,heartbeat,complete,fail,cancel,control}` | Claim/renew/finish/cancel/steer one disposable agent turn (`turn.*`) |
| `POST /api/v1/projects/{project}/pipelines/render` | Render compile-time pipeline `uses:` templates |
| `GET /api/v1/openapi.json` | Canonical OpenAPI 3.1.0 contract (generated from `api/openapi.go`, checked against `api/openapi.yaml`) |
| `POST /api/v1/verify` | Service-plus-actor facts |
| `GET /api/v1/executions/{execution}` | Inspect recorded execution/evidence |

Other routes are implementation decisions frozen in C03. Expected versions and idempotency keys have one consistent transport representation; REST `GET` routes accept an empty request body as `{}` while non-`GET` methods continue to require an explicit JSON object body. Unknown fields/operations and oversized input are refused. Authenticate before resource lookup exposes scoped information; map error codes consistently. Credential issuance returns secrets only in its authorized response, never general reads.

**Coding defaults.** A project member or enabled project service can read them. Only a human Admin in the project can write them. Tenant-scoped `project.update` still only renames the project and preserves coding defaults. Both `project.list` paths include configured defaults; use the dedicated GET for the current `coding_defaults_version` even when unconfigured (initially 1). Set and clear require this version as `expected_version` and an idempotency key. A successful change advances only the defaults version, records before/after audit detail and publishes [the new value](thread-continuity-contract.md#evidence). An authorized exact retry returns the original result after later edits or deletions.

Example PUT body (MCP also includes `project_id` in `input`):

```json
{"idempotency_key":"defaults-1","expected_version":1,"input":{"coding_defaults":{"default_coding_pipeline_id":"service","default_repository_resource_id":"git-cart","default_target_ref":"refs/heads/main","default_agent_service_id":"agent-a"}}}
```

Omitted options on PUT are removed. DELETE takes `input: {}` and works even if a referenced pipeline, service or binding is gone. Neither operation starts work or rewrites a waiting handoff or execution. A named repository is a registered resource ID, never a clone path. If omitted, the [first Build](thread-continuity-contract.md#selection) must name one or resolve a sole eligible Git binding. Its short `default_branch` becomes `refs/heads/<branch>` when caller and configuration both omit a target; missing or invalid metadata requires an explicit target. A fixed service producer must be an enabled project agent. A one-shot pipeline override ignores the default agent assertion. Stored defaults grant no start or Git authority.

Further coding extension: [repair](thread-continuity-contract.md#repair) and [errors](thread-continuity-contract.md#refusals). Use the existing receipt and cursor rules. Only implemented routes enter the registry.

The MCP Streamable HTTP edge (`/mcp`) negotiates MCP protocol versions (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`, with `2025-06-18` fallback for other `202x-xx-xx` revisions), reports the running Kodema version in `serverInfo.version`, returns concise Kodema instructions in `initialize` (`instructions`), serves embedded version-matched Kodema documentation via `resources/list`, `resources/templates/list`, `resources/read` (`kodema://docs/<topic>`), `prompts/list`, and `prompts/get` without altering the registered tool catalog, accepts `ping` (`{}`) and JSON-RPC notifications (`notifications/initialized`, `notifications/cancelled` -> `202 Accepted` with empty body), returns `405 Method Not Allowed` (`Allow: POST`) on `GET`/`DELETE /mcp`, and responds `401 Unauthorized` with `WWW-Authenticate: Bearer` (plus RFC 9728 `resource_metadata` pointing to `/.well-known/oauth-protected-resource` when discovery is configured) on unauthenticated `initialize`, `tools/list`, `tools/call`, `resources/*`, and `prompts/*` requests. `tools/list` advertises underscore-sanitized tool names (`^[A-Za-z0-9_-]{1,64}$`) with descriptions, `tools/call` accepts both underscore and canonical dotted operation names and both flat top-level arguments and the canonical `api.Request` envelope, `EncodeMCPResult` emits standard MCP `CallToolResult` (`content` + `structuredContent`), and domain/authorization refusals from `tools/call` return `CallToolResult` with `isError: true` carrying the structured `api.Error` (keeping JSON-RPC errors for protocol errors, `unauthenticated`, and `internal_failure`).

REST handler tests use in-process request/recorder objects; MCP tests use message fixtures and a fake dispatcher. Before G2 neither edge is connected to real capabilities. Schema parity tests enumerate the operation registry and ensure neither edge invents grants or hidden operations.

## 2. Event contract

A versioned envelope contains stable event ID, type, authenticated/verified source, occurrence timestamp, tenant/project scope, applicable subject identity/version, optional correlation/causation, and bounded data or authorized durable references. C03 freezes names, size limits, cursor behavior, and serialization fixtures.

State mutation, audit, and event publication intent commit together in PostgreSQL. A command receipt and its audit record share the caller, operation, scope and timestamp. For an assigned reply the respondent owns the receipt, while the queued execution names the bound initiator. The event table is the durable stream; publishing retries retain the same event IDs. Lifecycle events follow durable state, not speculative workload observations. Custom observations are authenticated and recorded before routing, and cannot impersonate lifecycle or decision facts.

NATS subject scope/source derives from identity. Separate Shell-owned facts and Userland observations. JetStream supplies durable at-least-once event delivery/replay; Core NATS supplies live logs/progress. Consumers deduplicate by event ID and tolerate reordering.

### EVT-01

**A project cursor marks a complete prefix.** `event.read`, `event.subscribe` and the project SSE stream MUST agree on replay order. Once a cursor is exposed, no later commit can add an event at or below that position. The event ID identifies a fact; the cursor identifies how far a reader can safely advance. Thread-room sequences and broker acknowledgments are separate.

An insert-time `nextval` alone is insufficient: transaction A can reserve 1, B commit 2, and A commit after a reader checkpoints 2. A scan for positions greater than 2 then misses A forever. One valid implementation serializes position assignment per project until commit. Other implementations must prove the same prefix property, including rollback. Positions may have gaps.

- Advance only past a fully examined prefix. A filtered read can pass nonmatching events but never an unreturned matching event. Resume with the same filter; changing it does not backfill previously excluded events.
- Reconnect strictly after the supplied checkpoint. A client that reconnects from an older checkpoint can see events again and must deduplicate by stable ID. Delivery is not exactly-once processing by the client.
- Refuse malformed cursors with `invalid_input`. If retention or a cursor-format migration makes complete replay impossible, return `version_conflict` before opening SSE. The client must obtain a new checkpoint, refresh authoritative state, then resume from that checkpoint. Never silently jump to the live tail.

### Project HTTP Server-Sent Events stream (CLI, TUI, Web UI)

The public HTTP edge exposes authorized, read-only Server-Sent Events (`text/event-stream`) for individual thread rooms (`GET /api/v1/projects/{project}/threads/{thread}/stream`) and for the project event feed:

`GET /api/v1/projects/{project}/events/stream`

- **Authentication, scope visibility, and authorization:** Uses the exact same Bearer authentication, project visibility boundary (`not_found` for foreign tenants/projects), `event.subscribe` grant and current-membership confirmation, and credential expiry (`ExpiresAt`, including human OIDC verified `exp` and service store `token_expires_at`) as `event.subscribe` and `event.read`. Execution credentials are refused (`forbidden`).
- **Query parameters and resume headers:**
  - `since` or `after` (optional opaque public event cursor matching `event.read`/`event.subscribe`) — backfills committed events strictly after that position (encoded `0` starts at the beginning of retained history). When omitted, starts live at the current committed cursor.
  - `Last-Event-ID` HTTP header (standard `EventSource` reconnect header) — takes precedence over `since`/`after` when present.
  - `type` (repeatable query parameter) — optional canonical lifecycle event type filter; unknown types or query parameters are refused with `400 invalid_input`.
- **Backfill to live:** Subscribe to per-scope wakeups (in-process hub plus best-effort NATS wakeups on `kodema.v1.<tenant>.<project>.events`) **before** backfilling from the durable `events` table through `event.read`. Emit each matching event once per connection in increasing [replay order](#evt-01). Wakeups and a bounded safety poll prompt another read; neither advances the cursor.
- **Credential expiry and revocation:** Active streams re-check credential expiry (`ExpiresAt`), principal enablement, and current membership on every drain and keepalive; the stream terminates cleanly at or before `ExpiresAt` (emitting no events past expiry) or when revoked/disabled/disconnected.
- **SSE frame schema:** Each event is flushed immediately as:
  ```text
  id: <opaque-cursor>
  event: <canonical-event-type>
  data: {"id":"...","cursor":"...","sequence":42,"type":"...","report_type":"...","source":{"kind":"...","principal_id":"..."},"at":"...","scope":{"tenant_id":"...","project_id":"..."},"subject_id":"...","subject_version":1,"correlation_id":"...","causation_id":"...","data":{...}}

  ```
  where `data` is the event's decoded JSON payload (rather than base64 bytes; non-JSON UTF-8 text is encoded as a JSON string). Periodic SSE comment frames (`: keepalive\n\n`) keep idle connections open across proxies.

## 3. Verified resource reports

An enforcing service submits its stable source event ID, allowed event type, resource, effect subject, and verification ID. Validate:

1. Current reporting service and binding permit the resource/event/schema.
2. Verification belongs to that service and matches resource, operation, and reported effect fields.
3. Actor/execution causation comes from the verification record, not the report body.
4. `(service, source-event-ID)` is new or identical content; changed replay is refused.

Accepted effects can be reported after the actor token expires/is revoked. Reporting still authenticates the service and never grants new actor authority. Custom publication cannot create a trusted `git.ref.updated` report. Failed report retry repeats reporting, not the effect.

## 4. Push processor

The processor scans **accepted events in the Control Plane event table**, not NATS. It selects API-posted pipeline definitions with [exact or anchored-prefix ref matches](03-admission.md#4-push-definitions) and their bound repository/source. Ignore deletions and any execution-originated push, including delayed reports and cross-pipeline cases.

For each `(pipeline ID, event ID)`, one common receipt freezes event content identity, first selected YAML, automatic-start service, supplied inputs, derived canonical push topic (`topic_kind`, `topic_key` via `DerivePushTopic` from trusted `(resource_id, canonical_ref, pipeline_id)`), any attached `thread_id`, and eventual result. Feature-branch pushes (`git.change`, `ShouldOpenVisibleTopicThread == true`) atomically find or open the single open topic thread via `FindOrOpenTopicThread` (`threads_open_topic`), freeze its `thread_id` into the selection receipt, pass `ThreadContext` into admission, and write `executions.thread_id`; default-branch CI (`ci.branch`, `QuietOnSuccess: true`) stays quiet before failure without opening a visible thread. Definition/binding edits and subsequent thread settlements cannot change a replay selection or mint a different thread: replay always targets the frozen `thread_id` from the persisted receipt. Current authority is still rechecked before a new effect; stored selection never becomes a permission cache.

Use the shared start operation. Record permanent refusal and publish its event; retry transient dependencies without skipping unfinished work. Mark an event complete only after durable results for all relevant selections. A resumable internal receipt state may record selection while external image resolution is pending; it is not another execution/start-intent lifecycle. The queued execution remains the sole dispatch record.

### TRG-01

**Isolate stalled push starts.** Preserve feed order for selections of the same `(tenant, project, resource, ref, pipeline)`. A transient failure in one such sequence MUST NOT prevent unrelated sequences from progressing. Keep deferred selections discoverable by due time, with bounded backoff. Bound each pass by work examined, not just results returned; finding pending work must not require rereading every completed event. Neither a retry nor a later selection may substitute a different thread or definition for a frozen receipt.

## 5. Broker independence and credential enforcement

With NATS unavailable, execution observation/advancement, request settlement, deadlines, task reply/queue, push handling, and dispatch continue from persisted state. Publication backlog grows visibly and drains with original IDs when the broker returns. Broker notifications may accelerate work, never own it.

NATS authentication/authorization derives current scope/roles/credential state. Rotation, revoke, disablement, request entry, expiry and terminal state invalidate live connections/subscriptions. Define the connection revalidation/invalidation mechanism in C02 and test it with a fake broker before real verification. No command subject or actor-specified scope is permitted.

## 6. Unit scenarios

- **E-ROUTER:** REST/MCP operation and error parity; unknown/invalid input; single dispatcher call.
- **E-RECEIPT:** duplicate/changed keys, crash after durable result, current-auth refusal before retry exposure.
- **E-STREAM:** state/event atomic command, stable IDs over publication failures, bounded backlog/log handling.
- **E-INGRESS:** wrong service/binding/type/verification/subject; forged scope/source; late valid report; changed source-ID replay.
- **E-PUSH:** exact refs, deletion/execution exclusion, config edits, current service revoke, transient failure and cursor recovery.
- **E-BROKER:** fake outage cannot block domain calls; scope filters; live connection invalidation.

Actual broker permissions, JetStream replay, PostgreSQL polling, cross-edge receipts, and outage behavior are integration tasks after G2.
