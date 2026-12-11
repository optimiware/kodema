# S08 — Operations, public edges, events, and push starts

Source: [events](../../KODEMA.md#events-and-operations), [push](../../KODEMA.md#pipeline-push-triggers-and-independent-services), [public operations](../../KODEMA.md#public-operations). Owners: P07, P08, P18, P21, P22. AC: 3, 14, 15, 19.

## 1. One operation router

Every application operation has one typed schema, authorization rule, shared handler binding, result schema, and error mapping. REST and MCP JSON-RPC decode into the same operation invocation. The client commands of `kodema` use REST through `client`. NATS never submits operations.

C01/C03 freeze the complete 66-operation canonical inventory (plus 12 alternate bindings) and 1:1 REST/MCP parity, published as OpenAPI 3.1 (`api/openapi.yaml` and `GET /api/v1/openapi.json`). Required families:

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

The MCP Streamable HTTP edge (`/mcp`) negotiates MCP protocol versions (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`, with `2025-06-18` fallback for other `202x-xx-xx` revisions), reports the running Kodema version in `serverInfo.version`, returns concise Kodema instructions in `initialize` (`instructions`), serves embedded version-matched Kodema documentation via `resources/list`, `resources/templates/list`, `resources/read` (`kodema://docs/<topic>`), `prompts/list`, and `prompts/get` without altering the 66-operation tool catalog, accepts `ping` (`{}`) and JSON-RPC notifications (`notifications/initialized`, `notifications/cancelled` -> `202 Accepted` with empty body), returns `405 Method Not Allowed` (`Allow: POST`) on `GET`/`DELETE /mcp`, and responds `401 Unauthorized` with `WWW-Authenticate: Bearer` (plus RFC 9728 `resource_metadata` pointing to `/.well-known/oauth-protected-resource` when discovery is configured) on unauthenticated `initialize`, `tools/list`, `tools/call`, `resources/*`, and `prompts/*` requests. `tools/list` advertises underscore-sanitized tool names (`^[A-Za-z0-9_-]{1,64}$`) with descriptions, `tools/call` accepts both underscore and canonical dotted operation names and both flat top-level arguments and the canonical `api.Request` envelope, `EncodeMCPResult` emits standard MCP `CallToolResult` (`content` + `structuredContent`), and domain/authorization refusals from `tools/call` return `CallToolResult` with `isError: true` carrying the structured `api.Error` (keeping JSON-RPC errors for protocol errors, `unauthenticated`, and `internal_failure`).

REST handler tests use in-process request/recorder objects; MCP tests use message fixtures and a fake dispatcher. Before G2 neither edge is connected to real capabilities. Schema parity tests enumerate the operation registry and ensure neither edge invents grants or hidden operations.

## 2. Event contract

A versioned envelope contains stable event ID, type, authenticated/verified source, occurrence timestamp, tenant/project scope, applicable subject identity/version, optional correlation/causation, and bounded data or authorized durable references. C03 freezes names, size limits, cursor behavior, and serialization fixtures.

State mutation, audit, and event publication intent commit together in PostgreSQL. The event table is the durable stream; publishing retries retain the same event IDs. Lifecycle events follow durable state, not speculative workload observations. Custom observations are authenticated and recorded before routing, and cannot impersonate lifecycle or decision facts.

NATS subject scope/source derives from identity. Separate Shell-owned facts and Userland observations. JetStream supplies durable at-least-once event delivery/replay; Core NATS supplies live logs/progress. Consumers deduplicate by event ID and tolerate reordering.

### Project HTTP Server-Sent Events stream (CLI, TUI, Web UI)

Alongside the 66 JSON RPC routes (plus 12 alternate bindings) and `/mcp`, the public HTTP edge exposes authorized, read-only Server-Sent Events (`text/event-stream`) streams for a project's event feed and for individual thread rooms (`GET /api/v1/projects/{project}/threads/{thread}/stream`), starting with:

`GET /api/v1/projects/{project}/events/stream`

- **Authentication, scope visibility, and authorization:** Uses the exact same Bearer authentication, project visibility boundary (`not_found` for foreign tenants/projects), `event.subscribe` grant and current-membership confirmation, and credential expiry (`ExpiresAt`, including human OIDC verified `exp` and service store `token_expires_at`) as `event.subscribe` and `event.read`. Execution credentials are refused (`forbidden`).
- **Query parameters and resume headers:**
  - `since` or `after` (optional opaque public event cursor matching `event.read`/`event.subscribe`) — backfills committed events strictly after that sequence (pass the encoded cursor for `0` to backfill from the beginning). When omitted, starts live at the current committed cursor.
  - `Last-Event-ID` HTTP header (standard `EventSource` reconnect header) — takes precedence over `since`/`after` when present.
  - `type` (repeatable query parameter) — optional canonical lifecycle event type filter; unknown types or query parameters are refused with `400 invalid_input`.
- **Zero-gap, zero-duplicate delivery:** The server subscribes to live per-scope wakeups (in-process post-commit/post-publish hub plus best-effort NATS wakeup subscription on `kodema.v1.<tenant>.<project>.events` when NATS is composed) **before** backfilling committed rows from the durable `events` table through `event.read`. Events are emitted strictly in monotonic `publish_sequence` order and deduplicated across the backfill-to-live boundary and reconnects. A bounded safety poll keeps streams responsive even when NATS is temporarily unavailable.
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

The processor scans **accepted events in the Shell event table**, not NATS. It selects API-posted pipeline definitions with exact `on.push` ref matches and their bound repository/source. Ignore deletions and any execution-originated push, including delayed reports and cross-pipeline cases.

For each `(pipeline ID, event ID)`, one common receipt freezes event content identity, first selected YAML, automatic-start service, supplied inputs, derived canonical push topic (`topic_kind`, `topic_key` via `DerivePushTopic` from trusted `(resource_id, canonical_ref, pipeline_id)`), any attached `thread_id`, and eventual result. Feature-branch pushes (`git.change`, `ShouldOpenVisibleTopicThread == true`) atomically find or open the single open topic thread via `FindOrOpenTopicThread` (`threads_open_topic`), freeze its `thread_id` into the selection receipt, pass `ThreadContext` into admission, and write `executions.thread_id`; default-branch CI (`ci.branch`, `QuietOnSuccess: true`) stays quiet before failure without opening a visible thread. Definition/binding edits and subsequent thread settlements cannot change a replay selection or mint a different thread: replay always targets the frozen `thread_id` from the persisted receipt. Current authority is still rechecked before a new effect; stored selection never becomes a permission cache.

Use the shared start operation. Record permanent refusal and publish its event; retry transient dependencies without skipping unfinished work. Advance the cursor only after recorded results for relevant selections. A resumable internal receipt state may record selection while external image resolution is pending; it is not another execution/start-intent lifecycle. The queued execution remains the sole dispatch record.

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
