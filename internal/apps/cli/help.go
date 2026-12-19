package cli

import (
	"fmt"
	"io"
	"strings"
)

// commandHelp holds concise usage and details for one command or subcommand.
type commandHelp struct {
	usage       string
	summary     string
	description string
}

const admissionHelp = `
Admission options:
  --instruction <text> | --stdin     Preserve exact bytes, including newlines
  --reference <KV>                   Ordered, repeatable; --clear-references replaces with []
  --pipeline <id>                    One-shot stored pipeline ID; Build defaults to project selection
  --agent-service-id <id>            Assert the Build pipeline's fixed service (--service); switch via pipeline
  --repository-resource-id <id>      First Build only; optional --target-ref refs/heads/<branch>
  --expected-work-commit <sha|none>  Candidate guard (alias --expected-candidate)
  --expected-work-revision <n>       Revision guard, including 0 (alias --expected-revision)
  --idempotency-key <key>            Replay only identical input, lifecycle and guards after uncertain delivery
  --watch                            Print receipt, then watch until terminal or a request (JSON: NDJSON)
Use both guards to detect a return to the same SHA. Existing-thread coding commands
read lifecycle and candidate once if --expected-version is omitted. To replay without a
read supply that version and the original guards. No automatic restart or guard retry.
Legacy forwarding on bound threads requires an explicit generic reader pipeline.
After admission, resume a disconnected watch with kodema watch <execution-id>.`

const repairHelp = `After revision_drift inspect thread show and the exact observed commit in Git.
Human Engineer/Admin only; stop writers and reconcile receives first. Supply all guards:
  --expected-version <lifecycle> --repository-resource-id <id> --repository-binding-version <v>
  --work-ref <full-ref> --expected-work-commit <sha|none> --expected-work-revision <n>
  --observed-work-commit <sha|none> --reason <text> [--idempotency-key <key>] [--output json]
Use none for confirmed absence only; a deleted ref requires reset. Retry uncertain delivery
with identical guards and key. A changed observation requires inspection and a new decision.`

var helpTopics = map[string]commandHelp{
	"login": {
		usage:   "kodema login [--device | --no-browser]",
		summary: "Sign in via OIDC and persist a human session",
		description: `Discovers the Kodema OAuth/OIDC configuration from /.well-known/kodema-configuration
and signs in using browser PKCE or the headless RFC 8628 device flow.

Flags:
  --device, --no-browser   Force the headless OAuth device authorization flow`,
	},
	"logout": {
		usage:       "kodema logout",
		summary:     "Revoke the refresh token and delete the local session",
		description: `Revokes the stored OIDC refresh token when bound to the configured server and deletes the local session file.`,
	},
	"refresh": {
		usage:       "kodema refresh",
		summary:     "Rotate the stored human session before expiry",
		description: `Refreshes the stored human OIDC session under the cross-process session lock.`,
	},
	"session": {
		usage:       "kodema session",
		summary:     "Show current human session issuer, server URL, and expiry",
		description: `Displays non-secret metadata about the persisted human session.`,
	},
	"whoami": {
		usage:   "kodema whoami [--offline]",
		summary: "Show current principal identity, kind, scope, roles, and memberships",
		description: `Displays the caller's Kodema principal identity (oidc-<hash>), kind, tenant,
project, roles, and project memberships. Queries principal.whoami on the server; a
failed query is an error. --offline derives oidc-<hash> from the saved session / JWT
claims instead.

Flags:
  --offline   Derive principal identity locally from session/JWT without calling the server`,
	},
	"logs": {
		usage:   "kodema logs <execution-id> [--action <id>] [--stream stdout|stderr] [-f|--follow] [--output <table|json>]",
		summary: "Read or stream decoded execution action logs",
		description: `Reads retained container logs for an execution action, automatically decoding
base64 log chunks into raw bytes in text mode (or structured JSON/NDJSON with --output json).
When --action is omitted in --follow mode, follows all sequential container actions in order
with action transition headers (skipping non-container request actions) and stops cleanly on
terminal states or when paused at a waiting request action.

Flags:
  --action <id>             Action ID (or action name) to read/follow logs from
  --stream stdout|stderr    Log stream to read (default: stdout)
  -f, --follow              Follow logs until terminal state (or paused request action)
  --output <table|json>     Output format (NDJSON when used with --follow)`,
	},
	"events": {
		usage:   "kodema events [--project <id>] [--type <type>...] [--since <cursor>] [--limit <n>] [-f|--follow] [--output <table|json>]",
		summary: "Read or live-stream decoded project events",
		description: `Reads committed project events via event.read or live-streams events in real time
over the authorized HTTP Server-Sent Events endpoint (GET /api/v1/projects/{project}/events/stream).
Automatically decodes base64 event data JSON into readable summaries or raw JSON objects.

Flags:
  --project, -p <id>     Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --type, -t <type>      Filter by lifecycle event type (repeatable or comma-separated)
  --since, --after <cur> Opaque event cursor to resume after
  --limit, -n <n>        Maximum events to read (or emit before stopping in --follow)
  -f, --follow           Stream live project events with cursor-resuming reconnect
  --output <table|json>  Output format (NDJSON when used with --follow)`,
	},
	"inbox": {
		usage:   "kodema inbox [--project <id>] [--kind <kind>] [--wide] [--wait] [--output <table|json>]",
		summary: "List or wait for pending request approvals, waiting threads, and failed threads",
		description: `Queries thread.inbox for the project (defaulting to --project, KODEMA_PROJECT, or 'kodema use')
and renders a table of actionable items (KIND, THREAD, EXECUTION, ACTION, VERSION, PROMPT/SUMMARY).
Stale git.ref.update requests whose target ref has moved are marked with a STALE badge.
With --wait, blocks on the project live event stream until at least one actionable item appears.

Flags:
  --project <id>         Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --kind <kind>          Filter by inbox kind (request, waiting_thread, failed_thread; repeatable)
  -w, --wide             Do not truncate long subject values or question text
  --wait                 Block until an actionable inbox item is present or arrives
  --output <table|json>  Output format`,
	},
	"approve": {
		usage:   "kodema approve <execution-id> [--action <id>] [--comment|--note <text>] [--candidate <sha>] [--allow-stale] [--output <k=v>]",
		summary: "Approve a waiting execution request action",
		description: `Resolves a waiting request action on <execution-id> with decision "pass".
When --action is omitted, inspects the execution and selects the single waiting request action.

Flags:
  --action <id>            Waiting request action ID (auto-detected when omitted)
  --comment, --note <text> Optional approval comment (persisted as decision note)
  --candidate <sha>        Verify the request subject.candidate matches <sha> before approving
  --allow-stale            Acknowledge target movement only; never overrides a stale candidate or Git policy
  --output <k=v>           Declared request response output pair (repeatable)`,
	},
	"reject": {
		usage:   "kodema reject <execution-id> [--action <id>] --reason <text> [--decision fail|revise] [--output <k=v>]",
		summary: "Reject a waiting execution request action",
		description: `Resolves a waiting request action on <execution-id> with decision "fail" (or "revise" with --decision revise).
When --action is omitted, inspects the execution and selects the single waiting request action.

Flags:
  --action <id>             Waiting request action ID (auto-detected when omitted)
  --reason <text>           Required rejection reason (persisted as decision note)
  --decision fail|revise    Resolution decision (default: fail)
  --output <k=v>            Declared request response output pair (repeatable)`,
	},
	"revise": {
		usage:   "kodema revise <execution-id> [--action <id>] --reason <text> [--output <k=v>]",
		summary: "Request revision on a waiting execution request action",
		description: `Resolves a waiting request action on <execution-id> with decision "revise".
Records a domain revision rejection (needs_revision), appends the reviewer feedback
atomically to the thread's conversation messages, and keeps the thread open without
escalating to the operator failure inbox.

Flags:
  --action <id>                   Waiting request action ID (auto-detected when omitted)
  --reason, --feedback <text>     Required revision feedback (persisted as note and thread message)
  --output <k=v>                  Declared request response output pair (repeatable)`,
	},
	"thread": {
		usage:   "kodema thread <subcommand> [arguments]",
		summary: "Create, build, run, list, inspect, comment on, start, restart, prompt, chat, ask, reply to, complete, and cancel threads",
		description: `Subcommands:
  create    kodema thread create --project <id> --title <t> [--parent <thread-id>] [--description <d>] [--pipeline <name|id>] [--input <k=v>] [--expected-base-from-ref <ref>] [--meta|--metadata <k=v>]
  run       kodema thread run --project <id> --title <t> [--intent build] [--pipeline <id>] [--parent <thread-id>] [--description <d>] [--input <k=v>] [--expected-base-from-ref <ref>] [--meta|--metadata <k=v>] [--completes-thread=false|--no-complete]
  list      kodema thread list --project <id> [--state <state>] [--parent <thread-id>]
  show      kodema thread show <thread-id> [--expand-refs] [--project <id>] [--output <text|table|json>]
  post      kodema thread post <thread-id> [--kind chat|prompt|agent|diff|ci|decision] [<body> | --stdin] [--ref <uri>...] [--mention <target>...] [--project <id>]
  watch     kodema thread watch <thread-id> [--project <id>] [--after-seq <n>] [--no-live] [--expand-refs] [--output <text|json>]
  comment   kodema thread comment <thread-id> [<body> | --stdin] [--ref <uri>...] [--project <id>] [--output <text|json>]
  build     kodema thread build <thread-id> <instruction> [--pipeline <id>] [--watch]
  repair    kodema thread <adopt-revision|reset-revision> <thread-id> <guards> --reason <text>
  start     kodema thread start <thread-id> [--intent build|stage|delivery] [--pipeline <name|id>] [--input <k=v>...] [--input-from-output <k=action.output>...] [--expected-base-from-ref <ref>] [--completes-thread=false|--no-complete] [--expected-version <v>]
  restart   kodema thread restart <thread-id> [--intent build|stage|delivery] [--reason <text>] [--pipeline <name|id>] [--input <k=v>...] [--input-from-output <k=action.output>...] [--expected-base-from-ref <ref>] [--completes-thread=false|--no-complete] [--expected-version <v>]
  prompt    kodema thread prompt <thread-id> [message] [--stdin] [--service <svc>] [--mode chat|plan] [--repo <repo>] [--base-ref <ref>] [--session fresh|reuse] [--no-watch]
  chat      kodema thread chat <thread-id> [--service <svc>] [--mode chat|plan] [--repo <repo>] [--base-ref <ref>] [--session fresh|reuse] [--watch]
  ask       kodema thread ask [<thread-id>] --question <text> --to <assignment> [--ref <ref>...]
  reply     kodema thread reply <thread-id> --answer <text>
  complete  kodema thread complete <thread-id> [--version <v>] [--reason <text>]
  cancel    kodema thread cancel <thread-id> [--expected-version <v>]`,
	},
	"thread create": {
		usage:   "kodema thread create [--project <id>] --title <t> [--parent <thread-id>] [--description <d>] [--pipeline <name|id>] [--input <k=v>] [--expected-base-from-ref <ref>] [--meta <k=v>]",
		summary: "Create an open thread in a project",
		description: `Invokes thread.create with an auto-generated idempotency key.

Flags:
  --project <id>                  Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --parent <thread-id>            Optional parent thread ID in the same project
  --title <text>                  Thread title (required)
  --description <text>            Optional thread description
  --pipeline <name|id>            Optional selected pipeline name or ID
  --input <k=v>                   Pipeline input key=value pair (repeatable)
  --expected-base-from-ref <ref>  Resolve expected_base from <ref> HEAD at admission (e.g. main or refs/heads/main)
  --meta, --metadata <k=v>        Thread metadata string key=value pair (repeatable)`,
	},
	"thread build": {
		usage:       "kodema thread build <thread-id> (<instruction> | --stdin) [--pipeline <id>] [--input k=v] [--expected-version <v>] [--output table|json]",
		summary:     "Start one coding Build from the recorded revision",
		description: "One thread.start with --intent build; no preliminary message or cancellation." + admissionHelp,
	},
	"thread adopt-revision": {
		usage:       "kodema thread adopt-revision <thread-id> <guards> --reason <text>",
		summary:     "Accept an inspected live commit as a new human revision, even if divergent",
		description: repairHelp,
	},
	"thread reset-revision": {
		usage:       "kodema thread reset-revision <thread-id> <guards> --reason <text>",
		summary:     "Rotate to an unborn work ref, preserving the recorded checkout and retired branch",
		description: repairHelp,
	},
	"project coding-defaults": {
		usage:   "kodema project coding-defaults [read|set|clear] [--project <id>] [--output json]",
		summary: "Read or replace project Build defaults",
		description: `Read first. Admin set and clear require --expected-version <coding_defaults_version>
and accept --idempotency-key <key>. Set replaces all fields: --pipeline <id> (required),
--repository-resource-id <id>, --target-ref <full-ref>, --agent-service-id <id> (fixed service).
Defaults apply to fresh Builds; they do not redirect a bound repository.`,
	},
	"thread run": {
		usage:   "kodema thread run [--project <id>] --title <t> [--intent build] [--pipeline <id>] [--parent <thread-id>] [--description <d>] [--input <k=v>] [--expected-base-from-ref <ref>] [--meta <k=v>] [--completes-thread=false|--no-complete]",
		summary: "Create and immediately start a thread on a pipeline",
		description: `Invokes thread.create_and_start with an auto-generated idempotency key.
Use stored IDs for coding runs. Generic pipelines also support names (resolved via pipeline.list).

Flags:
  --project <id>                  Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --parent <thread-id>            Optional parent thread ID in the same project
  --title <text>                  Thread title (required)
  --pipeline <name|id>            Required except with --intent build
  --description <text>            Optional thread description
  --input <k=v>                   Pipeline input key=value pair (repeatable)
  --expected-base-from-ref <ref>  Resolve expected_base from <ref> HEAD at admission (e.g. main or refs/heads/main)
  --meta, --metadata <k=v>        Thread metadata string key=value pair (repeatable)
  --completes-thread <bool>       Override whether execution success marks the thread done
  --no-complete                   Keep the thread open after execution success (alias for --completes-thread=false)
Only --intent build opts in at creation. No lifecycle guard on create.` + admissionHelp,
	},
	"thread list": {
		usage:       "kodema thread list [--project <id>] [--state <state>] [--parent <thread-id>]",
		summary:     "List threads in a project",
		description: `Lists threads for --project (or KODEMA_PROJECT / 'kodema use'), optionally filtered by --state and/or --parent.`,
	},
	"thread show": {
		usage:   "kodema thread show <thread-id> [--expand-refs] [--project <id>] [--output <text|table|json>]",
		summary: "Read a thread's state, versions, outstanding question, and chronological message timeline",
		description: `Invokes thread.read for <thread-id> and renders the thread metadata alongside its
chronological conversation timeline ([timestamp] <author>: <body> plus indented
refs: lines). Pass --expand-refs to fetch and display referenced kv:// bodies
inline (missing or unreadable refs are reported inline without failing).
--output json prints the full thread.read payload.

Flags:
  --expand-refs             Fetch and print referenced kv:// payloads inline
  --project, -p <id>        Project ID for --expand-refs KV lookups (defaults to KODEMA_PROJECT)
  --output <text|table|json> Output format`,
	},
	"thread post": {
		usage:   "kodema thread post <thread-id> [--kind chat|prompt|agent|diff|ci|decision] [<body> | --stdin] [--ref <uri>...] [--mention <target>...] [--meta <k=v>...] [--project <id>] [--output <text|json>]",
		summary: "Publish a typed durable frame to a thread's live timeline",
		description: `Publishes a durable frame (chat, prompt, agent, diff, ci, or decision) to
POST /api/v1/projects/{project}/threads/{thread}/frames. KV references in any
supported form (kv:sha256:<hex>, kv://sha256:<hex>) are canonicalized to
kv://sha256:<hex>.

Flags:
  --kind, -k <kind>         Frame kind: chat|prompt|agent|diff|ci|decision (default chat)
  --ref, --reference <uri>  Durable reference URI (repeatable, e.g. kv://sha256:...)
  --mention <target>        Explicit mention target (repeatable, e.g. service/<id>; @service/<id> mentions in body are also extracted)
  --meta <k=v>              Metadata key=value pair (repeatable)
  --stdin                   Read frame body from standard input
  --project, -p <id>        Project ID (defaults to KODEMA_PROJECT or 'kodema use')
  --id <frame-id>           Optional caller-supplied deduplication frame ID
  --output <text|json>      Output format`,
	},
	"thread watch": {
		usage:   "kodema thread watch <thread-id> [--project <id>] [--after-seq <n>] [--no-live] [--expand-refs] [--output <text|json>]",
		summary: "Stream a thread's live timeline over SSE",
		description: `Streams durable frames and live delta/presence events from
GET /api/v1/projects/{project}/threads/{thread}/stream. Stops cleanly once
the thread settles and its timeline is archived.

Flags:
  --project, -p <id>        Project ID (defaults to KODEMA_PROJECT or 'kodema use')
  --after-seq <n>           Resume after durable frame sequence <n>
  --no-live                 Suppress ephemeral delta and presence frames
  --expand-refs             Fetch and print referenced kv:// payloads inline
  --output <text|json>      Output format (json emits NDJSON events)`,
	},
	"thread comment": {
		usage:   "kodema thread comment <thread-id> [<body> | --stdin] [--ref <uri>...] [-p|--project <id>] [--expected-version <v>] [--output <text|json>]",
		summary: "Append a durable comment and optional references to a thread",
		description: `Posts a comment to <thread-id> via thread.comment with an auto-generated
idempotency key. When --expected-version is omitted, reads the current
content_version via thread.read and retries up to 3 times on version_conflict.

Flags:
  --ref, --reference <uri>  Durable reference URI (repeatable, e.g. kv://sha256:...)
  --stdin                   Read comment body from standard input
  --project, -p <id>        Optional project ID
  --expected-version <v>    Explicit thread content version (auto-fetched with retry when omitted)
  --idempotency-key <key>   Explicit idempotency key
  --output <text|json>      Output format`,
	},
	"thread start": {
		usage:   "kodema thread start <thread-id> [--intent build|stage|delivery] [--pipeline <name|id>] [--input <k=v>...] [--input-from-output <k=action.output>...] [--expected-base-from-ref <ref>] [--expected-version <v>]",
		summary: "Start a new execution for an existing thread, optionally switching pipeline stage and inputs",
		description: `Reads the current lifecycle version when --expected-version is omitted and invokes thread.start.
Passing --pipeline switches the thread's selected pipeline atomically (including transitioning a
completed stage to a new pipeline stage). Passing --input or --input-from-output updates inputs
atomically in the same transaction.

Flags:
  --project, -p <id>                      Project ID for resolving --pipeline by name (defaults to KODEMA_PROJECT or 'kodema use')
  --pipeline <name|id>                    Optional pipeline name or ID to switch to atomically
  --input <k=v>                           Pipeline input key=value pair (repeatable)
  --input-from-output <k=action.output>   Read input value from the thread's latest succeeded execution (repeatable)
  --expected-base-from-ref <ref>          Resolve expected_base from <ref> HEAD at admission (e.g. main or refs/heads/main)
  --expected-version <v>                  Thread lifecycle version (auto-fetched when omitted)
  --idempotency-key <key>                 Explicit idempotency key
  --output <table|json>                   Output format
Use --intent build, or --intent stage|delivery with a pipeline ID. Operator retry: omit selection and intent.` + admissionHelp,
	},
	"thread restart": {
		usage:   "kodema thread restart <thread-id> [--intent build|stage|delivery] [--reason <text>] [--pipeline <name|id>] [--input <k=v>...] [--input-from-output <k=action.output>...] [--expected-base-from-ref <ref>] [--expected-version <v>]",
		summary: "Supersede any active execution on an open thread and queue a fresh attempt",
		description: `Atomically cancels any active nonterminal execution on <thread-id> as superseded
(recording --reason without fabricating a review rejection), optionally switches
the pipeline and/or inputs, and queues a fresh replacement execution that waits
for confirmed stop of its predecessor before activating.

Flags:
  --reason <text>                         Optional reason recorded for superseding the active execution
  --project, -p <id>                      Project ID for resolving --pipeline by name (defaults to KODEMA_PROJECT or 'kodema use')
  --pipeline <name|id>                    Optional pipeline name or ID to switch to atomically
  --input <k=v>                           Pipeline input key=value pair (repeatable)
  --input-from-output <k=action.output>   Read input value from the thread's latest succeeded execution (repeatable)
  --expected-base-from-ref <ref>          Resolve expected_base from <ref> HEAD at admission (e.g. main or refs/heads/main)
  --expected-version <v>                  Thread lifecycle version (auto-fetched when omitted)
  --idempotency-key <key>                 Explicit idempotency key
  --output <table|json>                   Output format
No intent repeats interrupted coding selection. Supply --intent build|stage|delivery to select afresh.` + admissionHelp,
	},
	"thread ask": {
		usage:   "kodema thread ask [<thread-id>] --question <text> --to <role/<role>|service/<id>> [--ref <ref>...]",
		summary: "Pause a thread with a question and optional durable references",
		description: `Invokes thread.ask with an auto-generated idempotency key. Defaults <thread-id> to
$KODEMA_THREAD and reads the current lifecycle version via thread.read when
--expected-version is omitted.

Flags:
  -q, --question <text>         Question text to ask (required)
  --to, --assignment <target>   Assignee (role/<role> or service/<id>, required)
  --ref, --reference <ref>      Durable restoration reference (repeatable)
  --expected-version <v>        Thread lifecycle version (auto-fetched when omitted)
  --idempotency-key <key>       Explicit idempotency key
  --output <table|json>         Output format`,
	},
	"thread reply": {
		usage:       "kodema thread reply <thread-id> --answer <text>",
		summary:     "Answer a waiting thread's outstanding question and resume execution",
		description: `Reads the waiting question ID and versions from thread.read when omitted and invokes thread.reply.`,
	},
	"thread cancel": {
		usage:       "kodema thread cancel <thread-id> [--expected-version <v>]",
		summary:     "Cancel a thread",
		description: `Reads the current lifecycle version when --expected-version is omitted and invokes thread.cancel.`,
	},
	"thread complete": {
		usage:   "kodema thread complete <thread-id> [--version <v>] [--reason <text>]",
		summary: "Explicitly mark an open thread done",
		description: `Reads the current lifecycle version when --version / --expected-version is omitted and invokes thread.complete.

Flags:
  --version, --expected-version <v>  Thread lifecycle version (auto-fetched when omitted)
  --reason <text>                    Optional completion summary/reason
  --idempotency-key <key>            Explicit idempotency key
  --output <table|json>              Output format`,
	},
	"thread prompt": {
		usage:   "kodema thread prompt <thread-id> [message] [--stdin] [--service <svc>] [--mode chat|plan] [--repo <repo>] [--base-ref <ref>] [--session fresh|reuse] [--no-watch] [-p|--project <id>] [--output json|text]",
		summary: "Explore with a disposable read-only agent Turn",
		description: `Sends a single room prompt. A bound thread pins the recorded checkout at submission.
Migrate thread prompt --pipeline and implement/fix modes to thread build <id> <instruction>;
use thread start for generic pipelines.

Flags:
  --stdin                     Read prompt message from standard input
  --service <svc>             Target harness service ID (auto-selected when 1 enabled service exists)
  --mode <mode>               Turn mode: chat (default) or plan
  --repo <repo>               Optional repository input for the turn
  --base-ref <ref>            Optional base Git ref input for the turn
  --session <fresh|reuse>     Optional harness session policy
  --no-watch                  Return immediately after starting the turn without tailing SSE events
  -p, --project <id>          Project ID (defaults to global --project or KODEMA_PROJECT)
  --output <text|json>        Output format (default: text)`,
	},
	"thread chat": {
		usage:   "kodema thread chat <thread-id> [--service <svc>] [--mode chat|plan] [--repo <repo>] [--base-ref <ref>] [--session fresh|reuse] [--watch] [-p|--project <id>]",
		summary: "Open an interactive or watch-only live conversation loop on a thread",
		description: `Displays the thread header and existing conversation messages, subscribes to the
thread's live room (streaming chat, prompt, agent, diff, CI, decision,
ephemeral delta/presence, and read-only settled archive events when supported)
alongside live project SSE events, and enters an interactive prompt loop (or
read-only watch stream with --watch).

Interactive commands:
  <message> or @agent <msg>   Post prompt and run a turn in the active mode
  @<service> <msg>            Post a prompt mentioning service/<service> and dispatch/route to it
  /chat <msg>                 Post a quiet human-to-human chat frame (no agent turn unless @<service> mentioned)
  /steer <msg>                Send an authorized targeted turn.control steer directive to the active agent turn
  /pause [msg]                Send an authorized targeted turn.control pause directive to end the active agent turn
  /cancel <turn_id|@svc> [r]  Cancel one exact queued or running turn via turn.cancel without touching sibling turns
  /note <msg>                 Post a durable thread comment only (no agent turn)
  /mode <chat|plan>           Update active conversational turn mode
  /build <instruction>        Build against the displayed revision; /status refreshes it
  /draft                      Recover a refused Build instruction
  /run <pipeline> [k=v...]    Run a stored pipeline on the thread and tail progress
  /status                     Refresh and print thread, execution, and branch status
  /quit                       Exit cleanly and close the live streams

Flags:
  --service <svc>             Target harness service ID (auto-selected when 1 enabled service exists)
  --mode <mode>               Initial turn mode: chat (default), plan, implement, or fix
  --repo <repo>               Optional repository input for turns
  --base-ref <ref>            Optional base Git ref input for turns
  --session <fresh|reuse>     Optional harness session policy
  --watch                     Stream live thread events without reading interactive input
  -p, --project <id>          Project ID (defaults to global --project or KODEMA_PROJECT)`,
	},
	"member": {
		usage:   "kodema member <subcommand> [arguments]",
		summary: "List, grant, and revoke tenant or project memberships",
		description: `Subcommands:
  list     kodema member list [--project <id>]
  grant    kodema member grant <principal-or-subject> [--project <id>] --role <role>[,<role>...]
  revoke   kodema member revoke <principal-or-subject> [--project <id>] [--expected-version <v>]

Scope:
  Defaults to tenant scope unless --project / -p is explicitly passed on the CLI
  (never inherits KODEMA_PROJECT or the active project from 'kodema use').

Zero-hash principal derivation:
  Targets starting with "oidc-" are used directly. Otherwise, pass a subject,
  --subject <sub>, or --github <login> (mapped to "github:<lowercase-login>"),
  and kodema automatically discovers the OIDC issuer and derives oidc-<hash>.`,
	},
	"member list": {
		usage:   "kodema member list [--project <id>]",
		summary: "List tenant or project memberships and versions",
		description: `Invokes membership.list at tenant scope by default, or for --project <id> when
--project / -p is explicitly passed (never inherits KODEMA_PROJECT or 'kodema use').`,
	},
	"member grant": {
		usage:   "kodema member grant [<principal-or-subject>] [--subject <sub> | --github <login>] [--project <id>] --role <role>[,<role>...]",
		summary: "Grant tenant or project roles to a principal or OIDC subject",
		description: `Grants the complete role set (admin, engineer, reviewer, operator, viewer) via membership.grant.
Defaults to tenant scope unless --project / -p is explicitly passed (never inherits KODEMA_PROJECT or 'kodema use').
Automatically derives oidc-<hash> when given an OIDC subject or --github <login>.`,
	},
	"member revoke": {
		usage:   "kodema member revoke [<principal-or-subject>] [--subject <sub> | --github <login>] [--project <id>] [--expected-version <v>]",
		summary: "Revoke a principal's tenant or project membership",
		description: `Revokes a tenant membership by default (or a project membership when --project / -p
is explicitly passed; never inherits KODEMA_PROJECT or 'kodema use') via membership.revoke.
Looks up the current membership version via membership.list automatically when
--expected-version is omitted.`,
	},
	"init": {
		usage:   "kodema init <name> [--name <display-name>] [--default-branch <branch>] [--no-repo] [--no-use] [--open] [--empty] [--copy-members-from <project>] [--creator-role <role>...] [--tenant <id>] [--output <table|json>]",
		summary: "Bootstrap a new project, its default repository, and active project context",
		description: `Creates project <name> in the caller's tenant, provisions its default 1-to-1
Git repository <name> (default branch "main") unless --no-repo is passed, and
sets <name> as the active project context (equivalent to 'kodema use <name>')
unless --no-use is passed.

Flags:
  --name <display-name>            Display name, unique within the tenant (defaults to <name>)
  --default-branch, --branch <ref> Initial default branch for the default repo (default: main)
  --no-repo                        Create only the project without provisioning a default repo
  --no-use                         Do not overwrite the active CLI project context
  --open                           Provision the default repo with policy "open"
  --empty                          Skip seeding the initial empty root commit on the default branch
  --copy-members-from <project>    Copy human project memberships from an existing project
  --creator-role <role>[,<role>..] Override roles granted to the creator (repeatable)
  --tenant <id>                    Optional tenant ID (defaults to caller's tenant)
  --output <table|json>            Output format`,
	},
	"use": {
		usage:   "kodema use [<project> | - | --clear] [--output <table|json>]",
		summary: "Show, set, or clear the active default project context",
		description: `Persists the active default project in the workstation CLI context file
(under $KODEMA_CONFIG_DIR/context.json, $XDG_CONFIG_HOME/kodema/context.json,
or the user config directory alongside config.json and session.json).

Project-scoped commands resolve the project in precedence order:
  1. Explicit -p / --project flag
  2. KODEMA_PROJECT environment variable
  3. Explicit --config / KODEMA_CONFIG file "project"
  4. Active project set by 'kodema use'
  5. Ambient default (KODEMA_DEFAULT_PROJECT from env.sh, default config file, or 'kodema up' discovery)

Tenant-scoped commands (such as 'kodema member' and 'kodema project') never
inherit the active project implicitly.

Usage:
  kodema use <project>   Set the active default project
  kodema use             Show the current active default project
  kodema use --clear     Clear the active default project (alias: 'kodema use -')

Flags:
  --clear                Clear the persisted active project
  --output <table|json>  Output format`,
	},
	"project": {
		usage:   "kodema project <create|list|coding-defaults> [arguments]",
		summary: "Create and list projects or manage coding defaults",
		description: `Subcommands:
  coding-defaults  kodema project coding-defaults [read|set|clear]
  create   kodema project create <id> [--name <name>] [--copy-members-from <project>] [--output <table|json>]
  list     kodema project list [--output <table|json>]`,
	},
	"project create": {
		usage:   "kodema project create <id> [--name <name>] [--copy-members-from <project>] [--creator-role <role>...] [--output <table|json>]",
		summary: "Create a project in the caller's tenant and initialize memberships",
		description: `Creates a project via project.create (tenant_id defaults from the authenticated
caller's tenant) and automatically grants the authenticated creator project roles
so they are not locked out of the new project. Use --copy-members-from <project>
to copy existing human memberships from another project in the same tenant.

Flags:
  --name <name>                    Display name, unique within the tenant (defaults to <id>)
  --copy-members-from <project>    Copy human project memberships from an existing project
  --creator-role <role>[,<role>..] Override roles granted to the creator (repeatable)
  --tenant <id>                    Optional tenant ID (defaults to caller's tenant)
  --idempotency-key <key>          Explicit idempotency key
  --output <table|json>            Output format`,
	},
	"project list": {
		usage:   "kodema project list [--tenant <id>] [--output <table|json>]",
		summary: "List visible projects in the caller's tenant",
		description: `Lists visible projects via project.list. The tenant defaults automatically from
the authenticated caller's tenant when --tenant is omitted.

Flags:
  --tenant <id>          Optional tenant ID (defaults to caller's tenant)
  --output <table|json>  Output format`,
	},
	"repo": {
		usage:   "kodema repo <create|list|grant|protect> [arguments]",
		summary: "Provision, list, and configure policy for managed Git repositories",
		description: `Subcommands:
  create   kodema repo create (<name> | --path <explicit>) [--project <id>] [--default-branch <branch>] [--open] [--empty] [--output <table|json>]
  list     kodema repo list [--project <id>] [--output <table|json>]
  grant    kodema repo grant <repo> --service <svc>|--role <role> --refs <ref-or-prefix> --perm <R|RW|RW+> [--project <id>]
  protect  kodema repo protect <repo> [--branch main] [--reviewer reviewer] [--project <id>]`,
	},
	"repo create": {
		usage:   "kodema repo create (<name> | --path <explicit>) [--project <id>] [--default-branch <branch>] [--open|--policy <governed|open>] [--empty] [--resource-id <id>] [--binding-id <id>] [--service-id <id>] [--trusted-origin <url>...] [--output <table|json>]",
		summary: "Provision a Git repository and register its project resource binding",
		description: `Onboards a Git repository in one step via repository.create: registers the
project's Git resource binding (with instance-derived trusted_origins, enforcing
service, operations and reportable_events), initializes the bare repository with
an initial empty root commit on the default branch (unless --empty is set), and
commits its admin/conf/git.conf stanza (with option resource = <resource-id>) on
the configured Git companion over HTTP.

By default (--policy governed), the default branch requires verified execution,
human reviewer approval, and disjoint rebase, while refs/heads/work/ allows
@admin, @engineer, @execution, and project-scoped @service principals. Pass
--open (or --policy open) for a prototype preset without approval gates on the
default branch, and upgrade later with 'kodema repo protect <repo>'.

Repository naming:
  - In project <project>, a bare name <name> != <project> without "/" is
    auto-namespaced as "<project>/<name>" (for example "api" in project
    "pomodoro" creates "pomodoro/api" with resource "git-pomodoro-api").
  - When <name> == <project>, the 1-to-1 repo "<project>" is created directly.
  - Explicit slash paths (such as "org/repo" or "pomodoro/api") and --path
    <explicit> bypass auto-namespacing and use the exact repository path.

Flags:
  --project, -p <id>         Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --path <explicit>          Exact tenant-relative repository path (escape hatch; skips auto-namespacing; cannot be combined with <name>)
  --default-branch <branch>  Initial default branch name (default: main)
  --open                     Use the open/prototype policy preset (no approval gate on default branch)
  --policy <governed|open>   Policy preset (default: governed)
  --empty                    Skip seeding the initial empty root commit on the default branch
  --resource-id <id>         Registered resource ID (defaults to git-<normalized-name>)
  --binding-id <id>          Resource binding ID (defaults to resource ID)
  --service-id <id>          Enforcing Git service account ID (defaults to server config, usually "git")
  --trusted-origin <url>     Trusted Git origin override (repeatable; defaults to instance origins)
  --idempotency-key <key>    Explicit idempotency key
  --output <table|json>      Output format`,
	},
	"repo list": {
		usage:   "kodema repo list [--project <id>] [--output <table|json>]",
		summary: "List registered Git repositories in a project",
		description: `Lists registered Git repositories for --project (or KODEMA_PROJECT / 'kodema use')
via repository.list, including resource IDs, enforcing service, branch and clone URL.

Flags:
  --project, -p <id>     Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --output <table|json>  Output format`,
	},
	"repo grant": {
		usage:   "kodema repo grant <repo> --service <svc>|--role <role> --refs <ref-or-prefix> --perm <R|RW|RW+> [--project <id>] [--output <table|json>]",
		summary: "Declaratively grant a service or role Git access on a project repository",
		description: `Atomically updates the repository's stanza in admin/conf/git.conf via
repository.grant (admin-only) without manually cloning or editing admin.git.
Other repository stanzas and comments are preserved, and the updated policy is
validated before committing.

Flags:
  --project, -p <id>         Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --service <id>             Explicit service account ID to grant (mutually exclusive with --role)
  --role <role>              Role or principal class: admin, engineer, reviewer, operator, viewer, execution, service, or all
  --refs <ref-or-prefix>     Anchored ref or trailing-slash prefix (for example refs/heads/work/ or refs/heads/main; optional for R)
  --perm <R|RW|RW+>          Permission to grant: R (read), RW (create/fast-forward), or RW+ (rewind/delete)
  --output <table|json>      Output format`,
	},
	"repo protect": {
		usage:   "kodema repo protect <repo> [--branch main] [--reviewer reviewer] [--project <id>] [--output <table|json>]",
		summary: "Upgrade a repository branch to governed execution + reviewer protection",
		description: `Atomically upgrades a repository branch in admin/conf/git.conf via
repository.protect (admin-only) to governed protection:
  RW refs/heads/<branch> = @execution
  option approve.refs/heads/<branch> = <reviewer>
  option approve-rebase.refs/heads/<branch> = disjoint

Use this to graduate an --open prototype repository or protect an additional
release branch without manually editing admin.git.

Flags:
  --project, -p <id>     Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --branch <branch>      Branch name to protect (default: main)
  --reviewer <role>      Human role required to approve updates (default: reviewer)
  --output <table|json>  Output format`,
	},
	"mcp": {
		usage:   "kodema mcp <stdio|install> [arguments]",
		summary: "Bridge MCP over stdio or configure Claude Code, Cursor, Codex, or OpenCode",
		description: `Subcommands:
  stdio     Bridge newline-delimited JSON-RPC 2.0 on stdin/stdout to <API_URL>/mcp
  install   Print or write MCP server configuration for claude, cursor, codex, or opencode`,
	},
	"mcp stdio": {
		usage:   "kodema mcp stdio",
		summary: "Run the authenticated JSON-RPC 2.0 stdio-to-HTTP MCP bridge",
		description: `Reads newline-delimited JSON-RPC 2.0 messages from stdin, forwards each to
<API_URL>/mcp with Bearer authentication (auto-refreshing OIDC sessions as needed)
and --ca-file TLS trust, and writes non-empty JSON-RPC responses as single lines to stdout.
A request that cannot be delivered is answered with a JSON-RPC error; the bridge keeps running.`,
	},
	"mcp install": {
		usage:   "kodema mcp install [claude|cursor|codex|opencode] [--name kodema] [--config-file <path>] [--local] [--print]",
		summary: "Print or install the kodema MCP server entry for an AI coding tool",
		description: `Configures an MCP client to invoke 'kodema --url <url> [--ca-file <path>] [--session <path>] mcp stdio'.
Preserves an explicit --session path and prefers a refreshing human session over an ambient
KODEMA_CREDENTIAL_FILE when available. Warns on stderr if embedding a short-lived local admin token,
an expiring JWT, or a project-scoped JWT pinned to a single project.

Targets:
  claude     ~/.claude.json (or .mcp.json with --local)
  cursor     ~/.cursor/mcp.json
  codex      ~/.codex/config.toml
  opencode   ~/.config/opencode/opencode.json (or opencode.json with --local)

Flags:
  --name <name>          MCP server name (default: kodema)
  --config-file <path>   Explicit config file path to update
  --local                Write project-local config (claude and opencode targets only)
  --print                Print configuration snippet to stdout without writing files`,
	},
	"docs": {
		usage:   "kodema docs [<topic> | --list | --all | --instructions | install ...]",
		summary: "Read or install embedded Kodema documentation offline",
		description: `Reads version-locked Kodema documentation embedded in this binary (the same
documentation served by Kodema's MCP instructions, resources, and prompts).

Subcommands:
  install   kodema docs install [--target agents|claude|opencode|all] [--dest <dir>]

Flags:
  --list           List available embedded documentation topics (default when no topic is given)
  --all            Print every documentation topic concatenated as Markdown
  --instructions   Print the concise MCP system instructions overview
  --output <fmt>   Output format (table|json)`,
	},
	"docs install": {
		usage:   "kodema docs install [--target agents|claude|opencode|all] [--dest <dir>] [--output <table|json>]",
		summary: "Install embedded Kodema documentation as a portable Agent Skill",
		description: `Materializes the embedded Kodema product docs as SKILL.md plus references/<topic>.md
in the selected harness skill directory under --dest (default: current directory).

Targets:
  agents     <dest>/.agents/skills/kodema   (default; discovered by OpenCode, Codex, and compatible harnesses)
  claude     <dest>/.claude/skills/kodema
  opencode   <dest>/.opencode/skills/kodema
  all        All three directories above

Flags:
  --target <target>   Skill directory target (default: agents)
  --dest, --dir <p>   Destination root directory (default: .)
  --output <fmt>      Output format (table|json)`,
	},
	"context": {
		usage:   "kodema context <pull|list|show> [arguments]",
		summary: "Pull, validate, and inspect shared Git context repositories and Markdown skills",
		description: `Works with tenant/project Git context repositories (<tenant>/context,
<tenant>/<project>/context) using $KODEMA_GIT_URL and Kodema's secret-free
Markdown skill validator.

Subcommands:
  pull   kodema context pull --repo <repo>[@<ref>]... [--git-url <url>] [--dest <dir>] [--target agents|claude|opencode|all] [--agents-md <path>] [--include-kodema-docs]
  list   kodema context list [--dir <path>] [--output <table|json>]
  show   kodema context show <skill-name> [--dir <path>] [--output <table|json>]`,
	},
	"context pull": {
		usage:   "kodema context pull --repo <repo>[@<ref>]... [--git-url <url>] [--ref <ref>] [--dest <dir>] [--target agents|claude|opencode|all] [--agents-md <path>] [--include-kodema-docs] [--output <table|json>]",
		summary: "Pull shared Git context repos and materialize validated skills and docs",
		description: `Clones one or more context repositories from --git-url or $KODEMA_GIT_URL
(defaulting to <server>/git when --server is configured), validates every skill
and Markdown document for symlink safety, size bounds, and secret leaks, and
materializes skills into harness-discoverable directories plus non-skill docs
into <dest>/.kodema/context/<repo>/. Later --repo entries override earlier ones
on colliding skill names.

Flags:
  -r, --repo <repo>[@<ref>]   Context repository path or URL (repeatable; positionals also accepted)
  --git-url <url>             Git base URL (defaults to $KODEMA_GIT_URL or <server>/git)
  --ref <ref>                 Default branch, tag, or commit SHA for repos without @<ref>
  --dest, --dir <path>        Destination root directory (default: .)
  --target <target>           Skill directory target: agents (default), claude, opencode, or all
  --agents-md <path>          Create or update a managed context summary block in <path> (e.g. AGENTS.md)
  --include-kodema-docs       Also install Kodema's embedded product docs as the 'kodema' skill
  --output <table|json>       Output format`,
	},
	"context list": {
		usage:   "kodema context list [--dir <path>] [--output <table|json>]",
		summary: "Validate and list skills and docs in a local context repository",
		description: `Inspects a local context repository directory (default: .) offline, validating
skills and Markdown docs for slug syntax, symlink safety, size bounds, and
credential leaks.

Flags:
  -d, --dir <path>        Context repository directory (default: .)
  --output <table|json>   Output format`,
	},
	"context show": {
		usage:   "kodema context show <skill-name> [--dir <path>] [--output <table|json>]",
		summary: "Validate and print one skill from a local context repository",
		description: `Loads and validates one named skill from a local context repository directory
(default: .) and prints its Markdown content (or JSON with --output json).

Flags:
  -d, --dir <path>        Context repository directory (default: .)
  --output <table|json>   Output format`,
	},
	"pipeline": {
		usage:   "kodema pipeline <apply|init|render|templates|list|show|delete> [arguments]",
		summary: "Scaffold, apply, render, list templates, inspect, and delete pipelines",
		description: `Subcommands:
  init       kodema pipeline init [--dir <path>] [--project <id>] [--repo <name>] [--resource-id <id>] [--image <ref>] [--branch <name>] [--force] [--output <table|json>]
  apply      kodema pipeline apply <directory|file> [--project <id>] [--output <table|json>]
  render     kodema pipeline render <file> [--project <id>]
  templates  kodema pipeline templates [show <ref>] [--yaml] [--output <table|json>]
  list       kodema pipeline list [--project <id>] [--output <table|json>]
  show       kodema pipeline show <name|id> [--project <id>] [--yaml] [--output <table|json>]
  delete     kodema pipeline delete <name|id> [--project <id>] [--expected-version <v>] [--output <table|json>]

Note:
  'kodema pipeline init' works 100% offline and scaffolds a commented 3-pipeline
  Reference SDLC starter (coding-build.yaml, coding-verify.yaml, coding-delivery.yaml, implement.yaml, verify-and-merge.yaml, build-and-publish.yaml,
  and README.md). 'kodema pipeline apply' derives each pipeline's name from its
  filename without the .yaml/.yml extension (for example, implement.yaml applies as
  pipeline "implement") and pre-renders local ./ and built-in kodema/*@v1 compile-time
  'uses:' templates while expanding authorized git://<repo>/<path>@<ref> templates on
  the server.`,
	},
	"pipeline init": {
		usage:   "kodema pipeline init [--dir <path>] [--project <id>] [--repo <name>] [--resource-id <id>] [--image <ref>] [--branch <name>] [--force] [--output <table|json>]",
		summary: "Scaffold the Reference SDLC starter bundle offline",
		description: `Generates a working, richly commented Kodema SDLC starter bundle offline
(with zero server dependency):

  coding-build.yaml       Managed Build (supply an OpenCode + Git image)
  coding-verify.yaml      Pinned reader stage
  coding-delivery.yaml    Protected review and delivery
  implement.yaml          Generic stage 1: checkout work branch, run implementation/agent, push & emit outputs
  verify-and-merge.yaml   Stage 2: verify -> 3-way review gate -> same-execution rebase & merge
  build-and-publish.yaml  Stage 3: build once -> [optional operator gate] -> publish immutable artifact
  README.md               Reference SDLC methodology, dry-run walkthrough, and customization guide

When --project, KODEMA_PROJECT, or an active 'kodema use' project is available (or
--repo / --resource-id are passed), the generated pipelines pre-fill sensible input
defaults while remaining overridable at runtime. Existing files are never overwritten
unless --force is passed.

Flags:
  -d, --dir <path>         Destination directory (default: .kodema/pipelines)
  -p, --project <id>       Project ID used to pre-fill repo & resource defaults
  -r, --repo <name>        Git repository name/path (defaults to project ID when set)
  --resource-id <id>       Registered Git resource ID (auto-derived from repo when set)
  --image <ref>            Container image reference (default: digest-pinned Alpine + git)
  --branch <name>          Protected target branch name or refs/heads/<name> (default: main)
  -f, --force              Overwrite existing files in the destination directory
  --output <table|json>    Output format`,
	},
	"pipeline apply": {
		usage:   "kodema pipeline apply <directory|file> [--project <id>] [--idempotency-key <key>] [--output <table|json>]",
		summary: "Apply the .yaml/.yml pipeline definitions in a directory, or one file",
		description: `Applies every non-hidden .yaml/.yml file in <directory>, or the one .yaml/.yml <file>, to the
configured project via pipeline.apply. Files using compile-time 'uses:' templates expand
local ./ and built-in kodema/*@v1 templates offline and authorized git://<repo>/<path>@<ref>
templates on the server into canonical flat Kodema YAML before storage; plain files without
'uses:' are sent unchanged. The pipeline name is derived from each filename without its .yaml
or .yml extension (for example, ci/build.yaml is stored as pipeline "build"). With --output json,
emits structured JSON containing pipeline_id and version.

Flags:
  --project, -p <id>       Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --idempotency-key <key>  Explicit caller idempotency key (single-file apply only; fresh key generated per apply by default)
  --output <table|json>    Output format`,
	},
	"pipeline render": {
		usage:   "kodema pipeline render <file> [--project <id>]",
		summary: "Expand compile-time pipeline templates and print canonical flat YAML",
		description: `Expands compile-time 'uses:' templates into canonical flat Kodema YAML, validates the
result against the pipeline decoder, and writes the expanded YAML to stdout.

Files referencing only built-in kodema/*@v1 and local ./ relative templates (confined to
<file>'s directory) render 100% offline without contacting a server. Files referencing
git://<repo>/<path>@<ref> templates (or multi-segment git://<repo>//<path>@<ref>) expand
any enclosing local ./ wrappers offline and resolve git:// templates through the server's
authorized render endpoint.

Flags:
  --project <id>         Project ID for git:// templates (defaults to global --project, KODEMA_PROJECT, or 'kodema use')`,
	},
	"pipeline templates": {
		usage:   "kodema pipeline templates [show <ref>] [--output <table|json>]",
		summary: "List or inspect embedded built-in pipeline templates offline",
		description: `Lists the embedded built-in kodema/*@v1 pipeline templates offline, or inspects
one template's parameters and raw YAML with 'kodema pipeline templates show <ref>'.

Subcommands:
  show   kodema pipeline templates show <ref> [--yaml] [--output <table|json>]

Flags:
  --output <table|json>  Output format`,
	},
	"pipeline templates show": {
		usage:   "kodema pipeline templates show <ref> [--yaml] [--output <table|json>]",
		summary: "Inspect parameters and template YAML for one built-in pipeline template",
		description: `Displays metadata, declared parameters, defaults, and raw YAML for one embedded
built-in pipeline template (for example, kodema/verify-go@v1) offline.

Flags:
  --yaml                 Print only the raw template YAML to stdout
  --output <table|json>  Output format`,
	},
	"pipeline list": {
		usage:       "kodema pipeline list [--project <id>] [--output <table|json>]",
		summary:     "List stored pipelines in a project",
		description: `Lists stored pipelines for --project (or KODEMA_PROJECT / 'kodema use') via pipeline.list.`,
	},
	"pipeline show": {
		usage:   "kodema pipeline show <name|id> [--project <id>] [--yaml] [--output <table|json>]",
		summary: "Read a stored pipeline's metadata and YAML definition",
		description: `Reads a stored pipeline via pipeline.read, accepting either a pipeline ID or a
stored pipeline name (resolved via pipeline.list).

Flags:
  --project <id>         Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --yaml                 Print only the raw pipeline YAML bytes to stdout
  --output <table|json>  Output format`,
	},
	"pipeline delete": {
		usage:   "kodema pipeline delete <name|id> [--project <id>] [--expected-version <v>] [--output <table|json>]",
		summary: "Delete a stored pipeline definition",
		description: `Deletes a stored pipeline via pipeline.delete, accepting either a pipeline ID or
a stored pipeline name. When --expected-version is omitted, looks up the current
pipeline version via pipeline.list automatically.

Flags:
  --project <id>          Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --expected-version <v>  Expected pipeline version (auto-fetched when omitted)
  --idempotency-key <k>   Explicit idempotency key
  --output <table|json>   Output format`,
	},
	"execution": {
		usage:   "kodema execution <list|inspect|watch|cancel> [arguments]",
		summary: "List, inspect, watch, and cancel executions",
		description: `Subcommands:
  list      kodema execution list [--project <id>] [--thread <id>] [--pipeline <name|id>] [--state <state>]
  inspect   kodema execution inspect <execution-id>
  watch     kodema execution watch <execution-id>
  cancel    kodema execution cancel <execution-id> [--expected-version <v>]`,
	},
	"execution list": {
		usage:   "kodema execution list [--project <id>] [--thread <id>] [--pipeline <name|id>] [--state <state>] [--output <table|json>]",
		summary: "List executions in a project",
		description: `Lists executions for --project (or KODEMA_PROJECT / 'kodema use') via execution.list.

Flags:
  --project <id>         Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --thread <id>          Filter by thread ID
  --pipeline <name|id>   Filter by pipeline name or ID
  --state <state>        Filter by execution state (queued, running, succeeded, failed, cancelled)
  --output <table|json>  Output format`,
	},
	"cancel": {
		usage:   "kodema cancel <execution-id> [--expected-version <v>] [--idempotency-key <k>] [--output <table|json>]",
		summary: "Cancel a running or queued execution",
		description: `Cancels <execution-id> via execution.cancel. When --expected-version is omitted,
inspects the execution to read its current version and generates an idempotency key.`,
	},
	"service": {
		usage:   "kodema service <create|list|update|enable|disable|credential> [arguments]",
		summary: "Manage project or tenant-wide service accounts and service credentials",
		description: `Subcommands:
  create      kodema service create <service-id> [--project <id> | --tenant-wide] [--role <r>[,<r>...]] [--capability <c>[,<c>...]]
  list        kodema service list [--project <id> | --tenant-wide]
  update      kodema service update <service-id> [--project <id>] [--role <r>[,<r>...]] [--capability <c>[,<c>...]] [--expected-version <v>]
  enable      kodema service enable <service-id> [--project <id>] [--expected-version <v>]
  disable     kodema service disable <service-id> [--project <id>] [--expected-version <v>]
  credential  kodema service credential <issue|rotate|revoke> <service-id> [flags]`,
	},
	"service create": {
		usage:       "kodema service create <service-id> [--project <id> | --tenant-wide] [--role <r>[,<r>...]] [--capability <c>[,<c>...]] [--output <table|json>]",
		summary:     "Create a project or tenant-wide service account",
		description: `Creates a service account via service.create with an auto-generated idempotency key. Pass --capability agent to allow conversational turn invocations, and --tenant-wide (requires tenant admin) to create a tenant-scoped service account.`,
	},
	"service list": {
		usage:       "kodema service list [--project <id> | --tenant-wide] [--output <table|json>]",
		summary:     "List project or tenant-wide service accounts",
		description: `Lists service accounts (including roles and capabilities) for --project (or KODEMA_PROJECT / 'kodema use'), or tenant-wide service accounts with --tenant-wide, via service.list.`,
	},
	"service update": {
		usage:       "kodema service update <service-id> [--project <id>] [--role <r>[,<r>...]] [--capability <c>[,<c>...]] [--expected-version <v>]",
		summary:     "Update a service account's roles and/or capabilities",
		description: `Updates a service account's roles and/or capabilities via service.update. When only --capability (or only --role) is supplied, the omitted field is preserved from service.list so unrelated permissions are not clobbered.`,
	},
	"service enable": {
		usage:       "kodema service enable <service-id> [--project <id>] [--expected-version <v>]",
		summary:     "Enable a disabled service account",
		description: `Enables a service account via service.enable. Looks up the current version via service.list when --expected-version is omitted.`,
	},
	"service disable": {
		usage:       "kodema service disable <service-id> [--project <id>] [--expected-version <v>]",
		summary:     "Disable a service account and revoke its credentials",
		description: `Disables a service account via service.disable. Looks up the current version via service.list when --expected-version is omitted.`,
	},
	"service credential": {
		usage:   "kodema service credential <issue|rotate|revoke> <service-id> [flags]",
		summary: "Issue, rotate, or revoke service account credentials",
		description: `Subcommands:
  issue    kodema service credential issue <service-id> [--ttl <duration|sec>] [--out <path>] [--rotate-if-present] [--project <id> | --tenant-wide] [--expected-version <v>]
  rotate   kodema service credential rotate <service-id> [--ttl <duration|sec>] [--out <path>] [--project <id> | --tenant-wide] [--expected-version <v>]
  revoke   kodema service credential revoke <service-id> [--project <id> | --tenant-wide] [--expected-version <v>]`,
	},
	"service credential issue": {
		usage:   "kodema service credential issue <service-id> [--ttl <duration|sec> | --ttl-seconds <n>] [--out <path>] [--rotate-if-present] [--project <id> | --tenant-wide] [--expected-version <v>]",
		summary: "Issue a one-time credential token for a service account",
		description: `Issues a service credential via service.credential.issue (default TTL: 24h / 86400s).
Accepts Go durations, day suffixes (e.g. --ttl 7d or --ttl 30d), or whole seconds.
Pass --out <path> to write the token atomically with 0600 permissions without printing
the plaintext token to stdout. Pass --rotate-if-present to rotate instead if the service
already holds a current credential. Looks up the service version via service.list when
--expected-version is omitted (pass --tenant-wide for tenant-scoped service accounts).`,
	},
	"service credential rotate": {
		usage:   "kodema service credential rotate <service-id> [--ttl <duration|sec> | --ttl-seconds <n>] [--out <path>] [--project <id> | --tenant-wide] [--expected-version <v>]",
		summary: "Rotate a service account's credential token",
		description: `Rotates a service credential via service.credential.rotate (default TTL: 24h / 86400s).
Accepts Go durations, day suffixes (e.g. --ttl 7d or --ttl 30d), or whole seconds.
Pass --out <path> to write the token atomically with 0600 permissions without printing
the plaintext token to stdout. Looks up the service version via service.list when
--expected-version is omitted (pass --tenant-wide for tenant-scoped service accounts).`,
	},
	"service credential revoke": {
		usage:   "kodema service credential revoke <service-id> [--project <id> | --tenant-wide] [--expected-version <v>]",
		summary: "Revoke a service account's active credential",
		description: `Revokes a service credential via service.credential.revoke.
Looks up the service version via service.list when --expected-version is omitted
(pass --tenant-wide for tenant-scoped service accounts).`,
	},
	"secret": {
		usage:   "kodema secret <set|list|delete> [arguments]",
		summary: "Set, list, and delete project or tenant-wide secrets",
		description: `Subcommands:
  set      kodema secret set <name> [<value> | --value <v> | --value-file <path> | --stdin] [--project <id> | --tenant-wide]
  list     kodema secret list [--project <id> | --tenant-wide]
  delete   kodema secret delete <name> [--project <id> | --tenant-wide] [--expected-version <v>]`,
	},
	"secret set": {
		usage:       "kodema secret set <name> [<value> | --value <v> | --value-file <path> | --stdin] [--project <id> | --tenant-wide] [--expected-version <v>] [--output <table|json>]",
		summary:     "Write a project or tenant-wide secret value",
		description: `Stores a project or tenant-wide secret via secret.write. Pass --tenant-wide (tenant admin only) to share across projects in the tenant. Pass --expected-version <v> to update an existing secret. The value is never printed back to stdout or stderr.`,
	},
	"secret list": {
		usage:       "kodema secret list [--project <id> | --tenant-wide] [--output <table|json>]",
		summary:     "List project or tenant-wide secret metadata (names and versions, never values)",
		description: `Lists secret metadata for --project (or KODEMA_PROJECT / 'kodema use') or --tenant-wide via secret.metadata.list.`,
	},
	"secret delete": {
		usage:   "kodema secret delete <name> [--project <id> | --tenant-wide] [--expected-version <v>] [--output <table|json>]",
		summary: "Delete a project or tenant-wide secret",
		description: `Deletes a project or tenant-wide secret via secret.delete. Reads current metadata version via
secret.metadata.read automatically when --expected-version is omitted.`,
	},
	"kv": {
		usage:   "kodema kv <put|get> [arguments]",
		summary: "Store and retrieve project-scoped immutable content-addressed KV objects",
		description: `Subcommands:
  put   kodema kv put [<file>|-] [--project <id>] [--content-type <mime>] [--output <table|json>]
  get   kodema kv get <key> [--project <id>] [--out <file>] [--output <table|json>]

Keys are derived server-side from SHA-256(bytes) in the canonical form
kv:sha256:<64-lowercase-hex> (maximum payload 16 MiB). Inside a workload
container ($KODEMA_EXECUTION set), --project is resolved automatically when
omitted.`,
	},
	"kv put": {
		usage:   "kodema kv put [<file>|-] [--project <id>] [--content-type <mime>] [--output <table|json>]",
		summary: "Store bounded immutable bytes in the project KV store and print the kv:sha256 key",
		description: `Reads bytes from <file> (or standard input when '-' or omitted), uploads them
via kv.put (maximum 16 MiB), and prints the resulting kv:sha256:<hex> key to
stdout (or structured metadata JSON with --output json). Re-putting identical
bytes in the same project is idempotent and returns the same key.

Flags:
  --project, -p <id>       Project ID (defaults to global --project, KODEMA_PROJECT, 'kodema use', or workload identity)
  --content-type <mime>    Optional MIME content type (default: application/octet-stream)
  --output <table|json>    Output format`,
	},
	"kv get": {
		usage:   "kodema kv get <key> [--project <id>] [--out <file>] [--output <table|json>]",
		summary: "Retrieve immutable bytes for a kv:sha256 key from the project KV store",
		description: `Fetches the immutable payload for <key> via kv.get and writes the exact raw
bytes to stdout (or to --out <file>), or JSON metadata+content with --output json.

Flags:
  --project, -p <id>       Project ID (defaults to global --project, KODEMA_PROJECT, 'kodema use', or workload identity)
  --out <file>             Write exact retrieved bytes to <file> instead of stdout
  --output <table|json>    Output format`,
	},
	"run": {
		usage:   "kodema run <file> [--project <id>] [--input <k=v>] [--expected-base-from-ref <ref>] [-d|--detach]",
		summary: "Run one local pipeline file and follow it to its end",
		description: `Starts the pipeline YAML in <file> inline via pipeline.start (nothing is applied or stored)
and follows the execution to its end unless --detach is set. With --detach, prints the
execution ID to stdout and exits 0 immediately after admission.

When following, the execution ID, action-state transitions (including waiting notices for
service/* requests), any failing container's stderr tail, and the final outcome go to
stderr, keeping stdout clean for container stdout (printed in action order once settled).

Exit codes:
  0   Execution succeeded (or admitted with --detach)
  1   Execution failed, was cancelled, or paused at a human role/* request gate
      (leaves the execution running; answer via 'kodema inbox' and 'kodema approve')
  2   Usage or validation error

Flags:
  --project <id>                  Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --input <k=v>                   Pipeline input key=value pair (repeatable)
  --expected-base-from-ref <ref>  Resolve expected_base from <ref> HEAD at admission (e.g. main or refs/heads/main)
  -d, --detach                    Print the execution ID and exit 0 immediately without waiting`,
	},
	"inspect": {
		usage:       "kodema inspect <execution-id> [--output <table|json>]",
		summary:     "Inspect an execution and its actions",
		description: `Invokes execution.inspect once for <execution-id> and renders a human-readable summary and action table (or raw JSON with --output json).`,
	},
	"watch": {
		usage:   "kodema watch <execution-id> [--until request] [--output <table|json>]\n  kodema watch --project <id> [--until request] [--output <table|json>]",
		summary: "Watch one execution to completion or live-watch project events",
		description: `With <execution-id>: polls execution.inspect until succeeded (exit 0) or failed/cancelled
(exit 1), emitting snapshots only when version or action state changes and printing any
failing container's stderr tail in table mode. Pass --until request to exit 0 as soon as
the execution pauses on an active unresolved request action.

With --project <id>: prints an initial snapshot of active threads, active executions, and
pending inbox items, then streams live project transitions via the HTTP SSE event stream.
Pass --until request to exit 0 as soon as a pending assigned request or waiting thread question
needs human attention.

Flags:
  --project, -p <id>     Watch all threads, executions, and inbox events in <id>
  --until request        Exit 0 when an active request action (single execution) or pending assigned request/waiting question (project-wide) appears
  --output <table|json>  Output format (NDJSON for project-wide watch)`,
	},
	"call": {
		usage:   "kodema call <operation> [--input <json>] [--expected-version <n>] [--idempotency-key <k>] [--project <id>] [--output <table|json>]\n  kodema call --list [--output <table|json>]\n  kodema call --schema <operation>",
		summary: "Invoke any registered Kodema API operation or discover operations and schemas",
		description: `Dispatches a raw public operation envelope over the configured REST client, or
inspects the compiled operation catalog and JSON Schemas offline.

Flags:
  --list                     List all registered public API operations (offline)
  --schema <operation>       Print the JSON Schema for an operation (offline)
  --input <json>             JSON object payload for the operation
  --expected-version <n>     Optimistic concurrency version
  --idempotency-key <key>    Caller idempotency key
  --project <id>             Default project_id injected into project-scoped inputs
  --output <table|json>      Output format`,
	},
	"git": {
		usage:   "kodema git <subcommand> [arguments]",
		summary: "Configure Git credentials, run the credential helper, or manage the Git service",
		description: `Client subcommands:
  configure             Configure per-repo or global Git credential helper and CA for a Kodema origin
  credential            Git credential helper for registered trusted origins

Server / installation subcommands:
  serve                 Run the independent Git smart-HTTP service
  hook                  Run one native Git hook callback
  provision-tenant      Create the tenant's trusted admin repository
  provision-repository  Initialize a repository and commit its default access rules
  reconcile-managed-receive  Close a stopped, ambiguous managed receive offline without proof`,
	},
	"git configure": {
		usage:   "kodema git configure [--origin <https://...>] [--ca-file <path>] [--credential-file <path> | --session <path>] [--local | --global] [--print]",
		summary: "Configure Git credential helper and optional TLS CA for a Kodema origin",
		description: `Configures Git's credential.<origin>.helper (clearing inherited helpers first)
and optional http.<origin>.sslCAInfo for a Kodema Git origin. Defaults to --local
(per-repository) configuration; pass --global for user-wide config or --print to
print the git config commands without executing them.

Flags:
  --origin <url>            Trusted Git origin (defaults to --trusted-origin or --server)
  --ca-file <path>          PEM CA bundle file for http.<origin>.sslCAInfo and helper --ca-file
  --credential-file <path>  Optional bearer token file passed to the credential helper
  --session <path>          Optional session file passed to the credential helper
  --local                   Configure the current repository (default)
  --global                  Configure global Git settings (~/.gitconfig)
  --print                   Print git config commands without executing git`,
	},
	"git credential": {
		usage:   "kodema git credential <get|store|erase> [<url>]",
		summary: "Git credential helper for registered trusted origins",
		description: `Speaks Git's credential-helper protocol: Git passes the operation as the
argument and the request (protocol, host, path) on standard input. Configure it
as the only helper of one origin, so no keychain or store keeps a Kodema token:
  git config --global credential.https://<host>.helper ''
  git config --global --add credential.https://<host>.helper \
    '!kodema --trusted-origin https://<host> git credential'
It answers get with the current credential (the human session, or the execution
token inside a container action) for a trusted origin only; any other request
gets an empty answer. When --server is omitted, the session file's api_url (or
the running local default instance) is used. Credential or TLS errors for a
trusted origin are reported on stderr while keeping stdout empty for Git.
store and erase do nothing. A <url> argument replaces the request on standard
input. Inside a container action Kodema configures it itself.

Global Flags:
  --trusted-origin <url>   Trusted Git HTTPS origin (repeatable; replaces saved origins)
  --session <path>         Human session file ($KODEMA_SESSION)
  --ca-file <path>         PEM CA bundle for TLS trust ($KODEMA_CA_FILE)
  --server <url>           Kodema server URL (defaults to session api_url or default instance)`,
	},
	"output": {
		usage:   "kodema output <subcommand> [arguments]",
		summary: "Submit the outputs of the running container action",
		description: `Subcommands:
  push   kodema output push [--dir <path>] [--execution <id>] [--action <name>]`,
	},
	"output push": {
		usage:   "kodema output push [--dir <path>] [--execution <id>] [--action <name>]",
		summary: "Submit the files of the action's output directory as its outputs",
		description: `Reads every file of /kodema/outputs/<action> and submits them in one request as the
outputs of the running container action: the file name is the output key and the
content its value, with one trailing newline removed. Kodema runs it as the last
command of a container action that declares outputs; an empty or absent directory
submits nothing.

Flags:
  --dir <path>         Output directory (default: /kodema/outputs/<action>)
  --execution <id>     Execution ID (default: $KODEMA_EXECUTION)
  --action <name>      Action name (default: $KODEMA_ACTION)`,
	},
	"step": {
		usage:   "kodema step <in|out|checkout|capture|push-work|merge> [arguments]",
		summary: "Built-in in-container runtime helpers for inputs, outputs, capture, and Git steps",
		description: `Subcommands:
  in         kodema step in <key|action.key> [--default <val>] [--root <dir>]
  out        kodema step out <key> [value] [--from-file <path>] [--stdin] [--kv] [--content-type <type>] [--root <dir>]
  checkout   kodema step checkout <dir> [--coding] [--repo <name>] [--from <action>] [--branch <ref>] [--commit <sha>] [--ref <ref>] [--depth <n>] [--root <dir>]
  capture    kodema step capture <output-key> [--workdir <dir>] [--content-type <type>] [--max-bytes <n>] [--root <dir>] -- <cmd...>
  push-work  kodema step push-work [dir] [--coding [--summary-ref <key>]] [--repo <name>] [--branch <ref>] [--no-outputs] [--root <dir>]
  merge      kodema step merge [dir] [--coding] [--repo <name>] [--target-ref <ref>] [--from <action>] [--branch <ref>] [--commit <sha>] [--decision-id <id>] [--rebase] [--no-outputs] [--root <dir>]`,
	},
	"step in": {
		usage:   "kodema step in <key|action.key> [--default <val>] [--root <dir>]",
		summary: "Read a materialized input or earlier action output cleanly",
		description: `Reads <root>/inputs/<key> or <root>/outputs/<action>/<key> (default <root>: /kodema),
strips at most one trailing newline (\n or \r\n), and prints the value to stdout.

Flags:
  --default <val>   Fallback value when the file does not exist (including empty "")
  --root <dir>      Materialized runtime root directory (default: /kodema)`,
	},
	"step out": {
		usage:   "kodema step out <key> [value] [--from-file <path>] [--stdin] [--kv] [--content-type <type>] [--root <dir>]",
		summary: "Write one output for the current action, optionally storing bytes in KV",
		description: `Writes <root>/outputs/$KODEMA_ACTION/<key> from a literal [value], --from-file,
or --stdin (mutually exclusive). With --kv, uploads the bytes via kv.put and writes
the returned kv:sha256:<hex> key to the action output file.

Flags:
  --from-file <path>      Read output bytes from <path>
  --stdin                 Read output bytes from standard input
  --kv                    Upload bytes via kv.put and write the returned KV key
  --content-type <type>   KV content type when --kv is set (default: text/plain; charset=utf-8)
  --project, -p <id>      Optional project ID for --kv (auto-resolved inside executions)
  --root <dir>            Materialized runtime root directory (default: /kodema)`,
	},
	"step checkout": {
		usage:   "kodema step checkout <dir> [--coding] [--repo <name>] [--from <action>] [--branch <ref>] [--commit <sha>] [--ref <ref>] [--depth <n>] [--root <dir>]",
		summary: "Clone, fetch, and check out a repository from $KODEMA_GIT_URL into <dir>",
		description: `Resolves the repository from --repo or <root>/inputs/repository against $KODEMA_GIT_URL,
resolves target branch/commit/ref from explicit flags, --from <action> outputs (branch,
commit/candidate), or <root>/inputs/{ref,target_ref}, and checks out into <dir>.

With --coding, require /kodema/thread/work_order.json v2 matching execution.inspect.
Check out its exact detached commit in an empty or matching clean directory.
After a producer, --from <producer> is required and selects its declared commit
output. No repository, branch, commit, ref or depth overrides.

Flags:
  --repo <name>       Repository path under $KODEMA_GIT_URL (default: <root>/inputs/repository)
  --from <action>     Read branch and commit (or candidate) from <root>/outputs/<action>/
  --branch <ref>      Branch name or refs/heads/<name> to fetch and check out
  --commit <sha>      Exact commit SHA to check out (detached HEAD)
  --ref <ref>         Git ref to fetch and check out
  --depth <n>         Shallow clone/fetch depth (0 for full history)
  --root <dir>        Materialized runtime root directory (default: /kodema)`,
	},
	"step capture": {
		usage:   "kodema step capture <output-key> [--workdir <dir>] [--content-type <type>] [--max-bytes <n>] [--root <dir>] -- <cmd...>",
		summary: "Run a command, tee live output, upload bounded output to KV, and preserve exit code",
		description: `Runs <cmd...> (in --workdir when set), streams stdout and stderr live while capturing
combined output up to --max-bytes (default: 4194304), uploads the captured bytes via
kv.put, and writes the returned KV key to <root>/outputs/$KODEMA_ACTION/<output-key>
even when <cmd...> exits non-zero. Preserves the child command's exact exit code.

Flags:
  --workdir <dir>         Working directory for <cmd...>
  --content-type <type>   KV content type (default: text/plain; charset=utf-8)
  --max-bytes <n>         Maximum captured bytes before truncation notice (default: 4194304)
  --project, -p <id>      Optional project ID for KV upload (auto-resolved inside executions)
  --root <dir>            Materialized runtime root directory (default: /kodema)`,
	},
	"step push-work": {
		usage:   "kodema step push-work [dir] [--coding [--summary-ref <key>]] [--repo <name>] [--branch <ref>] [--no-outputs] [--root <dir>]",
		summary: "Push HEAD to a work branch and emit branch and commit outputs",
		description: `Validates HEAD in [dir] (default: .), pushes HEAD:<branch-ref> to $KODEMA_GIT_URL/<repo>
(defaulting branch to refs/heads/work/$KODEMA_THREAD), and writes branch and commit to
<root>/outputs/$KODEMA_ACTION/{branch,commit} unless --no-outputs is set.

With --coding, only the running WorkOrder v2 producer can push. Saves the
proposal in project KV before pushing with the admitted exact lease and
action version, then writes the publishes_revision
commit output and optional --summary-ref (project KV key) to their mapped keys.
No repository, branch or output overrides. Settlement publishes the revision.
Never retry an uncertain push.

Flags:
  --repo <name>     Repository path under $KODEMA_GIT_URL (default: <root>/inputs/repository)
  --branch <ref>    Target branch (default: refs/heads/work/$KODEMA_THREAD)
  --no-outputs      Do not write branch and commit output files
  --root <dir>      Materialized runtime root directory (default: /kodema)`,
	},
	"step merge": {
		usage:   "kodema step merge [dir] [--coding] [--repo <name>] [--target-ref <ref>] [--from <action>] [--branch <ref>] [--commit <sha>] [--decision-id <id>] [--rebase] [--no-outputs] [--root <dir>]",
		summary: "Fast-forward merge or rebase a candidate onto target_ref and push with decision_id",
		description: `Fetches target_ref (default: <root>/inputs/target_ref or refs/heads/main) and the
candidate from --branch/--commit/--from <action>, performs a fast-forward merge (or
rebases candidate onto target_ref with --rebase), pushes to target_ref with
-o kodema.decision_id=<id> when a decision ID is resolved, and writes the resulting
commit SHA to <root>/outputs/$KODEMA_ACTION/commit unless --no-outputs is set.

With --coding, fast-forward only the WorkOrder v2 delivery target at its
expected_base to the published commit. Only --decision-id and --root may accompany it.
An explicit --decision-id takes precedence over the admitted decision_id input.
A malformed or empty supplied ID fails instead of using implicit approval.

Flags:
  --repo <name>         Repository path under $KODEMA_GIT_URL (default: <root>/inputs/repository)
  --target-ref <ref>    Target branch ref (default: <root>/inputs/target_ref or refs/heads/main)
  --from <action>       Read candidate branch/commit (and fallback decision_id) from <action>
  --branch <ref>        Candidate branch ref
  --commit <sha>        Candidate commit SHA
  --decision-id <id>    Decision ID pushed via -o kodema.decision_id=<id>
  --rebase              Rebase candidate onto target_ref instead of fast-forward merge
  --no-outputs          Do not write the resulting commit output file
  --root <dir>          Materialized runtime root directory (default: /kodema)`,
	},
	"harness": {
		usage:   "kodema harness exec [flags] -- <cmd...>",
		summary: "Run a coding-agent harness behind a loopback LLM proxy",
		description: `Subcommands:
  exec   kodema harness exec [--server <url>] [--ca-file <path>] [--token-file <path>] -- <cmd...>`,
	},
	"harness exec": {
		usage:   "kodema harness exec [--coding] [--server <url>] [--ca-file <path>] [--token-file <path>] -- <cmd...>",
		summary: "Run a child command with a loopback LLM reverse proxy that handles TLS CA trust and live token rotation",
		description: `Starts an ephemeral loopback-only HTTP reverse proxy on 127.0.0.1:0 for the
lifetime of <cmd...>, forwarding /llm/<provider>/* to $KODEMA_URL/llm/<provider>/*
over TLS trusting --ca-file ($KODEMA_CA_FILE).

Use --coding from the producer's clean detached checkout. The child receives
KODEMA_CODING_CONTEXT, a temporary JSON file with instruction, separate handoff
answer, feedback data and verified project KV text (256 KiB total reference limit).

On every upstream request, the proxy reads the current execution token fresh from
--token-file (default $KODEMA_TOKEN_FILE or /kodema/secrets/KODEMA_TOKEN) so live
token rotations never cause 401 errors. Exports OPENAI_BASE_URL, OPENAI_API_KEY,
ANTHROPIC_BASE_URL, ANTHROPIC_API_KEY, OPENCODE_BASE_URL, OPENCODE_API_KEY,
KODEMA_HARNESS_PROXY_URL, and rewritten KODEMA_LLM_<NAME>_BASE_URL variables to
the child process with a random per-invocation local dummy API key.

Also injects OPENCODE_CONFIG_CONTENT automatically (when unset or empty in the
parent environment) so OpenCode routes opencode (OpenCode Zen,
https://opencode.ai/zen/v1), openai, and anthropic through the loopback proxy
without extra configuration. Set OPENCODE_CONFIG_CONTENT explicitly to override.

Flags:
  --server, --url <url>   Kodema server base URL (default: $KODEMA_URL / $KODEMA_SERVER)
  --ca-file <path>        PEM CA certificate bundle for TLS trust (default: $KODEMA_CA_FILE)
  --token-file <path>     Execution token file read fresh per request (default: /kodema/secrets/KODEMA_TOKEN)`,
	},
	"sandbox": {
		usage:   "kodema sandbox serve [flags]",
		summary: "Run the authenticated /workspace-jailed MCP server inside an ephemeral toolchain sandbox",
		description: `Subcommands:
  serve   kodema sandbox serve [--listen <addr>] [--workspace <dir>] [--token-file <path> | --generate-token-file <path>]`,
	},
	"sandbox serve": {
		usage:   "kodema sandbox serve [--listen <addr>] [--workspace <dir>] [--token-file <path>] [--unlink-token-file] [--token-env <var>] [--generate-token-file <path>] [--max-cmd-timeout <dur>] [--max-output-bytes <n>] [--max-file-bytes <n>]",
		summary: "Serve /workspace-jailed read_file, write_file, edit_file, glob, grep, and bash MCP tools over authenticated HTTP",
		description: `Starts a Streamable HTTP MCP JSON-RPC 2.0 server at POST /mcp (and GET /healthz)
confined strictly to --workspace (default: /workspace). Requires Bearer token
authentication on every /mcp request via --token-file, --token-env (default:
KODEMA_SANDBOX_TOKEN), or --generate-token-file (writes a fresh 256-bit token
with 0600 permissions). Fails closed if no token is configured.

Flags:
  --listen <addr>              Listen address (default: 127.0.0.1:8090)
  --workspace <dir>            Canonicalized jailed workspace directory (default: /workspace)
  --token-file <path>          Read bearer token from file (must be outside --workspace)
  --unlink-token-file          Unlink --token-file immediately after reading it into memory
  --token-env <var>            Environment variable holding bearer token (default: KODEMA_SANDBOX_TOKEN)
  --generate-token-file <path> Generate a fresh 256-bit random token (0600) at path (must be outside --workspace)
  --max-cmd-timeout <dur>      Maximum bash command timeout (default: 5m)
  --max-output-bytes <n>       Maximum stdout/stderr bytes captured per bash call (default: 262144)
  --max-file-bytes <n>         Maximum file size in bytes (default: 4194304)`,
	},
	"agent": {
		usage:   "kodema agent <up|status|logs|down> [name] [flags]",
		summary: "Manage local agentic harness services (opencode, claude, codex, pi)",
		description: `Bootstraps and manages local project-scoped agentic harness services
(opencode, claude, codex, or pi) with 0600 credentials and loopback-only
(127.0.0.1) LLM attribution proxying.

For --kind opencode (default), launches both opencode serve (with isolated XDG
state and opencode.json) and kodema services --kind opencode.
For --kind claude|codex|pi, launches a single kodema services --kind <kind>
process directly without opencode serve.

Subcommands:
  up      kodema agent up [name] [--kind opencode|claude|codex|pi] [--project <proj>] [--model <model>]
  status  kodema agent status [name] [--project <proj>] [--kind <kind>] [--all] [--output table|json]
  logs    kodema agent logs [name] [--project <proj>] [--kind <kind>] [--component all|opencode|service] [--opencode] [--lines <n>] [-f|--follow]
  down    kodema agent down [name] [--project <proj>] [--kind <kind>] [--output table|json]

Note: 'kodema agent --thread ...' runs a bounded native-agent container workload.`,
	},
	"agent up": {
		usage:   "kodema agent up [name] [--kind opencode|claude|codex|pi] [--project <proj>] [--repo <repo>] [--model <model>] [--provider <name>] [--agent <agent>] [--harness-bin <path>] [--harness-arg <arg>] [--max-concurrency <n>] [--tenant <id>] [--git-url <url>] [--ttl <dur>] [--opencode-port <port>] [--proxy-port <port>] [--opencode-bin <path>] [--state-dir <dir>] [--output table|json]",
		summary: "Start a local project-scoped agentic harness service",
		description: `Creates or reuses the project-scoped service account (default name: <kind>-<project>,
minimal roles: [] with zero-config @service Git access on refs/heads/work/) and issues
a fresh service credential to a 0600 file.

For --kind opencode (default), prepares isolated 0700 XDG directories and OpenCode v2
opencode.json, and launches both opencode serve and kodema services --kind opencode
bound strictly to 127.0.0.1.

For --kind claude|codex|pi, verifies the harness binary on PATH (or --harness-bin) and
launches only kodema services --kind <kind> with per-turn loopback LLM proxy isolation.

Flags:
  --kind <kind>            Harness kind: opencode (default), claude, codex, or pi
  --project, -p <id>       Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --repo, --repository <r> Local agent metadata repository label (default: <project>)
  --model, -m <model>      Optional default model (providerID/modelID[#variant] for opencode, or CLI harness model)
  --provider <name>        Optional default provider name for CLI harnesses (claude|codex|pi; requires --model for pi)
  --harness-bin <path>     Path to CLI harness binary for claude|codex|pi (default: $KODEMA_HARNESS_BIN or <kind>)
  --harness-arg <arg>      Extra CLI argument for claude|codex|pi (repeatable)
  --max-concurrency <n>    Maximum concurrent turns (positive integer; max 1 for opencode)
  --agent <name>           Optional default OpenCode agent name (--kind opencode only)
  --tenant <id>            Tenant ID (default: resolved from principal.whoami)
  --git-url <url>          Git base URL (default: $KODEMA_GIT_URL or <server>/git)
  --ttl <dur>              Service credential TTL (default: 24h; e.g. 24h, 7d, 30d)
  --opencode-port <port>   Explicit loopback port for opencode serve (--kind opencode only; default: auto)
  --proxy-port <port>      Explicit loopback port for LLM attribution proxy (default: auto)
  --opencode-bin <path>    Path to opencode binary (--kind opencode only; default: $KODEMA_OPENCODE_BIN or 'opencode')
  --state-dir <dir>        Override local agents state root directory
  --output <table|json>    Output format`,
	},
	"agent status": {
		usage:   "kodema agent status [name] [--project <proj>] [--kind <kind>] [--all] [--state-dir <dir>] [--output table|json]",
		summary: "Inspect local agent process status, kind, ports, and log paths (offline)",
		description: `Shows live process status (running, degraded for opencode, or stopped), kind,
PIDs, loopback ports, and log paths for a local agent without contacting the server.
When [name] is omitted and a project is active, inspects <kind>-<project> (defaulting
to opencode-<project> or the sole configured agent for that project); otherwise lists
all configured local agents.

Flags:
  --project, -p <id>       Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --kind <kind>            Resolve <kind>-<project> (opencode|claude|codex|pi)
  --all, -a                List all locally configured agents
  --state-dir <dir>        Override local agents state root directory
  --output <table|json>    Output format`,
	},
	"agent logs": {
		usage:   "kodema agent logs [name] [--project <proj>] [--kind <kind>] [--component all|opencode|service] [--opencode] [--lines <n>] [-f|--follow] [--state-dir <dir>]",
		summary: "Read or follow local agent logs (offline)",
		description: `Reads or follows stdout/stderr log files for a local agent offline.
For CLI harness agents (claude, codex, pi), defaults directly to service.log.

Flags:
  --project, -p <id>                Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --kind <kind>                     Resolve <kind>-<project> (opencode|claude|codex|pi)
  --component, -c all|opencode|service  Log component to show (default: all)
  --opencode                        Show opencode.log only (opencode agents only)
  --lines, --tail, -n <n>           Number of trailing lines to show (default: 100; 0 = all)
  -f, --follow                      Stream newly appended log lines until interrupted
  --state-dir <dir>                 Override local agents state root directory`,
	},
	"agent down": {
		usage:   "kodema agent down [name] [--project <proj>] [--kind <kind>] [--state-dir <dir>] [--output table|json]",
		summary: "Stop a local agent and its service adapter cleanly (offline)",
		description: `Gracefully stops kodema services (and opencode serve when kind is opencode)
via SIGTERM with fallback to SIGKILL after verifying process identity, and updates
local PID state. Works offline and is idempotent when already stopped or PIDs are stale.

Flags:
  --project, -p <id>       Project ID (defaults to global --project, KODEMA_PROJECT, or 'kodema use')
  --kind <kind>            Resolve <kind>-<project> (opencode|claude|codex|pi)
  --state-dir <dir>        Override local agents state root directory
  --output <table|json>    Output format`,
	},
	"services": {
		usage:   "kodema services --kind <opencode|claude|codex|pi|merge_coordinator|email|webhook|timer|responder> --service <id> --tenant <id> --project <id> --base-url <url> --credential-file <path> [flags]",
		summary: "Run an independent project-scoped service adapter or agentic coding harness daemon",
		description: `Runs one independent service adapter using only Kodema's public API and SSE event stream.

Agentic harness kinds (no engineer role required in worktree mode):
  opencode           OpenCode v2 HTTP/SSE service (--mode worktree|sandbox, --opencode-url)
  claude             Claude Code headless CLI service (claude -p --output-format stream-json --verbose)
  codex              Codex headless CLI service (codex exec --json / codex exec resume)
  pi                 Pi headless CLI service (pi -p --mode json --session <file>)

All CLI harness kinds (claude, codex, pi) automatically start a loopback-only LLM
proxy with unique per-turn ephemeral tokens and /turn/{exec}/{action}/llm/* routing,
stripping conflicting upstream provider API keys from child environments and killing
child process groups cleanly on turn cancellation or timeout.

Common harness flags:
  --state-dir <dir>            Durable local state directory for sessions, checkpoints, and worktrees
  --git-url <url>              Git base URL for isolated per-thread worktrees (refs/heads/work/<thread-id>)
  --model <model>              Default model (KODEMA_OPENCODE_MODEL or KODEMA_HARNESS_MODEL)
  --harness-bin <path>         Override CLI binary path for claude, codex, or pi (KODEMA_HARNESS_BIN)
  --harness-arg <arg>          Extra CLI argument for claude, codex, or pi (repeatable)
  --provider <name>            Default provider name for CLI harnesses such as pi (KODEMA_HARNESS_PROVIDER)
  --llm-proxy-listen <addr>    Loopback bind address for attributed LLM proxy (default 127.0.0.1:0 for CLI harnesses)
  --max-concurrency <n>        Maximum concurrent turns (default 4 for claude/codex/pi)`,
	},
	"version": {
		usage:       "kodema version",
		summary:     "Print kodema version and source revision",
		description: `Prints build version, VCS revision, Go toolchain version, and platform.`,
	},
	"help": {
		usage:       "kodema help [command [subcommand]]",
		summary:     "Show usage for kodema or a specific command",
		description: `Prints top-level or command-specific usage information.`,
	},
}

// writeCommandSummary writes the concise overview of kodema global flags and
// commands to out.
func writeCommandSummary(out io.Writer) {
	fmt.Fprint(out, `Usage:
  kodema [global flags] <command> [arguments]

Commands:

Getting Started:
  init        Bootstrap a new project, its default repository, and active context
  use         Show, set, or clear the active default project context
  login       Sign in via OIDC and persist a human session
  logout      Revoke the refresh token and delete the local session
  refresh     Rotate the stored human session before expiry
  session     Show current human session status
  whoami      Show current principal identity, scope, and roles

Daily Workflow:
  thread      Create, build, run, list, show, post, watch, start, ask, reply to, and cancel threads
  inbox       List pending approvals, waiting threads, and failed threads
  approve     Approve a waiting execution request action
  reject      Reject a waiting execution request action
  revise      Request revision on a waiting execution request action
  run         Run one local pipeline file and follow it to its end
  execution   List, inspect, watch, and cancel executions
  inspect     Inspect an execution
  watch       Watch an execution or live-stream project activity
  cancel      Cancel a running or queued execution
  logs        Read or stream decoded execution action logs
  events      Read or live-stream decoded project events

Projects, Repos & Pipelines:
  project     Create and list projects or manage coding defaults
  repo        Provision, list, and configure policy for managed Git repositories
  pipeline    Apply, render, list templates, inspect, and delete pipelines
  kv          Store and retrieve project-scoped content-addressed KV objects

Services, Secrets & Access:
  agent       Bootstrap and manage local agentic harness services (up|status|logs|down)
  service     Manage project service accounts and credentials
  secret      Set, list, and delete project secrets
  member      List, grant, and revoke tenant or project memberships
  git         Configure Git credentials, credential helper, or Git service

Docs & AI Harnesses:
  docs        Read or install embedded Kodema documentation offline
  mcp         Run the MCP stdio bridge or install editor configuration
  context     Pull, validate, and inspect shared Git context repos and skills

Container Toolbox & Advanced:
  call        Invoke any registered public API operation (or --list / --schema)
  output      Submit the outputs of the running container action
  step        Run in-container step helpers (in, out, checkout, capture, push-work, merge)
  harness     Run a coding-agent harness behind a loopback LLM proxy
  sandbox     Run the /workspace-jailed MCP server inside an ephemeral sandbox
  version     Print version and source revision
  help        Show help for kodema or a command

Global Flags:
  --server, --server-url, --url <url>   Kodema server URL ($KODEMA_SERVER / $KODEMA_URL)
  --ca-file <path>                      PEM CA bundle for TLS trust ($KODEMA_CA_FILE)
  --project <id>                        Default project ID ($KODEMA_PROJECT or 'kodema use')
  --output <table|json>                 Output format ($KODEMA_OUTPUT)
  --session, --session-file <path>      Human session file ($KODEMA_SESSION)
  --credential-file <path>              Mounted execution token file ($KODEMA_CREDENTIAL_FILE)
  --trusted-origin <url>                Registered trusted Git origin for git credential (repeatable)
  --config <path>                       Configuration file ($KODEMA_CONFIG)
  -h, --help                            Show help and exit

Documentation (offline, version-locked):
  kodema docs              List all embedded documentation topics
  kodema docs quickstart   Start here: local stack to first merged change
  kodema docs install      Install as a skill for Claude/OpenCode/Codex

Run 'kodema help <command>' for details on a specific command.
`)
}

// runHelp renders top-level or command-specific help to out and exits 0, or
// reports an unknown help topic on errOut with ExitUsage.
func runHelp(out, errOut io.Writer, args []string) int {
	filtered := make([]string, 0, len(args))
	for _, arg := range args {
		if arg == "-h" || arg == "--help" {
			continue
		}
		filtered = append(filtered, arg)
	}
	if len(filtered) == 0 {
		writeCommandSummary(out)
		return ExitSuccess
	}
	switch filtered[0] {
	case "membership":
		filtered[0] = "member"
	case "repository":
		filtered[0] = "repo"
	}
	if len(filtered) == 3 {
		compound := filtered[0] + " " + filtered[1] + " " + filtered[2]
		if topic, ok := helpTopics[compound]; ok {
			writeTopicHelp(out, topic)
			return ExitSuccess
		}
	}
	if len(filtered) == 2 {
		compound := filtered[0] + " " + filtered[1]
		if topic, ok := helpTopics[compound]; ok {
			writeTopicHelp(out, topic)
			return ExitSuccess
		}
	}
	if len(filtered) == 1 {
		if topic, ok := helpTopics[filtered[0]]; ok {
			writeTopicHelp(out, topic)
			return ExitSuccess
		}
	}
	return usage(errOut, fmt.Sprintf("unknown help topic %q", strings.Join(filtered, " ")))
}

func writeTopicHelp(out io.Writer, topic commandHelp) {
	fmt.Fprintf(out, "%s\n\nUsage:\n  %s\n", topic.summary, topic.usage)
	if topic.description != "" {
		fmt.Fprintf(out, "\n%s\n", topic.description)
	}
}
