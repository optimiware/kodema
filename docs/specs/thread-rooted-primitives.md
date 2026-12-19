# Thread-rooted runs: core primitives

Discuss adds a message. Explore asks an agent for a read-only contribution. Build explicitly admits a coding execution. These are user intents within one [thread lifecycle](06-shell-lifecycles.md#3-thread-model-and-transitions).

## Ownership

- **Thread** holds the conversation, selected work and history. It may own one repository binding and published revision. A thread can exist before either is selected.
- **Turn** lets one agent inspect authorized context and contribute one response. It cannot modify project resources, start or restart an execution, or resolve a request.
- **Execution** runs one immutable pipeline snapshot. It owns its inputs, initiating identity, action outcomes, evidence and, for thread work, its [WorkOrder](03-admission.md#work-order). Standalone executions remain valid.
- **Pipeline** defines an ordered sequence of actions. Editing the definition cannot change an admitted execution.
- **Action** runs a container or requests an answer from an authorized human or service.

## Invariants

1. A thread permits concurrent read-only turns and at most one active writer. Turns for the same agent in a thread run in submission order. Cancelling a turn affects only that turn.
2. Messages provide context, never authority. Acting on a suggestion requires a separate, authorized execution admission. Only request resolution records an approval.
3. A turn never changes the thread's selected pipeline, inputs, initiator, current execution, execution history, or lifecycle state.
4. **Run** is a UI label for a turn or an execution. Each retains its own identity, status, and controls.
5. A parallel reader is a governed execution with its own snapshot. It contributes evidence without redirecting the current execution's [handoff or settlement](06-shell-lifecycles.md#thr-01).
6. Under the [thread continuity contract](thread-continuity.md), an opted-in coding thread owns the published revision. A turn pins it at submission; a later Build starts from that revision under the new starter's authority.

## Acceptance scenario

Alice publishes C1. Ask two agents about it, cancel one, and run a verifier. After a reviewer requests changes, Bob selects a different producer. Its checkout is C1 and its brief includes the matching feedback. After it publishes C2, C1's checks remain visible as history. Protected delivery requires a fresh decision on C2. See [AC22](11-verification.md#thread-continuity).
