# Thread-rooted runs: core primitives

Design addendum to the thread-rooted runs specification.

> A thread is a shared context. A turn is a read-only contribution. An execution is a governed operation. A pipeline defines execution. An action is the smallest executable unit.

## Ownership

- **Thread** holds the conversation and links related work. It can exist without a selected pipeline, an agent, or an execution.
- **Turn** lets one agent inspect authorized context and contribute one response. It cannot modify project resources, start or restart an execution, or resolve a request.
- **Execution** runs one admitted pipeline snapshot. It owns its inputs, initiating identity, action outcomes, and evidence. Standalone executions remain valid.
- **Pipeline** defines an ordered sequence of actions. Editing the definition cannot change an admitted execution.
- **Action** runs a container or requests an answer from an authorized human or service.

## Invariants

1. A thread permits concurrent read-only turns and at most one active writer. Turns for the same agent in a thread run in submission order. Cancelling a turn affects only that turn.
2. Messages provide context, never authority. Acting on a suggestion requires a separate, authorized execution admission. Only request resolution records an approval.
3. A turn never changes the thread's selected pipeline, inputs, initiator, current execution, execution history, or lifecycle state.
4. **Run** is a UI label for a turn or an execution. Each retains its own identity, status, and controls.
5. A parallel reader is a governed execution with its own snapshot. It contributes evidence without redirecting the current execution's [handoff or settlement](06-shell-lifecycles.md#thr-01).
6. Under the proposed [thread continuity contract](thread-continuity.md), an opted-in coding thread owns the published revision. A turn pins it at submission; a later Build starts from that revision under the new starter's authority.

## Acceptance scenario

While implementation runs, ask two agents a question. Cancel one and let the other finish. After reconnecting, the CLI and desktop app show the same turn outcomes and the original execution. When implementation succeeds, verification can still consume `implement.candidate`, even after another successful chat turn.
