# Managed work receive and publication handoff

Use this protocol only for the declared Build producer of a coding WorkOrder
v2. The [managed update fixture](../specs/fixtures/thread-continuity/managed-update.json)
shows a fixed service creating the first tip. In a sandbox the locator still
names the assigned **parent** request; the pushing credential belongs to the
current inline child. Start the child with `pipeline.start.work_attempt` and
an idempotency key. An equal retry returns the original child. Starting a
replacement updates the parent's `work_child_id` and execution version in
the child admission transaction; it does not bump the request action version.

## Client

Read the running action ID and version before staging outputs. Freeze that
tuple with the exact WorkOrder, proposed commit and ref before invoking Git.
Use only the authorized origin, with its credential helper. A locator is not
a bearer token. For `work_ref_unborn=true` use `old_tip=''` even when the
published revision is nonzero (rotated branch). Otherwise require
`old_tip=$work_commit`. Both cases must strictly descend from `checkout_commit`.

```sh
git push -o "kodema.work=$execution_id:$action_id:$expected_action_version" \
  --force-with-lease="$work_ref:$old_tip" origin "$candidate:$work_ref"
```

The trailing colon is significant for absence. Never refresh the lease from
a tracking branch, add a second ref, or repush on an ambiguous response.
`up to date` is not proof. Preserve the same candidate and attempt. Only
retry the same settlement, subject to its original deadline and cancellation.
An unchanged already-published revision uses the no-push settlement rule.

## Git operator

Git reads the immutable parent repository path through its own authorized
`execution.inspect`, then verifies the actual old/new pair and principal
through `actor.verify`. It checks the direct ref,
commit types and ancestry in quarantine, then journals intent before native
CAS. An outstanding journal entry fences another managed receive on that
ref. Only the native post-receive list can turn a managed intent into
acceptance. The journal source ID binds the server-generated push ID,
repository, ref and both OIDs. A matching branch tip alone cannot resolve a
lost post-receive confirmation. After a stopped receive the old tip permits
refusal; a matching candidate or other ambiguous tip stays uncertain.
Reconcile uncertain entries and orphaned receive markers under the
[recovery contract](../specs/09-userland.md#receiverecovery-sequence)
before repair. Never synthesize a report from branch contents. A durable
acceptance survives service restart: recovery retries reporting only, with
the identical verification and source IDs. The default transport bounds
each delivery to three tries (100 ms base, 1 s cap); later journal sweeps
are bounded batches. No NATS delivery or ordering is required.

### Upgrade order and ordinary work branches

Apply migration 0022 and upgrade Control before enabling the new Git worker.
The worker appends `work_repository` (the served tenant-relative path) to
the typed verification subject **only** for ordinary `work/<id>` pushes.
Control consumes this authenticated service context separately; approvals,
the recorded effect and the report still use the canonical five fields.
The receive source ID and journal identity include the repository. A legacy
worker without path context cannot push a colliding name on another repo
when Control finds a reserved ID in the tenant. A new worker against older
Control risks report mismatches. Drain receives and upgrade the pair before
enabling Builds. Rotated recovery names are reserved; the initial name stays
reserved in its physical repository even after policy or project remapping.

### Closing an unproven native receive

Use this only for a stopped, **managed** `intended` or `uncertain` entry
whose exact candidate is live but whose native post-receive acknowledgment
was lost. Never use it for an `accepted` entry: restore report delivery.

1. Quiesce writes and stop every worker on this volume. Prevent restarts.
   Verify all `receive-pack`, hook and other native writers have actually
   exited, including orphaned children. A dead worker or elapsed timeout
   alone is insufficient. Take a consistent backup of the journal and repo.
2. Inspect the specific source-event JSON and the actual direct ref in
   the bare repository. Preserve the entry and stop evidence for audit.
   A surviving `guards-*/receive-*` marker blocks reconciliation: only
   after independently confirming termination, remove the identified stale
   empty receive marker with `rmdir` and sync its parent directory. Never
   clear other guards or use a wildcard. If ownership, stop evidence or
   the observed commit is ambiguous, keep the fence and investigate.
3. On the single owner host, with exclusive access to the same durable
   filesystem and absolute paths, run:

```sh
kodema git reconcile-managed-receive --confirmed-stopped \
  --tenant "$tenant" --storage-root "$root" --journal-dir "$journal" \
  --repository "$repository" --ref "$work_ref" \
  --source-event-id "$source" --verification-id "$verification" \
  --observed-commit "$candidate"
```

The command requires an exclusive journal lock and no active repository
guards. It verifies the exact identity and direct commit before atomically
closing the entry as `unproven`. An identical retry is idempotent. This
terminal record remains in the journal, cannot report, and does not move
the ref or change SQL. Restart the worker. A fresh fenced observation can
now support an authorized human adopt/reset decision. The interrupted
producer still has no applied proof.

## Settlement adapter

Construct `verify.AppliedWorkQuery` from the persisted execution's project
scope, `ResourceID`, `WorkRef`, proposed `Candidate` and `Lease`
(`api.VerifiedWorkPush`: original `WorkAttempt`, binding version, work
revision, old tip and checkout). `platform.NewEvidenceReader(scanner)`
implements `verify.AppliedWorkReader`:

* `ReadAppliedWorkUpdate(ctx, q)` requires the exact attempt version. Use
  this for assigned requests and when the original locator is available.
* `RecoverStagedWorkUpdate(ctx, q, stagedVersion)` is for a persisted staged
  container result after restart. Set only the locator's unknown version to
  zero. The reader requires a unique applied record with the same execution,
  single-activation action ID, pin, checkout and candidate and an earlier
  version. It returns the original locator, without subtracting one from
  a version that may have advanced several times.
* Both return `(api.AppliedWorkUpdate, bool, error)`. `false,nil` means no
  proof yet; a scan failure is an error. Back off from 100 ms to at most
  1 s until cancellation or the action deadline. Retain runtime results;
  never rerun a command. Refuse ambiguous or invalid evidence.

Migration 0022 records `actor_kind`, `work_parent_id` and `work_push` on
`verifications`. Existing `execution_id`/`action_id` identify the actual
workload, including a sandbox. Only authenticated report acceptance sets
`work_event_id` and `work_source_id`, once, in the event/receipt transaction.
Historical rows are not proof. Event correlation is the parent execution;
causation is the verification. The applied actor identifies the pushing
execution or service, not the reporting Git service. A sandbox publication
attributes the revision to its assigned parent service.

Append `platform.AppliedWorkLock(proof)` (check its error) to the scoped
success unit for either path. This pins the verification and committed
report IDs. For a sandbox also compare `executions.work_child_id` on the
parent against the actual child execution ID in `proof.Actor.ID`.
Independently validate live retained Git evidence, binding and
work tuple, writer ownership, action version, assignment, staged values,
deadline and authority in the [settlement protocol](../specs/thread-continuity.md#tc-03).
A report may arrive after cancellation; it is evidence, never authorization
to advance a stale action. See `TestManagedReceivePostgreSQL` for executable
admission, late report, replay and proof lookup fixtures.
