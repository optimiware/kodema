# Thread continuity fixture contract

Use the [local smoke prerequisites](release-smoke.md) and the rootless Podman
socket. Use a free, distinct port set per run (examples below); the wrapper
generates the run, prefix, state and evidence names. Run from the checkout
root. Use an isolated Podman store if a shared tag differs from the pinned
`buildpack-deps:trixie-scm` in the messaging fixture Containerfile. The
installed server and workload socket must use the same store.

```sh
scripts/infra-slot.sh stack -- env KODEMA_REQUIRE_INFRA=1 KODEMA_SMOKE_CONTINUITY=1 \
  KODEMA_LOCAL_HTTPS_PORT=29443 KODEMA_LOCAL_OIDC_PORT=29444 \
  KODEMA_LOCAL_GIT_PORT=29081 KODEMA_LOCAL_GIT_HTTPS_PORT=29445 \
  KODEMA_LOCAL_POSTGRES_PORT=29432 KODEMA_LOCAL_NATS_PORT=29222 \
  KODEMA_LOCAL_NATS_MONITOR_PORT=29322 KODEMA_LOCAL_OAUTH_UPSTREAM_PORT=29181 \
  deploy/podman/smoke.sh --preflight

scripts/infra-slot.sh stack -- env KODEMA_REQUIRE_INFRA=1 \
  go test -race -count=1 -tags=integration -run '^TestFactory(LiveContinuity|CodingDefaults)$' ./test/integration/factory
scripts/infra-slot.sh stack -- env KODEMA_REQUIRE_INFRA=1 \
  go test -race -count=1 -tags=component \
  -run '^Test(CodingContinuityPostgreSQL|Migration0021ThreadContinuityUpgrade|CodingDefaults.*PostgreSQL)$' ./test/component/postgres
```

**Installed (#190).** The opt-in probe runs before the verified selection.
For a journey replace `--preflight` with the paired `KODEMA_SMOKE_TEST_RUN`
and `KODEMA_SMOKE_EXPECT` environment settings described in the smoke runbook.
Use `Config.PersonaToken` with `PersonaEngineer` (Alice), `PersonaBob`
(`Q01_BOB_TOKEN_FILE`), `PersonaReviewer` and `PersonaAdmin` (configure only).
Read the descriptor for `smoke/<run>`, binding and resource `w49-repo-<run>`,
version 1, `refs/heads/main`. The probe restores main to its seeded base
after moving it without a report, pruning, fetching the retained SHA,
executing a cold restore and restarting Git. No work branch exists. Read the
current coding defaults version before replacing the configuration-only
`continuity` pipeline with the journey's producer. Use the smoke's committed
work policy and reviewer-protected main. Re-run for a clean database and bare
repo. Missing-object, wrong scope and offline injections live in `continuity_probe`.
Only the wrapper handles `KODEMA_GIT_ADMIN_URL`, `KODEMA_GIT_SERVICE_ID` and
`KODEMA_GIT_PROVISION_TOKEN_FILE`; never copy credentials into test evidence.

**Factory.** `startGitHarnessWith(t, factory.WithLiveGit())` provisions
`project-i04/web` (`resource-i04-git-project-web`); read the current binding
version after workload-origin registration. `TestFactoryLiveContinuity` shows
OIDC revocation, independent work and target movement via `SetRef`, Git
`Restart` and `RestartController`. The assigned `service/agent-a` uses
`ColdCheckout`; the isolated container uses `WorkloadContinuationCommands`
with `implement.outputs.candidate`. These ordinary pushes exercise report
linkage and restore, not managed publication. Use the existing Git transport
and stop gates for crash windows. The Podman relay is host-local; it does not
provide a kind endpoint. No provider or chat session is required.
