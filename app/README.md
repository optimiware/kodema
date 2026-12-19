# `@kodema/app` — Kodema Desktop UI

Electron + Vite + React 19 + TypeScript + Tailwind v4 + shadcn/Base UI (`@base-ui/react`) desktop client built on [`@kodema/sdk`](../sdk/ts).

## Setup & Scripts

`@kodema/app` depends on the local `@kodema/sdk` workspace package (`file:../sdk/ts`). On a fresh checkout, install and build `sdk/ts` first:

```bash
# 1. Install and build @kodema/sdk
cd sdk/ts
npm ci
npm run build

# 2. Install, verify, and run @kodema/app
cd ../app
npm ci
npm run typecheck   # Type-check renderer (tsconfig.app.json) and Electron main/preload (tsconfig.electron.json)
npm test            # Run unit & security regression tests
npm run build       # Build @kodema/sdk, Electron main/preload, and Vite renderer into dist/
npm run package:dir # Build and verify an unpackaged host desktop bundle (app.asar + @kodema/sdk + icons)
npm run package     # Build native installers for the current host OS into release/artifacts/
npm run dev         # Launch Vite + Electron desktop window
npm run dev:web     # Launch Vite renderer in a browser (single-origin proxy to KODEMA_URL / https://127.0.0.1:8443)
```

## Coding threads

**Discuss** sends chat. Service mentions in a discussion are text. For a
read-only investigation select **Explore**, mention one or more
`@service/<id>` agents and press Enter. Each Turn shows its own checkout SHA
and Stop control. Stopping a reader leaves the writer and other readers alone.
Use `/ask` and Reply & Reopen for a question handoff, not for approvals.

**Build** opens a separate instruction field. Review the candidate SHA and
revision, add ordered `kv:sha256:…` references if needed, then select **Submit
Build**. The project coding default is resolved by the server. An Engineer or
Admin can instead choose a producer for just this submission. On a first Build,
expand the repository and target fields to disambiguate bindings. If no default
is configured, choose a producer or ask an Admin to set coding defaults.
New threads start without work unless you explicitly opt in to **Build on
creation** or use the separate generic pipeline controls.
If the create response is lost, retry without editing the form. Switching
Build off and on in the same dialog retains the instruction and retry key.

Archived chat stays read-only. An explicit Build can reopen an unpurged
settled thread with the same pipeline. For a done thread choose a different
eligible pipeline. When a teammate reopens the thread, the room reconnects
and chat unlocks without navigating away.

Only **Supersede & Build** requests a restart. Retry an unchanged failed
submission from the same form. If the lifecycle or candidate changes, review
the new guard before submitting again. For drift, inspect the exact observed
commit and follow [Recovering drift after an interrupted push](../docs/runbooks/managed-receive.md#recovering-drift-after-an-interrupted-push).
Neither repair option grants approval.

Use **Current changes** to inspect the producer, summary, checks and historical
evidence. The run's admitted checkout can differ from the current candidate.
Review the immutable subject before approval. A moved target may require
explicit acknowledgement; an obsolete candidate requires a new review.
Reviewed and applied SHAs are independent.

### Renderer smoke

After `npm run build`, run `CHROMIUM=/path/to/chromium npm run test:continuity`
from `app/` on Node 22. Run again with `NARROW=1` to start in overlay mode.
This exercises the built renderer with intercepted
public REST and SSE responses at wide and narrow desktop widths. For the
installed journey, use the [continuity personas and setup](../docs/runbooks/continuity-fixtures.md):
have Alice Build C1, Bob inspect it and start two Explore lanes, cancel one,
then explicitly Build C2. Check the surviving lane still names C1, the C1
review cannot pass, and the reviewer sees the C2 subject in both views.

## Desktop Packaging & Releases

Packaging is configured in [`electron-builder.yml`](electron-builder.yml) and driven cross-platform by [`scripts/package.mjs`](scripts/package.mjs).

### Local packaging commands

```bash
cd app

# Fast unpackaged sanity check (verifies app.asar contents, stamped version, @kodema/sdk, zero symlinks, icon)
npm run package:dir

# Full installers for the current OS (defaults to root VERSION)
npm run package

# Stamp a custom version without modifying app/package.json in git
node scripts/package.mjs --version 0.10.1 --output /tmp/kodema-desktop
```

### Published release artifacts

Every GitHub release (`release.yml`) builds native desktop installers across `macos-latest`, `ubuntu-latest`, and `windows-latest`, verifies their `app.asar` bundle integrity, and includes them in `SHA256SUMS`:

| Platform | Architectures | Artifacts |
|---|---|---|
| macOS | `arm64`, `x64` | `kodema-desktop_<version>_darwin_<arch>.dmg`, `kodema-desktop_<version>_darwin_<arch>.zip` |
| Linux | `x64`, `arm64` | `kodema-desktop_<version>_linux_<arch>.AppImage`, `kodema-desktop_<version>_linux_<arch>.deb` |
| Windows | `x64` | `kodema-desktop_<version>_windows_x64.exe` (NSIS installer) |

Verify any downloaded installer against the release checksums:

```bash
gh release download v<version> --pattern 'kodema-desktop_<version>_*' --pattern SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS
```

### Optional code signing & macOS notarization

Builds succeed cleanly **unsigned** by default when signing secrets are unset. Setting standard `electron-builder` environment variables / GitHub Actions secrets automatically enables signing:

- **macOS signing:** `CSC_LINK` (base64 `.p12`) and `CSC_KEY_PASSWORD`
- **macOS notarization (optional, requires `CSC_LINK`):** `APPLE_ID`, `APPLE_APP_SPECIFIC_PASSWORD`, `APPLE_TEAM_ID`
- **Windows signing:** `WIN_CSC_LINK` / `WIN_CSC_KEY_PASSWORD` (or `CSC_LINK` / `CSC_KEY_PASSWORD`)

See [`docs/runbooks/release.md`](../docs/runbooks/release.md) for the full release workflow.

## Connecting to `kodema up`

Source your local stack environment before launching Electron so the main process automatically trusts `KODEMA_CA_FILE` and picks up `KODEMA_URL` / `KODEMA_CREDENTIAL_FILE` (or `KODEMA_TOKEN` if explicitly exported):

```bash
source <kodema-state-dir>/env.sh
cd app && npm run dev
```

Or sign in via `kodema login` (`~/.config/kodema/session.json`) — Electron reads the CLI session on startup when no desktop token is stored yet.

## Adding shadcn Base UI Components

`components.json` is preconfigured for shadcn Base UI (`base-vega`, Tailwind v4 CSS variables, Lucide icons):

```bash
cd app
npx shadcn@latest add dialog popover tabs tooltip
```
