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
