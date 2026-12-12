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
npm run dev         # Launch Vite + Electron desktop window
npm run dev:web     # Launch Vite renderer in a browser (single-origin proxy to KODEMA_URL / https://127.0.0.1:8443)
```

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
