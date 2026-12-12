import path from "node:path";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const kodemaTarget = process.env.KODEMA_URL ?? "https://127.0.0.1:8443";

const DEV_CSP =
  "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: https:; connect-src 'self' ws://127.0.0.1:* ws://localhost:* http://127.0.0.1:* http://localhost:*; object-src 'none'; base-uri 'self'; form-action 'self';";

function devRelaxedCspPlugin() {
  return {
    name: "kodema-dev-csp",
    apply: "serve" as const,
    transformIndexHtml(html: string) {
      return html.replace(
        /<meta\s+http-equiv="Content-Security-Policy"\s+content="[^"]*"\s*\/>/,
        `<meta http-equiv="Content-Security-Policy" content="${DEV_CSP}" />`,
      );
    },
  };
}

export default defineConfig({
  base: "./",
  plugins: [react(), tailwindcss(), devRelaxedCspPlugin()],
  resolve: {
    alias: {
      "@": path.resolve(import.meta.dirname, "src"),
    },
  },
  build: {
    outDir: "dist/renderer",
    emptyOutDir: true,
  },
  server: {
    host: "127.0.0.1",
    port: 5173,
    strictPort: true,
    proxy: {
      "/api": {
        target: kodemaTarget,
        changeOrigin: true,
        // Local `kodema up` uses a self-signed dev CA; set NODE_EXTRA_CA_CERTS
        // to verify TLS or allow loopback dev CA fallback via KODEMA_INSECURE_DEV_TLS.
        secure: process.env.KODEMA_INSECURE_DEV_TLS !== "1",
      },
      "/.well-known": {
        target: kodemaTarget,
        changeOrigin: true,
        secure: process.env.KODEMA_INSECURE_DEV_TLS !== "1",
      },
    },
  },
});
