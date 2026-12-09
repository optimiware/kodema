import path from "node:path";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const kodemaTarget = process.env.KODEMA_URL ?? "https://127.0.0.1:8443";

export default defineConfig({
  base: "./",
  plugins: [react(), tailwindcss()],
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
