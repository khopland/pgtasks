import { resolve } from "node:path";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin } from "vite";
import { ROUTES } from "./src/api/routes.ts";

// Maven passes where the jar's resources go; by hand, the build lands in the same place.
const out = process.env.PGTASKS_DASHBOARD_OUT ?? resolve(import.meta.dirname, "../../../target/classes/META-INF/pgtasks/dashboard");
// The demo server the dev server talks to: DashboardDemo in pgtasks-http's tests, or any app.
const backend = process.env.PGTASKS_BACKEND ?? "http://127.0.0.1:8085";

/** Writes routes.json beside the page: every call the page makes, which the Java tests check exists. */
function routesManifest(): Plugin {
  return {
    name: "pgtasks-routes",
    apply: "build",
    generateBundle() {
      this.emitFile({ type: "asset", fileName: "routes.json", source: JSON.stringify(ROUTES, null, 2) + "\n" });
    },
  };
}

export default defineConfig({
  // Relative links: the page is served below any path the application picks.
  base: "./",
  plugins: [react(), routesManifest()],
  build: {
    outDir: out,
    emptyOutDir: true,
    target: "es2022",
    // The servers serve a fixed set of files: one script, one stylesheet, no chunks.
    cssCodeSplit: false,
    modulePreload: { polyfill: false },
    assetsInlineLimit: 0,
    reportCompressedSize: false,
    rolldownOptions: {
      output: {
        entryFileNames: "app.js",
        chunkFileNames: "app-[name].js",
        assetFileNames: info => (info.names.some(name => name.endsWith(".css")) ? "app.css" : "[name][extname]"),
      },
    },
  },
  server: {
    port: 5173,
    proxy: {
      "/config.json": { target: backend, rewrite: () => "/pgtasks/config.json" },
      "/pgtasks/api": backend,
    },
  },
});
