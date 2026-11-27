import { svelte } from "@sveltejs/vite-plugin-svelte";
import tailwindcss from "@tailwindcss/vite";
import { fileURLToPath, URL } from "node:url";
import { defineConfig } from "vite";

// The studio is served by spyd-server under /studio. `SPYD_STUDIO_OUT` is set by
// the crate's build script so the bundle lands in Cargo's OUT_DIR, never in git.
export default defineConfig({
  base: "/studio/",
  plugins: [tailwindcss(), svelte()],
  resolve: {
    alias: { $lib: fileURLToPath(new URL("./src/lib", import.meta.url)) },
  },
  build: {
    outDir: process.env.SPYD_STUDIO_OUT ?? "dist",
    emptyOutDir: true,
    assetsDir: "assets",
    // The server's CSP allows fonts and images from its own origin only, so
    // never inline them as data: URLs.
    assetsInlineLimit: 0,
    sourcemap: false,
    chunkSizeWarningLimit: 900,
  },
  server: {
    proxy: { "/v1": process.env.SPYD_STUDIO_API ?? "http://127.0.0.1:8080" },
  },
});
