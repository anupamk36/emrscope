/// <reference types="vitest/config" />
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [react()],
  build: {
    outDir: "../src/emrscope/web",
    emptyOutDir: true,
    // Served from localhost by `emrscope ui`, so one ~740 kB bundle (mostly Recharts) is fine.
    chunkSizeWarningLimit: 1000,
  },
  server: {
    proxy: { "/api": "http://127.0.0.1:8765" },
  },
  test: {
    environment: "jsdom",
    setupFiles: ["./src/test/setup.ts"],
    mockReset: true,
    unstubGlobals: true,
  },
});
