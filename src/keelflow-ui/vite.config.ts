import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Dev proxy: the Python console serves /api/* on :8420 — no CORS, no
// env juggling. Build output lands in src/keelflow/ui/static where the
// Python adapter serves it.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": "http://127.0.0.1:8420",
    },
  },
  build: {
    outDir: "../keelflow/ui/static",
    emptyOutDir: true,
  },
});
