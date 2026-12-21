import { fileURLToPath } from "node:url";
import { realpathSync } from "node:fs";
import { componentFlavorResolution } from "../../scripts/flavor-resolution.ts";
import { svelte } from "@sveltejs/vite-plugin-svelte";
import { defineConfig } from "vite";

const repoRoot = fileURLToPath(new URL("../..", import.meta.url));

export default defineConfig({
  plugins: [componentFlavorResolution(repoRoot), svelte()],
  // Marketing capabilities compose the Base public barrel. Keep its headless
  // Svelte behavior dependency inside Vite's transform graph during tests.
  ssr: {
    noExternal: ["bits-ui"],
  },
  resolve: {
    conditions: ["browser"],

  },
  server: { fs: { allow: [repoRoot, realpathSync(new URL("../../node_modules", import.meta.url))] } },
  test: {
    include: ["test/**/*.test.ts"],
    environment: "jsdom",
    // Recursive runs execute all three jsdom-heavy Kits together. One worker
    // here keeps workspace parallelism from multiplying into false timeouts.
    maxWorkers: 1,
  },
});
