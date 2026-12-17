// The scope page tabs' render harness: renders a scope's Fixes, Map and Settings tabs, and their
// empty and refused states, through the page (pages/GenieOneEval.tsx) with synthetic data in jsdom, and writes each,
// in both themes, as a static page under .out/, styled by the app's own compiled CSS, for screenshots.
// Run from frontend/:
//   npx vite build -c scripts/mockups/vite.css.config.mts
//   npx vitest run -c scripts/scope-tabs-shots/vitest.config.ts
// Not part of the test suite (the suite's include is src/**); it asserts nothing about behaviour.
import { defineConfig } from "vitest/config"
import path from "path"

export default defineConfig({
  resolve: { alias: { "@": path.resolve(__dirname, "../../src") } },
  esbuild: { jsx: "automatic" },
  test: {
    root: path.resolve(__dirname, "../.."),
    include: ["scripts/scope-tabs-shots/shots.test.tsx"],
    environment: "jsdom",
    testTimeout: 60_000,
  },
})
