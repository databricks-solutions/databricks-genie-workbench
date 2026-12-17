// The scope path's render harness: renders each step of Home -> New scope -> Plan -> Generate -> review ->
// Benchmark -> Run -> results -> a question's workspace -> a verdict and a ground-truth edit, with synthetic data in
// jsdom, and writes each as a static page under .out/, styled by the app's own compiled CSS, for screenshots.
// Run from frontend/:
//   npx vite build -c scripts/mockups/vite.css.config.mts
//   npx vitest run -c scripts/scope-path-shots/vitest.config.ts
// Not part of the test suite (the suite's include is src/**); it asserts nothing about behaviour.
import { defineConfig } from "vitest/config"
import path from "path"

export default defineConfig({
  resolve: { alias: { "@": path.resolve(__dirname, "../../src") } },
  esbuild: { jsx: "automatic" },
  test: {
    root: path.resolve(__dirname, "../.."),
    include: ["scripts/scope-path-shots/shots.test.tsx"],
    environment: "jsdom",
    testTimeout: 60_000,
  },
})
