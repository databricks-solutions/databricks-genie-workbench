import { defineConfig } from 'vitest/config'
import path from 'path'

// built-shot source: the one spec that writes the Scope check's state DOM for capture_frames.py
// (--scope-check-built). Run from frontend/. Standalone (not merged with vitest.config.ts, whose include would
// stay in), with the same `@` alias and automatic JSX as the unit config; only this spec is included.
export default defineConfig({
  resolve: {
    alias: {
      '@': path.resolve(__dirname, '../src'),
    },
  },
  esbuild: {
    jsx: 'automatic',
  },
  test: {
    environment: 'jsdom',
    // Lane M adds the Path map's built shots (M_SHOT_DIR); each spec is skipped unless its own variable is set.
    include: ['test-support/scope-check-shots.test.tsx', 'test-support/pathmap-shots.test.tsx'],
    globals: false,
  },
})
