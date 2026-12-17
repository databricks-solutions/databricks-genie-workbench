import { defineConfig } from 'vitest/config'
import path from 'path'

// Vitest-specific config. Deliberately separate from vite.config.ts so that
// the Tailwind v4 plugin (which touches Vite's asset pipeline) and the dev
// server proxy stay out of the test runtime. Only the `@` alias is shared.
export default defineConfig({
  resolve: {
    alias: {
      '@': path.resolve(__dirname, './src'),
    },
  },
  // Use the automatic JSX runtime (matching the app's @vitejs/plugin-react
  // transform) so .tsx test files can render components without importing React.
  esbuild: {
    jsx: 'automatic',
  },
  test: {
    environment: 'node',
    include: ['src/**/*.{test,spec}.{ts,tsx}'],
    globals: false,
    // Each test starts with an empty sessionStorage, as a new browser tab does.
    setupFiles: ['./test-support/session-reset.ts'],
    // The gate runs on a shared machine. With the default pool (one worker per core) and the 5 s default, heavy
    // jsdom screens (RunScreen and its tabs) timed out or read the page before it rendered whenever other work
    // loaded the machine. They pass alone. These tests check behaviour, not speed (perf has its own tests), so give
    // each test the 15 s the heavy map tests already use, and leave half the cores to the rest of the machine.
    testTimeout: 15_000,
    maxWorkers: '50%',
  },
})
