// qa's frontend checks: specs under tests/frontend that render the app's own
// components, resolved against the frontend checkout the run is started from.
// Run from a frontend directory that has node_modules (the trunk's):
//   cd <worktree>/frontend && npx vitest run --config <qa>/tests/frontend/vitest.config.ts
// `@`, react and react-dom resolve to that checkout, so the specs test its src.
// No import from vitest/config: this file sits outside the frontend's node_modules.
import path from "path"

const frontend = process.cwd()
const modules = path.join(frontend, "node_modules")

export default {
  root: frontend,
  resolve: {
    alias: [
      { find: /^@\//, replacement: path.join(frontend, "src") + "/" },
      { find: /^react-dom(\/.*)?$/, replacement: path.join(modules, "react-dom") + "$1" },
      { find: /^react(\/.*)?$/, replacement: path.join(modules, "react") + "$1" },
    ],
  },
  esbuild: { jsx: "automatic" },
  test: {
    dir: __dirname,
    include: ["**/*.test.tsx"],
    environment: "jsdom",
    globals: true,
  },
}
