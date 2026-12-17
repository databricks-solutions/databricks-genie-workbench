// The MVP journeys' screen half: specs under tests/journeys/frontend that render the app's own components
// with the route replies the backend journeys recorded (tests/journeys/.out, written by `pytest tests/journeys`).
// Run after the backend journeys, from a frontend directory that has node_modules:
//   cd frontend && npx vitest run --config ../tests/journeys/vitest.config.ts
// `@`, react and react-dom resolve to that checkout, as tests/frontend/vitest.config.ts does for qa's page specs.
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
    dir: path.join(__dirname, "frontend"),
    include: ["**/*.test.tsx"],
    environment: "jsdom",
    globals: true,
  },
}
