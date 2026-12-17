// Isolated production build for both Advisor arms. No entry or capability injection.
import { mkdir, realpath } from "node:fs/promises"
import { join, sep } from "node:path"
import { fileURLToPath } from "node:url"
import { build } from "vite"

const root = fileURLToPath(new URL("../../", import.meta.url))
const repo = await realpath(join(root, ".."))
const output = await realpath(process.argv[2])
if (output === repo || output.startsWith(repo + sep)) throw Error("Expected an output directory outside the checkout")
const outDir = join(output, "advisor-dist")
await mkdir(outDir) // refuse existing builds and symlinks

await build({
  root,
  envFile: false,
  cacheDir: join(output, "vite-cache"),
  mode: "production",
  logLevel: "error",
  build: { outDir, emptyOutDir: false },
})
