// The browser plant for AC-14's overflow assertion: in a copy of the frontend
// (never the worktree), drop every `wrap-anywhere` and `min-w-0` class from the
// F-092 components (scope/ and plan/, tests left alone), and write a copy of
// capture-f092.js that points at the plant's port into the copy, as
// <frontend copy>/capture-f092-plant.js (pass that path to capture-f092.sh).
//   node make-plant.mjs <frontend copy> <port> [<file>,<file>...]
// The optional list limits the plant to those component files (for example
// PlanStale.tsx), so one file's classes can be shown to matter on their own.
import { readdirSync, readFileSync, realpathSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const [copy, port, onlyList] = process.argv.slice(2)
if (!copy || !port) throw new Error("usage: make-plant.mjs <frontend copy> <port> [<file>,<file>...]")
const only = onlyList ? new Set(onlyList.split(",")) : null
const here = dirname(fileURLToPath(import.meta.url))
// Never the frontend this script lives in: a plant only ever edits a copy.
if (realpathSync(resolve(copy)) === realpathSync(resolve(here, "..", ".."))) throw new Error("make-plant.mjs edits a copy, never this frontend")
let removed = 0
for (const folder of ["scope", "plan"]) {
  const dir = join(copy, "src/components/genie-one-eval", folder)
  for (const name of readdirSync(dir).filter((f) => f.endsWith(".tsx") && !f.endsWith(".test.tsx") && (only == null || only.has(f)))) {
    const path = join(dir, name)
    const before = readFileSync(path, "utf8")
    const after = before.replace(/\b(wrap-anywhere|min-w-0)\b/g, () => { removed++; return "" })
    writeFileSync(path, after)
  }
}
const capture = readFileSync(join(here, "capture-f092.js"), "utf8")
if (!capture.includes('const BASE = "http://localhost:5173"')) throw new Error("capture-f092.js has no BASE line to retarget")
const planted = join(resolve(copy), "capture-f092-plant.js")
writeFileSync(planted, capture.replace('const BASE = "http://localhost:5173"', `const BASE = "http://localhost:${port}"`))
console.log(`plant: removed ${removed} wrap and shrink classes; ${planted} targets :${port}`)
