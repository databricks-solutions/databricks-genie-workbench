// Splits capture-f092.js's run-code outputs into one aria snapshot per state and
// view, and prints the fit table.
//   node split-f092.mjs <screens dir> <run-code output> [<run-code output> ...]
// Exit 1 when any state errored, or any state overflowed on a non-plant run.
import { mkdirSync, readFileSync, writeFileSync } from "node:fs"
import { basename, join } from "node:path"

const [screens, ...outputs] = process.argv.slice(2)
if (!screens || outputs.length === 0) throw new Error("usage: split-f092.mjs <screens dir> <output> [...]")
mkdirSync(screens, { recursive: true })
let bad = 0
let plantRuns = 0
let plantOver = 0
let plantStates = 0
for (const file of outputs) {
  const lines = readFileSync(file, "utf8").split("\n")
  const at = lines.findIndex((l) => l.trim() === "### Result")
  if (at < 0) { console.log(`${basename(file)}: NO RESULT`); bad++; continue }
  const run = JSON.parse(JSON.parse(lines[at + 1]))
  const plant = !run.base.endsWith(":5173")
  const view = `${run.theme}-${run.width}${plant ? "-plant" : ""}`
  if (plant) plantRuns++
  for (const r of run.results) {
    if (plant) { plantStates++; if (r.verdict === "OVERFLOWS") plantOver++ }
    if (r.aria && !plant) writeFileSync(join(screens, `f092-${r.name}-${view}.yml`), `${r.aria}\n`)
    const detail = r.fit ? `root ${r.fit.rootScrollWidth}/${r.fit.rootClientWidth}, page ${r.fit.docScrollWidth}/${r.fit.viewport}${r.fit.overCount ? `, ${r.fit.overCount} past the edge: ${r.fit.over.join(" ")}` : ""}${r.fit.rawDetailShown ? ", RAW DETAIL SHOWN" : ""}` : r.error
    console.log(`| ${r.name} | ${view} | ${r.verdict} | ${detail} |`)
    if (r.verdict === "ERROR" || r.fit?.rawDetailShown || (!plant && r.verdict !== "FITS")) bad++
  }
}
if (plantRuns > 0) {
  // A plant run passes only when the assertion catches it: at least one state overflows.
  if (plantOver === 0) bad++
  console.log(`plant: ${plantOver} of ${plantStates} states overflow (${plantOver > 0 ? "caught" : "NOT CAUGHT"})`)
}
console.log(bad === 0 ? `f092: every state captured, no raw detail${plantRuns ? "" : ", every state fits"}` : `f092: ${bad} problem rows`)
process.exitCode = bad === 0 ? 0 : 1
