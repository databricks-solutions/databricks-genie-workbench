// Checks what the probe and stale states recorded in capture-f092.js's run-code outputs.
//   node probes-f092.mjs <run-code output> [<run-code output> ...]
//
// F-092 P1-6 (a ruling): each refused reply shows the stale state with
// "Load the latest", every write it can reach is closed, and no write is sent
// between the refusal and a reload. A reload that validates leaves the stale
// state with the kept changes offered; one that doesn't stays stale. Prints one
// line per state and view; exit 1 on any problem.
import { readFileSync } from "node:fs"
import { basename } from "node:path"

const STALE_TEXT = "We couldn’t confirm the latest scope details."
const LOAD_LATEST_TEXT = "Load the latest"
/** The states that must be stale, and the ones that must have kept the user's edits on screen. */
const STALE = ["probe-estimate-999", "probe-brief-999", "probe-save-changed-asset", "stale-plan-save", "stale-plan-reload-fails", "stale-scope-save", "stale-scope-resolve", "stale-plan-long", "stale-scope-long"]
const KEPT = ["probe-save-changed-asset", "stale-plan-save", "stale-scope-save", "stale-plan-long", "stale-scope-long"]
/** The states that press Load the latest and must reach the latest, with nothing written on the way. */
const RELOADED = ["stale-plan-load-latest", "stale-scope-load-latest"]
const WRITE_BUTTONS = ["generateDisabled", "saveDisabled", "briefDisabled", "scopeSaveDisabled", "resolveDisabled", "planDisabled"]

let bad = 0
for (const file of process.argv.slice(2)) {
  const lines = readFileSync(file, "utf8").split("\n")
  const at = lines.findIndex((l) => l.trim() === "### Result")
  if (at < 0) { console.log(`${basename(file)}: NO RESULT`); bad++; continue }
  const run = JSON.parse(JSON.parse(lines[at + 1]))
  const view = `${run.theme}-${run.width}`
  for (const r of run.results.filter((x) => x.name.startsWith("probe-") || x.name.startsWith("stale-"))) {
    const c = r.closed ?? {}
    const problems = []
    if (r.verdict === "ERROR") problems.push(r.error)
    if (STALE.includes(r.name)) {
      if (!c.stale || c.staleText !== STALE_TEXT) problems.push("no stale state")
      if (c.loadLatest !== LOAD_LATEST_TEXT) problems.push("no Load the latest")
      const open = WRITE_BUTTONS.filter((k) => c[k] === false)
      if (open.length) problems.push(`open while stale: ${open.join(", ")}`)
      if (c.leakedAssets?.length) problems.push(`leaked: ${c.leakedAssets.join(", ")}`)
      if (c.estimateShown) problems.push("estimate shown while stale")
    }
    if (KEPT.includes(r.name) && !(c.unsavedItems > 0)) problems.push("kept changes not listed")
    if (RELOADED.includes(r.name)) {
      if (c.stale) problems.push("still stale after a reload that should validate")
      if (!c.carried) problems.push("kept changes not offered after the reload")
    }
    if (r.flow?.writesBetweenRefusalAndReload !== undefined && r.flow.writesBetweenRefusalAndReload !== 0) {
      problems.push(`${r.flow.writesBetweenRefusalAndReload} write(s) between the refusal and the reload`)
    }
    if (problems.length) bad++
    console.log(`| ${r.name} | ${view} | ${problems.length ? `PROBLEM: ${problems.join("; ")}` : "ok"} | ${JSON.stringify({ ...c, flow: r.flow, staleOver: r.fit?.staleOver ?? null })} |`)
  }
  for (const w of run.writes ?? []) console.log(`write ${view} ${w.method ?? "PUT"} ${w.id}${w.tail} ${JSON.stringify(w.body).slice(0, 200)}`)
}
console.log(bad === 0 ? "probes: every stale state shown, writes closed, none sent before a reload" : `probes: ${bad} problem rows`)
process.exitCode = bad === 0 ? 0 : 1
