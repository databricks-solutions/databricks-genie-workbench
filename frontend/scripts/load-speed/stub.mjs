// Q20 load-speed check: the app's /api stubbed from the frontend's own test fixtures (synthetic data only), on
// 127.0.0.1:8000, where `vite preview`'s /api proxy points. A GET the stub doesn't know answers 404, so a check can
// tell a stub gap from an app error. Logs "METHOD PATH STATUS" per request to stdout.
//
//   cd frontend && npm run build -- --outDir scripts/scope-path-shots/.out/q20/dist --emptyOutDir
//   node scripts/load-speed/stub.mjs &
//   npx vite preview --outDir scripts/scope-path-shots/.out/q20/dist --port 4319 --strictPort --host 127.0.0.1
//
// Run with vite preview to measure frontend load performance with stubbed backend responses.
import http from "node:http"
import { createServer } from "vite"

const vite = await createServer({ server: { middlewareMode: true, hmr: false }, appType: "custom", logLevel: "error" })
const fx = await vite.ssrLoadModule("/src/components/genie-one-eval/fixtures.ts")
const m3 = await vite.ssrLoadModule("/src/components/genie-one-eval/fixtures-m3.ts")
const { FIXTURE_V2: F } = await vite.ssrLoadModule("/src/components/genie-one-eval/v2/fixtures-v2.ts")
const { RUN_MAP } = await vite.ssrLoadModule("/src/components/genie-one-eval/v2/pathmap/fixtures-pathmap.ts")

const B = "/api/genie-one-eval"
const BENCHMARKS = [{ benchmark_id: "finance_checks", name: "Finance checks", owner: "me@example.com", source: "authored", scope_id: null,
  latest_version: 2, created_at: "2026-11-01T10:00:00Z" }]

function route(path) {
  if (path === "/api/auth/me") return { email: "me@example.com" }
  if (path === "/api/models") return []
  if (!path.startsWith(B)) return null
  const [a, id, b, c] = path.slice(B.length).split("/").filter(Boolean).map(decodeURIComponent)
  if (a === "availability") return { enabled: true, configured: true }
  if (a === "config") return fx.CONFIG_EXAMPLE
  if (a === "question-sets" && !id) return F.questionSets
  if (a === "question-sets" && id === "drafts" && !b) return []
  if (a === "benchmarks" && !id) return BENCHMARKS
  if (a === "ask" && b === "verdict") return { ref: id, verdict: null, assessment_id: null, trace_id: "t" }
  if (a === "runs" && !id) return F.runs
  if (a === "runs") {
    if (!b) return F.detailOf(id)
    if (b === "progress") return fx.runProgress({ run_id: id, status: "succeeded" })
    if (b === "scorecard" && !c) return F.scorecardOf(id)
    if (b === "recommendations") return F.recommendationsOf(id)
    if (b === "changes") return F.changes
    if (b === "questions" && c) return { ...fx.QUESTION_DETAIL_EXAMPLE, run_id: id, question_id: c }
    if (b === "report") return { run_id: id, status: "succeeded", report: "# Finance\n\nAnswer accuracy **70%**.", report_ref: null }
    if (b === "verdicts") return { run_id: id, verdicts: [] }
    if (b === "map") return RUN_MAP
  }
  if (a === "scopes" && !id) return [m3.SCOPE_SUMMARY_EXAMPLE]
  if (a === "scopes" && id === "assets") return m3.SCOPE_ASSET_OPTIONS
  if (a === "scopes") {
    if (!b) return m3.SCOPE_EXAMPLE
    if (b === "plan") return m3.PLAN_EXAMPLE
    if (b === "estimate") return m3.COST_ESTIMATE_EXAMPLE
    if (b === "patterns") return m3.patternList()
    if (b === "benchmarks" && !c) return []
  }
  return null
}

http.createServer((req, res) => {
  const u = new URL(req.url, "http://127.0.0.1")
  const found = req.method === "GET" ? route(u.pathname) : null
  const code = found == null ? 404 : 200
  const out = Buffer.from(JSON.stringify(found ?? { detail: "Not Found" }))
  res.writeHead(code, { "Content-Type": "application/json", "Content-Length": out.length, "Cache-Control": "no-store" })
  res.end(out)
  console.log(`${req.method} ${u.pathname}${u.search} ${code}`)
}).listen(8000, "127.0.0.1", () => console.log("stub: http://127.0.0.1:8000"))
