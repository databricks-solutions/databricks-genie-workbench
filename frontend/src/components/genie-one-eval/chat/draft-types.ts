/**
 * The REST calls the draft panel makes, on the draft routes, GET /benchmarks and POST /runs. The shapes
 * are the mirrors in @/types; `apiDraftClient` is api.ts's functions. The panel takes a DraftClient so its tests can
 * stand one in.
 */
import {
  createQuestionSetDraft, editQuestionSetDraft, importQuestionSetDraftCsv, listBenchmarks, listBenchmarkVersionItems, listBenchmarkVersions, listGenieOneEvalScopeAssets, listQuestionSetDrafts,
  listToolsSeen, readQuestionSetDraft, retargetQuestionSetDraft, saveQuestionSetDraft, startGenieOneEvalRun,
} from "@/lib/api"
import type { Benchmark, BenchmarkRecordItem, BenchmarkVersionEntry, Draft, DraftSummary, DraftTool, ScopeAssetOption, SeenTool, DraftCsvResult, DraftEdit, DraftEditResult, SaveDraftRequest, SavedVersion, StartRunResponse } from "@/types"

export type CalculationReplacements = NonNullable<SaveDraftRequest["calculation_replacements"]>

export interface DraftClient {
  read: (draftId: string) => Promise<Draft>
  /** The reply names the citations an accept_answer edit didn't keep. */
  edit: (draftId: string, revision: number, edits: DraftEdit[]) => Promise<DraftEditResult>
  /** The benchmark version written, and how many questions it left out until they have facts. */
  save: (draftId: string, revision: number, name?: string, replacements?: CalculationReplacements) => Promise<SavedVersion>
  /** `askingGroup` is the group the person checked for this run; absent, the server chooses. */
  startRun: (questionSetRef: string, askingGroup?: string | null) => Promise<StartRunResponse>
  /** The benchmarks a draft can save into (authored ones only take a draft). */
  benchmarks?: () => Promise<Benchmark[]>
  drafts?: () => Promise<DraftSummary[]>
  /** A new draft, opened from an authored benchmark's newest version, or empty to start a new benchmark. */
  create?: (name: string, benchmarkId: string | null) => Promise<Draft>
  /** chat-3aa, request y (api 1.126, lane B22's POST /drafts/{id}/target): the draft's questions moved to save into
   * another authored benchmark (or a new one, null), before its first save. Absent, a draft keeps the target it has. */
  retarget?: (draftId: string, revision: number, benchmarkId: string | null) => Promise<Draft>
  /** ADR-112 BM3 (api 1.99): a CSV's rows added to the draft at a revision, with a report per row. */
  importCsv?: (draftId: string, revision: number, file: Blob) => Promise<DraftCsvResult>
  /** Resolve a restored save by its exact dataset ref when the draft has since moved on. */
  versions?: (benchmarkId: string) => Promise<BenchmarkVersionEntry[]>
  /** A saved version's own items, each with who graded it (graded_by), the version's ground truth. */
  versionItems?: (benchmarkId: string, version: number) => Promise<BenchmarkRecordItem[]>
  /** The tools seen in the caller's runs, matching q, for the tools editor's picks. Lane M's GET /tools-seen; absent
   * until it lands, so names are typed free. */
  toolsSeen?: (q: string) => Promise<DraftTool[]>
  /** chat-3ag: the workspace's assets by name, read as the caller (GET /scopes/assets, the scope picker's search), for the
   * expected sources and tools picker. */
  searchAssets?: (q: string) => Promise<ScopeAssetOption[]>
}

export const apiDraftClient: DraftClient = {
  read: (draftId) => readQuestionSetDraft(draftId),
  edit: (draftId, revision, edits) => editQuestionSetDraft(draftId, { revision, edits }),
  // a new benchmark's name at its first save; left out, the core gives its dated default.
  save: (draftId, revision, name, replacements) => saveQuestionSetDraft(draftId, {
    revision, ...(name ? { name } : {}), ...(replacements ? { calculation_replacements: replacements } : {}),
  }),
  startRun: (questionSetRef, askingGroup) => startGenieOneEvalRun({
    question_set_ref: questionSetRef, ...(askingGroup ? { asking_group: askingGroup } : {}),
  }),
  benchmarks: () => listBenchmarks(),
  drafts: () => listQuestionSetDrafts(20),
  create: (name, benchmarkId) => createQuestionSetDraft(benchmarkId ? { name, benchmark_id: benchmarkId } : { name }),
  retarget: (draftId, revision, benchmarkId) => retargetQuestionSetDraft(draftId, { revision, benchmark_id: benchmarkId }),
  importCsv: (draftId, revision, file) => importQuestionSetDraftCsv(draftId, revision, file),
  versions: (benchmarkId) => listBenchmarkVersions(benchmarkId),
  versionItems: (benchmarkId, version) => listBenchmarkVersionItems(benchmarkId, version),
  toolsSeen: (q) => listToolsSeen(q).then((seen) => seenAsPicks(seen.tools)),
  // chat-3ag: one unfiltered listing by name; every kind lists or fails on its own (api 1.34), and one not built is none.
  searchAssets: (q) => listGenieOneEvalScopeAssets({ q, limit: SEARCH_LIMIT }).then((r) => (r.built ? r.data : [])),
}

/** chat-3ag: the most assets one search lists. */
const SEARCH_LIMIT = 25

// The contract's expected-tool name (DraftTool.name, question_set 1.20): a name it would refuse is never offered.
const TOOL_NAME = /^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$/

/** TL1 (api 1.115): the (service, tool) pairs seen in the caller's runs as the editor's picks. A seen pair names no
 * kind, so its tool is offered as a tool and its service as an MCP server, each once, most-called first; the user can
 * change a pick's kind (a skill, say) before adding it. */
export function seenAsPicks(seen: readonly SeenTool[]): DraftTool[] {
  const out: DraftTool[] = []
  const add = (t: DraftTool) => {
    if (TOOL_NAME.test(t.name) && !out.some((o) => o.name === t.name && o.kind === t.kind)) out.push(t)
  }
  for (const s of [...seen].sort((a, b) => b.calls - a.calls)) {
    add({ name: s.tool, kind: "tool" })
    add({ name: s.service, kind: "mcp" })
  }
  return out
}

/** RM2 ("Re-run threshold at 1"): a saved benchmark offers a one-time re-run once this many of
 * its questions are graded Right (a kept answer key). The backend's prompt mirrors it (prompts.py RERUN_MIN_GRADED); a
 * change is one line in each. */
export const RERUN_MIN_GRADED = 1

/** A refusal's HTTP status, when the call reached the route (api.ts's ApiError carries it). */
export function statusOf(err: unknown): number | null {
  const s = (err as { status?: unknown } | null)?.status
  return typeof s === "number" ? s : null
}

/** A lost response or server failure doesn't tell us whether the version was written. */
export function saveMayHaveFinished(status: number | null): boolean {
  return status == null || status === 408 || status >= 500
}

/** chat-3ai (api 1.130): a verdict's 409 reason, the code after answer_has_no_trace (`answer_has_no_trace:
 * <code>: <words>`): trace_pending, no_trace or trace_store_unreachable; null for any other refusal. */
export function noTraceReason(err: unknown): string | null {
  const body = (err as { body?: { detail?: unknown } } | null)?.body
  const message = (err as { message?: unknown } | null)?.message
  for (const text of [body?.detail, message]) {
    const m = typeof text === "string" ? /answer_has_no_trace:\s*([a-z_]+)/.exec(text) : null
    if (m) return WIRE_REASON[m[1]] ?? m[1]
  }
  return null
}

/** chat-3aj (W1b): a reason named bare (the verdict's own reason) reads as its wire code does. */
const WIRE_REASON: Readonly<Record<string, string>> = {
  store_unreachable: "trace_store_unreachable", pending: "trace_pending", none: "no_trace",
}

/** A refusal's code from the route's body (ADR-112's 409s name theirs: verdict_not_right, answer_has_no_trace). */
export function codeOf(err: unknown): string | null {
  const body = (err as { body?: unknown } | null)?.body as { detail?: unknown; code?: unknown } | null | undefined
  const detail = body?.detail as { code?: unknown } | string | null | undefined
  if (typeof body?.code === "string") return body.code
  if (detail && typeof detail === "object" && typeof detail.code === "string") return detail.code
  const message = (err as { message?: unknown } | null)?.message
  for (const text of [detail, message]) {
    if (typeof text !== "string") continue
    for (const code of ["verdict_not_right", "answer_has_no_trace", "answer_not_found", "stale_version"]) {
      if (text.includes(code)) return code
    }
  }
  return null
}
