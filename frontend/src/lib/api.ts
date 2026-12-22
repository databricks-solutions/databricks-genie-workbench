/**
 * API client for communicating with the Genie Workbench backend.
 */

import type {
  ChatTurnRequest,
  ReviewChatDestination,
  ReviewChatMessage,
  ReviewChatSession,
  ReviewChatTurnCancelResponse,
  ReviewChatTurnRequest,
  LiveAskCitation,
  LiveAskCommentary,
  LiveAskDone,
  LiveAskError,
  LiveAskFinalAnswer,
  LiveAskHandlers,
  LiveAskRequest,
  LiveAskStarted,
  VerdictRequest,
  CurrentVerdict,
  LiveAnswerView,
  RunVerdicts,
  VerdictResponse,
  AppSettings,
  LLMModelInfo,
  FetchSpaceResponse,
  SpaceDetailResponse,
  SpaceListItem,
  ScanResult,
  SpaceHistory,
  AdminDashboardStats,
  LeaderboardEntry,
  AlertItem,
  CurrentUser,
  AppVersionInfo,
  UpdateCheckState,
  UcCatalog,
  UcSchema,
  UcTable,
  ValidateConfigResponse,
  CreateWizardSpaceResponse,
  GSOTriggerRequest,
  GSOTriggerResponse,
  GSOLeverInfo,
  GSORunStatus,
  GSORunSummary,
  GSOPipelineRun,
  GSOIterationResult,
  GSOQuestionResult,
  GSOQuestionDetail,
  GSOPermissionCheck,
  GSOPatch,
  GSOBenchmarkChanges,
  GSOLoopStateResponse,
  GSOPublishRecordResponse,
  CurrentVersionResponse,
  GSORevertOptions,
  MvCreateAtApprovalRequest,
  MvCreateAtApprovalResponse,
  MvProbeRequest,
  MvProbeResult,
  MvSpaceProposalsResponse,
  MvProposalsResponse,
  MvDdlArtifact,
  MvCreatedObjectsResponse,
  MvProposalDecisionRequest,
  MvProposalDecisionResponse,
  MvDropRequest,
  MvDropResponse,
  MvSuggestResponse,
  MvRegisterRequest,
  MvRegisterResponse,
  SemanticGraphResponse,
  JoinCandidate,
  JoinCandidatesResponse,
  JoinAdviceResponse,
  SpaceAccess,
  GenieOneEvalAvailability,
  GenieOneEvalConfig,
  QuestionSetInfo,
  RunSummary,
  RunDetail,
  RunProgress,
  ChatSession,
  CreateDraftRequest,
  Draft,
  DraftEditRequest,
  DraftCsvResult,
  DraftEditResult,
  DraftSummary,
  ToolsSeen,
  RetargetDraftRequest,
  SaveDraftRequest,
  SavedVersion,
  Benchmark,
  BenchmarkRecordItem,
  BenchmarkVersionEntry,
  AskingGroupChoice,
  CreateBenchmarkRequest,
  GroupCheck,
  MyGroups,
  StartRunRequest,
  StartRunResponse,
  QuestionDetail,
  Scorecard,
  RunRecommendations,
  RunReport,
  RunComparison,
  RunChanges,
  RunBaseline,
  CancelRunResponse,
  Recommendation,
  MarkAppliedRequest,
  RetestPlanView,
  RetestRequest,
  ScopeSummary,
  CreateScopeRequest,
  ScopeVersionRef,
  ScopeAssetOption,
  ScopeAssetOptionKind,
  Scope,
  GrantRunResult,
  TraceTableGrantRun,
  TraceTableSaveRequest,
  TraceTableSetting,
  DefaultAskingGroupSaveRequest,
  DefaultAskingGroupSetting,
  ScopeAccess,
  SaveScopeRequest,
  ScopeResolveResponse,
  Plan,
  BriefFailure,
  BriefFailureCode,
  BriefProposal,
  SavePlanRequest,
  CostEstimate,
  GenerateStarted,
  GenerateRun,
  BenchmarkVersionInfo,
  BenchmarkItem,
  ImportedQuestion,
  PatternList,
  PatternDecisionRequest,
  PatternDecision,
  LevelScorecard,
  PersonaRegistry,
  PersonaUpsertRequest,
  Persona,
  PersonaSuggestions,
  PersonaMatrix,
  RunMap,
  OwnerEntryList,
  MemoryReport,
  ScopeCostCap,
  ScopeErrorCode,
  ScopeErrorResponse,
  AgentStreamHandlers,
} from "@/types"

const API_BASE = "/api"

// Request timeout values (in milliseconds)
const DEFAULT_TIMEOUT = 30_000 // 30 seconds for most requests
const LONG_TIMEOUT = 300_000 // 5 minutes for LLM operations (optimization can be slow)
// Warehouse statements can block up to their 50s server-side wait_timeout.
// Current-version's worst path is two sequential statements (the concurrent
// runs/champions pair, then a status re-read after zombie reconciliation) plus
// Jobs-API calls — 120s covers it where the 30s default would silently lose
// the badge on a cold warehouse.
const CURRENT_VERSION_TIMEOUT = 120_000
// One warehouse statement's server bound is the store's 30 s wait plus its 120 s of polling
// (genie_one_eval_store _WAIT_TIMEOUT, _POLL_DEADLINE_S). The Benchmarks screen's reads wait that bound plus a margin, never
// the 30 s default, which a cold warehouse spent on the first statement. The first paint (runs=false) doesn't wait on a
// starting warehouse at all: it answers 503 warehouse_starting at once (isWarehouseStarting).
const WAREHOUSE_STATEMENT_TIMEOUT = 180_000
// W9 a draft's save is several warehouse statements (a first save creates the benchmark, then writes
// its version), each up to one statement's bound. At the 30 s default the reply was lost while the write went on, the
// panel said nothing was saved, and a second press during the write started a second benchmark. It waits for them.
const DRAFT_SAVE_TIMEOUT = 2 * WAREHOUSE_STATEMENT_TIMEOUT

class ApiError extends Error {
  status: number
  /**
   * Structured error payload from the backend, when the router raises
   * `HTTPException(detail={...})`. Callers that care about fields like
   * `reason_code`, `error_code`, or `actionable_by` should read from here
   * rather than parsing `message`. `null` when the response didn't carry one,
   * or when `detail` was already a string.
   */
  detail: Record<string, unknown> | null
  /**
   * The whole parsed error body, for routes whose error schema carries fields
   * beside `detail` (Genie One Eval's 409 `MissingGrantsError`).
   */
  body: unknown
  /** The response's Retry-After in whole seconds, when it carried one (a 503 warehouse_starting); else null. */
  retryAfterS: number | null

  constructor(
    message: string,
    status: number,
    detail: Record<string, unknown> | null = null,
    body: unknown = null,
    retryAfterS: number | null = null,
  ) {
    super(message)
    this.name = "ApiError"
    this.status = status
    this.detail = detail
    this.body = body
    this.retryAfterS = retryAfterS
  }
}

/** GET /benchmarks?runs=false's 503 while the SQL warehouse starts: the seconds to wait before
 *  reading again (its Retry-After, 5 when absent), or null for any other error. */
export function isWarehouseStarting(error: unknown): number | null {
  if (!(error instanceof ApiError) || error.status !== 503) return null
  const body = error.body as { code?: unknown } | null
  if (body == null || typeof body !== "object" || body.code !== "warehouse_starting") return null
  return error.retryAfterS != null && error.retryAfterS > 0 ? error.retryAfterS : 5
}

/** The ApiError of a response that isn't ok: its status, the body's `detail` in words, and the structured detail.
 *  The one place a failed response becomes an error, for fetches and streams alike. */
async function apiErrorOf(response: Response, fallback = "An error occurred"): Promise<ApiError> {
  const error = await Promise.resolve()
    .then(() => response.json())
    .catch(() => ({ detail: response.statusText }))
  const message = extractDetailMessage(error.detail, fallback)
  const structured =
    error.detail && typeof error.detail === "object" && !Array.isArray(error.detail)
      ? (error.detail as Record<string, unknown>)
      : null
  const retryAfter = Number.parseInt(response.headers?.get?.("Retry-After") ?? "", 10)
  return new ApiError(message, response.status, structured, error, Number.isFinite(retryAfter) ? retryAfter : null)
}

/**
 * Pull a human-readable string out of a FastAPI `detail` payload.
 *
 * FastAPI routers can raise `HTTPException(detail=...)` with either:
 *   - a string       → use directly
 *   - an object      → prefer a well-known message field, else JSON stringify
 *     so we never surface the JavaScript default `"[object Object]"` from
 *     `new Error(obj)` coercion.
 *   - a list of pydantic validation errors (422) → join their `msg` fields.
 *
 * Keep this pure / sync; it runs inside an error path and must not throw.
 */
export function extractDetailMessage(detail: unknown, fallback: string): string {
  if (typeof detail === "string" && detail.length > 0) return detail
  if (Array.isArray(detail)) {
    const msgs = detail
      .map((d) => (d && typeof d === "object" && "msg" in d ? String((d as { msg: unknown }).msg) : ""))
      .filter(Boolean)
    if (msgs.length > 0) return msgs.join("; ")
  }
  if (detail && typeof detail === "object") {
    const obj = detail as Record<string, unknown>
    for (const key of ["error", "user_message", "message", "detail"] as const) {
      const v = obj[key]
      if (typeof v === "string" && v.length > 0) return v
    }
    try {
      return JSON.stringify(detail)
    } catch {
      return fallback
    }
  }
  return fallback
}

/**
 * Fetch with timeout support.
 */
async function fetchWithTimeout<T>(
  url: string,
  options: RequestInit = {},
  timeout: number = DEFAULT_TIMEOUT
): Promise<T> {
  const response = await fetchResponseWithTimeout(url, options, timeout)
  return response.json()
}

/** How long a read index.html started early may stand in for the client's own. */
const EARLY_FRESH_MS = 10_000

/** The request index.html's g1e-early script started for `url`, while fresh and while one of
 *  the reads it was started for is left; each takes its own body. Else null. */
function takeEarly(url: string, signal: AbortSignal): Promise<Response> | null {
  const reads = (window as { __g1eEarly?: Record<string, { at: number; response: Promise<Response>; left: number }> })
    .__g1eEarly
  const read = reads?.[url]
  if (read == null) return null
  read.left -= 1
  if (read.left <= 0) delete reads![url]
  if (performance.now() - read.at > EARLY_FRESH_MS) return null
  // Clones are made before the last taker gets the original, so its body is still unread.
  const response = read.left > 0 ? read.response.then((r) => r.clone()) : read.response
  const aborted = new Promise<never>((_, reject) =>
    signal.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError"))))
  return Promise.race([response, aborted])
}

/** `fetchWithTimeout` for a body that isn't JSON: the ok response, or `ApiError`. */
async function fetchResponseWithTimeout(
  url: string,
  options: RequestInit = {},
  timeout: number = DEFAULT_TIMEOUT
): Promise<Response> {
  const controller = new AbortController()
  const timeoutId = setTimeout(() => controller.abort(), timeout)

  try {
    const request = () => fetch(url, { ...options, signal: controller.signal })
    const early = options.method == null && options.body == null && typeof window !== "undefined"
      ? takeEarly(url, controller.signal) : null
    const response = await (early == null ? request() : early.catch((error: unknown) => {
      if (error instanceof Error && error.name === "AbortError") throw error
      return request()
    }))

    if (!response.ok) throw await apiErrorOf(response)

    return response
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw new ApiError("Request timed out. Please try again.", 408)
    }
    throw error
  } finally {
    clearTimeout(timeoutId)
  }
}

/**
 * Fetch a Genie Agent by ID.
 */
export async function fetchSpace(
  genieSpaceId: string
): Promise<FetchSpaceResponse> {
  return fetchWithTimeout<FetchSpaceResponse>(
    `${API_BASE}/space/fetch`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ genie_space_id: genieSpaceId }),
    },
    DEFAULT_TIMEOUT
  )
}

/**
 * Parse pasted Genie Agent JSON.
 */
export async function parseSpaceJson(
  jsonContent: string
): Promise<FetchSpaceResponse> {
  return fetchWithTimeout<FetchSpaceResponse>(
    `${API_BASE}/space/parse`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ json_content: jsonContent }),
    },
    DEFAULT_TIMEOUT
  )
}

/**
 * Get application settings.
 */
export async function getSettings(): Promise<AppSettings> {
  return fetchWithTimeout<AppSettings>(`${API_BASE}/settings`, {}, DEFAULT_TIMEOUT)
}

export async function getModels(): Promise<LLMModelInfo[]> {
  return fetchWithTimeout<LLMModelInfo[]>(`${API_BASE}/models`, {}, DEFAULT_TIMEOUT)
}

// ===== GenieIQ / Workbench API =====

export async function listSpaces(params?: {
  search?: string
  starred_only?: boolean
  min_score?: number
  max_score?: number
}): Promise<SpaceListItem[]> {
  const query = new URLSearchParams()
  if (params?.search) query.set("search", params.search)
  if (params?.starred_only) query.set("starred_only", "true")
  if (params?.min_score !== undefined) query.set("min_score", String(params.min_score))
  if (params?.max_score !== undefined) query.set("max_score", String(params.max_score))
  const url = `${API_BASE}/spaces${query.toString() ? "?" + query.toString() : ""}`
  return fetchWithTimeout<SpaceListItem[]>(url, {}, LONG_TIMEOUT)
}

export async function getSpaceDetail(spaceId: string): Promise<SpaceDetailResponse> {
  return fetchWithTimeout<SpaceDetailResponse>(
    `${API_BASE}/spaces/${encodeURIComponent(spaceId)}`,
    {},
    DEFAULT_TIMEOUT
  )
}

export async function scanSpace(spaceId: string): Promise<ScanResult> {
  return fetchWithTimeout<ScanResult>(
    `${API_BASE}/spaces/${encodeURIComponent(spaceId)}/scan`,
    { method: "POST", headers: { "Content-Type": "application/json" } },
    LONG_TIMEOUT
  )
}

export async function getSpaceHistory(spaceId: string, days = 30): Promise<SpaceHistory> {
  return fetchWithTimeout<SpaceHistory>(
    `${API_BASE}/spaces/${encodeURIComponent(spaceId)}/history?days=${days}`,
    {},
    DEFAULT_TIMEOUT
  )
}

export async function getSpaceAccess(spaceId: string): Promise<SpaceAccess> {
  return fetchWithTimeout<SpaceAccess>(
    `${API_BASE}/spaces/${encodeURIComponent(spaceId)}/access`,
    {},
    DEFAULT_TIMEOUT
  )
}

export async function toggleStar(spaceId: string, starred: boolean): Promise<void> {
  await fetchWithTimeout(
    `${API_BASE}/spaces/${encodeURIComponent(spaceId)}/star`,
    {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ starred }),
    },
    DEFAULT_TIMEOUT
  )
}

export async function getAdminDashboard(): Promise<AdminDashboardStats> {
  return fetchWithTimeout<AdminDashboardStats>(`${API_BASE}/admin/dashboard`, {}, DEFAULT_TIMEOUT)
}

export async function getLeaderboard(): Promise<{ top: LeaderboardEntry[]; bottom: LeaderboardEntry[] }> {
  return fetchWithTimeout(`${API_BASE}/admin/leaderboard`, {}, DEFAULT_TIMEOUT)
}

export async function getAlerts(): Promise<AlertItem[]> {
  return fetchWithTimeout<AlertItem[]>(`${API_BASE}/admin/alerts`, {}, DEFAULT_TIMEOUT)
}

export async function getCurrentUser(): Promise<CurrentUser> {
  return fetchWithTimeout<CurrentUser>(`${API_BASE}/auth/me`, {}, DEFAULT_TIMEOUT)
}

export async function getAppVersion(): Promise<AppVersionInfo> {
  return fetchWithTimeout<AppVersionInfo>(`${API_BASE}/admin/version`, {}, DEFAULT_TIMEOUT)
}

export async function setUpdateCheck(enabled: boolean): Promise<UpdateCheckState> {
  return fetchWithTimeout<UpdateCheckState>(
    `${API_BASE}/admin/update-check`,
    {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled }),
    },
    DEFAULT_TIMEOUT
  )
}

// ── Create Wizard ────────────────────────────────────────────────────────────

export async function fetchCreatePreflight(): Promise<{ warehouses_available: boolean; obo_enabled: boolean; app_name: string }> {
  return fetchWithTimeout(`${API_BASE}/create/preflight`)
}

export async function discoverCatalogs(): Promise<{ catalogs: UcCatalog[] }> {
  return fetchWithTimeout<{ catalogs: UcCatalog[] }>(`${API_BASE}/create/discover/catalogs`)
}

export async function discoverSchemas(catalog: string): Promise<{ schemas: UcSchema[] }> {
  return fetchWithTimeout<{ schemas: UcSchema[] }>(
    `${API_BASE}/create/discover/schemas?catalog=${encodeURIComponent(catalog)}`
  )
}

export async function discoverTables(catalog: string, schema: string): Promise<{ tables: UcTable[] }> {
  return fetchWithTimeout<{ tables: UcTable[] }>(
    `${API_BASE}/create/discover/tables?catalog=${encodeURIComponent(catalog)}&schema=${encodeURIComponent(schema)}`
  )
}

export interface SearchTablesResult {
  tables: { full_name: string; name: string; comment: string }[]
  search_results: { full_name: string; comment: string; table_type: string; total_columns: number; matching_columns: string[]; matched_keywords: string[] }[]
  search_terms_used: string[]
  catalogs_searched: string[]
  total_matches: number
  error?: string
}

export async function searchTables(keywords: string[], catalogs?: string[]): Promise<SearchTablesResult> {
  const params = new URLSearchParams({ keywords: keywords.join(",") })
  if (catalogs?.length) params.set("catalogs", catalogs.join(","))
  return fetchWithTimeout<SearchTablesResult>(`${API_BASE}/create/discover/search?${params}`)
}

export async function validateSpaceConfig(serialized_space: Record<string, unknown>): Promise<ValidateConfigResponse> {
  return fetchWithTimeout<ValidateConfigResponse>(`${API_BASE}/create/validate`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ serialized_space }),
  })
}

export async function createWizardSpace(payload: {
  display_name: string
  serialized_space: Record<string, unknown>
  parent_path?: string
}): Promise<CreateWizardSpaceResponse> {
  return fetchWithTimeout<CreateWizardSpaceResponse>(
    `${API_BASE}/create`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    },
    LONG_TIMEOUT // Space creation via Databricks API can take time
  )
}

// ── Create Agent Chat ────────────────────────────────────────────────────────

export interface AgentChatCallbacks {
  onSession: (sessionId: string) => void
  onStep: (step: string, label: string, index: number, total: number) => void
  onThinking: (message: string, step: string, round: number) => void
  onToolCall: (tool: string, args: Record<string, unknown>) => void
  onToolResult: (tool: string, result: Record<string, unknown>) => void
  onMessageDelta: (token: string) => void
  onMessage: (content: string, uiElements?: Record<string, unknown>[] | null) => void
  onCreated: (spaceId: string, url: string, displayName: string) => void
  onUpdated: (spaceId: string, url: string) => void
  onError: (message: string) => void
  onDone: (needsContinuation?: boolean | "connection_lost") => void
}

// ── The one agent SSE reader (chat-lead-i) ──────────────────────────────────
// Every agent's stream (Create's chat, the Genie One Eval chat) runs through this reader: POST the body,
// buffer-split the response on \n\n, and hand each parsed event to onEvent in order (done included). A
// network drop calls onDrop(); a refused or failed response calls onDrop(error), its ApiError (status and the
// route's detail in words); an abort calls nothing. Returns the abort.
// A stream that closes before one of its `ends` events (done, by default) is a drop too: onDrop, at the
// source. And the server's keepalive comment (": keepalive", every 15 s while a round or an ask is quiet, both pumps'
// KEEPALIVE_SECONDS) reaches onEvent as {event: "keepalive", data: {}}, so one watchdog rule (any event is a sign of
// life) covers every stream.
export const KEEPALIVE_EVENT = "keepalive"

export function streamAgentRounds(
  path: string,
  body: Record<string, unknown>,
  handlers: AgentStreamHandlers,
  ends: readonly string[] = ["done"],
): () => void {
  const abortController = new AbortController()

  fetch(`${API_BASE}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal: abortController.signal,
  })
    .then(async (response) => {
      if (!response.ok) throw await apiErrorOf(response, "Agent chat request failed")
      const reader = response.body?.getReader()
      if (!reader) throw new Error("No response body")
      const decoder = new TextDecoder()
      let buffer = ""
      let ended = false

      while (true) {
        const { done, value } = await reader.read()
        if (done) break
        buffer += decoder.decode(value, { stream: true })
        const chunks = buffer.split("\n\n")
        buffer = chunks.pop() || ""

        for (const chunk of chunks) {
          const lines = chunk.split("\n")
          let eventType = ""
          let dataStr = ""
          let comment = false
          for (const line of lines) {
            if (line.startsWith("event: ")) eventType = line.slice(7)
            else if (line.startsWith("data: ")) dataStr = line.slice(6)
            else if (line.startsWith(":")) comment = true
          }
          if (!eventType && !dataStr && comment) {
            handlers.onEvent({ event: KEEPALIVE_EVENT, data: {} })
            continue
          }
          if (!eventType || !dataStr) continue
          try {
            const data = JSON.parse(dataStr) as Record<string, unknown>
            if (ends.includes(eventType)) ended = true
            handlers.onEvent({ event: eventType, data })
          } catch { /* ignore parse errors */ }
        }
      }
      if (!ended && !abortController.signal.aborted) handlers.onDrop()
    })
    .catch((error) => {
      if (error.name === "AbortError") return
      // A refused request carries its ApiError; a network error or proxy disconnect carries nothing, and the UI
      // can reconnect (both distinct from a backend error event).
      handlers.onDrop(error instanceof ApiError ? error : undefined)
    })

  return () => abortController.abort()
}

/** The Genie One Eval chat's turn (chat-lead-i): one round of the shared agent loop on the Chat route. */
export function streamGenieOneEvalChatTurn(
  body: ChatTurnRequest,  // api 1.86: message, session_id and the panel's notes, passed through unchanged
  handlers: AgentStreamHandlers,
): () => void {
  return streamAgentRounds("/genie-one-eval/chat/turn", { ...body }, handlers)
}

export interface ReviewChatStreamHandlers {
  onSession?: (sessionId: string) => void
  onActivity?: (label: string) => void
  onMessage: (message: ReviewChatMessage) => void
  onError: (err: { code: string; message: string }) => void
  onDone?: (done: { turn_id: string; status: string }) => void
  onDrop: AgentStreamHandlers["onDrop"]
}

function reviewFields(value: unknown, ...keys: string[]): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value) && Object.keys(value).every(k => keys.includes(k))
}

function reviewText(value: unknown, max = Infinity): value is string {
  return typeof value === "string" && value.length <= max && value.trim() !== ""
}

function reviewDestination(value: unknown, request: ReviewChatTurnRequest): value is ReviewChatDestination {
  if (!reviewFields(value, "kind", "label", "question_id", "recommendation_id", "repeat_num", "turn_num")
    || !reviewText(value.label, 160)) return false
  const { kind, question_id, recommendation_id, repeat_num, turn_num } = value
  const { focus_question_id: question, focus_recommendation_id: fix, focus_repeat_num: repeat, focus_turn_num: turn } = request
  if (kind === "suggestion") {
    return question_id == null && repeat_num == null && turn_num == null
      && typeof recommendation_id === "string" && /^[0-9a-f]{64}$/.test(recommendation_id)
      && (fix != null ? recommendation_id === fix : question == null)
  }
  return (kind === "answer" || kind === "sources" || kind === "ground_truth")
    && recommendation_id == null && typeof question_id === "string" && /^[A-Za-z0-9][\w.-]{0,127}$/.test(question_id)
    && (question != null ? question_id === question : fix == null)
    && (question == null || ((repeat_num ?? null) === (repeat ?? null) && (turn_num ?? null) === (turn ?? null)))
    && [repeat_num, turn_num].every(n => n == null || (typeof n === "number" && Number.isSafeInteger(n) && n > 0))
}

// A binding must be a copy of one supplied destination, including null vs omitted coordinates.
export function sameReviewDestination(a: ReviewChatDestination, b: ReviewChatDestination) {
  return a.kind === b.kind && a.label === b.label && a.question_id === b.question_id
    && a.recommendation_id === b.recommendation_id && a.repeat_num === b.repeat_num && a.turn_num === b.turn_num
}

function reviewBlocks(value: unknown, handles: Set<string>, links: ReviewChatDestination[], request: ReviewChatTurnRequest) {
  if (!reviewFields(value, "lead", "this_run", "next", "clarifying_question", "suggested_wording")
    || !reviewText(value.lead) || !Array.isArray(value.this_run)
    || ("clarifying_question" in value && !reviewText(value.clarifying_question))
    || ("suggested_wording" in value && !reviewText(value.suggested_wording))) return false
  const cited = (key: unknown) => reviewText(key, 128) && handles.has(key)
  for (const line of value.this_run) {
    if (!reviewFields(line, "text", "handles") || !reviewText(line.text)
      || !Array.isArray(line.handles) || !line.handles.length || !line.handles.every(cited)
      || new Set(line.handles).size !== line.handles.length) return false
  }
  const step = value.next
  if (!reviewFields(step, "text", "binding") || !reviewText(step.text)) return false
  if (!("binding" in step)) return true
  if (!reviewFields(step.binding, "handle", "destination") || !cited(step.binding.handle)) return false
  const destination = step.binding.destination
  return reviewDestination(destination, request)
    && links.filter(link => sameReviewDestination(link, destination)).length === 1
}

/** The same display boundary for stream and session readback. Never infer verification from a truthy field. */
export function isReviewReply(value: unknown, request: ReviewChatTurnRequest): value is ReviewChatMessage {
  if (!reviewFields(value, "role", "turn_id", "content", "verified", "evidence_citations", "guide_citations", "ui_elements", "blocks", "note")
    || value.role !== "assistant" || value.turn_id !== request.turn_id || !reviewText(value.content, 65_536)) return false
  const { evidence_citations: evidence, guide_citations: guides, ui_elements: links } = value
  if (!Array.isArray(evidence) || !Array.isArray(guides) || !Array.isArray(links)
    || !evidence.every(e => reviewFields(e, "handle", "label") && reviewText(e.handle, 128) && reviewText(e.label, 200))
    || !guides.every(g => reviewFields(g, "section_id", "citation_label", "bundle_revision")
      && reviewText(g.section_id, 128) && reviewText(g.citation_label, 200) && reviewText(g.bundle_revision, 64))
    || new Set(guides.map(g => g.section_id)).size !== guides.length
    || !links.every(link => reviewDestination(link, request))) return false
  const handles = new Set<string>(evidence.map(e => e.handle))
  if (handles.size !== evidence.length) return false
  if (value.verified === true) {
    // api 1.229: a verified reply's optional note, the Advisor's own words, at most 280 characters.
    if ("note" in value && !reviewText(value.note, 280)) return false
    return handles.size > 0 && (!("blocks" in value) || reviewBlocks(value.blocks, handles, links, request))
  }
  return value.verified === false && !("blocks" in value) && !("note" in value) && !guides.length && links.length <= 1
    && (!links.length || (evidence.length > 0 && links[0].label === "View evidence"))
    && value.content === "I can show the recorded finding, but couldn't verify that explanation."
}

const REVIEW_FORMAT = { "Genie-One-Eval-Reply-Format": "blocks-v1" }

const REVIEW_ACTIVITIES = new Set([
  "Checking saved results...", "Reviewing evidence...", "Verifying explanation...", "Stopping...",
])

// Unlike authoring rounds, a malformed or unknown frame invalidates the entire review.
// Match agent_runtime/sse.py's two-line frames, including split UTF-8 and proxy CRLF.
async function* reviewFrames(body: ReadableStream<Uint8Array>, signal: AbortSignal) {
  const reader = body.getReader()
  const decoder = new TextDecoder("utf-8", { fatal: true })
  let buffer = ""
  let bytes = 0
  try {
    while (!signal.aborted) {
      const { value, done } = await reader.read()
      if (done) {
        if (buffer || decoder.decode()) throw new Error("Incomplete review frame")
        return
      }
      bytes += value.byteLength
      if (bytes > 1_048_576) throw new Error("Review too large")
      buffer += decoder.decode(value, { stream: true })
      const frames = buffer.split(/\r?\n\r?\n/)
      buffer = frames.pop()!
      for (const frame of frames) {
        if (signal.aborted) return
        if (frame === ": keepalive") continue
        const match = /^event: (\w+)\r?\ndata: ([^\r\n]+)$/.exec(frame)
        if (!match) throw new Error("Invalid review frame")
        yield { event: match[1], data: JSON.parse(match[2]) as unknown }
      }
    }
  } finally {
    reader.releaseLock()
  }
}

/** A single explicit POST. Even a well-formed reply stays provisional until matching done and clean EOF. */
export function streamGenieOneEvalReviewTurn(
  body: ReviewChatTurnRequest,
  handlers: ReviewChatStreamHandlers,
): () => void {
  const controller = new AbortController()
  const { signal } = controller
  const drop = () => {
    if (signal.aborted) return
    controller.abort()
    handlers.onDrop()
  }
  const timeout = setTimeout(drop, LONG_TIMEOUT)
  const run = async () => {
    const response = await fetch(`${GENIE_ONE_EVAL_BASE}/chat/review/turn`, {
      method: "POST", redirect: "error", cache: "no-store", signal,
      headers: { "Content-Type": "application/json", Accept: "text/event-stream", ...REVIEW_FORMAT },
      body: JSON.stringify(body),
    })
    if (signal.aborted) return
    if (!response.ok) {
      handlers.onDrop({ status: response.status, message: "The review request was refused." })
      return
    }
    if (!response.body || response.headers.get("content-type")?.split(";")[0].trim() !== "text/event-stream") {
      return drop()
    }
    let session: string | undefined
    let reply: ReviewChatMessage | undefined
    let error: string | undefined
    let status: string | undefined
    for await (const { event, data } of reviewFrames(response.body, signal)) {
      if (signal.aborted) return
      if (status) return drop()
      if (!session) {
        if (event !== "session" || !reviewFields(data, "session_id") || typeof data.session_id !== "string"
          || !/^[0-9a-f]{32}$/.test(data.session_id) || (body.session_id != null && body.session_id !== data.session_id)) {
          return drop()
        }
        session = data.session_id
        handlers.onSession?.(session)
      } else if (event === "done") {
        if (!reviewFields(data, "turn_id", "status", "needs_continuation") || data.turn_id !== body.turn_id
          || ("needs_continuation" in data && data.needs_continuation !== false)) return drop()
        const allowed = reply ? ["completed"] : error ? ["failed", "uncertain"] : ["cancelled", "uncertain"]
        if (typeof data.status !== "string" || !allowed.includes(data.status)) return drop()
        status = data.status
      } else if (reply || error) {
        return drop()
      } else if (event === "activity" && reviewFields(data, "label") && typeof data.label === "string"
        && REVIEW_ACTIVITIES.has(data.label)) {
        handlers.onActivity?.(data.label)
      } else if (event === "message" && isReviewReply(data, body)) {
        reply = data
      } else if (event === "error" && reviewFields(data, "code", "message")
        && reviewText(data.code, 128) && reviewText(data.message, 512)) {
        error = data.code === "review_evidence_changed" ? data.code : "advisor_error"
      } else if (event !== "heartbeat" || !reviewFields(data, "status") || data.status !== "waiting") {
        return drop()
      }
    }
    if (signal.aborted) return
    if (!status) return drop()
    if (reply) handlers.onMessage(reply)
    if (error) handlers.onError({ code: error, message: "The Advisor couldn't complete this request." })
    if (!signal.aborted) handlers.onDone?.({ turn_id: body.turn_id, status })
  }
  void run().catch(drop).finally(() => clearTimeout(timeout))
  return () => {
    clearTimeout(timeout)
    controller.abort()
  }
}

// These requests must not use prefetched responses, follow redirects or stall after headers.
async function reviewJson<T>(path: string, method: "GET" | "POST"): Promise<T> {
  const controller = new AbortController()
  const timeout = setTimeout(() => controller.abort(), DEFAULT_TIMEOUT)
  try {
    const response = await fetch(`${GENIE_ONE_EVAL_BASE}/chat/review/sessions/${path}`, {
      method, cache: "no-store", redirect: "error", signal: controller.signal,
      headers: method === "GET" ? REVIEW_FORMAT : undefined,
    })
    if (!response.ok) throw new ApiError("The review is unavailable.", response.status)
    return await response.json()
  } finally {
    clearTimeout(timeout)
  }
}

export async function getGenieOneEvalReviewSession(sessionId: string): Promise<ReviewChatSession> {
  return reviewJson(encodeURIComponent(sessionId), "GET")
}

/** api 1.221: Explicitly cancel an in-flight Eval Advisor review turn. */
export async function cancelGenieOneEvalReviewTurn(
  sessionId: string,
  turnId: string,
): Promise<ReviewChatTurnCancelResponse> {
  return reviewJson(`${encodeURIComponent(sessionId)}/turns/${encodeURIComponent(turnId)}/cancel`, "POST")
}

/** The live ask (api 1.90, Chat 3): one question asked of Genie One as the caller, its answer streamed as the typed events
 *  of the same SSE reader. A broken connection is onDrop() (the ask goes on; read the observation back by
 *  observation_ref); a refused request (no sign-in, the flag off) is onDrop(error), with its status and detail. */
export function streamGenieOneEvalLiveAsk(body: LiveAskRequest, handlers: LiveAskHandlers): () => void {
  return streamAgentRounds("/genie-one-eval/ask/live", { ...body }, {
    onEvent: ({ event, data }) => {
      switch (event) {
        case "started": handlers.onStarted(data as unknown as LiveAskStarted); break
        case "commentary": handlers.onCommentary(data as unknown as LiveAskCommentary); break
        case "final_answer": handlers.onFinalAnswer(data as unknown as LiveAskFinalAnswer); break
        case "citation": handlers.onCitation(data as unknown as LiveAskCitation); break
        case "done": handlers.onDone(data as unknown as LiveAskDone); break
        case "error": handlers.onError(data as unknown as LiveAskError); break
        case KEEPALIVE_EVENT: handlers.onKeepalive?.(); break
      }
    },
    onDrop: handlers.onDrop,
  }, ["done", "error"])  // The ask's error is its end (final_event), never followed by done
}

export function streamAgentChat(
  message: string,
  sessionId: string | null,
  selections: Record<string, unknown> | null,
  callbacks: AgentChatCallbacks,
  spaceId?: string | null,
  model?: string | null,
): () => void {
  const body: Record<string, unknown> = {
    message,
    session_id: sessionId,
    selections,
  }
  if (spaceId) body.space_id = spaceId
  if (model) body.model = model

  let invalidTextEventReported = false
  const reportInvalidTextEvent = (eventType: "message_delta" | "message") => {
    if (invalidTextEventReported) return
    invalidTextEventReported = true
    callbacks.onError(
      `Invalid Create Agent ${eventType} event: content must be a string.`,
    )
  }

  return streamAgentRounds("/create/agent/chat", body, {
    onEvent: ({ event, data }) => {
      switch (event) {
        case "session": callbacks.onSession(data.session_id as string); break
        case "step": callbacks.onStep(data.step as string, data.label as string, data.index as number, data.total as number); break
        case "thinking": callbacks.onThinking(data.message as string, data.step as string, data.round as number); break
        case "tool_call": callbacks.onToolCall(data.tool as string, data.args as Record<string, unknown>); break
        case "tool_result": callbacks.onToolResult(data.tool as string, data.result as Record<string, unknown>); break
        case "message_delta":
          if (typeof data.content === "string") callbacks.onMessageDelta(data.content)
          else reportInvalidTextEvent("message_delta")
          break
        case "message":
          if (typeof data.content === "string") callbacks.onMessage(data.content, data.ui_elements as Record<string, unknown>[] | null | undefined)
          else reportInvalidTextEvent("message")
          break
        case "created": callbacks.onCreated(data.space_id as string, data.url as string, data.display_name as string); break
        case "updated": callbacks.onUpdated(data.space_id as string, data.url as string); break
        case "error": callbacks.onError(data.message as string); break
        case "done": callbacks.onDone(data.needs_continuation === true); break
      }
    },
    onDrop: () => {
      // Network error or proxy disconnect: the UI auto-reconnects on this, distinct from backend error events.
      callbacks.onDone("connection_lost")
    },
  })
}

// ===== Auto-Optimize (GSO) API =====

export async function getAutoOptimizeHealth(): Promise<{ configured: boolean; issues: string[] }> {
  return fetchWithTimeout<{ configured: boolean; issues: string[] }>(`${API_BASE}/auto-optimize/health`)
}

export async function getAutoOptimizePermissions(
  spaceId: string,
): Promise<GSOPermissionCheck> {
  return fetchWithTimeout<GSOPermissionCheck>(
    `${API_BASE}/auto-optimize/permissions/${spaceId}`,
  )
}

export async function triggerAutoOptimize(request: GSOTriggerRequest): Promise<GSOTriggerResponse> {
  return fetchWithTimeout<GSOTriggerResponse>(
    `${API_BASE}/auto-optimize/trigger`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
    },
    LONG_TIMEOUT
  )
}

// Probe the signed-in user's entitlement to create a metric view in a schema
// (OBO). Fired when the run-config MV section expands in the re-run state.
export async function probeMvEntitlement(request: MvProbeRequest): Promise<MvProbeResult> {
  return fetchWithTimeout<MvProbeResult>(
    `${API_BASE}/auto-optimize/mv/probe`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
    },
    LONG_TIMEOUT,
  )
}

// Space-scoped proposals for the run-config re-run gate (MV-D23). Passing
// approvedForRerun=true returns only proposals cleared for a create-and-attach
// re-run; it never borrows a prior run_id to answer this per-space question.
export async function fetchSpaceMvProposals(
  spaceId: string,
  approvedForRerun?: boolean,
): Promise<MvSpaceProposalsResponse> {
  const query =
    approvedForRerun === undefined ? "" : `?approved_for_rerun=${approvedForRerun}`
  return fetchWithTimeout<MvSpaceProposalsResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/mv-proposals${query}`,
  )
}

// POST /spaces/{space_id}/mv/suggest — an on-demand advice run (MV-D23). The IQ
// Scan surface asks the advisor to score a space right now, with no optimization
// run; the backend writes a born-terminal sentinel advice run and returns its
// outcome plus the persisted proposals. Runs corpus scan + scoring + the S-signal
// embedding synchronously (seconds), so it takes the long timeout — the embedding
// path has its own hard cap server-side that degrades S rather than hanging.
export async function suggestSpaceMv(spaceId: string): Promise<MvSuggestResponse> {
  return fetchWithTimeout<MvSuggestResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/mv/suggest`,
    { method: "POST", headers: { "Content-Type": "application/json" } },
    LONG_TIMEOUT,
  )
}

// POST /spaces/{space_id}/mv/suggest/stream — staged-progress twin of
// suggestSpaceMv (MV-D31). Emits a `stage` event on ENTRY to each of the four
// honest phases (reading → scanning → scoring → rendering) so the surface shows
// what it is doing *now* over a multi-minute scan, then a final `result` event
// carrying the same MvSuggestResponse. Consumed with fetch + ReadableStream
// (not EventSource), buffer-split on \n\n, exactly like streamAgentChat.
// Returns an abort function so the caller can cancel an in-flight scan.
export interface MvSuggestStreamCallbacks {
  onStage: (stage: string) => void
  onResult: (result: MvSuggestResponse) => void
  onError: (message: string) => void
}

export function streamSpaceMvSuggest(
  spaceId: string,
  callbacks: MvSuggestStreamCallbacks,
): () => void {
  const abortController = new AbortController()

  fetch(`${API_BASE}/auto-optimize/spaces/${spaceId}/mv/suggest/stream`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    signal: abortController.signal,
  })
    .then(async (response) => {
      if (!response.ok) {
        throw new ApiError("Metric-view scan request failed", response.status)
      }
      const reader = response.body?.getReader()
      if (!reader) throw new Error("No response body")
      const decoder = new TextDecoder()
      let buffer = ""

      while (true) {
        const { done, value } = await reader.read()
        if (done) break
        buffer += decoder.decode(value, { stream: true })
        const chunks = buffer.split("\n\n")
        buffer = chunks.pop() || ""

        for (const chunk of chunks) {
          let eventType = ""
          let dataStr = ""
          for (const line of chunk.split("\n")) {
            if (line.startsWith("event: ")) eventType = line.slice(7)
            else if (line.startsWith("data: ")) dataStr = line.slice(6)
          }
          if (!eventType || !dataStr) continue
          try {
            const data = JSON.parse(dataStr)
            switch (eventType) {
              case "stage": callbacks.onStage(data.stage); break
              case "result": callbacks.onResult(data as MvSuggestResponse); break
              case "error": callbacks.onError(data.detail || "Metric-view scan failed."); break
            }
          } catch { /* ignore parse errors (keepalive comments, partial frames) */ }
        }
      }
    })
    .catch((error) => {
      if (error.name !== "AbortError") {
        callbacks.onError(
          error instanceof Error ? error.message : "Could not run the metric-view scan.",
        )
      }
    })

  return () => abortController.abort()
}

// POST /spaces/{space_id}/mv/register — a bring-your-own view (MV-D24). A user
// who created the suggested view themselves reports its identifier; the backend
// verifies it under OBO and, on success, records a USER_CREATED ledger row so
// attach-and-lift picks it up. Verified and refused are both normal 200s the
// panel renders from one shape (registered + reason).
export async function registerSpaceMv(
  spaceId: string,
  request: MvRegisterRequest,
): Promise<MvRegisterResponse> {
  return fetchWithTimeout<MvRegisterResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/mv/register`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
    },
    LONG_TIMEOUT,
  )
}

// POST /spaces/{space_id}/mv/create — create-at-approval (MV-D34). The user
// accepted a suggestion where they meet it; a fresh probe already recorded
// consent. Creates the one proposal now under OBO and returns one of: created,
// degraded (probe fell below SUFFICIENT → approve-for-later), or a create-time
// failure with a reason. Attach + lift stay the next run's job.
export async function createMvAtApproval(
  spaceId: string,
  request: MvCreateAtApprovalRequest,
): Promise<MvCreateAtApprovalResponse> {
  return fetchWithTimeout<MvCreateAtApprovalResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/mv/create`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
    },
    LONG_TIMEOUT,
  )
}

// Space-scoped semantic model graph for the Model tab (Prompt 12, MV-D23). The
// server assembles nodes/edges live from serialized_space (the same strict OBO
// read /space/fetch uses) plus the space-scoped proposals read; the ghosted
// overlay is synthesized client-side from `proposals`.
export async function fetchSemanticGraph(
  spaceId: string,
): Promise<SemanticGraphResponse> {
  return fetchWithTimeout<SemanticGraphResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/semantic-graph`,
  )
}

// ── Join Advisor (Semantic Blueprint §7): candidates + advice ───────────────
// Candidates are data-grounded suggestions; seeding persists them as ADVICE the
// next Auto-Optimize run validates and adds itself. Nothing here edits the
// Genie Agent config — the Workbench makes no ad-hoc serialized_space edits.

export async function fetchJoinCandidates(
  spaceId: string,
): Promise<JoinCandidatesResponse> {
  return fetchWithTimeout<JoinCandidatesResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/join-candidates`,
  )
}

export async function fetchJoinAdvice(
  spaceId: string,
): Promise<JoinAdviceResponse> {
  return fetchWithTimeout<JoinAdviceResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/join-advice`,
  )
}

export async function saveJoinAdvice(
  spaceId: string,
  seeds: JoinCandidate[],
): Promise<JoinAdviceResponse> {
  return fetchWithTimeout<JoinAdviceResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/join-advice`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ seeds }),
    },
  )
}

// ── Metric view output-screen reads/actions (Prompt 13, MV-D21/D23) ─────────
// The run-detail CONTAINER fetches these by run_id — it lives on a run screen —
// and passes the results to presentational panels as props; nothing downstream
// keys state, cache, or identity on run_id (MV-D23).

// GET /runs/{run_id}/mv-proposals — the run's advisor proposals (suggest-only).
export async function getRunMvProposals(runId: string): Promise<MvProposalsResponse> {
  return fetchWithTimeout<MvProposalsResponse>(
    `${API_BASE}/auto-optimize/runs/${runId}/mv-proposals`,
  )
}

// GET /runs/{run_id}/mv-ddl — the rendered DDL artifact + copy-ready GRANT.
// suggestionId pins one candidate on the advice-run fallback path (Prompt 15.1);
// omitted, the route serves the artifact (in-job) or the best candidate (advice).
export async function getMvDdl(
  runId: string,
  suggestionId?: string,
): Promise<MvDdlArtifact> {
  const qs = suggestionId ? `?suggestion_id=${encodeURIComponent(suggestionId)}` : ''
  return fetchWithTimeout<MvDdlArtifact>(
    `${API_BASE}/auto-optimize/runs/${runId}/mv-ddl${qs}`,
  )
}

// GET /runs/{run_id}/mv-created — the create-and-attach ledger + downgrade_reason.
export async function getMvCreatedObjects(runId: string): Promise<MvCreatedObjectsResponse> {
  return fetchWithTimeout<MvCreatedObjectsResponse>(
    `${API_BASE}/auto-optimize/runs/${runId}/mv-created`,
  )
}

// POST /mv/proposals/{suggestion_id}/decision — approve/reject (MV-D1).
export async function decideMvProposal(
  suggestionId: string,
  request: MvProposalDecisionRequest,
): Promise<MvProposalDecisionResponse> {
  return fetchWithTimeout<MvProposalDecisionResponse>(
    `${API_BASE}/auto-optimize/mv/proposals/${suggestionId}/decision`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
    },
    LONG_TIMEOUT,
  )
}

// POST /mv/created/{suggestion_id}/drop — explicit OBO drop, DETACHED only (MV-D6).
export async function dropMvCreated(
  suggestionId: string,
  request: MvDropRequest,
): Promise<MvDropResponse> {
  return fetchWithTimeout<MvDropResponse>(
    `${API_BASE}/auto-optimize/mv/created/${suggestionId}/drop`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
    },
    LONG_TIMEOUT,
  )
}

export async function getAutoOptimizeRun(runId: string): Promise<GSOPipelineRun> {
  return fetchWithTimeout<GSOPipelineRun>(`${API_BASE}/auto-optimize/runs/${runId}`)
}

export async function getAutoOptimizeStatus(runId: string): Promise<GSORunStatus> {
  return fetchWithTimeout<GSORunStatus>(`${API_BASE}/auto-optimize/runs/${runId}/status`)
}

export async function getAutoOptimizeLevers(): Promise<GSOLeverInfo[]> {
  return fetchWithTimeout<GSOLeverInfo[]>(`${API_BASE}/auto-optimize/levers`)
}

export async function applyAutoOptimize(runId: string): Promise<{ status: string; runId: string; message: string }> {
  return fetchWithTimeout<{ status: string; runId: string; message: string }>(
    `${API_BASE}/auto-optimize/runs/${runId}/apply`,
    { method: "POST", headers: { "Content-Type": "application/json" } },
    LONG_TIMEOUT
  )
}

export async function discardAutoOptimize(runId: string): Promise<{ status: string; runId: string; message: string }> {
  return fetchWithTimeout<{ status: string; runId: string; message: string }>(
    `${API_BASE}/auto-optimize/runs/${runId}/discard`,
    { method: "POST", headers: { "Content-Type": "application/json" } },
    DEFAULT_TIMEOUT
  )
}

export async function revertAutoOptimizeRun(
  runId: string,
  options: {
    configTarget: "champion" | "baseline"
    benchmarkTarget: "current" | "champion" | "baseline"
  } = { configTarget: "champion", benchmarkTarget: "current" },
): Promise<{ status: string; runId: string; message: string }> {
  const query = new URLSearchParams({
    config_target: options.configTarget,
    benchmark_target: options.benchmarkTarget,
  })
  return fetchWithTimeout<{ status: string; runId: string; message: string }>(
    `${API_BASE}/auto-optimize/runs/${runId}/revert?${query.toString()}`,
    { method: "POST", headers: { "Content-Type": "application/json" } },
    DEFAULT_TIMEOUT
  )
}

export async function getAutoOptimizeRevertOptions(
  runId: string,
): Promise<GSORevertOptions> {
  return fetchWithTimeout<GSORevertOptions>(
    `${API_BASE}/auto-optimize/runs/${runId}/revert-options`,
  )
}

export async function getActiveRunForSpace(
  spaceId: string
): Promise<{ hasActiveRun: boolean; activeRunId: string | null; activeRunStatus: string | null }> {
  return fetchWithTimeout<{ hasActiveRun: boolean; activeRunId: string | null; activeRunStatus: string | null }>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/active-run`
  )
}

export async function getAutoOptimizeRunsForSpace(spaceId: string): Promise<GSORunSummary[]> {
  return fetchWithTimeout<GSORunSummary[]>(`${API_BASE}/auto-optimize/spaces/${spaceId}/runs`)
}

export async function removeAutoOptimizeRunFromHistory(
  runId: string,
): Promise<{ status: string; runId: string; spaceId: string; message: string }> {
  return fetchWithTimeout<{ status: string; runId: string; spaceId: string; message: string }>(
    `${API_BASE}/auto-optimize/runs/${runId}/history-entry`,
    { method: "DELETE" },
    DEFAULT_TIMEOUT,
  )
}

/**
 * Which known optimization versions the live agent's config and benchmarks
 * currently match. Fail-open on the backend: "unavailable" /
 * "no_known_versions" mean "show nothing".
 */
export async function getCurrentVersion(
  spaceId: string,
  refresh = false,
): Promise<CurrentVersionResponse> {
  const query = refresh ? "?refresh=true" : ""
  return fetchWithTimeout<CurrentVersionResponse>(
    `${API_BASE}/auto-optimize/spaces/${spaceId}/current-version${query}`,
    {},
    CURRENT_VERSION_TIMEOUT
  )
}

export async function getAutoOptimizeIterations(runId: string): Promise<GSOIterationResult[]> {
  return fetchWithTimeout<GSOIterationResult[]>(`${API_BASE}/auto-optimize/runs/${runId}/iterations`)
}

// GSO v2 Phase 6 — lightweight official eval-results (assessment +
// assessment_reasons per question). Replaces the retired per-judge ASI rows.
export async function getAutoOptimizeEvalResults(runId: string, iteration: number): Promise<GSOQuestionResult[]> {
  try {
    return await fetchWithTimeout<GSOQuestionResult[]>(
      `${API_BASE}/auto-optimize/runs/${runId}/eval-results?iteration=${iteration}`
    )
  } catch {
    return []
  }
}

export async function getAutoOptimizeQuestionResults(runId: string, iteration: number): Promise<GSOQuestionDetail[]> {
  try {
    return await fetchWithTimeout<GSOQuestionDetail[]>(
      `${API_BASE}/auto-optimize/runs/${runId}/question-results?iteration=${iteration}`
    )
  } catch {
    return []
  }
}

export async function getAutoOptimizePatches(runId: string): Promise<GSOPatch[]> {
  try {
    return await fetchWithTimeout<GSOPatch[]>(
      `${API_BASE}/auto-optimize/runs/${runId}/patches`
    )
  } catch {
    return []
  }
}

// GSO v2 Phase 6 (§3.5) — benchmark provenance ledger (added/removed/changed
// questions GSO made in the live Genie Agent). GSO v2 (item 7): the response
// also carries `qc` (30–40 window status, repair tries, validity findings).
export async function getAutoOptimizeBenchmarkChanges(runId: string): Promise<GSOBenchmarkChanges | null> {
  try {
    return await fetchWithTimeout<GSOBenchmarkChanges>(
      `${API_BASE}/auto-optimize/runs/${runId}/benchmark-changes`
    )
  } catch {
    return null
  }
}

// GSO v2 (arch §7.4) — 03_optimize controller loop-state + per-attempt ledger.
// Returns loopState=null + attempts=[] for legacy 6-step runs.
export async function getAutoOptimizeLoopState(runId: string): Promise<GSOLoopStateResponse | null> {
  try {
    return await fetchWithTimeout<GSOLoopStateResponse>(
      `${API_BASE}/auto-optimize/runs/${runId}/loop-state`
    )
  } catch {
    return null
  }
}

// GSO v2 (arch §7.3) — publish_and_audit record (audit summary + improvement
// trajectory + concerns + champion pointer). publishRecord is null before the
// run reaches publish, or for legacy runs.
export async function getAutoOptimizePublishRecord(runId: string): Promise<GSOPublishRecordResponse | null> {
  try {
    return await fetchWithTimeout<GSOPublishRecordResponse>(
      `${API_BASE}/auto-optimize/runs/${runId}/publish`
    )
  } catch {
    return null
  }
}

// ===== Genie One Eval API (api/openapi.yaml 1.2) =====

const GENIE_ONE_EVAL_BASE = `${API_BASE}/genie-one-eval`

const runPath = (runId: string) => `${GENIE_ONE_EVAL_BASE}/runs/${encodeURIComponent(runId)}`

/** api 1.62: whether the tab shows; no probe. 404 with the flag off, 403 without access. */
export async function getGenieOneEvalAvailability(): Promise<GenieOneEvalAvailability> {
  return fetchWithTimeout<GenieOneEvalAvailability>(`${GENIE_ONE_EVAL_BASE}/availability`)
}

/** 404 with the flag off, 403 without access; the view treats both as gates. */
export async function getGenieOneEvalConfig(refresh = false): Promise<GenieOneEvalConfig> {
  const query = refresh ? "?refresh=true" : ""
  return fetchWithTimeout<GenieOneEvalConfig>(`${GENIE_ONE_EVAL_BASE}/config${query}`)
}

const TRACE_TABLE_SETTING = `${GENIE_ONE_EVAL_BASE}/settings/trace-table`

/** api 1.194: the unified trace table setting, and its Setup row when it names one. */
export async function getGenieOneEvalTraceTable(): Promise<TraceTableSetting> {
  return fetchWithTimeout<TraceTableSetting>(TRACE_TABLE_SETTING)
}

/** api 1.194: set, change or clear (null or "") the trace table; admins only; 422 `invalid_trace_table`. */
export async function saveGenieOneEvalTraceTable(traceTable: string | null): Promise<TraceTableSetting> {
  const body: TraceTableSaveRequest = { trace_table: traceTable }
  return fetchWithTimeout<TraceTableSetting>(TRACE_TABLE_SETTING, jsonBody("PUT", body))
}

const DEFAULT_ASKING_GROUP_SETTING = `${GENIE_ONE_EVAL_BASE}/settings/default-asking-group`

/** api 1.206 (a SU-1 (b)): the default asking group and where it came from (a read checks nothing). */
export async function getGenieOneEvalDefaultAskingGroup(): Promise<DefaultAskingGroupSetting> {
  return fetchWithTimeout<DefaultAskingGroupSetting>(DEFAULT_ASKING_GROUP_SETTING)
}

/** api 1.206: set, change or clear (null or "") the default asking group; admins only; 422 `invalid_default_asking_group`. */
export async function saveGenieOneEvalDefaultAskingGroup(groupName: string | null): Promise<DefaultAskingGroupSetting> {
  const body: DefaultAskingGroupSaveRequest = { group_name: groupName }
  return fetchWithTimeout<DefaultAskingGroupSetting>(DEFAULT_ASKING_GROUP_SETTING, jsonBody("PUT", body))
}

/** api 1.194: run the trace table's statements the IDs name, as the signed-in admin; only IDs are sent. */
export async function runGenieOneEvalTraceTableGrants(statementIds: string[]): Promise<TraceTableGrantRun> {
  return fetchWithTimeout<TraceTableGrantRun>(`${TRACE_TABLE_SETTING}/grants/run`,
    jsonBody("POST", { statement_ids: statementIds }))
}

export async function listGenieOneEvalQuestionSets(): Promise<QuestionSetInfo[]> {
  return fetchWithTimeout<QuestionSetInfo[]>(`${GENIE_ONE_EVAL_BASE}/question-sets`)
}

// ===== Question-set drafts (api 1.86) =====
// Only the draft's owner reads or edits it: anyone else gets 404. Without Lakebase the routes answer 503. An edit or
// save names the revision it read; another current revision is 409 (`stale_revision`), so re-read and retry.

const draftPath = (draftId: string) => `${GENIE_ONE_EVAL_BASE}/question-sets/drafts/${encodeURIComponent(draftId)}`

/** A new, empty draft at revision 1. */
export async function createQuestionSetDraft(request: CreateDraftRequest): Promise<Draft> {
  return fetchWithTimeout<Draft>(`${GENIE_ONE_EVAL_BASE}/question-sets/drafts`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  })
}

export async function readQuestionSetDraft(draftId: string): Promise<Draft> {
  return fetchWithTimeout<Draft>(draftPath(draftId))
}

/** api 1.115: the (service, tool) pairs Genie One called in the caller's own runs, to pick expected
 *  tools from; `q` filters by a substring of either name. */
export async function listToolsSeen(q?: string, limit = 50): Promise<ToolsSeen> {
  const params = new URLSearchParams({ limit: String(limit) })
  if (q) params.set("q", q)
  return fetchWithTimeout<ToolsSeen>(`${GENIE_ONE_EVAL_BASE}/tools-seen?${params.toString()}`)
}

/** api 1.89: the caller's own drafts, newest first, without their questions. */
export async function listQuestionSetDrafts(limit = 20): Promise<DraftSummary[]> {
  return fetchWithTimeout<DraftSummary[]>(`${GENIE_ONE_EVAL_BASE}/question-sets/drafts?limit=${limit}`)
}

/** Applies the edits to the revision named in `request`; returns the draft at its next revision. An
 *  `accept_answer` edit keeps the answer the caller graded Right; `dropped_citations` names the sources it didn't keep. */
export async function editQuestionSetDraft(draftId: string, request: DraftEditRequest): Promise<DraftEditResult> {
  return fetchWithTimeout<DraftEditResult>(`${draftPath(draftId)}/edits`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  })
}

/** The caller's Right or Wrong on one answer (api 1.90, 1.92): `ref` is a live ask's observation_ref or a run's answer's
 *  `{run_id}:{question_id}:{repeat}`. A live ask is the asker's only; a run's answer takes the run's viewer rule (else 404). */
export async function recordGenieOneEvalVerdict(ref: string, request: VerdictRequest): Promise<VerdictResponse> {
  return fetchWithTimeout<VerdictResponse>(`${GENIE_ONE_EVAL_BASE}/ask/${encodeURIComponent(ref)}/verdict`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  })
}

/** The caller's own current verdict on one answer (api 1.92, gap G3): `verdict` is null when they have recorded none.
 *  The same access rule as recordGenieOneEvalVerdict; writes nothing. */
export async function getGenieOneEvalVerdict(ref: string): Promise<CurrentVerdict> {
  return fetchWithTimeout<CurrentVerdict>(`${GENIE_ONE_EVAL_BASE}/ask/${encodeURIComponent(ref)}/verdict`)
}

/** api 1.122: a live answer read back for its asker, from the stored observation (GET /ask/{ref}). Anyone else,
 *  and an unknown ref, is a 404; nothing is written. */
export async function getLiveAnswer(ref: string): Promise<LiveAnswerView> {
  return fetchWithTimeout<LiveAnswerView>(`${GENIE_ONE_EVAL_BASE}/ask/${encodeURIComponent(ref)}`)
}

/** api 1.98: the caller's own verdicts on a run's traced answers, in one call; getVerdict's access rule. */
export async function listGenieOneEvalRunVerdicts(runId: string): Promise<RunVerdicts> {
  return fetchWithTimeout<RunVerdicts>(`${GENIE_ONE_EVAL_BASE}/runs/${encodeURIComponent(runId)}/verdicts`)
}

/** Saves the revision as its benchmark's next version; `question_set_ref` is the ref `startGenieOneEvalRun`
 *  takes. A version that already exists is 409 (`stale_version`). */
export async function saveQuestionSetDraft(draftId: string, request: SaveDraftRequest): Promise<SavedVersion> {
  return fetchWithTimeout<SavedVersion>(`${draftPath(draftId)}/save`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  }, DRAFT_SAVE_TIMEOUT)
}

/** api 1.126: changes where the draft saves, before its first save: an authored benchmark
 *  (its newest version's questions join the draft's) or null, a new benchmark. Returns the draft at its next revision.
 *  409 after the first save or for a stale revision; 422 for a generated benchmark or a question ID in both. */
export async function retargetQuestionSetDraft(draftId: string, request: RetargetDraftRequest): Promise<Draft> {
  return fetchWithTimeout<Draft>(`${draftPath(draftId)}/target`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  })
}

/** Adds a CSV file's rows (question, optional expected_answer and expected_sources) to the draft at the
 *  revision the caller read. Each row is reported added or refused; a bad row refuses nothing else. A file that's too
 *  big, isn't UTF-8 or has no question column is 422; a stale revision is 409. */
export async function importQuestionSetDraftCsv(draftId: string, revision: number, file: Blob | string): Promise<DraftCsvResult> {
  return fetchWithTimeout<DraftCsvResult>(`${draftPath(draftId)}/csv?revision=${encodeURIComponent(String(revision))}`, {
    method: "POST",
    headers: { "Content-Type": "text/csv" },
    body: file,
  })
}

// ===== The top-level benchmark =====

const benchmarkPath = (benchmarkId: string) => `${GENIE_ONE_EVAL_BASE}/benchmarks/${encodeURIComponent(benchmarkId)}`

/** Every benchmark, authored and generated, newest first. */
/**
 * The Benchmarks screen's two reads of the list. "first_paint" is GET /benchmarks?runs=false, the
 * list without its runs (a 503 warehouse_starting while the warehouse starts); "runs" is the full list, read after it to
 * fill the cards in. Both wait one warehouse statement's server bound. With neither, the read is as before.
 */
export type BenchmarksRead = "first_paint" | "runs"

export async function listBenchmarks(read?: BenchmarksRead): Promise<Benchmark[]> {
  if (read == null) return fetchWithTimeout<Benchmark[]>(`${GENIE_ONE_EVAL_BASE}/benchmarks`)
  const url = read === "first_paint" ? `${GENIE_ONE_EVAL_BASE}/benchmarks?runs=false` : `${GENIE_ONE_EVAL_BASE}/benchmarks`
  return fetchWithTimeout<Benchmark[]>(url, {}, WAREHOUSE_STATEMENT_TIMEOUT)
}

/** A new authored benchmark with no version; a key a scope or another benchmark has is 409. */
export async function createBenchmark(request: CreateBenchmarkRequest): Promise<Benchmark> {
  return fetchWithTimeout<Benchmark>(`${GENIE_ONE_EVAL_BASE}/benchmarks`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  })
}

/** A benchmark's versions, newest first; each `dataset_ref` is the ref `startGenieOneEvalRun` takes. */
export async function listBenchmarkVersions(benchmarkId: string): Promise<BenchmarkVersionEntry[]> {
  return fetchWithTimeout<BenchmarkVersionEntry[]>(`${benchmarkPath(benchmarkId)}/versions`)
}

/** An authored version's items, as its dataset holds them. */
export async function listBenchmarkVersionItems(benchmarkId: string, version: number): Promise<BenchmarkRecordItem[]> {
  return fetchWithTimeout<BenchmarkRecordItem[]>(`${benchmarkPath(benchmarkId)}/versions/${version}/items`)
}

/** api 1.86: the caller's Chat session. Someone else's, an expired or a deleted one is 404 (an ApiError with status 404). */
export async function getGenieOneEvalChatSession(sessionId: string): Promise<ChatSession> {
  return fetchWithTimeout<ChatSession>(`${GENIE_ONE_EVAL_BASE}/chat/sessions/${encodeURIComponent(sessionId)}`)
}

/**
 * `questionSetRef` (for compare) narrows the list to one question set; `scopeId` (api 1.73) to one scope's runs,
 * every benchmark version. With both, both must match.
 */
export async function listGenieOneEvalRuns(limit = 20, questionSetRef?: string, scopeId?: string, perSet = false): Promise<RunSummary[]> {
  // PerSet answers every question set's runs in one read (the Benchmarks cards); limit is then
  // not sent, and the two filters aren't (the server refuses them with it).
  if (perSet) return fetchWithTimeout<RunSummary[]>(`${GENIE_ONE_EVAL_BASE}/runs?per_set=true`)
  const query = new URLSearchParams({ limit: String(limit) })
  if (questionSetRef !== undefined) query.set("question_set_ref", questionSetRef)
  if (scopeId !== undefined) query.set("scope_id", scopeId)
  return fetchWithTimeout<RunSummary[]>(`${GENIE_ONE_EVAL_BASE}/runs?${query}`)
}

/**
 * the group a run of this question set would ask as if it started now, the choice
 * POST /runs makes when it names none (last-used for its scope, else the default role). null when there's none.
 */
export async function getAskingGroupChoice(questionSetRef: string): Promise<AskingGroupChoice | null> {
  const query = new URLSearchParams({ question_set_ref: questionSetRef })
  return fetchWithTimeout<AskingGroupChoice | null>(`${GENIE_ONE_EVAL_BASE}/asking-group?${query}`)
}

/** api 1.231: the picker's list, the signed-in person's own account groups and the default asking group's name. */
export async function listMyGroups(): Promise<MyGroups> {
  return fetchWithTimeout<MyGroups>(`${GENIE_ONE_EVAL_BASE}/groups/mine`)
}

/** the picker's named-group check, as the signed-in person. */
export async function checkGenieOneEvalGroup(name: string): Promise<GroupCheck> {
  const query = new URLSearchParams({ name })
  return fetchWithTimeout<GroupCheck>(`${GENIE_ONE_EVAL_BASE}/groups/check?${query}`)
}

/** A 409 carries `MissingGrantsError` in `ApiError.body`. */
export async function startGenieOneEvalRun(request: StartRunRequest): Promise<StartRunResponse> {
  return fetchWithTimeout<StartRunResponse>(`${GENIE_ONE_EVAL_BASE}/runs`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  })
}

export async function getGenieOneEvalRun(runId: string): Promise<RunDetail> {
  return fetchWithTimeout<RunDetail>(runPath(runId))
}

export async function getGenieOneEvalRunProgress(runId: string): Promise<RunProgress> {
  return fetchWithTimeout<RunProgress>(`${runPath(runId)}/progress`)
}

// ----- routes. Each answers 501 NotBuilt until implemented. -----

/**
 * An route's answer: its body, or "not built yet" for a 501. Any other
 * error status throws `ApiError` as the routes do, so `isForbidden`,
 * `isNotFound` and `isUpstream` still apply.
 */
export type NotBuiltOr<T> = { built: true; data: T } | { built: false; detail: string }

async function notBuiltOr<T>(request: () => Promise<T>): Promise<NotBuiltOr<T>> {
  try {
    return { built: true, data: await request() }
  } catch (error) {
    if (error instanceof ApiError && error.status === 501) return { built: false, detail: error.message }
    throw error
  }
}

/** getRunQuestion: one question's observations, scores and diagnosis. */
export async function getGenieOneEvalRunQuestion(runId: string, questionId: string): Promise<NotBuiltOr<QuestionDetail>> {
  return notBuiltOr(() =>
    fetchWithTimeout<QuestionDetail>(`${runPath(runId)}/questions/${encodeURIComponent(questionId)}`),
  )
}

/** getRunScorecard: the measures with coverage, and misses by layer. */
export async function getGenieOneEvalRunScorecard(runId: string): Promise<NotBuiltOr<Scorecard>> {
  return notBuiltOr(() => fetchWithTimeout<Scorecard>(`${runPath(runId)}/scorecard`))
}

/** listRunRecommendations: ranked recommendations grouped by owner, then lever. */
export async function listGenieOneEvalRunRecommendations(
  runId: string,
  verificationRunId?: string,
  options?: { includeReview?: boolean },
): Promise<NotBuiltOr<RunRecommendations>> {
  const params = new URLSearchParams()
  if (verificationRunId) params.set("verification_run_id", verificationRunId)
  if (options?.includeReview) params.set("include_review", "true")
  const query = params.toString()
  return notBuiltOr(() => fetchWithTimeout<RunRecommendations>(`${runPath(runId)}/recommendations${query ? `?${query}` : ""}`))
}

/** getRunReport: the Markdown report; `report` is null while the run hasn't finished. */
export async function getGenieOneEvalRunReport(runId: string): Promise<NotBuiltOr<RunReport>> {
  return notBuiltOr(() => fetchWithTimeout<RunReport>(`${runPath(runId)}/report`))
}

/** compareRuns: deltas against `withRunId`; 409 when the two used different question sets or versions. */
export async function compareGenieOneEvalRuns(runId: string, withRunId: string): Promise<NotBuiltOr<RunComparison>> {
  const query = new URLSearchParams({ with: withRunId })
  return notBuiltOr(() => fetchWithTimeout<RunComparison>(`${runPath(runId)}/compare?${query}`))
}

export interface RecommendationArtifactFile {
  /** proposed_content as stored. */
  body: string
  /** The response Content-Type without parameters, e.g. `text/markdown`. */
  media_type: string
  /** From Content-Disposition; null when the response has none. */
  filename: string | null
}

/** downloadRecommendationArtifact: a recommendation's proposed content as a file. */
export async function downloadGenieOneEvalRecommendationArtifact(
  recommendationId: string,
): Promise<NotBuiltOr<RecommendationArtifactFile>> {
  return notBuiltOr(async () => {
    const response = await fetchResponseWithTimeout(
      `${GENIE_ONE_EVAL_BASE}/recommendations/${encodeURIComponent(recommendationId)}/artifact`,
    )
    const disposition = response.headers.get("Content-Disposition") ?? ""
    return {
      body: await response.text(),
      media_type: (response.headers.get("Content-Type") ?? "").split(";")[0].trim(),
      filename: disposition.match(/filename="?([^";]+)"?/)?.[1] ?? null,
    }
  })
}

// ----- UX v2's routes (api 1.21). They answer 501 NotBuilt until implemented. -----

/** getRunChanges: what changed against the set's baseline, or `withRunId`; never 409. */
export async function getGenieOneEvalRunChanges(runId: string, withRunId?: string): Promise<RunChanges> {
  const query = withRunId === undefined ? "" : `?${new URLSearchParams({ with: withRunId })}`
  return fetchWithTimeout<RunChanges>(`${runPath(runId)}/changes${query}`)
}

/** setRunAsBaseline: 409 when the run isn't finished or its set isn't known yet. */
export async function setGenieOneEvalRunAsBaseline(runId: string): Promise<RunBaseline> {
  return fetchWithTimeout<RunBaseline>(`${runPath(runId)}/baseline`, { method: "POST" })
}

/** cancelRun: 409 when the run has finished or its job hasn't started yet. */
export async function cancelGenieOneEvalRun(runId: string): Promise<CancelRunResponse> {
  return fetchWithTimeout<CancelRunResponse>(`${runPath(runId)}/cancel`, { method: "POST" })
}

const recommendationPath = (recommendationId: string) =>
  `${GENIE_ONE_EVAL_BASE}/recommendations/${encodeURIComponent(recommendationId)}`

/** markRecommendationApplied: record that a person applied this fix; 404 when it's unknown. */
export async function markGenieOneEvalRecommendationApplied(recommendationId: string, request?: MarkAppliedRequest): Promise<Recommendation> {
  // api 1.149: with a body only when the person chose the run the fix compares with.
  return fetchWithTimeout<Recommendation>(`${recommendationPath(recommendationId)}/applied`,
    request?.before_run_id ? jsonBody("POST", request) : { method: "POST" })
}

/** retestRecommendation: start a run that retests one applied fix; 409 or 422 when it can't. */
export async function retestGenieOneEvalRecommendation(recommendationId: string): Promise<StartRunResponse> {
  return fetchWithTimeout<StartRunResponse>(`${recommendationPath(recommendationId)}/retest`, { method: "POST" })
}

/** retestRecommendations: start one run that retests several applied fixes of one set. */
export async function retestGenieOneEvalRecommendations(request: RetestRequest): Promise<StartRunResponse> {
  return fetchWithTimeout<StartRunResponse>(`${GENIE_ONE_EVAL_BASE}/recommendations/retest`, jsonBody("POST", request))
}

/** api 1.144: what a retest of these fixes would ask, without starting it. */
export async function planGenieOneEvalRetest(request: RetestRequest): Promise<RetestPlanView> {
  return fetchWithTimeout<RetestPlanView>(`${GENIE_ONE_EVAL_BASE}/recommendations/retest/plan`, jsonBody("POST", request))
}

// ----- routes (api 1.15). Each answers 501 NotBuilt until its work item lands. -----

const scopePath = (scopeId: string) => `${GENIE_ONE_EVAL_BASE}/scopes/${encodeURIComponent(scopeId)}`

const jsonBody = (method: "POST" | "PUT", body: unknown): RequestInit => ({
  method,
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
})

/** A query string with only the values set, "" with none. */
function queryOf(values: Record<string, string | number | boolean | undefined>): string {
  const query = new URLSearchParams()
  for (const [key, value] of Object.entries(values)) if (value !== undefined) query.set(key, String(value))
  const text = query.toString()
  return text ? `?${text}` : ""
}

/** listScopes: the latest version of every scope. */
export async function listGenieOneEvalScopes(): Promise<NotBuiltOr<ScopeSummary[]>> {
  return notBuiltOr(() => fetchWithTimeout<ScopeSummary[]>(`${GENIE_ONE_EVAL_BASE}/scopes`))
}

/** createScope: version 1; a 409 `scope_exists` or 422 `scope_empty` carries `ScopeErrorResponse` (`scopeErrorOf`). */
export async function createGenieOneEvalScope(request: CreateScopeRequest): Promise<NotBuiltOr<ScopeVersionRef>> {
  return notBuiltOr(() => fetchWithTimeout<ScopeVersionRef>(`${GENIE_ONE_EVAL_BASE}/scopes`, jsonBody("POST", request)))
}

export interface ScopeAssetQuery {
  kind?: ScopeAssetOptionKind
  q?: string
  /** api 1.36: a catalog or `catalog.schema` ref; lists that node's children for the catalog tree. */
  under?: string
  limit?: number
}

/** api 1.34: an unfiltered listing names the kinds it couldn't list; absent when every kind listed. */
export const UNLISTED_KINDS_HEADER = "X-G1E-Unlisted-Kinds"

export type ScopeAssetListing = NotBuiltOr<ScopeAssetOption[]> & { unlisted?: string[] }

/** listScopeAssets: what the caller can pick, read as the caller for agents and dashboards; unfiltered, each kind lists or fails on its own. */
export async function listGenieOneEvalScopeAssets(query: ScopeAssetQuery = {}): Promise<ScopeAssetListing> {
  let unlisted: string[] = []
  const reply = await notBuiltOr(async () => {
    const response = await fetchResponseWithTimeout(`${GENIE_ONE_EVAL_BASE}/scopes/assets${queryOf({ kind: query.kind, q: query.q, under: query.under, limit: query.limit })}`)
    unlisted = (response.headers.get(UNLISTED_KINDS_HEADER) ?? "").split(",").map((k) => k.trim()).filter((k) => k !== "")
    return response.json() as Promise<ScopeAssetOption[]>
  })
  return reply.built && unlisted.length > 0 ? { ...reply, unlisted } : reply
}

/** getScope: one version (the latest when `version` is absent) with its resolution, readiness and plan. */
export async function getGenieOneEvalScope(scopeId: string, version?: number): Promise<NotBuiltOr<Scope>> {
  return notBuiltOr(() => fetchWithTimeout<Scope>(`${scopePath(scopeId)}${queryOf({ version })}`))
}

/** saveScope: a new version; rows are never updated. */
export async function saveGenieOneEvalScope(scopeId: string, request: SaveScopeRequest): Promise<NotBuiltOr<ScopeVersionRef>> {
  return notBuiltOr(() => fetchWithTimeout<ScopeVersionRef>(scopePath(scopeId), jsonBody("PUT", request)))
}

/** After a lost resolve reply, how often the scope is read again, and how long from the resolve's start. */
export const RESOLVE_REREAD_MS = 5_000
export const RESOLVE_WAIT_MS = 180_000

/** The detail the resolve route's own 502 carries (`_scope_upstream("Resolving the scope", ...)`): the resolve failed. */
const RESOLVE_FAILED_DETAIL = "Resolving the scope failed:"

/**
 * A resolve reply that never reached the client, while the resolve may still be running: the client gave up
 * Or the Apps proxy answered for the app at its 30 s limit (504, or a 502 that isn't the route's own failure).
 */
function resolveReplyLost(error: unknown): boolean {
  if (!(error instanceof ApiError)) return false
  if (error.status === 408 || error.status === 504) return true
  return error.status === 502 && !error.message.startsWith(RESOLVE_FAILED_DETAIL)
}

/**
 * resolveScope: stored on the latest version in place; a 422 `scope_too_large` carries count and cap.
 *
 * A resolve can outlast the 30 s a request is held (the client's and the Apps proxy's), and its reply is then
 * lost while the server finishes and stores the new check. With `shown` (the resolution the caller shows: its
 * `resolved_at`, or null for none), a lost reply reads the scope again every RESOLVE_REREAD_MS until it holds a
 * newer resolution. Stop when the screen leaves or the wait expires. Never repeat the POST.
 */
export async function resolveGenieOneEvalScope(
  scopeId: string, shown?: { resolvedAt: string | null; isCurrent?: () => boolean },
): Promise<NotBuiltOr<ScopeResolveResponse>> {
  const giveUp = Date.now() + RESOLVE_WAIT_MS
  try {
    return await notBuiltOr(() => fetchWithTimeout<ScopeResolveResponse>(`${scopePath(scopeId)}/resolve`, { method: "POST" }))
  } catch (error) {
    if (shown === undefined || !resolveReplyLost(error)) throw error
    const previous = shown.resolvedAt == null ? -Infinity : Date.parse(shown.resolvedAt)
    for (;;) {
      if (shown.isCurrent?.() === false) throw error
      let read: NotBuiltOr<Scope> | null = null
      try {
        read = await getGenieOneEvalScope(scopeId)
      } catch (readError) {
        if (readError instanceof ApiError && (readError.status === 403 || readError.status === 404)) throw readError
      }
      if (read != null && !read.built) return read
      const scope = read?.data
      const resolvedAt = scope?.resolution?.resolved_at
      if (scope?.resolution != null && scope.readiness != null && typeof resolvedAt === "string" && Date.parse(resolvedAt) > previous) {
        return { built: true, data: { scope_id: scope.scope_id, version: scope.version, resolution: scope.resolution, readiness: scope.readiness } }
      }
      if (Date.now() >= giveUp) throw error
      await wait(RESOLVE_REREAD_MS)
    }
  }
}

/** getScopeAccess (api 1.41): what the evaluation identity can read of the latest resolved version; 409 `scope_not_resolved`. */
export async function getGenieOneEvalScopeAccess(scopeId: string): Promise<NotBuiltOr<ScopeAccess>> {
  return notBuiltOr(() => fetchWithTimeout<ScopeAccess>(`${scopePath(scopeId)}/access`))
}

/**
 * Run the scope's generated GRANT statements the IDs name, as the signed-in person, one by
 * one; the answer carries each statement's result and the access read after the run. Only IDs are sent, never SQL.
 * 404 when the ship guard is off; 422 `statement_not_generated` when an ID isn't the scope's now.
 */
export async function runGenieOneEvalScopeGrants(scopeId: string, statementIds: string[]): Promise<NotBuiltOr<GrantRunResult>> {
  return notBuiltOr(() => fetchWithTimeout<GrantRunResult>(`${scopePath(scopeId)}/access/grants/run`,
    jsonBody("POST", { statement_ids: statementIds })))
}

/** getScopePlan: the saved plan, or the default one (`plan_version` null); 409 `scope_not_resolved`. */
export async function getGenieOneEvalScopePlan(scopeId: string): Promise<NotBuiltOr<Plan>> {
  return notBuiltOr(() => fetchWithTimeout<Plan>(`${scopePath(scopeId)}/plan`))
}

/** saveScopePlan: stored as a new scope version with the next `plan_version`. */
export async function saveGenieOneEvalScopePlan(scopeId: string, request: SavePlanRequest): Promise<NotBuiltOr<Plan>> {
  return notBuiltOr(() => fetchWithTimeout<Plan>(`${scopePath(scopeId)}/plan`, jsonBody("PUT", request)))
}

/** How often a brief proposal is polled, and how long before the screen stops waiting (the server's deadline, 240 s, and room). */
export const BRIEF_POLL_MS = 1_500
export const BRIEF_WAIT_MS = 250_000

/**
 * A brief proposal that ended without a plan (api 1.212): its `code` is the server's BriefFailure code, or the client's
 * own `proposal_lost` (the poll read 404: the app restarted and lost it) or `proposal_timed_out` (still proposing when
 * the screen stopped waiting).
 */
export class BriefProposalFailed extends Error {
  code: BriefFailureCode | "proposal_lost"
  failure: BriefFailure | null
  constructor(code: BriefFailureCode | "proposal_lost", failure: BriefFailure | null = null) {
    super(code)
    this.name = "BriefProposalFailed"
    this.code = code
    this.failure = failure
  }
}

const wait = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

/** planFromBrief (deprecated, api 1.212): an unsaved plan (`source` brief, `plan_version` null), in one request the
 * model call can outlast; the screen uses proposeGenieOneEvalScopePlanFromBrief. */
export async function planGenieOneEvalScopeFromBrief(scopeId: string, brief: string): Promise<NotBuiltOr<Plan>> {
  return notBuiltOr(() => fetchWithTimeout<Plan>(`${scopePath(scopeId)}/plan/brief`, jsonBody("POST", { brief })))
}

const proposalsPath = (scopeId: string) => `${scopePath(scopeId)}/plan/brief/proposals`

/** proposePlanFromBrief (api 1.212): 202 at once, proposing; the work runs in the app's background. */
export async function startGenieOneEvalBriefProposal(scopeId: string, brief: string): Promise<NotBuiltOr<BriefProposal>> {
  return notBuiltOr(() => fetchWithTimeout<BriefProposal>(proposalsPath(scopeId), jsonBody("POST", { brief })))
}

/** getBriefProposal (api 1.212): the proposal as it stands; 404 when the app no longer holds it. */
export async function getGenieOneEvalBriefProposal(scopeId: string, proposalId: string): Promise<NotBuiltOr<BriefProposal>> {
  return notBuiltOr(() => fetchWithTimeout<BriefProposal>(`${proposalsPath(scopeId)}/${encodeURIComponent(proposalId)}`))
}

/**
 * The brief's plan, proposed in the background (api 1.212): proposePlanFromBrief, then getBriefProposal every
 * BRIEF_POLL_MS until it ends; an unsaved plan (`source` brief, `plan_version` null). The model call can take longer than
 * the Apps proxy holds a request, so no request waits on it. A failure throws BriefProposalFailed; a start the server
 * refuses (a 422 for the brief's length, a 403) throws its ApiError, as planFromBrief did.
 */
export async function proposeGenieOneEvalScopePlanFromBrief(scopeId: string, brief: string): Promise<NotBuiltOr<Plan>> {
  const started = await startGenieOneEvalBriefProposal(scopeId, brief)
  if (!started.built) return started
  let proposal = started.data
  const giveUp = Date.now() + BRIEF_WAIT_MS
  while (proposal.status === "proposing") {
    if (Date.now() >= giveUp) throw new BriefProposalFailed("proposal_timed_out")
    await wait(BRIEF_POLL_MS)
    let polled: NotBuiltOr<BriefProposal>
    try {
      polled = await getGenieOneEvalBriefProposal(scopeId, proposal.proposal_id)
    } catch (error) {
      if (error instanceof ApiError && error.status === 404) throw new BriefProposalFailed("proposal_lost")
      throw error
    }
    if (!polled.built) return polled
    proposal = polled.data
  }
  if (proposal.status === "proposed" && proposal.plan != null) return { built: true, data: proposal.plan }
  throw new BriefProposalFailed(proposal.failure?.code ?? "brief_call_failed", proposal.failure)
}

/** getScopeEstimate: a saved plan's estimate; `over_cap` true means generate refuses it. */
export async function getGenieOneEvalScopeEstimate(scopeId: string, planVersion?: number): Promise<NotBuiltOr<CostEstimate>> {
  return notBuiltOr(() => fetchWithTimeout<CostEstimate>(`${scopePath(scopeId)}/estimate${queryOf({ plan_version: planVersion })}`))
}

/** startGenerate: 202 with the run; a 422 `user_timezone_missing`, or a 409 `over_cost_cap`, `generate_not_configured` or `generate_running`, starts nothing. FD-7c: a 409 `no_asking_group` or `act_as_missing` (a MissingGrantsError) starts nothing either; `askingGroup` names the group it asks as, as a run's start does. */
export async function startGenieOneEvalGenerate(scopeId: string, planVersion: number, askingGroup?: string | null): Promise<NotBuiltOr<GenerateStarted>> {
  const body = askingGroup ? { plan_version: planVersion, asking_group: askingGroup } : { plan_version: planVersion }
  return notBuiltOr(() => fetchWithTimeout<GenerateStarted>(`${scopePath(scopeId)}/generate`, jsonBody("POST", body)))
}

/** getGenerateRun: a generate run's status, phase and summary. */
export async function getGenieOneEvalGenerateRun(scopeId: string, generateRunId: string): Promise<NotBuiltOr<GenerateRun>> {
  return notBuiltOr(() => fetchWithTimeout<GenerateRun>(`${scopePath(scopeId)}/generate/${encodeURIComponent(generateRunId)}`))
}

/** getLatestGenerateRun: a scope's newest generate run, with its progress. */
export async function getGenieOneEvalLatestGenerateRun(scopeId: string): Promise<NotBuiltOr<GenerateRun>> {
  return notBuiltOr(() => fetchWithTimeout<GenerateRun>(`${scopePath(scopeId)}/generate/latest`))
}

/** listScopeBenchmarks: every benchmark version of a scope. */
export async function listGenieOneEvalScopeBenchmarks(scopeId: string): Promise<NotBuiltOr<BenchmarkVersionInfo[]>> {
  return notBuiltOr(() => fetchWithTimeout<BenchmarkVersionInfo[]>(`${scopePath(scopeId)}/benchmarks`))
}

/** listBenchmarkItems: `holdout` true for the held-out items only, false for the rest, absent for all. */
/** api 1.70: "false" when the caller isn't an owner of the scope and the items' keys and SQL are withheld. */
export const VIEWER_IS_OWNER_HEADER = "X-G1E-Viewer-Is-Owner"

/** The items, and keysHidden true when the route withheld their Means, Key and SQL (a pre-1.70 backend: absent). */
export type BenchmarkItemsReply = NotBuiltOr<BenchmarkItem[]> & { keysHidden?: boolean }

export async function listGenieOneEvalBenchmarkItems(
  scopeId: string,
  benchmarkVersion: number,
  holdout?: boolean,
): Promise<BenchmarkItemsReply> {
  let keysHidden = false
  const reply = await notBuiltOr(async () => {
    const response = await fetchResponseWithTimeout(`${scopePath(scopeId)}/benchmarks/${encodeURIComponent(String(benchmarkVersion))}/items${queryOf({ holdout })}`)
    keysHidden = response.headers.get(VIEWER_IS_OWNER_HEADER) === "false"
    return response.json() as Promise<BenchmarkItem[]>
  })
  return reply.built && keysHidden ? { ...reply, keysHidden } : reply
}

/** listImportedQuestions: the version's imported questions, From import, target first. */
export async function listGenieOneEvalImportedQuestions(scopeId: string, benchmarkVersion: number): Promise<NotBuiltOr<ImportedQuestion[]>> {
  return notBuiltOr(() =>
    fetchWithTimeout<ImportedQuestion[]>(`${scopePath(scopeId)}/benchmarks/${encodeURIComponent(String(benchmarkVersion))}/imported-questions`),
  )
}

/** listScopePatterns: the review cards; `benchmarkVersion` absent means the latest. */
export async function listGenieOneEvalScopePatterns(scopeId: string, benchmarkVersion?: number): Promise<NotBuiltOr<PatternList>> {
  return notBuiltOr(() => fetchWithTimeout<PatternList>(`${scopePath(scopeId)}/patterns${queryOf({ benchmark_version: benchmarkVersion })}`))
}

/** decidePattern: approve, reject or edit one pattern. */
export async function decideGenieOneEvalPattern(
  scopeId: string,
  patternId: string,
  request: PatternDecisionRequest,
): Promise<NotBuiltOr<PatternDecision>> {
  return notBuiltOr(() =>
    fetchWithTimeout<PatternDecision>(`${scopePath(scopeId)}/patterns/${encodeURIComponent(patternId)}/decision`, jsonBody("PUT", request)),
  )
}

/** getRunScorecardByLevel (api 1.61): a benchmark run's scorecard by answer-key level. */
export async function getGenieOneEvalRunScorecardByLevel(runId: string): Promise<NotBuiltOr<LevelScorecard>> {
  return notBuiltOr(() => fetchWithTimeout<LevelScorecard>(`${runPath(runId)}/scorecard/by-level`))
}

/** listScopePersonas (M3-A): the scope's persona registry. */
export async function listGenieOneEvalScopePersonas(scopeId: string): Promise<NotBuiltOr<PersonaRegistry>> {
  return notBuiltOr(() => fetchWithTimeout<PersonaRegistry>(`${scopePath(scopeId)}/personas`))
}

/** upsertScopePersona (M3-A): create or edit one persona. */
export async function upsertGenieOneEvalScopePersona(
  scopeId: string,
  personaId: string,
  request: PersonaUpsertRequest,
): Promise<NotBuiltOr<Persona>> {
  return notBuiltOr(() =>
    fetchWithTimeout<Persona>(`${scopePath(scopeId)}/personas/${encodeURIComponent(personaId)}`, jsonBody("PUT", request)),
  )
}

/** listPersonaSuggestions (M3-A): starter personas from the scope's domains. */
export async function listGenieOneEvalPersonaSuggestions(scopeId: string): Promise<NotBuiltOr<PersonaSuggestions>> {
  return notBuiltOr(() => fetchWithTimeout<PersonaSuggestions>(`${scopePath(scopeId)}/persona-suggestions`))
}

/** getRunMatrix (M3-A): the persona by domain matrix. */
export async function getGenieOneEvalRunMatrix(runId: string): Promise<NotBuiltOr<PersonaMatrix>> {
  return notBuiltOr(() => fetchWithTimeout<PersonaMatrix>(`${runPath(runId)}/matrix`))
}

/** getRunMap (M3b, api 1.77): a run's map, read under getRunQuestion's access rule; scope estate (api 1.107)
 *  is the run's scope's estate map, an owner's of the scope or an admin's only (403 for anyone else). */
export async function getGenieOneEvalRunMap(runId: string, scope: "run" | "estate" = "run"): Promise<NotBuiltOr<RunMap>> {
  // one shared read per run and scope. Grade stores a finished map once, so it's kept and every
  // view of it (the Path map tab, the workspace's map, the panel's mini map) shares it; a call made while one is in
  // flight shares that one. A running map, a failure and a 501 are never kept, so the next call reads again.
  const key = `${runId}\n${scope}`
  const held = runMaps.get(key)
  if (held) {
    runMaps.delete(key)  // most recently used last
    runMaps.set(key, held)
    return held
  }
  const read = notBuiltOr(() => fetchWithTimeout<RunMap>(`${runPath(runId)}/map?scope=${encodeURIComponent(scope)}`))
  runMaps.set(key, read)
  while (runMaps.size > RUN_MAPS_KEPT) runMaps.delete(runMaps.keys().next().value!)
  read.then(
    (reply) => { if (!reply.built || reply.data?.status === "running") forget(key, read) },
    () => forget(key, read),
  )
  return read
}

/** The finished run maps kept, newest use last; each holds up to about 2,000 assets, so a few runs at most. */
const RUN_MAPS_KEPT = 8
const runMaps = new Map<string, Promise<NotBuiltOr<RunMap>>>()
const forget = (key: string, read: Promise<NotBuiltOr<RunMap>>) => { if (runMaps.get(key) === read) runMaps.delete(key) }

/** Empties the shared run-map reads (tests; a fresh session). */
export function clearRunMapCache(): void {
  runMaps.clear()
}

/** getRunMemory (M3-A): the memory section, reported and never scored. */
export async function getGenieOneEvalRunMemory(runId: string): Promise<NotBuiltOr<MemoryReport>> {
  return notBuiltOr(() => fetchWithTimeout<MemoryReport>(`${runPath(runId)}/memory`))
}

/**
 * listScopeOwnerEntries (M3-A, api 1.70; 1.156): the caller's Domains list with each domain's
 * owners, read as the caller, and the retired entries. Its add and end routes are retired (owners change in Catalog
 * Explorer).
 */
export async function listGenieOneEvalOwnerEntries(): Promise<NotBuiltOr<OwnerEntryList>> {
  return notBuiltOr(() => fetchWithTimeout<OwnerEntryList>(`${GENIE_ONE_EVAL_BASE}/owners`))
}

const SCOPE_ERROR_CODES: ReadonlySet<string> = new Set<ScopeErrorCode>([
  "scope_empty", "scope_id_reserved", "scope_too_large", "asset_outside_scope", "filtered_dimension_grouped",
  "over_cost_cap", "scope_exists", "scope_not_resolved", "generate_not_configured", "domain_outside_scope",
  "brief_invalid", "semantics_missing", "cell_id_invalid", "generate_running", "user_timezone_missing",
  "warehouse_not_configured", "user_token_missing",
  "plan_needs_recheck", // api 1.153 (lane M24j follow-up)
  "statement_not_generated", // 1.163 (ADR-119, lane H1d): the run as the person refuses an ID the scope didn't generate
  "not_runnable", // 1.200 (lane L2c, SH-1): a Genie Agent share's ID, a manual step the app never runs
])

const textOf = (value: unknown): string | null => (typeof value === "string" ? value : null)
const countOf = (value: unknown): number | null =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : null

function costCapOf(value: unknown): ScopeCostCap | null {
  if (value == null || typeof value !== "object" || Array.isArray(value)) return null
  const cap = value as Record<string, unknown>
  return { asks: countOf(cap.asks), model_calls: countOf(cap.model_calls) }
}

/**
 * A scope route's 409 or 422 as `ScopeErrorResponse`: null for any other error,
 * a body without a known `code` (a FastAPI validation 422 has none), or a body
 * that isn't an object. Only the typed fields are copied; one of the wrong type
 * reads as null, so the view never fills its copy from it.
 */
export function scopeErrorOf(error: unknown): ScopeErrorResponse | null {
  if (!(error instanceof ApiError) || (error.status !== 409 && error.status !== 422)) return null
  const body = error.body
  if (body == null || typeof body !== "object" || Array.isArray(body)) return null
  const fields = body as Record<string, unknown>
  if (typeof fields.code !== "string" || !SCOPE_ERROR_CODES.has(fields.code)) return null
  return {
    detail: textOf(fields.detail) ?? "",
    code: fields.code as ScopeErrorCode,
    field: textOf(fields.field),
    count: countOf(fields.count),
    cap: countOf(fields.cap),
    asset: textOf(fields.asset),
    cell_id: textOf(fields.cell_id),
    asks: countOf(fields.asks),
    model_calls: countOf(fields.model_calls),
    cost_cap: costCapOf(fields.cost_cap),
  }
}

export { ApiError }
