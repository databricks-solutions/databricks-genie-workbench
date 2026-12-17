// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { Recommendation, RunRecommendations } from "@/types"
import {
  HIDDEN_RECOMMENDATION,
  M2_QUESTIONS,
  RECOMMENDATIONS_EXAMPLE,
  RECOMMENDATION_EXAMPLE,
  RUN_ID,
  recommendation,
  runDetail,
  settleLazyTabs,
} from "./fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  downloadGenieOneEvalRecommendationArtifact: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RecommendationsTab } from "./RecommendationsTab"
import { RunScreen } from "./v2/run/RunScreen"

let host: HTMLDivElement
let root: Root
let clipboard: { writeText: ReturnType<typeof vi.fn> }
let saved: { body: string; type: string; filename: string }[]
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  clipboard = { writeText: vi.fn().mockResolvedValue(undefined) }
  Object.defineProperty(navigator, "clipboard", { value: clipboard, configurable: true })
  // A download is a Blob behind an object URL and a clicked <a download>: record each.
  saved = []
  class TextBlob {
    body: string
    type: string
    constructor(parts: string[], options?: { type?: string }) { this.body = parts.join(""); this.type = options?.type ?? "" }
  }
  vi.stubGlobal("Blob", TextBlob)
  const blobs = new Map<string, TextBlob>()
  URL.createObjectURL = vi.fn((blob: TextBlob) => { const url = `blob:${blobs.size}`; blobs.set(url, blob); return url }) as unknown as typeof URL.createObjectURL
  URL.revokeObjectURL = vi.fn()
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (this: HTMLAnchorElement) {
    const blob = blobs.get(this.getAttribute("href") ?? "")
    if (blob) saved.push({ body: blob.body, type: blob.type, filename: this.download })
  })
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: RECOMMENDATIONS_EXAMPLE })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

const q = (testId: string, within: ParentNode = host) => within.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string, within: ParentNode = host) => [...within.querySelectorAll(`[data-testid="${testId}"]`)]
const texts = (testId: string, within: ParentNode = host) => qa(testId, within).map((e) => e.textContent)
const click = (el: Element | null) => act(async () => (el as HTMLElement).click())
const card = (id: string) => host.querySelector(`[data-testid='g1e-rec-card'][data-recommendation-id='${id}']`)!
const settle = () => act(async () => { await new Promise((r) => setTimeout(r, 0)) })

function recs(groups: RunRecommendations["groups"], ready = true): RunRecommendations {
  return { ...RECOMMENDATIONS_EXAMPLE, ready, groups }
}
const TWO_OWNERS = recs([
  ...RECOMMENDATIONS_EXAMPLE.groups,
  { owner_role: "platform_admin", owner_ref: "platform_admin:no_owner_visible", levers: [{ lever: "access", recommendations: [HIDDEN_RECOMMENDATION] }] },
])

async function render(data: RunRecommendations | null = null, props: { partial?: boolean; onForbidden?: () => void } = {}) {
  if (data) api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data })
  const onForbidden = props.onForbidden ?? vi.fn()
  await act(async () => root.render(<RecommendationsTab runId={RUN_ID} partial={props.partial ?? false} onForbidden={onForbidden} />))
  return onForbidden
}

describe("wi_m2_22 Recommendations tab (WI-M2-22)", () => {
  it("explains proposed reach and labels once, not as a result or probability of success", async () => {
    await render(TWO_OWNERS)
    expect(host.textContent?.match(/“Fixes” counts the questions a suggestion targets/g)).toHaveLength(1)
    expect(host.textContent).toContain("Likely and Possible describe the evidence, not the chance of success.")
    await render(recs([]))
    expect(host.textContent).not.toContain("Likely and Possible")
  })

  it("wi_m2_22 cards sit under their owner, then their lever, in the API's order (AC-WI-M2-22.3)", async () => {
    await render(TWO_OWNERS)
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith(RUN_ID)
    const owners = qa("g1e-recs-owner")
    expect(owners.map((o) => q("g1e-recs-owner-title", o)?.textContent))
      .toEqual(["Curator · finance-curators", "Platform admin (no owner found: no owner is visible)"])
    expect(owners.map((o) => texts("g1e-recs-lever-title", o))).toEqual([["Pages"], ["Access"]])
    expect(owners.map((o) => qa("g1e-rec-card", o).map((c) => c.getAttribute("data-recommendation-id"))))
      .toEqual([[RECOMMENDATION_EXAMPLE.recommendation_id], [HIDDEN_RECOMMENDATION.recommendation_id]])
    // Each card sits inside its lever section.
    expect(qa("g1e-rec-card").map((c) => c.closest("[data-testid='g1e-recs-lever']")?.getAttribute("data-lever"))).toEqual(["page", "access"])
  })

  it("wi_m2_22 a card has Copy, a download named by its extension and an open-asset link in a new tab (AC-WI-M2-22.3)", async () => {
    await render()
    const c = card(RECOMMENDATION_EXAMPLE.recommendation_id)
    expect(q("g1e-rec-title", c)?.textContent).toBe("Consolidate the Pages behind this Page")
    expect(q("g1e-rec-meta", c)?.textContent).toBe("Fixes 1 question · Evidence: Cited on both repeats.")
    expect(q("g1e-rec-copy", c)?.textContent).toBe("Copy")
    expect(q("g1e-rec-download", c)?.textContent).toBe("Download .md")
    const link = q("g1e-rec-open-asset", c) as HTMLAnchorElement
    expect(link.textContent).toBe("Open Page (new tab)")
    expect(link.getAttribute("href")).toBe(RECOMMENDATION_EXAMPLE.open_asset_url)
    expect(link.getAttribute("target")).toBe("_blank")
    expect(link.getAttribute("rel")).toBe("noopener noreferrer")
    await click(q("g1e-rec-copy", c))
    expect(clipboard.writeText).toHaveBeenCalledWith(RECOMMENDATION_EXAMPLE.proposed_content)
    expect(q("g1e-rec-copy", c)?.textContent).toBe("Copied")
  })

  it("wi_m2_22 a card with no asset link shows none, and each lever's extension names its download (AC-WI-M2-22.3)", async () => {
    await render(recs([{ owner_role: "agent_author", owner_ref: "agents", levers: [{ lever: "auto_optimize_seeds", recommendations: [
      recommendation({ recommendation_id: "a".repeat(64), lever: "auto_optimize_seeds", action: "seed_benchmark", target_ref: "agent:sales", open_asset_url: null, artifact: { media_type: "application/json", filename: "auto_optimize_seeds-aaaaaaaaaaaa.json" } }),
    ] }] }]))
    expect(q("g1e-rec-download")?.textContent).toBe("Download .json")
    expect(q("g1e-rec-open-asset")).toBeNull()
  })

  it("wi_m2_22 the only labels are Likely and Possible; any other confidence shows none (AC-WI-M2-22.3)", async () => {
    await render(recs([{ owner_role: "curator", owner_ref: "finance-curators", levers: [{ lever: "page", recommendations: [
      recommendation({ recommendation_id: "1".repeat(64), confidence: "Likely" }),
      recommendation({ recommendation_id: "2".repeat(64), confidence: "Possible" }),
      recommendation({ recommendation_id: "3".repeat(64), confidence: "Verified" as Recommendation["confidence"] }),
    ] }] }]))
    expect(qa("g1e-rec-card").map((c) => q("g1e-rec-label", c)?.textContent ?? null)).toEqual(["Likely", "Possible", null])
    expect(host.textContent).not.toMatch(/Verified|No effect|Regressed/)
  })

  it("wi_m2_22 a Hidden from this identity card shows the access request, never the word create (AC-WI-M2-22.4)", async () => {
    await render(TWO_OWNERS)
    const c = card(HIDDEN_RECOMMENDATION.recommendation_id)
    expect(q("g1e-rec-title", c)?.textContent).toBe("Hidden from this identity: main.finance.mv_churn")
    expect(q("g1e-rec-hidden-note", c)?.textContent).toBe("Grant access, or confirm it's intentional.")
    expect(q("g1e-rec-content", c)?.textContent).toBe(HIDDEN_RECOMMENDATION.proposed_content)
    expect(q("g1e-rec-copy", c)?.textContent).toBe("Copy access request")
    expect(q("g1e-rec-download", c)?.textContent).toBe("Download .sql")
    expect(c.textContent).not.toMatch(/create/i)
    await click(q("g1e-rec-copy", c))
    expect(clipboard.writeText).toHaveBeenCalledWith(HIDDEN_RECOMMENDATION.proposed_content)
  })

  it("wi_m2_22 a hidden card never says create, even with a create action (AC-WI-M2-22.4, ADR-022)", async () => {
    await render(recs([{ owner_role: "platform_admin", owner_ref: "admins", levers: [{ lever: "page", recommendations: [
      { ...HIDDEN_RECOMMENDATION, lever: "page", action: "create_page", target_ref: "page:revenue" },
    ] }] }]))
    expect(q("g1e-rec-title")?.textContent).toBe("Hidden from this identity: this Page")
    expect(q("g1e-rec-card")?.textContent).not.toMatch(/create/i)
  })

  it("wi_m2_22 no recommendations says every miss is explained or not evaluable (AC-WI-M2-22.5)", async () => {
    await render(recs([]))
    expect(q("g1e-recs-empty")?.textContent).toBe("No recommendations. Every miss is either explained or not evaluable.")
    await render(recs([{ owner_role: "curator", owner_ref: "x", levers: [{ lever: "page", recommendations: [] }] }]))
    expect(q("g1e-recs-empty")?.textContent).toBe("No recommendations. Every miss is either explained or not evaluable.")
    expect(q("g1e-rec-card")).toBeNull()
  })

  it("wi_m2_22 Download saves the artifact under its Content-Disposition name, else the artifact's (A-13)", async () => {
    await render(TWO_OWNERS)
    api.downloadGenieOneEvalRecommendationArtifact.mockResolvedValueOnce({ built: true, data: { body: "# Net revenue\n", media_type: "text/markdown", filename: "page-92908a6ba721.md" } })
    await click(q("g1e-rec-download", card(RECOMMENDATION_EXAMPLE.recommendation_id)))
    api.downloadGenieOneEvalRecommendationArtifact.mockResolvedValueOnce({ built: true, data: { body: "-- sql\n", media_type: "", filename: null } })
    await click(q("g1e-rec-download", card(HIDDEN_RECOMMENDATION.recommendation_id)))
    await settle()
    expect(api.downloadGenieOneEvalRecommendationArtifact.mock.calls).toEqual([[RECOMMENDATION_EXAMPLE.recommendation_id], [HIDDEN_RECOMMENDATION.recommendation_id]])
    expect(saved).toEqual([
      { body: "# Net revenue\n", type: "text/markdown", filename: "page-92908a6ba721.md" },
      { body: "-- sql\n", type: "application/sql", filename: "access-a72580aa4b5e.sql" },
    ])
    expect(q("g1e-rec-download-error")).toBeNull()
  })

  it("wi_m2_22 a failed download shows an inline error on that card only (AC-WI-M2-22.5)", async () => {
    await render(TWO_OWNERS)
    api.downloadGenieOneEvalRecommendationArtifact.mockRejectedValueOnce(new ApiError("Not found", 404))
    await click(q("g1e-rec-download", card(HIDDEN_RECOMMENDATION.recommendation_id)))
    expect(q("g1e-rec-download-error", card(HIDDEN_RECOMMENDATION.recommendation_id))?.textContent).toBe("Couldn't download the file. Not found")
    expect(q("g1e-rec-download-error", card(RECOMMENDATION_EXAMPLE.recommendation_id))).toBeNull()
    expect(qa("g1e-rec-download-error")).toHaveLength(1)
    expect(saved).toEqual([])
  })

  it("wi_m2_22 a download route at 501 says so on that card", async () => {
    await render()
    api.downloadGenieOneEvalRecommendationArtifact.mockResolvedValueOnce({ built: false, detail: "Not built yet" })
    await click(q("g1e-rec-download"))
    expect(q("g1e-rec-download-error")?.textContent).toBe("Downloads aren't in this version yet.")
  })

  it("wi_m2_22 a download answered 403 shows the no-access page", async () => {
    const onForbidden = await render()
    api.downloadGenieOneEvalRecommendationArtifact.mockRejectedValueOnce(new ApiError("Forbidden", 403))
    await click(q("g1e-rec-download"))
    expect(onForbidden).toHaveBeenCalledTimes(1)
  })

  it("wi_m2_22 while recommendations load, 3 card skeletons show (ux-spec Recommendations tab, Loading)", async () => {
    api.listGenieOneEvalRunRecommendations.mockReturnValue(new Promise(() => {}))
    await render()
    expect(q("g1e-recs-loading")?.getAttribute("aria-busy")).toBe("true")
    expect(qa("g1e-recs-loading-card")).toHaveLength(3)
  })

  it("wi_m2_22 ready false says recommendations appear when grading finishes (ux-spec Recommendations tab, Running)", async () => {
    await render(recs([], false))
    expect(q("g1e-recs-pending")?.textContent).toBe("Recommendations appear when grading finishes")
    expect(q("g1e-recs-empty")).toBeNull()
  })

  it("wi_m2_22 a failed fetch shows the error card, and Try again fetches again (ux-spec Recommendations tab, Failed)", async () => {
    api.listGenieOneEvalRunRecommendations.mockRejectedValueOnce(new ApiError("Internal error", 500))
    await render()
    expect(q("g1e-recs-error")?.textContent).toContain("Couldn't load the recommendations.")
    expect(q("g1e-recs-error")?.textContent).toContain("Internal error")
    await click(q("g1e-recs-retry"))
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledTimes(2)
    expect(qa("g1e-rec-card")).toHaveLength(1)
  })

  it("wi_m2_22 a 502 shows the shared Upstream state with a retry", async () => {
    api.listGenieOneEvalRunRecommendations.mockRejectedValueOnce(new ApiError("Warehouse didn't answer", 502))
    await render()
    expect(q("g1e-recs-upstream-detail")?.textContent).toBe("Warehouse didn't answer")
    await click(q("g1e-recs-upstream-retry"))
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledTimes(2)
  })

  it("wi_m2_22 a 501 says recommendations aren't in this version yet (ux-spec Run detail, Not built yet)", async () => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValueOnce({ built: false, detail: "Not built yet" })
    await render()
    expect(q("g1e-recs-not-built")?.textContent).toBe("Recommendations aren't in this version yet.")
  })

  it("wi_m2_22 a 403 shows the no-access page", async () => {
    api.listGenieOneEvalRunRecommendations.mockRejectedValueOnce(new ApiError("Forbidden", 403))
    const onForbidden = await render()
    expect(onForbidden).toHaveBeenCalledTimes(1)
  })

  it("wi_m2_22 a partial run's cards render with the note that errored repeats weren't diagnosed (ux-spec Recommendations tab, Partial)", async () => {
    await render(null, { partial: true })
    expect(q("g1e-recs-partial")?.textContent).toBe("Repeats that errored weren't diagnosed, so they have no recommendations.")
    expect(qa("g1e-rec-card")).toHaveLength(1)
    await render(null, { partial: false })
    expect(q("g1e-recs-partial")).toBeNull()
  })
})

// Superseded by WI-UX2-07: Run detail's recommendations tab is the Fixes screen (label "Fixes"). The
// rules still hold there: nothing is fetched while the run is going, and a partial run says why
// some repeats have no fixes.
describe("wi_m2_22 the Recommendations tab in Run detail", () => {
  it("wi_m2_22 a running run's Recommendations tab says they appear when grading finishes, and asks for none", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [], asks_failed: 0 }, { status: "running", phase: "ask", finished_at: null }))
    api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="recommendations" onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
    expect(q("g1e-detail-recommendations-pending")?.textContent).toBe("Fixes appear when grading finishes")
    expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
  })

  it("wi_m2_22 a finished partial run's tab fetches the recommendations and notes the errored repeats", async () => {
    const runId = RECOMMENDATIONS_EXAMPLE.run_id
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 2 }, { run_id: runId, status: "partial" }))
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { ...RECOMMENDATIONS_EXAMPLE, status: "partial" } })
    api.listGenieOneEvalQuestionSets.mockResolvedValue([])
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await act(async () => root.render(<RunScreen runId={runId} tab="recommendations" onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
    await act(async () => {})
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith(runId, undefined, { includeReview: true })
    expect(q("g1e-fixes-partial")?.textContent).toBe("Repeats that errored weren't diagnosed, so they have no fixes.")
    expect(qa("g1e-fix-card")).toHaveLength(1)
  })
})
