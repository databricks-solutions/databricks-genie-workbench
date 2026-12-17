import { beforeEach, describe, expect, it, vi } from "vitest"

const api = vi.hoisted(() => ({
  readQuestionSetDraft: vi.fn(async () => ({ revision: 1 })),
  editQuestionSetDraft: vi.fn(async () => ({ revision: 2 })),
  saveQuestionSetDraft: vi.fn(async () => ({ benchmark_id: "finance", version: 2, question_set_ref: "main.demo.benchmark_finance__b2", skipped: 0 })),
  startGenieOneEvalRun: vi.fn(async () => ({ run_id: "r", job_run_id: 1 })),
  listBenchmarks: vi.fn(async () => []),
  listBenchmarkVersions: vi.fn(async () => []),
  createQuestionSetDraft: vi.fn(async () => ({ revision: 1 })),
  retargetQuestionSetDraft: vi.fn(async () => ({ revision: 3, benchmark_id: "finance" })),
  listToolsSeen: vi.fn(async () => ({ runs_read: 3, tools: [
    { service: "sales-mcp", tool: "lookup_orders", calls: 2, runs: 1 },
    { service: "genie", tool: "execute_sql", calls: 9, runs: 3 },
    { service: "sales-mcp", tool: "has spaces", calls: 1, runs: 1 },
  ] })),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { apiDraftClient, statusOf } from "./draft-types"

const DRAFT = "d0".repeat(16)

describe("chat-3af (request y, api 1.126): a draft with questions changes where it saves", () => {
  it("retarget is the drafts core's route, with the revision and the benchmark, or null for a new one", async () => {
    await apiDraftClient.retarget!(DRAFT, 2, "finance")
    await apiDraftClient.retarget!(DRAFT, 3, null)

    expect(api.retargetQuestionSetDraft).toHaveBeenNthCalledWith(1, DRAFT, { revision: 2, benchmark_id: "finance" })
    expect(api.retargetQuestionSetDraft).toHaveBeenNthCalledWith(2, DRAFT, { revision: 3, benchmark_id: null })
  })
})

describe("TL1 (api 1.115): the tools editor's picks are the tools seen in the caller's runs", () => {
  it("offers each seen tool as a tool and its service as an MCP server, once, most-called first, never a refused name", async () => {
    const picks = await apiDraftClient.toolsSeen!("sql")

    expect(api.listToolsSeen).toHaveBeenCalledWith("sql")
    expect(picks).toEqual([
      { name: "execute_sql", kind: "tool" }, { name: "genie", kind: "mcp" },
      { name: "lookup_orders", kind: "tool" }, { name: "sales-mcp", kind: "mcp" },
    ])
  })
})

describe("H2: the panel's draft calls are api.ts's (api 1.86's draft routes and POST /runs)", () => {
  beforeEach(() => vi.clearAllMocks())

  it("reads, edits at a revision, saves a revision and runs a saved ref, with the routes' bodies", async () => {
    await apiDraftClient.read(DRAFT)
    await apiDraftClient.edit(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_facts: ["12"] }])
    await apiDraftClient.save(DRAFT, 4)
    await apiDraftClient.startRun("/Volumes/main/g1e/question_sets/draft-x-r4.yaml")

    expect(api.readQuestionSetDraft).toHaveBeenCalledWith(DRAFT)
    expect(api.editQuestionSetDraft).toHaveBeenCalledWith(DRAFT, {
      revision: 3, edits: [{ op: "edit", question_id: "q1", expected_facts: ["12"] }] })
    expect(api.saveQuestionSetDraft).toHaveBeenCalledWith(DRAFT, { revision: 4 })
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "/Volumes/main/g1e/question_sets/draft-x-r4.yaml" })
  })

  it("ADR-112: lists the benchmarks, and opens a draft from one or with no target for a new benchmark", async () => {
    await apiDraftClient.benchmarks!()
    await apiDraftClient.versions!("finance")
    await apiDraftClient.create!("Chat questions", "finance")
    await apiDraftClient.create!("Chat questions", null)

    expect(api.listBenchmarks).toHaveBeenCalled()
    expect(api.listBenchmarkVersions).toHaveBeenCalledWith("finance")
    expect(api.createQuestionSetDraft).toHaveBeenNthCalledWith(1, { name: "Chat questions", benchmark_id: "finance" })
    expect(api.createQuestionSetDraft).toHaveBeenNthCalledWith(2, { name: "Chat questions" })
  })

  it("sends only the confirmed item IDs on a calculation save and leaves legacy requests alone", async () => {
    const replacements = { "g-abcd0000abcd0001": "g-abcd0000abcd0002" }
    await apiDraftClient.save(DRAFT, 1, undefined, replacements)
    await apiDraftClient.save(DRAFT, 2, "My benchmark")
    expect(api.saveQuestionSetDraft.mock.calls).toEqual([
      [DRAFT, { revision: 1, calculation_replacements: replacements }],
      [DRAFT, { revision: 2, name: "My benchmark" }],
    ])
  })

  it("a refusal's status is read from the api.ts error", () => {
    expect(statusOf(Object.assign(new Error("x"), { status: 409 }))).toBe(409)
    expect(statusOf(new Error("network"))).toBeNull()
  })
})
