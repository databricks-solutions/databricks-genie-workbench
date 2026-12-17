// @vitest-environment jsdom
// a link built from stored data (a citation's url, a deep link, a fix's
// open_asset_url, a job link) opens only an http or https page. Anything else is no link: React blocks javascript: but
// not data:, blob: or a relative junk path, and a :citation[...] directive's text is stored as its citation's url.
// Behaviour only; synthetic URLs.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

const api = vi.hoisted(() => ({ getSettings: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { GenieOneLink } from "@/components/genie-one-eval/QuestionTable"
import { CitationLabel } from "@/components/genie-one-eval/CitationLabel"
import { resetWorkspaceHostForTests } from "@/hooks/useWorkspaceHost"
import type { Citation } from "@/types"
import { citationLink, safeHref, workspaceHostOf } from "./safe-href"

let host: HTMLDivElement
let root: Root

beforeEach(() => {
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

const UNSAFE = ["data:text/html,<b>x</b>", "blob:https://example.test/1", ":citation[knowledge_page.7a1b2c3d]",
  "vbscript:msgbox(1)", "//evil.example.test/x", "/relative/path"]

it.each(UNSAFE)("a stored link %s opens nothing", (url) => {
  act(() => root.render(<GenieOneLink href={url} state="live" testId="t" />))
  const a = host.querySelector('[data-testid="t"]')
  expect(a?.getAttribute("href") ?? null).toBeNull()
  expect(safeHref(url)).toBeNull()
})

it("an http or https page is still the link", () => {
  const url = "https://workspace.example.test/one/chat/threads/t1"
  act(() => root.render(<GenieOneLink href={url} state="live" testId="t" />))
  expect(host.querySelector('[data-testid="t"]')?.getAttribute("href")).toBe(url)
})

// One rule for a citation's link, on every surface that renders citations.
const WORKSPACE = "workspace.example.test"
const on = (path: string) => `https://${WORKSPACE}${path}`
const cite = (kind: Citation["kind"], url: string, label = "revenue"): Citation => ({ kind, ref: `${kind}:x`, label, url })

describe("EL-1: a workspace object's citation links only on the workspace's own host", () => {
  it.each(["table_or_metric_view", "agent", "dashboard"] as const)("a %s on the workspace's host links", (kind) => {
    expect(citationLink(cite(kind, on("/explore/data/main/finance/revenue")), WORKSPACE).href).toBe(on("/explore/data/main/finance/revenue"))
  })

  it.each(["table_or_metric_view", "agent", "dashboard"] as const)("a %s on any other host is no link", (kind) => {
    expect(citationLink(cite(kind, "https://lookalike.example.test/explore/data/main/finance/revenue"), WORKSPACE).href).toBeNull()
    expect(citationLink(cite(kind, `https://${WORKSPACE}.evil.example.test/x`), WORKSPACE).href).toBeNull()
  })

  it("with the workspace's host not known, a workspace object's citation is no link", () => {
    expect(citationLink(cite("table_or_metric_view", on("/explore/data/a/b/c")), null).href).toBeNull()
  })

  it("the workspace's host is read as the app's config gives it, with or without its scheme", () => {
    expect(workspaceHostOf(`https://${WORKSPACE}/`)).toBe(WORKSPACE)
    expect(workspaceHostOf(WORKSPACE.toUpperCase())).toBe(WORKSPACE)
    expect(workspaceHostOf(null)).toBeNull()
    expect(workspaceHostOf("")).toBeNull()
  })

  it("a web citation links and names its site's host, as external", () => {
    const view = citationLink(cite("web", "https://docs.example.org/guide?x=1"), WORKSPACE)
    expect(view.href).toBe("https://docs.example.org/guide?x=1")
    expect(view.externalHost).toBe("docs.example.org")
  })

  it("a web citation whose url isn't a page is no link, and is still marked external", () => {
    const view = citationLink(cite("web", "javascript:alert(1)"), WORKSPACE)
    expect(view.href).toBeNull()
    expect(view.externalHost).toBe("")
  })

  it("no other kind is marked external", () => {
    expect(citationLink(cite("page", on("/pages/1")), WORKSPACE).externalHost).toBeNull()
    expect(citationLink(cite("table_or_metric_view", on("/x")), WORKSPACE).externalHost).toBeNull()
  })
})

describe("EL-1: the shared CitationLabel", () => {
  beforeEach(() => {
    resetWorkspaceHostForTests()
    api.getSettings.mockResolvedValue({ databricks_host: `https://${WORKSPACE}` })  // the app's own config
  })
  const render = async (c: Citation) => {
    await act(async () => root.render(<CitationLabel citation={c} />))
    await act(async () => {})
  }

  it("reads the workspace's host from the app's config", async () => {
    await render(cite("dashboard", on("/dashboardsv3/1"), "Revenue"))
    expect(api.getSettings).toHaveBeenCalled()
    expect(host.querySelector("a")?.getAttribute("href")).toBe(on("/dashboardsv3/1"))
  })

  it("links no workspace object when the config can't be read", async () => {
    resetWorkspaceHostForTests()
    api.getSettings.mockRejectedValue(new Error("offline"))
    await render(cite("dashboard", on("/dashboardsv3/1"), "Revenue"))
    expect(host.querySelector("a")).toBeNull()
  })

  it("shows a web citation's host beside its label, with the external mark, and links it", async () => {
    await render(cite("web", "https://docs.example.org/guide", "The guide"))
    const a = host.querySelector("a")
    expect(a?.getAttribute("href")).toBe("https://docs.example.org/guide")
    expect(a?.getAttribute("rel")).toContain("noopener")
    expect(host.textContent).toContain("The guide")
    expect(host.querySelector('[data-testid="g1e-citation-external"]')?.textContent).toContain("docs.example.org")
  })

  it("shows a table cited off the workspace's host as its label alone, no link", async () => {
    await render(cite("table_or_metric_view", "https://lookalike.example.test/explore/data/a/b/c", "orders"))
    expect(host.querySelector("a")).toBeNull()
    expect(host.textContent).toBe("orders")
  })

  it("links a table cited on the workspace's host", async () => {
    await render(cite("table_or_metric_view", on("/explore/data/a/b/c"), "orders"))
    expect(host.querySelector("a")?.getAttribute("href")).toBe(on("/explore/data/a/b/c"))
    expect(host.querySelector('[data-testid="g1e-citation-external"]')).toBeNull()
  })
})
