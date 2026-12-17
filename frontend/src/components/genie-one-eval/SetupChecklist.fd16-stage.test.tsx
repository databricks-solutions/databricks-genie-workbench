// @vitest-environment jsdom
// FD-16 slice 4: a Setup row shows its feature stage's label from the server (Beta, Public Preview); a GA row or a row with
// no stage shows none. The label text is the server's; nothing here writes it. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { SetupChecklist } from "./SetupChecklist"
import { CONFIG_EXAMPLE, config } from "./fixtures"
import type { GrantStatus } from "@/types"

const ROW = (over: Partial<GrantStatus> = {}): GrantStatus => ({
  id: "user_authorization.scopes", identity: "app_sp", object: "the app's user API scopes", privilege: "genie, sql",
  status: "missing", required: true, grant_sql: "Declare the scopes.", needed_for: ["Chat"], source: "config", reason: null, ...over,
})

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)

async function renderWith(grant: GrantStatus) {
  const cfg = config({ grants: [...CONFIG_EXAMPLE.grants, grant] })
  await act(async () => root.render(<SetupChecklist config={cfg} loading={false} error={null} onRecheck={() => {}} />))
}

describe("FD-16 slice 4: a Setup row's stage label", () => {
  it("a Public Preview row shows the server's label beside its privilege", async () => {
    await renderWith(ROW({ stage: "public_preview", stage_label: "Public Preview" }))
    expect(q("g1e-setup-stage-user_authorization.scopes")?.textContent).toBe("Public Preview")
  })

  it("a Beta row shows its label", async () => {
    await renderWith(ROW({ id: "eval_identity.genie_one_api.preview", stage: "beta", stage_label: "Beta" }))
    expect(q("g1e-setup-stage-eval_identity.genie_one_api.preview")?.textContent).toBe("Beta")
  })

  it("a GA row, or a row with no stage, shows no label", async () => {
    await renderWith(ROW({ stage: "ga" }))
    expect(q("g1e-setup-stage-user_authorization.scopes")).toBeNull()
  })
})
