// @vitest-environment jsdom
/**
 * SU-1 (a): Setup's and the run's "Check group" is the shared Button, styled like the other
 * actions (the secondary variant, as Run in the benchmark list), not a bare browser button. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import { AskingGroupPicker } from "./AskingGroupPicker"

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

describe("SU-1 (a): Check group is the shared Button", () => {
  it("renders the Button's base and secondary variant classes, the same as the benchmark list's Run action", async () => {
    await act(async () => root.render(<AskingGroupPicker check={vi.fn()} />))
    const button = host.querySelector<HTMLButtonElement>("[data-testid='g1e-asking-group-check']")!
    expect(button.textContent).toBe("Check group")
    expect(button.className).toContain("rounded-lg")  // the Button primitive's base
    expect(button.className).toContain("bg-elevated")  // the secondary variant
    expect(button.className).toContain("h-8")  // size sm, as the benchmark list's Run
  })
})
