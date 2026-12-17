// @vitest-environment jsdom
/**
 * Genie One Eval's loading state paints with the page, before
 * the app's script has downloaded, so its skeleton shows within a second on dev. React's first
 * render replaces it.
 */
import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import { act } from "react"
import { createRoot } from "react-dom/client"
import { afterEach, describe, expect, it } from "vitest"

const html = readFileSync(resolve(__dirname, "../index.html"), "utf8")
const boot = /<script id="g1e-boot">([\s\S]*?)<\/script>/.exec(html)

function bootAt(search: string): HTMLElement {
  window.history.replaceState({}, "", `/${search}`)
  document.body.innerHTML = '<div id="root"></div>'
  new Function(boot![1])()
  return document.getElementById("root")!
}

afterEach(() => {
  document.body.innerHTML = ""
  window.history.replaceState({}, "", "/")
})

describe("wi_ux2_10 the boot skeleton", () => {
  it("runs after the root and before the app's script", () => {
    expect(boot).not.toBeNull()
    expect(html.indexOf('<div id="root"></div>')).toBeLessThan(boot!.index)
    expect(boot!.index).toBeLessThan(html.indexOf('<script type="module"'))
  })

  it("paints a busy skeleton on Genie One Eval's view", () => {
    const root = bootAt("?view=genie-one-eval&run=r1&tab=overview")

    const skeleton = root.querySelector('[data-testid="g1e-boot"]')
    expect(skeleton).not.toBeNull()
    expect(skeleton!.getAttribute("aria-busy")).toBe("true")
    expect(skeleton!.getAttribute("role")).toBe("status")
    expect(skeleton!.textContent).toContain("Loading")
    expect(root.querySelectorAll(".animate-pulse").length).toBeGreaterThan(0)
  })

  it("leaves every other view's root empty", () => {
    for (const search of ["", "?view=spaces", "?view=genie-one-evaluation", "?x=view%3Dgenie-one-eval"]) {
      expect(bootAt(search).innerHTML).toBe("")
    }
  })

  it("is replaced by React's first render", async () => {
    const root = bootAt("?view=genie-one-eval")
    const reactRoot = createRoot(root)

    await act(async () => reactRoot.render(<p data-testid="app">app</p>))

    expect(root.querySelector('[data-testid="g1e-boot"]')).toBeNull()
    expect(root.querySelector('[data-testid="app"]')).not.toBeNull()
    act(() => reactRoot.unmount())
  })
})
