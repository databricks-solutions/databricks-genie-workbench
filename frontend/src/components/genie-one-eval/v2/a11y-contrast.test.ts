/**
 * The text tokens meet WCAG AA (4.5:1 for normal text) on every background token, in the light theme and
 * the dark one, read from the app's own `index.css` (`:root` and `.dark`). The screens take every text colour from
 * these tokens (the quality gate's Visual rules), so the tokens passing is the screens' text passing. Tinted panels
 * (a status's own background at 5 to 10% over a surface) aren't tokens; they're listed for design in the lane's report.
 */
import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"

const CSS = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "../../../index.css"), "utf8")

/** The `--name: #hex` declarations of the first block whose selector is exactly `selector`. */
function tokens(selector: string): Record<string, string> {
  const at = CSS.search(new RegExp(`(^|\\n)${selector.replace(".", "\\.")}\\s*\\{`))
  if (at < 0) throw new Error(`no ${selector} block`)
  const body = CSS.slice(at, CSS.indexOf("}", at))
  return Object.fromEntries([...body.matchAll(/--([a-z-]+):\s*(#[0-9A-Fa-f]{6})\b/g)].map((m) => [m[1], m[2]]))
}
const THEME = tokens("@theme") // the palette: --color-accent, --color-accent-light

function luminance(hex: string): number {
  const [r, g, b] = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255)
    .map((c) => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4))
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}
export function contrast(a: string, b: string): number {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x)
  return (hi + 0.05) / (lo + 0.05)
}

const TEXT = ["text-primary", "text-secondary", "text-muted", "success-foreground", "warning-foreground", "danger-foreground", "info-foreground"]
const BACKGROUNDS = ["bg-primary", "bg-surface", "bg-elevated", "bg-sunken"]

describe("Q27f every keyboard-reachable control in Screens shows where focus is", () => {
  const SHELL = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "shell/Shell.tsx"), "utf8")

  it("Q27f the stylesheet gives the Screens' native controls a visible focus ring, scoped to the Screens' shell", () => {
    const rule = CSS.match(/\[data-g1e-screens\]\s*:where\(([^)]*)\):focus-visible\s*\{([^}]*)\}/)
    expect(rule, "a [data-g1e-screens] :where(…):focus-visible rule").not.toBeNull()
    const [, selectors, body] = rule!
    for (const control of ["button", "a[href]", "input", "select", "textarea", "summary", "[tabindex]"]) expect(selectors).toContain(control)
    expect(body).toMatch(/outline:\s*2px solid var\(--accent-current\)/)
    expect(body).toMatch(/outline-offset:\s*2px/)
  })

  it("Q27f the Screens' shell carries the scope the rule reads", () => {
    expect(SHELL).toMatch(/data-g1e-screens/)
  })
})

describe("Q27f text tokens meet WCAG AA on every background, light and dark", () => {
  it("Q27f the contrast sum is WCAG's (white on black 21, a colour on itself 1)", () => {
    expect(contrast("#FFFFFF", "#000000")).toBeCloseTo(21, 5)
    expect(contrast("#64748B", "#64748B")).toBe(1)
    expect(contrast("#767676", "#FFFFFF")).toBeCloseTo(4.54, 2)
  })

  for (const [theme, selector, accent] of [["light", ":root", "color-accent"], ["dark", ".dark", "color-accent-light"]] as const) {
    it(`Q27f ${theme}: every text token and the accent are at least 4.5:1 on every background`, () => {
      const t = tokens(selector)
      const colours = { ...Object.fromEntries(TEXT.map((k) => [k, t[k]])), accent: THEME[accent] }
      const failing: string[] = []
      for (const [name, colour] of Object.entries(colours)) {
        expect(colour, `${theme} ${name}`).toMatch(/^#[0-9A-Fa-f]{6}$/)
        for (const bg of BACKGROUNDS) {
          const ratio = contrast(colour, t[bg])
          if (ratio < 4.5) failing.push(`${name} on ${bg}: ${ratio.toFixed(2)}`)
        }
      }
      expect(failing).toEqual([])
    })
  }
})
