/**
 * The quality gate's accessibility rules (toward a "world-class UI"), checkable offline on a
 * rendered screen: every control has a name, every click handler sits on something a keyboard reaches, headings step
 * down one level at a time, no positive tabindex, every failure is announced, and a status chip carries words. Each
 * returns its findings as short strings, `rule: what`, so a screen's test pins exactly what it finds. `quality-gate.test`
 * runs them over the screen list; contrast is checked on the theme tokens (`a11y-contrast.test.ts`).
 */

const CONTROLS = "button, a[href], input:not([type=hidden]), select, textarea, summary, [role=button], [role=tab], [role=link], [role=menuitem], [role=checkbox], [role=radio], [role=switch]"
const FOCUSABLE_TAGS = new Set(["BUTTON", "A", "INPUT", "SELECT", "TEXTAREA", "SUMMARY", "LABEL", "OPTION", "DETAILS"])
const LIVE = "[role=alert], [role=status], [role=log], [aria-live], [role=alertdialog]"

/** Visible text of `el`, its aria-hidden parts left out. */
function textOf(el: Element): string {
  const clone = el.cloneNode(true) as Element
  clone.querySelectorAll("[aria-hidden=true], [aria-hidden='']").forEach((n) => n.remove())
  return (clone.textContent ?? "").replace(/\s+/g, " ").trim()
}

/** The accessible name, by the parts the screens use: aria-labelledby, aria-label, a label, the text, the title. */
export function accessibleName(el: Element): string {
  const by = el.getAttribute("aria-labelledby")
  if (by) {
    const text = by.split(/\s+/).map((id) => el.ownerDocument.getElementById(id)).filter(Boolean).map((n) => textOf(n!)).join(" ").trim()
    if (text) return text
  }
  const label = el.getAttribute("aria-label")?.trim()
  if (label) return label
  if (el instanceof HTMLInputElement || el instanceof HTMLSelectElement || el instanceof HTMLTextAreaElement) {
    const id = el.id
    const forLabel = id ? [...el.ownerDocument.querySelectorAll("label[for]")].find((l) => l.getAttribute("for") === id) ?? null : null
    const wrap = el.closest("label")
    const text = [forLabel, wrap].filter(Boolean).map((n) => textOf(n!)).join(" ").trim()
    if (text) return text
    return el.getAttribute("title")?.trim() ?? ""
  }
  return textOf(el) || el.getAttribute("title")?.trim() || ""
}

const shortOf = (el: Element) => `${el.tagName.toLowerCase()}${el.getAttribute("data-testid") ? `[${el.getAttribute("data-testid")}]` : ""}`

/** A control a person can't name: an icon-only button, an unlabelled field. */
export function unnamedControls(root: ParentNode): string[] {
  return [...root.querySelectorAll(CONTROLS)].filter((el) => !el.closest("[aria-hidden=true]") && accessibleName(el) === "")
    .map((el) => `no name: ${shortOf(el)}`)
}

/** React's props on a DOM node (the `__reactProps$…` key React keeps on each element it renders). */
function reactProps(el: Element): Record<string, unknown> | null {
  const key = Object.keys(el).find((k) => k.startsWith("__reactProps$"))
  return key ? (el as unknown as Record<string, Record<string, unknown>>)[key] : null
}

/** A click handler on an element the keyboard never reaches (no button, link, field or tabindex). */
export function clickOnlyByMouse(root: ParentNode): string[] {
  return [...root.querySelectorAll("*")].filter((el) => {
    const props = reactProps(el)
    if (props == null || typeof props.onClick !== "function") return false
    if (FOCUSABLE_TAGS.has(el.tagName) || el.hasAttribute("tabindex")) return false
    // A backdrop closes what Escape closes too; it's hidden from assistive tech on purpose.
    if (el.getAttribute("aria-hidden") === "true") return false
    return true
  }).map((el) => `click by mouse only: ${shortOf(el)} "${textOf(el).slice(0, 40)}"`)
}

/** A heading that skips a level going down (h2 then h4). The first may be any level: the shell sits in the app's page. */
export function headingSkips(root: ParentNode): string[] {
  const levels = [...root.querySelectorAll("h1, h2, h3, h4, h5, h6, [role=heading]")]
    .filter((h) => !h.closest("[aria-hidden=true]"))
    .map((h) => ({ level: h.getAttribute("aria-level") ? Number(h.getAttribute("aria-level")) : Number(h.tagName.slice(1)), text: textOf(h).slice(0, 40) }))
  const out: string[] = []
  for (let i = 1; i < levels.length; i++) {
    if (levels[i].level > levels[i - 1].level + 1) out.push(`heading skips h${levels[i - 1].level} to h${levels[i].level}: "${levels[i].text}"`)
  }
  return out
}

/** A positive tabindex: it reorders the keyboard's path away from the reading order. */
export function positiveTabindex(root: ParentNode): string[] {
  return [...root.querySelectorAll("[tabindex]")].filter((el) => Number(el.getAttribute("tabindex")) > 0).map((el) => `positive tabindex: ${shortOf(el)}`)
}

/** A failure a screen reader isn't told about: a "Couldn't …" line outside any live region or alert. */
export function unannouncedFailures(root: ParentNode): string[] {
  const out: string[] = []
  const doc = (root as Node).ownerDocument ?? (root as Document)
  const walker = doc.createTreeWalker(root as Node, NodeFilter.SHOW_TEXT)
  const seen = new Set<Element>()
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    const text = n.textContent?.trim() ?? ""
    if (!/^Couldn't\b/.test(text)) continue
    const el = n.parentElement
    if (el == null || seen.has(el) || el.closest(LIVE) || el.closest("[aria-hidden=true]")) continue
    seen.add(el)
    out.push(`failure not announced: "${text.slice(0, 50)}"`)
  }
  return out
}

/** A status chip shown by colour alone: a pill with no words and no name. */
export function colourOnlyStatus(root: ParentNode): string[] {
  return [...root.querySelectorAll("[data-tone], [data-verdict], [data-status-pill]")]
    .filter((el) => accessibleName(el) === "" && !el.closest("[aria-hidden=true]"))
    .map((el) => `colour only: ${shortOf(el)}`)
}

/** Every rule's findings on `root`. */
export function a11yFindings(root: ParentNode): string[] {
  return [...unnamedControls(root), ...clickOnlyByMouse(root), ...headingSkips(root), ...positiveTabindex(root),
    ...unannouncedFailures(root), ...colourOnlyStatus(root)]
}
