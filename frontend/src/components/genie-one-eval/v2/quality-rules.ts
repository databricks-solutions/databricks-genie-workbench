/**
 * The quality gate's offline rules (10.2; ADR-058's words), one copy for every
 * v2 screen's test: `quality-gate.test.tsx` runs them over the screen list, and a screen's own test may too.
 */
const SOURCES = import.meta.glob(["../../../types/index.ts", "../../../lib/genie-one-eval*.ts", "!../../../lib/*.test.ts"], { query: "?raw", import: "default", eager: true }) as Record<string, string>

/** Code by design: SQL to copy (`data-code`) and asset names (`code`). An unmarked `pre` is read like any text. */
const CODE = "code, [data-code]"

/** The words a person reads: each text node and accessible name, code by design left out. */
export function screenText(el: HTMLElement): string {
  const clone = el.cloneNode(true) as HTMLElement
  clone.querySelectorAll(`${CODE}, script, style`).forEach((n) => n.remove())
  const parts: string[] = []
  const walker = document.createTreeWalker(clone, NodeFilter.SHOW_TEXT)
  for (let n = walker.nextNode(); n; n = walker.nextNode()) if (n.textContent?.trim()) parts.push(n.textContent.trim())
  for (const e of clone.querySelectorAll("[aria-label], [title], [placeholder]")) {
    for (const a of ["aria-label", "title", "placeholder"]) { const v = e.getAttribute(a); if (v) parts.push(v) }
  }
  return parts.join("\n")
}

/**
 * The API's own words, a check, reason, state or lever shown as code: the snake_case literals of the type
 * mirrors, and the literals and keys of the label maps that turn them into words (reasons are plain strings
 * in the types, so only the maps list them).
 */
const API_WORDS: ReadonlySet<string> = new Set(Object.values(SOURCES).flatMap((text) =>
  [...text.matchAll(/"([a-z][a-z0-9]*(?:_[a-z0-9]+)+)"|\b([a-z][a-z0-9]*(?:_[a-z0-9]+)+)\s*:/g)].map((m) => m[1] ?? m[2])))

/** ADR-044's words as levels; Unity Catalog's governed tags are a product name, not a level. */
// "Draft" as the retired answer-key level is the phrase "Draft key(s)", or the level's name as a quoted value
// ("Draft"). The word "draft" in prose is the Chat face's own word for its editable set, so
// the rule doesn't match it. The quoted form is case-insensitive with the rest of the rule: a quoted "draft" is flagged.
// "Routing" as the retired level is the phrase "Routing key(s)" (or a Routing level or strength). Routing alone is the
// miss path's third step (package/diagnosis.yaml steps) and the routing layer's name, so the
// rule doesn't match it.
export const OLD_WORDS = /\bgoverned\b(?!\s+tags?\b)|\b(trusted|corroborated)\b|\brouting\s+(keys?|level|strength)\b|\bdraft keys?\b|["']draft["']/i

export const RULES: readonly [string, (line: string) => boolean][] = [
  ["an ID", (l) => /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b|\b[0-9a-f]{16,}\b/i.test(l)],
  ["JSON", (l) => /[{[]\s*"[^"]+"\s*:/.test(l)],
  ["Markdown source", (l) => /^\s*#{1,6}\s|\*\*[^*\n]+\*\*|\[[^\]\n]+\]\([^)\n]+\)|```/.test(l)],
  ["HTML", (l) => /<\/?[a-z][a-z0-9-]*(\s[^>]*)?>/i.test(l)],
  ["a placeholder", (l) => /\{[A-Za-z_][\w.]*\}|\$\{|\bundefined\b|\bnull\b|\bNaN\b|\[object Object\]|\bTODO\b|\blorem\b/i.test(l)],
  ["raw code", (l) => (l.match(/\b[a-z][a-z0-9]*(?:_[a-z0-9]+)+\b/g) ?? []).some((w) => API_WORDS.has(w))],
  ["an old answer-key word", (l) => OLD_WORDS.test(l)],
]

/** Each rule a line of `text` breaks, once per rule and line. */
export function findings(text: string): string[] {
  return [...new Set(text.split("\n").flatMap((line) => RULES.filter(([, hit]) => hit(line)).map(([rule]) => `${rule}: ${line.slice(0, 120)}`)))]
}

/** The shared Button's filled default: the screen's primary actions. */
export const primaries = (root: ParentNode = document.body) =>
  [...root.querySelectorAll("button.gradient-accent, a.gradient-accent")].map((b) => b.textContent?.trim() ?? "")
