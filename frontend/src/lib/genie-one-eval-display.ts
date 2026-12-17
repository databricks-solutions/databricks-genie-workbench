/**
 * The display guard ("A display guard"): the one rule for what a person must never read on screen.
 * The quality gate (`v2/quality-gate.test.tsx`) runs it over every rendered v2 state, light and dark, and the walk
 * (`tests/e2e/g1e/browser/walk_slice_1.py`) runs its port over each step of the slice 1 walkthrough. The port's
 * patterns are pinned to `genie-one-eval-display.fixture.json`, generated from this table, by both sides' tests.
 *
 * Decisions (the table in `genie-one-eval-display.test.ts` holds the examples):
 * - an ID is a full UUID, a UUID prefix (8 hex, a dash, 4 hex, not followed by more of the same), or a bare run of 16 or
 *   more hex characters. A Genie space ID is 32 hex. The synthetic `c-feedfacecafe00a1` is an ID: 16 hex after a short prefix.
 * - 8 hex with no dash (`deadbeef`) is a word, not an ID.
 * - a long number is 10 or more digits in a run. Dates, percentages and 9-digit counts are numbers a person reads.
 * - a three-part path is `a.b.c` of word characters, bare or back-quoted. Two parts and e-mail addresses are not.
 * - raw SQL is an upper-case `SELECT ... FROM` or a lower-case `select <columns or *>, ... from`. Plain prose with
 *   "select ... from" (no comma or star after the verb) is words.
 * - markup is an HTML tag or an HTML comment. Prose with a space after `<` is words.
 * - a Genie step type is shown as words: "Query Result", "Knowledge snippet" (case-insensitive). Its plural is copy.
 * - a contradictory copy pair is two texts that must not share a screen (CONTRADICTORY_PAIRS).
 * Every rule reads one line at a time; a line is the text between newlines (the gate passes `textContent`, one line).
 */

/** A rule's name, as a person would name what they found, and the pattern that finds it. */
export type DisplayRule = readonly [name: string, pattern: RegExp]

// A digit run after "<digit>." is a number's fraction, never an ID (smoke W2): 0.7575757575757576 reads as a value.
export const DISPLAY_RULES: readonly DisplayRule[] = [
  ["a UUID", /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/i],
  ["a UUID prefix", /\b[0-9a-f]{8}-[0-9a-f]{4}(?![0-9a-f-])/i],
  ["a hex ID", /(?<![0-9]\.)\b[0-9a-f]{16,}\b/i],
  ["a Genie space ID", /(?<![0-9]\.)\b[0-9a-f]{32}\b/i],
  ["a long number", /(?<![0-9])(?<![0-9]\.)[0-9]{10,}(?![0-9])/],
  ["a three-part path", /\b[A-Za-z_][\w-]*\.[A-Za-z_][\w-]*\.[A-Za-z_][\w-]*\b/],
  ["a three-part path", /`[^`\s]+`\.`[^`\s]+`\.`[^`\s]+`/],
  ["markup", /<!--|-->|<\/?[a-zA-Z][^<>]*>/],
  ["raw SQL", /\bSELECT\b[^\n]{0,300}?\bFROM\b/],
  ["raw SQL", /\bselect\s+(\*|[\w.`]+\s*,)[^\n]{0,300}?\bfrom\b/i],
  ["a Genie step type", /\b(query result|knowledge snippet)\b/i],
]

/** Two texts that must not share a screen: the copy contradicts itself (parity P1s 5 and 7). Small and explicit. */
export const CONTRADICTORY_PAIRS: readonly (readonly [string, string])[] = [
  ["Setup needed", "Everything a run needs is in place"],
  ["Domains come later", "Finance"],
]

const CONTRADICTION = "contradictory copy"

/** Each thing a line of `text` shows that a rule names, as "rule: what was found"; every match, not only the first. */
export function displayProblems(text: string): string[] {
  const found = new Set<string>()
  for (const line of text.split("\n")) {
    for (const [name, pattern] of DISPLAY_RULES) {
      for (const hit of line.matchAll(new RegExp(pattern.source, `${pattern.flags}g`))) found.add(`${name}: ${hit[0]}`)
    }
  }
  for (const [a, b] of CONTRADICTORY_PAIRS) if (text.includes(a) && text.includes(b)) found.add(`${CONTRADICTION}: ${a} / ${b}`)
  return [...found]
}

/** The names of the rules `text` breaks, each once: what the fixture pins and the walk's report counts. */
export function displayRuleNames(text: string): string[] {
  return [...new Set(displayProblems(text).map((p) => p.slice(0, p.indexOf(": "))))]
}

/**
 * A label as the panel shows it, or null when it isn't words a person reads. Markup (HTML, an HTML comment) and raw SQL
 * are never shown, even when a label carries them (parity P1 1; openapi 1.21's RouteStage: no label is a step type, raw SQL,
 * markup or an ID).
 */
export function readableLabel(label: string): string | null {
  if (/<!--|-->|<\/?[a-zA-Z][^<>]*>/.test(label)) return null
  if (/\bSELECT\b|\bselect\b[\s\S]*\bfrom\b/.test(label)) return null
  return label
}

/** A ref kind named in words when its ref can't be shown (an ID); an unknown kind reads as an asset, never raw. */
const ASSET_KIND_WORDS: Readonly<Record<string, string>> = {
  genie_agent: "a Genie Agent",
  dashboard: "a dashboard",
  page: "a Page",
  snippet: "a snippet",
  missing_definition: "a missing definition",
}

/**
 * An asset as a person reads it, the one rule for every screen: a table, view or metric view by its name (the
 * last part of catalog.schema.name, never the path), and a catalog or schema by its own name; anything else by a known title when that title reads clean, else
 * by its kind in words; never a raw ID or path. A screen that lists several of one kind may number them.
 */
export function assetDisplayName(ref: string, kind: string | null | undefined, title?: string | null): string {
  return nameOf(ref, kind, title) ?? genericAssetWords(kind)
}

/** The generic term for an asset whose name isn't shown: its kind in words, "an asset" for an unknown kind. */
export function genericAssetWords(kind: string | null | undefined): string {
  return (kind != null && ASSET_KIND_WORDS[kind]) || "an asset"
}

/** An asset's name a person reads, or null when its ref can't be shown (a Genie Agent or dashboard with no title). */
function nameOf(ref: string, kind: string | null | undefined, title?: string | null): string | null {
  if (kind === "table" || kind === "view" || kind === "metric_view" || kind === "catalog" || kind === "schema") {
    return ref.slice(ref.lastIndexOf(".") + 1)
  }
  if (kind === "domain") return domainNameOrNull(ref, title)
  if (title && displayProblems(title).length === 0) return title
  return null
}

/**
 * A domain's tag key is its path (`Example Airline Commercial/Loyalty`); the Domains API's `name` is a
 * resource path (`domains/<id>`), never a name. These are the one rule for a domain's words on every screen.
 */
const domainSegmentsOf = (tagKey: string | null | undefined): string[] =>
  typeof tagKey === "string" ? tagKey.split("/").map((part) => part.trim()).filter((part) => part !== "") : []

/** A Domains API resource path, `domains/<id>`: never shown. */
export const isDomainResourcePath = (text: string | null | undefined): boolean =>
  typeof text === "string" && text.trim().toLowerCase().startsWith("domains/")

/** A domain's own name or null: its tag key's last segment, else a fallback (its subtitle) that reads clean. */
function domainNameOrNull(tagKey: string | null | undefined, fallback?: string | null): string | null {
  const segments = domainSegmentsOf(tagKey)
  if (segments.length > 0) return segments[segments.length - 1]
  const text = typeof fallback === "string" ? fallback.trim() : ""
  return text !== "" && !isDomainResourcePath(text) && displayProblems(text).length === 0 ? text : null
}

/** The words for a domain with no readable name: never its resource path or tag key. */
export const UNNAMED_DOMAIN_TEXT = "Unnamed domain"

/** A domain's own name ("Loyalty"): its tag key's last segment, else its subtitle, never the resource path. */
export function domainDisplayName(tagKey: string | null | undefined, subtitle?: string | null): string {
  return domainNameOrNull(tagKey, subtitle) ?? UNNAMED_DOMAIN_TEXT
}

/** A domain's full path for context ("Example Airline Commercial › Loyalty"); its name alone at the top level. */
export function domainPathText(tagKey: string | null | undefined, subtitle?: string | null): string {
  const segments = domainSegmentsOf(tagKey)
  return segments.length > 0 ? segments.join(" › ") : domainDisplayName(tagKey, subtitle)
}

/** Whether a domain's tag key is a path below another domain (`A/B`). */
export const isSubDomainKey = (tagKey: string | null | undefined): boolean => domainSegmentsOf(tagKey).length > 1

/**
 * A catalog.schema.name reference reads as its short name; the full reference is the hover. Any other text reads as
 * it is.
 */
export function shortReference(text: string): string {
  return /^[\w`-]+\.[\w`-]+\.[\w`-]+$/.test(text.trim()) ? text.trim().split(".").pop()!.replace(/`/g, "") : text
}

/**
 * A ref's key for matching it across the screens: its name without any kind prefix, with back-quotes
 * and case ignored. `table:finance.orders` and `finance.orders` are one key; so are a snippet's anchor and its footer.
 */
export function refNameKey(ref: string): string {
  const at = ref.indexOf(":")
  return (at >= 0 ? ref.slice(at + 1) : ref).replace(/`/g, "").trim().toLowerCase()
}

/**
 * An asset's chip (walk item 3): its name when it has one, else its kind alone, never the kind twice and never a raw ID.
 * `kindText` is the kind in words (the scope copy's assetKindText). With `withKind`, a named asset reads "Table orders"
 * (the review card); without, "orders" (a filter chip).
 */
export function assetChipText(ref: string, kind: string | null | undefined, kindText: string, options: { withKind?: boolean } = {}): string {
  const name = nameOf(ref, kind)
  if (name == null) return kindText
  return options.withKind ? `${kindText} ${name}` : name
}
