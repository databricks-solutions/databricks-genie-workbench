/**
 * Genie One's answer ends with source blocks, `<a id="source-<id>"></a> **Source N: <name>**` and then the
 * `<TYPE>: <ref>` line (or "This source is unavailable in this response."), the blocks observation 1.22's
 * parse_citations reads. The renderer shows no raw HTML, so this takes the blocks out of the answer's text and hands
 * them back as a footer's entries: each source by its name and kind in words, never its type code or its ID.
 * the type line is the first one before the next anchor, with
 * other lines and blank lines before it; headings are read with markdown escapes undone; and an inline
 * `:citation[<kind>.<id>]` directive becomes a link to its footer entry, never raw text.
 * Genie One's real block for a knowledge snippet has no type
 * line, only "Source N: Knowledge snippet" and the snippet's text: it is a snippet, its text kept for its footer entry
 * and never left in the body. A block the answer's own link (or its `conversation` citation) shows is an earlier
 * Genie One conversation is "Earlier conversation". Each entry is numbered from 1 in footer order, and a directive's
 * link reads that same number.
 */

/** Walk 3 L3-21: the in-page link a "Query Result" label becomes, drawn as a chip that opens the repeat's result. */
export const QUERY_RESULT_HREF = "#g1e-query-result"

// Genie One's citation label for a query-result source, with no link, standing where a sentence ended (after its
// closing punctuation, or at a line's start) and followed by the line's end (dev run 5bfde345's stored answer) or by a
// citation, a link or a :citation directive (Chat on dev, lane Q27i: "… filings. Query Result [dev …](#source-…)").
const QUERY_RESULT_LABEL = /(^|[.!?:;)\]*%][ \t]+)Query Result(?=[ \t]*$|[ \t]+(?:\[|:citation\[))/gm

/**
 * Walk 3 L3-21: each "Query Result" label as a link to QUERY_RESULT_HREF when the screen has a result to open, else
 * dropped; never prose. The same words inside a sentence are left alone.
 */
export function queryResultLabels(text: string, linkable: boolean): string {
  return text.replace(QUERY_RESULT_LABEL, (_, before: string) =>
    (linkable ? `${before}[Query Result](${QUERY_RESULT_HREF})` : before.trimEnd()))
}

export interface AnswerSource {
  /** The anchor id, `source-<id>`: an in-answer `#source-<id>` link jumps to it. */
  id: string
  /** The entry's place in the footer, from 1; a directive's link reads "Source <n>". */
  n: number
  /** The heading's name; "" for a directive no block names (the kind stands as its name). */
  name: string
  /** The kind in words, or null when the answer says the source is unavailable (or names a type we don't know). */
  kind: string | null
  /** The citation kind (observation's) and ref the entry is, so a caller holding the answer's citations can
   *  link it; null when unknown. */
  citationKind: string | null
  ref: string | null
  /** A knowledge snippet's own text, from its block, for the footer (shown collapsed); else null. */
  text: string | null
}

/** The kind in words of an earlier Genie One conversation (Run detail's flag). */
export const EARLIER_CONVERSATION_TEXT = "Earlier conversation"

/** What the parse may read beside the text: the workspace's host and the answer's citations. */
export interface SourceContext {
  workspaceHost?: string | null
  citations?: readonly { kind: string; ref: string; label?: string | null }[]
}

/** a source Genie One gave nothing for, never "not available". */
export const UNOPENED_SOURCE_TEXT = "a Genie One source we couldn't open"

const ANCHOR = /<a\s+id=["'](source-[^"']+)["']\s*>\s*<\/a>/gi
const HEADING = /^\s*(?:\*\*)?\s*Source\s+(\d+)\s*:\s*([^\n]*?)\s*(?:\*\*)?[ \t]*$/i
const TYPE_LINE = /^([A-Za-z_]+)\s*:\s*(\S+)\s*$/
const MD_ESCAPE = /\\([\\`*_{}[\]()#+\-.!|<>~])/g
const DIRECTIVE = /:citation\[([A-Za-z_]+)\.([^\]\s]+)\]/g
// A "Knowledge snippet" heading (observation 1.26); a markdown link; an earlier conversation's thread path.
const SNIPPET_HEADING = /^knowledge\s+snippet$/i
// Lane Q27i (3 L3-36): a link's text may hold balanced brackets, one level deep (CommonMark; observation's _LINK).
const LINK = /\[((?:[^[\]]|\[[^[\]]*\])*)\]\(\s*([^()\s]+)\s*\)/g
const THREAD = /^\/one\/chat\/threads\/([^/]+)\/?$/

/** The Genie One API's citation asset types, in words (observation 1.22 maps them to kinds). */
const KIND_WORDS: Readonly<Record<string, string>> = {
  GENIE_SPACE: "Genie Agent", TABLE: "Table", METRIC_VIEW: "Metric view", VIEW: "View", DASHBOARD: "Dashboard", WEB: "Web page",
  KNOWLEDGE_PAGE: "Page",
  // Genie One's Pages and knowledge snippets.
  PAGE: "Page", KNOWLEDGE_SNIPPET: "Knowledge snippet", SNIPPET: "Knowledge snippet",
}
/** A knowledge snippet in words, as the Sources list names it: READ names a cited snippet the same way. */
export const KNOWLEDGE_SNIPPET_TEXT = KIND_WORDS.KNOWLEDGE_SNIPPET
/** Each type's citation kind (observation 1.22's mapping), for a caller's link. */
const TYPE_KINDS: Readonly<Record<string, string>> = {
  GENIE_SPACE: "agent", TABLE: "table_or_metric_view", METRIC_VIEW: "table_or_metric_view", VIEW: "table_or_metric_view",
  DASHBOARD: "dashboard", WEB: "web", KNOWLEDGE_PAGE: "page", PAGE: "page", KNOWLEDGE_SNIPPET: "snippet", SNIPPET: "snippet",
}
/** A :citation directive's kinds, in words (observation 1.23: knowledge_page is a page; lane B25: snippets). */
const DIRECTIVE_WORDS: Readonly<Record<string, string>> = {
  knowledge_page: "Page", knowledge_snippet: "Knowledge snippet", snippet: "Knowledge snippet",
}
const DIRECTIVE_KINDS: Readonly<Record<string, string>> = { knowledge_page: "page", knowledge_snippet: "snippet", snippet: "snippet" }

const unescape = (text: string) => text.replace(MD_ESCAPE, "$1")

/**
 * W29 a plain number in a result table, read as a figure: the locale's thousands separator, no
 * exponent for a magnitude under 1e15 (3.02467891E8 reads 302,467,891), trailing zeros dropped. Null for anything else,
 * and for a number too large or too small to read as one; the raw value stays in the cell's title.
 */
/**
 * A binary float's noise (14082128.780000001, from a sum of doubles) reads as the decimal it stands for: the
 * 15-significant-digit form, when the value sits within a few units in the last place of it. Any other value, a real
 * one with its digits, is returned as it is.
 */
export function trimFloatNoise(n: number): number {
  if (!Number.isFinite(n) || n === 0) return n
  const decimal = Number(n.toPrecision(15))
  return Math.abs(n - decimal) <= 4 * Number.EPSILON * Math.abs(n) ? decimal : n
}

export function readableNumber(text: string): string | null {
  const t = text.trim()
  if (!/^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(t)) return null
  const n = trimFloatNoise(Number(t))
  if (!Number.isFinite(n) || Math.abs(n) >= 1e15 || (n !== 0 && Math.abs(n) < 1e-10)) return null
  return n.toLocaleString(undefined, { maximumFractionDigits: 10 })
}

/** Markdown's text as the plain words it stands for, for a line Chat shows as plain text: its escapes undone
 * ("rtpa\_catalog" reads "rtpa_catalog"), its code and bold marks dropped. Never for Markdown that is rendered. */
export function plainText(markdown: string): string {
  return unescape(markdown).replace(/`+/g, "").replace(/\*\*/g, "")
}

const TABLE_RULE = /^\|?\s*:?-{3,}:?\s*(\|\s*:?-{3,}:?\s*)*\|?$/
const TABLE_ROW = /^\|.*\|$/
const HEADING_MARK = /^#{1,6}\s+/
const LIST_MARK = /^(?:[-*+]|\d+[.)])\s+/
const QUOTE_MARK = /^>\s?/

/** One line's inline Markdown as its words: images and links by their text, emphasis and code marks dropped. */
function inlineWords(line: string): string {
  const text = line
    .replace(/<[^>]+>/g, "")
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/\[([^\]]+)\]\([^)]*\)/g, "$1")
    .replace(/~~|__/g, "")
    .replace(/(^|[^\w*])\*(?!\s)([^*\n]+?)\*(?!\w)/g, "$1$2")
  return plainText(text).replace(/\s+/g, " ").trim()
}

/**
 * W10 an expected answer (Genie One's Markdown, kept) as a one-line plain p, for a table's
 * cell: its source blocks and "Query Result" labels out, headings, list marks, table rules and emphasis dropped, a
 * table's row as its cells ("North, 2.1"), each heading, list item, row and paragraph joined by " · ". Where the
 * question opens, the answer is rendered in full (Markdown); never its source.
 */
export function answerPreviewText(markdown: string): string {
  const body = queryResultLabels(splitSources(markdown).body, false)
  const parts: string[] = []
  let paragraph: string[] = []
  const endParagraph = () => {
    if (paragraph.length) parts.push(paragraph.join(" "))
    paragraph = []
  }
  for (const raw of body.split("\n")) {
    const line = raw.trim()
    if (line === "" || TABLE_RULE.test(line)) { endParagraph(); continue }
    if (TABLE_ROW.test(line)) {
      endParagraph()
      const cells = line.slice(1, -1).split("|").map(inlineWords).filter((c) => c !== "")
      if (cells.length) parts.push(cells.join(", "))
      continue
    }
    const block = HEADING_MARK.test(line) || LIST_MARK.test(line)
    const words = inlineWords(line.replace(HEADING_MARK, "").replace(LIST_MARK, "").replace(QUOTE_MARK, ""))
    if (words === "") continue
    if (block) { endParagraph(); parts.push(words) } else paragraph.push(words)
  }
  endParagraph()
  return parts.join(" · ")
}

/** Whether the answer holds Markdown its plain preview leaves out, so it is worth opening rendered. */
export function answerHasMarkdown(markdown: string): boolean {
  return answerPreviewText(markdown) !== markdown.replace(/\s+/g, " ").trim()
}

interface Block { start: number; end: number; source: AnswerSource; ref: string | null; keep: string }

/** Each source block: its span in the text, its entry, its ref, and any line of the answer's own it must keep. */
function blocksOf(text: string): Block[] {
  const anchors = [...text.matchAll(ANCHOR)]
  const out: Block[] = []
  anchors.forEach((a, i) => {
    const start = a.index!
    const limit = i + 1 < anchors.length ? anchors[i + 1].index! : text.length
    const after = start + a[0].length
    const lines = text.slice(after, limit).split("\n")
    // The heading: on the anchor's own line, or the next non-empty one.
    let at = 0
    if (lines[0].trim() === "") at = lines.findIndex((l, j) => j > 0 && l.trim() !== "")
    const heading = at >= 0 ? HEADING.exec(lines[at] ?? "") : null
    if (heading == null) return
    const rest = lines.slice(at + 1)
    const name = unescape(heading[2].trim())
    let typeAt = rest.findIndex((l) => TYPE_LINE.test(unescape(l.trim())))
    // Under a "Knowledge snippet" heading, a line of the snippet's text that looks like a type line
    // names no type we know; only a known type makes the block typed (observation 1.26, as the backend reads it).
    const snippetHeading = SNIPPET_HEADING.test(name)
    if (snippetHeading && typeAt >= 0 && !(TYPE_LINE.exec(unescape(rest[typeAt].trim()))![1].toUpperCase() in KIND_WORDS)) {
      typeAt = -1
    }
    let consumed: number
    let kind: string | null = null
    let ref: string | null = null
    let citationKind: string | null = null
    let keep = ""
    let snippetText: string | null = null
    if (typeAt < 0 && snippetHeading) {
      // The snippet's text: its one paragraph, from the first non-empty line to the next blank one; never the body's.
      const first = rest.findIndex((l) => l.trim() !== "")
      let last = first
      while (first >= 0 && last + 1 < rest.length && rest[last + 1].trim() !== "") last += 1
      consumed = first >= 0 ? last + 1 : rest.length
      snippetText = first >= 0 ? rest.slice(first, last + 1).map((l) => l.trim()).join("\n") : null
      kind = KIND_WORDS.KNOWLEDGE_SNIPPET
      citationKind = "snippet"
      ref = a[1].replace(/^source-/i, "")
    } else if (typeAt >= 0) {
      const m = TYPE_LINE.exec(unescape(rest[typeAt].trim()))!
      kind = KIND_WORDS[m[1].toUpperCase()] ?? null
      citationKind = TYPE_KINDS[m[1].toUpperCase()] ?? null
      ref = m[2]
      consumed = typeAt + 1
    } else {
      // No type line: the first non-empty line is the unavailable notice, or the answer's own text, kept.
      const first = rest.findIndex((l) => l.trim() !== "")
      consumed = first + 1
      if (first >= 0 && !/unavailable/i.test(rest[first])) keep = rest[first]
    }
    const used = lines.slice(0, at + 1 + consumed).join("\n").length
    out.push({ start, end: Math.min(after + used, limit), ref, keep,
      source: { id: a[1], n: out.length + 1, name, kind, citationKind, ref, text: snippetText } })
  })
  return out
}

/** The thread ID of a link to an earlier Genie One conversation (observation 1.4's form, a thread with no
 *  `#embed-query_` item), on the workspace's own host or with no host; else null. */
function threadOf(url: string, workspaceHost: string | null | undefined): string | null {
  let parsed: URL
  try {
    parsed = new URL(url, "https://relative.invalid")
  } catch {
    return null
  }
  const relative = parsed.host === "relative.invalid"
  if (!relative && (workspaceHost == null || parsed.host.toLowerCase() !== workspaceHost.toLowerCase())) return null
  if (relative && !url.startsWith("/")) return null
  if (parsed.hash.startsWith("#embed-query_")) return null
  const m = THREAD.exec(decodeURIComponent(parsed.pathname))
  return m ? m[1] : null
}

const same = (a: string, b: string) => a.trim().toLowerCase() === b.trim().toLowerCase()

/** An unopened block that the answer shows is an earlier conversation, as one: by a link in the answer
 *  with the block's name to a Genie One thread, or by the answer's `conversation` citation with that name. Nothing
 *  else names it so: a block nothing places stays a source we couldn't open. */
function markConversations(blocks: Block[], text: string, context: SourceContext): void {
  const links = [...text.matchAll(LINK)].map((m) => ({ label: unescape(m[1]), url: m[2] }))
  for (const b of blocks) {
    const s = b.source
    if (s.kind != null || s.name === "") continue
    const linked = links.map((l) => (same(l.label, s.name) ? threadOf(l.url, context.workspaceHost) : null)).find((t) => t != null)
    const cited = context.citations?.find((c) => c.kind === "conversation" && c.label != null && same(c.label, s.name))?.ref
    const thread = linked ?? cited ?? null
    if (thread == null) continue
    Object.assign(s, { kind: EARLIER_CONVERSATION_TEXT, citationKind: "conversation", ref: thread })
  }
}

// Lane Q27i (3 L3-36, dev's raw shape): Genie One links only a bracketed name's tag, its first "]" closing the
// link text: "[[dev team](#source-x) Airline Commercial Revenue]". Read as the one link it means, "[dev team] Airline
// Commercial Revenue", to source x.
const CUT_LINK = /\[\[([^[\]\n]+)\]\((#source-[^()\s]+)\)([^[\]\n]*)\]/g
const escapeLabel = (text: string) => text.replace(/([\\[\]])/g, "\\$1")
// The kinds a source is named by its title (api 1.150 Citation.label: the title read by the ref, never Genie One's cut text).
const TITLED_KINDS = new Set(["agent", "dashboard"])

/** The answer's text without its source blocks or any stray source anchor, and the blocks as footer entries. */
export function splitSources(raw: string, context: SourceContext = {}): { body: string; sources: AnswerSource[] } {
  const text = raw.replace(CUT_LINK, (_all, tag: string, href: string, rest: string) => `[${escapeLabel(`[${tag}]${rest}`)}](${href})`)
  const blocks = blocksOf(text)
  // Lane Q27i (3 L3-36): an agent or dashboard is named by its citation's label, the backend's title read by its
  // ref, before the block's own heading, which Genie One cuts at the first "]".
  const titled = new Map<string, string>()
  for (const b of blocks) {
    const s = b.source
    if (s.citationKind == null || !TITLED_KINDS.has(s.citationKind) || s.ref == null) continue
    const ref = s.ref.toLowerCase()
    const title = context.citations?.find((c) => c.kind === s.citationKind && c.ref.toLowerCase() === ref)?.label?.trim()
    if (title) {
      // The footer's name is plain text; the link's label is Markdown, so it keeps the title as it is.
      s.name = plainText(title)
      titled.set(`#${s.id}`, title)
    }
  }
  markConversations(blocks, text, context)
  let body = ""
  let from = 0
  for (const b of blocks) {
    body += `${text.slice(from, b.start)}\n${b.keep ? `${b.keep}\n` : ""}`
    from = b.end
  }
  body += text.slice(from)
  const sources = blocks.map((b) => b.source)
  // Each directive: a link to the block that names its id, else to an entry of its own after the blocks, numbered on
  // from the blocks (one number per entry, from 1).
  let next = sources.length
  const own = new Map<string, AnswerSource>()
  body = body.replace(DIRECTIVE, (_all, kind: string, ident: string) => {
    const named = blocks.find((b) => b.ref != null && b.ref.toLowerCase() === ident.toLowerCase())?.source
    let entry = named ?? own.get(`${kind}.${ident}`.toLowerCase())
    if (entry == null) {
      next += 1
      entry = { id: `source-citation-${next}`, n: next, name: "", kind: DIRECTIVE_WORDS[kind.toLowerCase()] ?? null,
        citationKind: DIRECTIVE_KINDS[kind.toLowerCase()] ?? null, ref: ident, text: null }
      own.set(`${kind}.${ident}`.toLowerCase(), entry)
      sources.push(entry)
    }
    return `[Source ${entry.n}](#${entry.id})`
  })
  body = body.replace(ANCHOR, "")
  // Lane Q27i (3 L3-36): a link to a titled source reads its title, never Genie One's cut words.
  if (titled.size > 0) {
    body = body.replace(LINK, (all, _label: string, url: string) => (titled.has(url) ? `[${escapeLabel(titled.get(url)!)}](${url})` : all))
  }
  return { body: body.replace(/\n{3,}/g, "\n\n").trimEnd(), sources }
}
