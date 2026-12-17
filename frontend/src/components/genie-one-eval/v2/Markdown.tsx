/**
 * Markdown from Genie One or the engine, rendered, never shown as its source
 * No raw HTML is rendered; links open in a new tab; a table
 * scrolls in its own box, and a long token wraps, so neither widens the page.
 * An answer's source blocks (`<a id="source-…"></a> **Source N: …**`) are
 * taken out of the text and shown as a sources footer, each by its name and kind;
 * a link to one (`#source-…`) stays in the page and jumps to it. a
 * `:citation[…]` directive is such a link too, to its own footer entry. One renderer for
 * Screens and Chat (the live card and the run's answers import it).
 */
import { memo, useLayoutEffect, useMemo, useRef, useState, type ComponentPropsWithoutRef, type ReactNode } from "react"
import ReactMarkdown from "react-markdown"
import type { Components } from "react-markdown"
import remarkGfm from "remark-gfm"
import { cn } from "@/lib/utils"
import { citationLink } from "@/lib/safe-href"
import { isYearColumn } from "@/lib/genie-one-eval-questions"
import { QUERY_RESULT_HREF, UNOPENED_SOURCE_TEXT, queryResultLabels, readableNumber, splitSources, type AnswerSource } from "./markdown-sources"
import { RADIUS, TYPE } from "./shell/visual-tokens"

const link = ({ href, children }: { href?: string; children?: ReactNode }) => (href?.startsWith("#source-")
  ? <a href={href}>{children}</a>  // an in-answer source: its footer entry, in this page
  : <a href={href} target="_blank" rel="noopener noreferrer">{children}</a>)

/** The level of the heading the Markdown sits under: a card's title is h3, a section's h2. */
export type HeadingLevel = 1 | 2 | 3 | 4 | 5
/** Most Markdown sits in a card titled h3 (Chat's answer card, the draft panel, a repeat's answer). */
export const DEFAULT_HEADING_LEVEL: HeadingLevel = 3

type Rank = 1 | 2 | 3 | 4 | 5 | 6
const RANKS: readonly Rank[] = [1, 2, 3, 4, 5, 6]

/**
 * The one heading rule. Markdown's headings sit below the heading their container gives (`headingLevel`): `#` is
 * one level below it, `##` two, and so on, never past h6. So no answer or report adds a second h1, or outranks the
 * card it's in. Each keeps its own rank's size, so the text still reads as written; only the outline changes.
 */
function headingsBelow(level: HeadingLevel): Components {
  const out: Components = {}
  for (const rank of RANKS) {
    const Tag = `h${Math.min(6, level + rank)}` as "h2" | "h3" | "h4" | "h5" | "h6"
    out[`h${rank}`] = function Heading({ children, node, ...rest }: ComponentPropsWithoutRef<"h1"> & { node?: unknown }) {
      void node
      return <Tag {...rest} data-md-rank={rank} className={cn(rest.className, rank === 1 ? TYPE.h3 : TYPE.h4, "text-primary")}>{children}</Tag>
    }
  }
  return out
}
const HEADINGS_BY_LEVEL = new Map<HeadingLevel, Components>(([1, 2, 3, 4, 5] as const).map((l) => [l, headingsBelow(l)]))

const BASE_COMPONENTS: Components = {
  a: link,
  table: ({ children }) => <div className="overflow-x-auto"><table>{children}</table></div>,
  // An image is never fetched on its own (a beacon would send what its URL carries the moment the answer
  // shows); its alt text shows, as a link the person may follow. The URL is react-markdown's, already transformed.
  img: ({ src, alt }) => {
    const label = alt?.trim() || "image"
    return typeof src === "string" && src
      ? <a href={src} target="_blank" rel="noopener noreferrer" data-testid="g1e-md-image-link">[{label}]</a>
      : <span>[{label}]</span>
  },
}

/** A cell's text when it is words or a number alone (no markup inside it). */
const plainCell = (children: ReactNode): string | null => {
  if (typeof children === "string") return children
  if (Array.isArray(children) && children.every((c) => typeof c === "string")) return children.join("")
  return null
}

/** A syntax-tree node as rehype hands it over: only the parts the column names read. */
interface HastNode { type: string; tagName?: string; value?: string; properties?: Record<string, unknown>; children?: HastNode[] }

const hastText = (n: HastNode): string => n.type === "text" ? n.value ?? "" : (n.children ?? []).map(hastText).join("")

/** NIGHT-1 item 6: each body cell carries its column's header name (`data-column`), so a year column keeps its values. */
function rehypeColumnNames() {
  const rowsOf = (section: HastNode | undefined) => (section?.children ?? []).filter((c) => c.tagName === "tr")
  const visit = (n: HastNode) => {
    if (n.tagName === "table") {
      const head = n.children?.find((c) => c.tagName === "thead")
      const names = (rowsOf(head)[0]?.children ?? []).filter((c) => c.tagName === "th").map((th) => hastText(th).trim())
      for (const body of (n.children ?? []).filter((c) => c.tagName === "tbody")) {
        for (const tr of rowsOf(body)) {
          (tr.children ?? []).filter((c) => c.tagName === "td").forEach((td, i) => { td.properties = { ...td.properties, dataColumn: names[i] ?? "" } })
        }
      }
    }
    n.children?.forEach(visit)
  }
  return (tree: HastNode) => visit(tree)
}

/**
 * NIGHT-1 item 6 a header keeps one line, cut short with its full name as the title, so a narrow
 * column never wraps one letter per line; the table scrolls in its own box instead.
 */
function headerCell({ children, node, ...cell }: ComponentPropsWithoutRef<"th"> & { node?: unknown }) {
  void node  // react-markdown's syntax node, not an attribute of the cell
  return (
    <th {...cell} title={plainCell(children) ?? undefined} className={cn(cell.className, "whitespace-nowrap")}>
      <span className="inline-block max-w-[24ch] truncate align-bottom">{children}</span>
    </th>
  )
}

/**
 * A body cell. NIGHT-1 item 6: a plain number sits right-aligned and never wraps. W29: with readable, it reads as a
 * figure, its raw value as its title; a year column's (L3-21's rule) is left as written.
 */
function bodyCellFor(readable: boolean) {
  return function BodyCell({ children, node, ...cell }: ComponentPropsWithoutRef<"td"> & { node?: unknown; "data-column"?: string }) {
    void node
    const raw = plainCell(children)
    const figure = raw == null ? null : readableNumber(raw)
    if (raw == null || figure == null) return <td {...cell}>{children}</td>
    const column = cell["data-column"]
    const asWritten = !readable || (column != null && isYearColumn(column))
    return (
      <td {...cell} data-numeric="true" className={cn(cell.className, "whitespace-nowrap text-right tabular-nums")}
        title={asWritten ? undefined : raw}>
        {asWritten ? children : figure}
      </td>
    )
  }
}
const PLAIN_CELL = bodyCellFor(false)
const READABLE_CELL = bodyCellFor(true)
const REHYPE = [rehypeColumnNames]

/** NIGHT-1 item 6: Genie One's answer in the question view shows this many blocks before Show all. */
export const ANSWER_BLOCKS = 4

/**
 * Walk 3 L3-21: the components, with a "Query Result" label's link drawn as a chip that opens the repeat's result.
 * With readableNumbers, a result table's plain numbers read as figures (the live answer's table).
 */
function componentsFor(onOpenQueryResult: (() => void) | undefined, readableNumbers: boolean, headingLevel: HeadingLevel): Components {
  const cells: Components = { ...HEADINGS_BY_LEVEL.get(headingLevel), th: headerCell, td: readableNumbers ? READABLE_CELL : PLAIN_CELL }
  if (onOpenQueryResult == null) return { ...BASE_COMPONENTS, ...cells }
  return {
    ...BASE_COMPONENTS,
    ...cells,
    a: (props) => (props.href === QUERY_RESULT_HREF ? (
      <button type="button" onClick={onOpenQueryResult} data-testid="g1e-md-query-result"
        className={cn("not-prose mx-0.5 inline-flex items-center border border-default px-1.5 align-baseline text-accent hover:bg-elevated", RADIUS.control, TYPE.small)}>
        Query result
      </button>
    ) : link(props)),
  }
}

/**
 * Memoised on its props: a parent's re-render (a Copy, a Download menu) with the same text does not parse the
 * whole document again. The parse is the cost, and a long report is hundreds of lines.
 */
export const Markdown = memo(function Markdown({ text, className, testId, citations, workspaceHost = null, onOpenQueryResult, readableNumbers = false, collapseAfter, headingLevel = DEFAULT_HEADING_LEVEL }: {
  /** The level of the heading this Markdown sits under; its own headings start one below it. */
  headingLevel?: HeadingLevel
  /**
   * NIGHT-1 item 6: past this many blocks (paragraphs, lists, tables), the rest is hidden behind Show all. Absent, the
   * whole answer shows.
   */
  collapseAfter?: number
  text: string
  /**
   * Walk 3 L3-21: opens the repeat's query result; Genie One's "Query Result" label becomes a chip to it. Without
   * it the label is dropped, never shown as prose.
   */
  onOpenQueryResult?: () => void
  className?: string
  testId?: string
  /** the answer's citations, so a footer entry links by EL-1's rule when one carries a link. */
  citations?: readonly SourceCitation[]
  /** The workspace's own host, for EL-1's rule on a workspace object's link; null while it isn't known. */
  workspaceHost?: string | null
  /** A table's plain numbers read as figures (the live answer's); off elsewhere. */
  readableNumbers?: boolean
}) {
  const linkable = onOpenQueryResult != null
  const { body, sources } = useMemo(() => {
    const split = splitSources(text, { workspaceHost, citations })
    return { ...split, body: queryResultLabels(split.body, linkable) }
  }, [text, workspaceHost, citations, linkable])
  const COMPONENTS = useMemo(() => componentsFor(onOpenQueryResult, readableNumbers, headingLevel), [onOpenQueryResult, readableNumbers, headingLevel])
  // NIGHT-1 item 6: the rendered blocks are counted, and those past the limit hidden until Show all.
  const bodyRef = useRef<HTMLDivElement>(null)
  const [blocks, setBlocks] = useState(0)
  const [expanded, setExpanded] = useState(false)
  useLayoutEffect(() => {
    const kids = [...(bodyRef.current?.children ?? [])] as HTMLElement[]
    // eslint-disable-next-line react-hooks/set-state-in-effect -- a layout measurement: the rendered blocks are counted before paint (React's measure-then-set pattern)
    setBlocks(kids.length)
    kids.forEach((k, i) => { k.hidden = collapseAfter != null && !expanded && i >= collapseAfter })
  }, [body, COMPONENTS, collapseAfter, expanded])
  const collapsible = collapseAfter != null && blocks > collapseAfter
  return (
    <div className={cn("prose prose-chat max-w-none wrap-anywhere", className)} data-testid={testId}>
      <div ref={bodyRef} data-testid="g1e-md-body">
        <ReactMarkdown remarkPlugins={[remarkGfm]} rehypePlugins={REHYPE} components={COMPONENTS}>{body}</ReactMarkdown>
      </div>
      {collapsible && (
        <button type="button" className={cn("not-prose text-accent underline-offset-4 hover:underline", TYPE.small)}
          aria-expanded={expanded} onClick={() => setExpanded(!expanded)} data-testid="g1e-md-show-all">
          {expanded ? "Show less" : "Show all"}
        </button>
      )}
      {sources.length > 0 && (
        // Each entry carries its one number, "Source <n>:", the number a directive's link reads; the
        // list draws none of its own (inline, so the prose list rule can't add one back).
        <ol className={cn("not-prose mt-2 space-y-0.5 border-t border-default pt-2 text-secondary", TYPE.small)} aria-label="Sources"
          style={{ listStyleType: "none", paddingLeft: 0 }} data-testid="g1e-answer-sources">
          {sources.map((s) => {
            const href = sourceHref(s, citations, workspaceHost)
            const label = s.name || s.kind || UNOPENED_SOURCE_TEXT
            const named = href ? <a href={href} target="_blank" rel="noopener noreferrer" className="text-primary underline">{label}</a>
              : <span className="text-primary">{label}</span>
            return (
              <li key={s.id} id={s.id} data-testid="g1e-answer-source" data-available={s.kind != null}>
                <span className="text-muted">Source {s.n}: </span>
                {named}
                {s.name && s.name.toLowerCase() !== s.kind?.toLowerCase() && (
                  <span className="text-muted"> · {s.kind ?? UNOPENED_SOURCE_TEXT}</span>)}
                {s.text && (
                  // A knowledge snippet's own text, collapsed; never in the answer's body.
                  <details className="mt-0.5" data-testid="g1e-answer-source-text">
                    <summary className="cursor-pointer text-muted">Show the snippet</summary>
                    <div className="prose prose-chat max-w-none wrap-anywhere text-secondary">
                      <ReactMarkdown remarkPlugins={[remarkGfm]} components={COMPONENTS}>{s.text}</ReactMarkdown>
                    </div>
                  </details>
                )}
              </li>
            )
          })}
        </ol>
      )}
    </div>
  )
})

/** A citation as the footer reads it: its kind, ref and stored link. */
export interface SourceCitation { kind: string; ref: string; url: string | null; label?: string | null }

/** The entry's link: the citation of the same kind and ref, by EL-1's rule (citationLink); null when none links. */
function sourceHref(source: AnswerSource, citations: readonly SourceCitation[] | undefined, workspaceHost: string | null): string | null {
  if (!citations || source.citationKind == null || source.ref == null) return null
  const ref = source.ref.toLowerCase()
  const match = citations.find((c) => c.kind === source.citationKind && c.ref.toLowerCase() === ref)
  return match ? citationLink(match, workspaceHost).href : null
}
