/**
 * The answer inventory beside the answer (the approved mock question-inventory.html): what a right
 * answer uses, beside what this repeat used, one row per line, each graded by the check behind it. Grouped said,
 * looked, did. A right answer folds to "n of n lines matched"; a not-evaluable question shows the expected side alone;
 * a line of an asset the viewer can't read keeps its grade and its generic term with why, and loses its names
 * and values. A readable asset is named from the run's scope resolution.
 */
import { useState } from "react"
import { SHOW_SQL_TEXT, HIDE_SQL_TEXT, inventoryLineText } from "@/lib/genie-one-eval-review"
import { RIGHT_ANSWER_TEXT } from "@/lib/genie-one-eval-glossary"
import { NO_ACCESS_PREFIX, checkLabel, checkReasonText } from "@/lib/genie-one-eval"
import { genericAssetWords, refNameKey } from "@/lib/genie-one-eval-display"
import type { AnswerState } from "@/lib/genie-one-eval-questions"
import { cn } from "@/lib/utils"
import type { InventoryLine, InventoryRow } from "@/types"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { TermMark, TermText } from "../shell/Term"
import { KNOWLEDGE_SNIPPET_TEXT } from "../markdown-sources"
import { CERTIFIED_TEXT, DEPRECATED_TEXT, NO_READ_ACCESS_TEXT } from "../../scope/scope-copy"
import { NO_SOURCE_WORDS, snippetKey } from "./source-words"
import type { SourceWords } from "./source-words"

/** A snippet's note, said once when the record holds no text for a snippet line. */
export const INVENTORY_SNIPPET_NO_TEXT = "Genie One didn't return the snippet's text."

type Grade = InventoryRow["grade"]
type Group = InventoryRow["group"]

const GROUP_TITLE: Readonly<Record<Group, string>> = {
  said: "What it said",
  looked: "Where it looked",
  did: "What it did",
  overall: "Other checks",
}
const GRADE_DISPLAY: Readonly<Record<Grade, { mark: string; word: string; tone: string }>> = {
  matched: { mark: "✓", word: "Matched", tone: "text-success-foreground" },
  missing: { mark: "✕", word: "Missing or wrong", tone: "text-danger-foreground" },
  extra: { mark: "+", word: "Extra", tone: "text-info-foreground" },  // UI-3: the mock's info tone (used, not expected)
  not_checked: { mark: "?", word: "Not checked", tone: "text-secondary" },
}
const GRADE_ORDER: readonly Grade[] = ["matched", "missing", "extra", "not_checked"]

const TITLE_TEXT = "What the answer used"
const NOT_EXPECTED_TEXT = "not expected"
const NOT_USED_TEXT = "not used"
const SHOWN_ONLY_TEXT = "shown as returned, not graded"
const NO_CHECK_TEXT = "no check grades this line"
const NO_ACCESS_TEXT = "no access to an asset"
const OPEN_TEXT = "Show what the answer used"
const CLOSE_TEXT = "Hide what the answer used"
/** The reason a line's check gives for a no-access asset (its object is hidden from the viewer). */
const SHOWN_ONLY = "shown_only"

/** A line in words: the review's one home for a line's words, plus a fact's stated figures. */
function lineWords(line: InventoryLine, names: ReadonlyMap<string, string>): { text: string; sql: string | null; all: string | null } {
  const { text, sql } = inventoryLineText(line, names)
  const values = line.kind === "fact" ? line.values ?? [] : []
  // A fact's first figures, then how many more (a cell once listed dozens of raw values); all of them on hover.
  const shown = values.slice(0, FIGURES_SHOWN).join(", ")
  const more = values.length > FIGURES_SHOWN ? `+${values.length - FIGURES_SHOWN} more` : ""
  const figures = [shown, more].filter((part) => part !== "").join(" ")
  return { text: [text, figures].filter((part) => part !== "").join(" · "), sql, all: more !== "" ? values.join(", ") : null }
}

/** A row whose asset the viewer can't read: its grade shows, its names and values don't. */
function isHidden(row: InventoryRow): boolean {
  return row.reason?.startsWith(NO_ACCESS_PREFIX) === true
}

/** The check behind a line, in words, and why it failed or couldn't be checked; a hidden asset's reason names no asset. */
function checkedBy(row: InventoryRow, rowsDecided: boolean): string {
  if (row.reason === SHOWN_ONLY) return SHOWN_ONLY_TEXT
  if (row.check_id == null) return NO_CHECK_TEXT
  if (row.reason?.startsWith(NO_ACCESS_PREFIX)) return `${checkLabel(row.check_id)} · ${NO_ACCESS_TEXT}`
  // The check's own words for a reason several checks share. Lane Q26i: a facts check the
  // reference query's rows made unnecessary says so.
  const reason = row.grade === "matched" || row.reason == null ? null : checkReasonText(row.check_id, row.reason, null, { rowsDecided })
  return reason ? `${checkLabel(row.check_id)} · ${reason}` : checkLabel(row.check_id)
}

export interface InventoryViewProps {
  rows: readonly InventoryRow[]
  /** The answer's state: a right answer folds, a not-evaluable or unasked question shows the expected side alone. */
  state: AnswerState
  /** The question's names and snippet words; none by default. */
  words?: SourceWords
}

/** an asked answer with no inventory says so, in the workspace's words, never nothing. */
export const INVENTORY_NOT_RECORDED_TEXT = "Not recorded: this answer has no inventory of what it said, looked at and did."

export function InventoryView({ rows, state, words = NO_SOURCE_WORDS }: InventoryViewProps) {
  const [open, setOpen] = useState(state !== "right")
  if (rows.length === 0) {
    if (state === "not_asked") return null
    return <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-inventory-unrecorded">{INVENTORY_NOT_RECORDED_TEXT}</p>
  }
  if (state === "not_evaluable" || state === "not_asked") {
    return <ExpectedOnly rows={rows.filter((r) => r.expected != null)} words={words} />
  }
  const checked = rows.filter((r) => r.grade !== "not_checked")
  const matched = checked.filter((r) => r.grade === "matched").length
  if (state === "right" && !open) {
    return (
      <section className={cn("border border-default bg-elevated p-3", RADIUS.card)} data-testid="g1e-inventory" aria-labelledby="g1e-inventory-title">
        <h3 id="g1e-inventory-title" className={HEADING_CLASS}>{TITLE_TEXT}<TermMark term="answer_inventory" name={TITLE_TEXT} /></h3>
        <p className={cn("mt-1 flex flex-wrap items-center justify-between gap-2", TYPE.small)} data-testid="g1e-inventory-folded">
          <span className="text-secondary"><span aria-hidden className="font-bold text-success-foreground">✓</span> {matched} of {checked.length} lines matched</span>
          <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => setOpen(true)} data-testid="g1e-inventory-open">
            {OPEN_TEXT}
          </button>
        </p>
      </section>
    )
  }
  return (
    <section className={cn("min-w-0 border border-default bg-surface p-3", RADIUS.card)} data-testid="g1e-inventory" aria-labelledby="g1e-inventory-title">
      {/* UI-3 (the mock question-inventory.html): the title and its counts on one row, the counts at the right. */}
      <div className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <h3 id="g1e-inventory-title" className={HEADING_CLASS}>{TITLE_TEXT}<TermMark term="answer_inventory" name={TITLE_TEXT} /></h3>
        <Summary rows={rows} />
      </div>
      {state === "right" && (
        <button type="button" className={cn("mt-1 text-accent underline-offset-4 hover:underline", TYPE.small)} onClick={() => setOpen(false)} data-testid="g1e-inventory-open">
          {CLOSE_TEXT}
        </button>
      )}
      <div className={cn("mt-2 overflow-x-auto border border-default", RADIUS.control)}>
        <table className={cn("w-full border-collapse", TYPE.small)} data-testid="g1e-inventory-table" aria-label="Answer inventory: expected and observed">
          <thead>
            <tr className="text-left">
              <th scope="col" className={HEAD_CELL}>Line</th>
              <th scope="col" className={HEAD_CELL}>Expected</th>
              <th scope="col" className={HEAD_CELL}>Genie One</th>
              <th scope="col" className={cn(HEAD_CELL, "text-center")}>Grade</th>
              <th scope="col" className={HEAD_CELL}>Checked by</th>
            </tr>
          </thead>
          <tbody>
            <Groups rows={rows} full words={words} />
          </tbody>
        </table>
      </div>
      <p className={cn("mt-2 text-muted", TYPE.small)}>
        ✓ matched · ✕ missing or wrong · + extra: used but not expected; it counts against the answer only where a check says so · ? not checked, with the reason
      </p>
      {rows.some((r) => r.kind === "snippet" && snippetText(r, words) == null) && (
        <p className={cn("mt-1 text-muted", TYPE.small)} data-testid="g1e-inventory-snippet-no-text">{INVENTORY_SNIPPET_NO_TEXT}</p>
      )}
    </section>
  )
}

function Summary({ rows }: { rows: readonly InventoryRow[] }) {
  // Each count's mark in its grade's tone, the words secondary (the mock's inv-sum); the text is unchanged.
  return (
    <p className={cn("flex flex-wrap gap-x-3 gap-y-0.5 text-secondary", TYPE.small)} data-testid="g1e-inventory-summary">
      {GRADE_ORDER.map((grade) => {
        const n = rows.filter((r) => r.grade === grade).length
        const { mark, word, tone } = GRADE_DISPLAY[grade]
        return <span key={grade}><span aria-hidden className={cn("font-bold", tone)}>{mark}</span> {n} {word.toLowerCase()}</span>
      })}
    </p>
  )
}

// UI-3 (the mock question-inventory.html; mocks.css .inv): one home for the table's look, in the app's tokens.
const HEADING_CLASS = TYPE.h3
const HEAD_CELL = cn(TYPE.tableHead, "whitespace-nowrap border-b border-default bg-sunken px-2 py-1.5 font-semibold")
const LABEL_CELL = "whitespace-nowrap bg-sunken px-2 py-1.5 text-left font-medium text-muted"
const CELL = "px-2 py-1.5"
/** A fact's figures shown in its cell before "+N more" (the full list on hover). */
const FIGURES_SHOWN = 6
const BADGE_CLASS = cn(TYPE.tableHead, RADIUS.control, "ml-1 inline-flex items-center gap-1 whitespace-nowrap border border-strong bg-surface px-1.5 py-px font-medium")

/** The three groups, each with its header row, then its rows; the expected rows of each in order, then extras. */
function Groups({ rows, full, words }: { rows: readonly InventoryRow[]; full: boolean; words: SourceWords }) {
  // The row check decided the answer when a line it graded matched or missed (its pass or fail).
  const decided = rows.some((r) => r.check_id === "rows_match" && (r.grade === "matched" || r.grade === "missing"))
  return (
    <>
      {(["said", "looked", "did", "overall"] as const).map((group) => {
        const inGroup = rows.filter((r) => r.group === group)
        if (inGroup.length === 0) return null
        return (
          <GroupRows key={group} title={GROUP_TITLE[group]} rows={inGroup} full={full} rowsDecided={decided} words={words} />
        )
      })}
    </>
  )
}

function GroupRows({ title, rows, full, rowsDecided, words }: { title: string; rows: readonly InventoryRow[]; full: boolean; rowsDecided: boolean; words: SourceWords }) {
  return (
    <>
      <tr data-testid="g1e-inventory-group" className="border-b border-default bg-elevated text-muted">
        <th scope="rowgroup" colSpan={full ? 5 : 2} className={cn(TYPE.tableHead, "px-2 py-1 text-left font-semibold tracking-[0.02em]")}>{title}</th>
      </tr>
      {rows.map((row, i) => <LineRow key={i} row={row} full={full} rowsDecided={rowsDecided} words={words} />)}
    </>
  )
}

/** A snippet line's text the record holds: the citation's description and the text Genie One cited; null when none. */
function snippetText(row: InventoryRow, words: SourceWords): string | null {
  const line = row.observed ?? row.expected
  return line?.ref != null ? words.snippets.get(snippetKey(line.ref))?.text ?? null : null
}

function LineRow({ row, full, rowsDecided, words }: { row: InventoryRow; full: boolean; rowsDecided: boolean; words: SourceWords }) {
  const hidden = isHidden(row)
  return (
    <tr className="border-b border-default align-top last:border-b-0 hover:bg-elevated" data-testid="g1e-inventory-line" data-kind={row.kind} data-grade={row.grade}>
      <th scope="row" className={LABEL_CELL}>{lineLabel(row)}</th>
      {/* An overall check has no expected line of its own: its expected side is blank, not "not expected". */}
      <SideCell line={row.expected} hidden={hidden} empty={row.group === "overall" ? "" : NOT_EXPECTED_TEXT} testId="g1e-inventory-expected" words={words} />
      {full && <SideCell line={row.observed} hidden={hidden} empty={row.kind === "agent" ? "no handoff recorded" : NOT_USED_TEXT}
        testId="g1e-inventory-observed" words={words} />}
      {full && <GradeCell row={row} />}
      {full && (
        <td className={cn(CELL, "text-muted")} data-testid="g1e-inventory-checked-by">
          {/* JUDGE-1 (api 1.195): an AI verdict counts as any check's, so no row carries a calibration pill. */}
          {checkedBy(row, rowsDecided)}
        </td>
      )}
    </tr>
  )
}

/** An asset the viewer can't read keeps its generic term and says why; its name and values never show. */
function unreadableWords(line: InventoryLine): string {
  const kind = line.asset_kind ?? (line.kind === "agent" ? "genie_agent" : null)
  return `${genericAssetWords(kind)} · ${NO_READ_ACCESS_TEXT}`
}

function SideCell({ line, hidden, empty, testId, words }: { line: InventoryLine | null; hidden: boolean; empty: string; testId: string; words: SourceWords }) {
  if (line == null) return <td className={cn(CELL, "text-muted")} data-testid={testId}>{empty}</td>
  const unreadable = line.kind !== "snippet" && line.ref != null && words.unreadable.has(refNameKey(line.ref))
  if (hidden || unreadable) return <td className={cn(CELL, "italic text-muted")} data-testid={testId}>{unreadableWords(line)}</td>
  if (line.kind === "snippet") {
    // A snippet by its description, and the text Genie One cited, two lines at most.
    const shown = line.ref != null ? words.snippets.get(snippetKey(line.ref)) : undefined
    return (
      <td className={cn(CELL, "min-w-0 text-primary wrap-anywhere")} data-testid={testId}>
        {shown?.title ?? KNOWLEDGE_SNIPPET_TEXT}
        {shown?.text != null && <span className="line-clamp-2 block text-secondary" data-testid="g1e-inventory-snippet-text">{shown.text}</span>}
      </td>
    )
  }
  return (
    <td className={cn(CELL, "min-w-0 text-primary wrap-anywhere")} data-testid={testId}>
      <LineText line={line} names={words.names} />
      <AssetBadge line={line} words={words} />
    </td>
  )
}

/** UI-3 (the mock's Reads line): a read asset's badge as the run's scope records it, in the scope's own words. */
function AssetBadge({ line, words }: { line: InventoryLine; words: SourceWords }) {
  if (line.kind !== "read" || line.ref == null) return null
  const key = refNameKey(line.ref)
  if (words.deprecated.has(key)) {
    return <span className={cn(BADGE_CLASS, "text-warning-foreground")} data-testid="g1e-inventory-badge" data-badge="deprecated">{DEPRECATED_TEXT}</span>
  }
  if (words.certified.has(key)) {
    return <span className={cn(BADGE_CLASS, "text-secondary")} data-testid="g1e-inventory-badge" data-badge="certified"><TermText>{CERTIFIED_TEXT}</TermText></span>
  }
  return null
}

/** A row's label, the review lib's word for its line (a rubric rule reads "Rule", not "Check"). */
function lineLabel(row: InventoryRow): string {
  const line = row.observed ?? row.expected
  return line ? inventoryLineText(line).label : row.kind
}

/** A line's words, with its SQL behind a Show SQL button only. */
function LineText({ line, names }: { line: InventoryLine; names: ReadonlyMap<string, string> }) {
  const [sql, setSql] = useState(false)
  const { text, sql: statement, all } = lineWords(line, names)
  return (
    <>
      {all != null ? <span title={all}>{text}</span> : text}
      {statement != null && (
        <>
          {" · "}
          <button type="button" className="font-medium text-accent underline-offset-2 hover:underline" aria-expanded={sql}
            onClick={() => setSql((open) => !open)} data-testid="g1e-inventory-sql-toggle">
            {sql ? HIDE_SQL_TEXT : SHOW_SQL_TEXT}
          </button>
          {sql && <pre className={cn("mt-1 overflow-x-auto whitespace-pre-wrap", TYPE.code)} data-testid="g1e-inventory-sql">{statement}</pre>}
        </>
      )}
    </>
  )
}

function GradeCell({ row }: { row: InventoryRow }) {
  const { mark, word, tone } = GRADE_DISPLAY[row.grade]
  return (
    <td className={cn(CELL, "w-[3.25rem] text-center")}>
      <span role="img" aria-label={word} className={cn(TYPE.table, "font-bold", tone)} data-testid="g1e-inventory-grade">
        <span aria-hidden>{mark}</span>
      </span>
    </td>
  )
}

/** A not-evaluable question: the expected side alone, what a right answer uses. */
function ExpectedOnly({ rows, words }: { rows: readonly InventoryRow[]; words: SourceWords }) {
  return (
    <section className={cn("min-w-0 border border-default bg-surface p-3", RADIUS.card)} data-testid="g1e-inventory" aria-labelledby="g1e-inventory-title">
      <h3 id="g1e-inventory-title" className={HEADING_CLASS}><TermText>{RIGHT_ANSWER_TEXT}</TermText></h3>
      <div className={cn("mt-2 overflow-x-auto border border-default", RADIUS.control)}>
        <table className={cn("w-full border-collapse", TYPE.small)} data-testid="g1e-inventory-table" aria-label="What a right answer uses">
          <thead>
            <tr className="text-left">
              <th scope="col" className={HEAD_CELL}>Line</th>
              <th scope="col" className={HEAD_CELL}>Expected</th>
            </tr>
          </thead>
          <tbody>
            <Groups rows={rows} full={false} words={words} />
          </tbody>
        </table>
      </div>
    </section>
  )
}
