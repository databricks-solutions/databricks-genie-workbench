/**
 * Questions (ux-spec Screen 6): find the failures, compare with
 * the baseline, open one, act on several. Review filters narrow the
 * published set without changing its membership or the run's verdicts.
 */
import { useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react"
import type { KeyboardEvent as ReactKeyboardEvent } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalRunChanges, getGenieOneEvalRunScorecard, listGenieOneEvalRunRecommendations } from "@/lib/api"
import { primaryAskingGroupId } from "@/lib/genie-one-eval-asking"
import { CHECK_LABEL, FIX_WITHHELD_TEXT, QUESTION_CHECKS, ROWS_DECIDED_TEXT, agentNamesOf, checkReasonText, citationText, deepLinksState, isTerminalStatus, isWithheldFix, missingGrantOf, namesASource, reasonText, recommendationTitle, rowsDecided } from "@/lib/genie-one-eval"
import {
  ANSWER_CHECK, ANSWER_STATE_DISPLAY, variedLineText, CHANGE_CELL, CHIPS, CHIP_LABEL, IS_UNCHANGED, SORT_LABEL,
  UNAVAILABLE, answerStateOf, changeIndex, chipCounts, chipOfToken, chipToken, filterRows, finalAnswerOf, resultLabel, sortRows, sourceOf, whyLine,
} from "@/lib/genie-one-eval-questions"
import type { YourVerdict } from "@/lib/genie-one-eval-questions"
import { shortReference } from "@/lib/genie-one-eval-display"
import type {
  ChangeMap, ChipCount, FilterSources, FilterToken, QuestionChip, QuestionSort, Row, Source,
} from "@/lib/genie-one-eval-questions"
import { causeRows, flatRecommendations, questionsText, roleLabel } from "@/lib/genie-one-eval-v2"
import { fixQuestionIds } from "@/lib/genie-one-eval-fixes"
import { cn } from "@/lib/utils"
import { glossaryEntry } from "@/lib/genie-one-eval-glossary"
import { CitationLabel } from "../../CitationLabel"
import { conversationRowText } from "@/lib/genie-one-eval-conversation"  // A citation's one link rule
import type { Citation, DeepLinksState, RunDetail } from "@/types"
import { GenieOneLink, OutcomeBadge, ReasonText, RepeatGenieOneLinks } from "../../QuestionTable"
import type { GrantLinks, QuestionFilter } from "../../QuestionTable"
import { CHANGES_GONE_TEXT } from "../results/useOpenChanges"
import { comparisonFor } from "../results/cohorts"
import { built, useLoad } from "../results/useLoad"
import type { Load } from "../results/useLoad"
import { CountChip, StatusPill } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { SavedGrade } from "./SavedGrade"

/** Rows render windowed past this many. */
export const WINDOW_AFTER = 50
/** Estimate only until the row is measured in this layout. */
export const ROW_PX = 72
const OVERSCAN = 8
const DEFAULT_VIEWPORT_PX = 720

export const NO_MATCHES_TEXT = "No questions match these filters."
export const NOT_COMPARED_FILTER_TEXT = "This run isn't compared with a baseline, so a Regressed, Improved or Unchanged filter matches no question."
export const UNREADABLE_FILTER_TEXT = "A filter here reads something that couldn't be loaded, so no question can match it."

const SOURCE_TEXT: Readonly<Record<keyof FilterSources, string>> = {
  changes: "what changed since the baseline",
  recommendations: "this run's causes and fixes",
  measures: "this run's scorecard",
}

const NO_CHANGES: ChangeMap = new Map()

/** A load as a filter's source: loading is null; failed or not built is UNAVAILABLE. */
function sourceOfLoad<T, U>(load: Load<T>, read: (data: T) => U): Source<U> {
  return load.status === "ready" ? read(load.data) : load.status === "loading" ? null : UNAVAILABLE
}

type ExtraColumn = "cited" | "question_id" | "repeats" | "genie_one" | (typeof QUESTION_CHECKS)[number]

const EXTRA_COLUMNS: readonly ExtraColumn[] = ["cited", "question_id", "repeats", ...QUESTION_CHECKS, "genie_one"]

const EXTRA_LABEL: Readonly<Record<ExtraColumn, string>> = {
  cited: "Cited",
  question_id: "Question ID",
  repeats: "Repeats",
  genie_one: "Genie One conversation",
  rows_match: `Check: ${CHECK_LABEL.rows_match}`,
  facts_match: `Check: ${CHECK_LABEL.facts_match}`,
  citation_match: `Check: ${CHECK_LABEL.citation_match}`,
  consistency: `Check: ${CHECK_LABEL.consistency}`,
}

export interface QuestionsRouteChange {
  filters?: FilterToken[]
  sort?: QuestionSort
}

interface QuestionsTableProps {
  detail: RunDetail
  /** The URL's filters, sorted. */
  tokens: readonly FilterToken[]
  sort: QuestionSort
  /** The question open in the side panel, if any: J and K belong to the panel then. */
  openId: string | null
  /** The Questions tab is the one shown: only then do J and K move rows. */
  active: boolean
  onRouteChange: (next: QuestionsRouteChange) => void
  /** Opens the panel; `order` is the questions J and K step through. */
  onOpen: (questionId: string, trigger: HTMLElement | null, order: readonly string[]) => void
  /** The shown questions, in order, and each one's change, for a panel opened from the URL. */
  onOrder?: (order: readonly string[], changes: ChangeMap | null) => void
  /** Exact IDs supplied by the originating result; other filters narrow this cohort. */
  idsFilter?: QuestionFilter | null
  onClearIdsFilter?: () => void
  onOpenFixes: (ids?: readonly string[]) => void
  onForbidden: () => void
  /** `GET /config` grant rows: a check column's missing-grant reason links to its checklist row. */
  grants?: GrantLinks["grants"]
  onOpenGrant?: GrantLinks["onOpenGrant"]
  /** Lane M24d (the your verdicts on this run, by question; null or absent until read. */
  yours?: ReadonlyMap<string, YourVerdict> | null
}

function isTyping(target: EventTarget | null): boolean {
  if (!(target instanceof Element)) return false
  if (target.closest('[contenteditable]:not([contenteditable="false"]), [role="textbox"], [role="combobox"], [role="dialog"], dialog')) return true
  if (target instanceof HTMLInputElement && ["checkbox", "radio"].includes(target.type)) return false
  return ["INPUT", "TEXTAREA", "SELECT"].includes(target.tagName)
}

function matchesSearch(row: Row, term: string): boolean {
  const needle = term.trim().toLowerCase()
  return needle === "" || row.question.question.toLowerCase().includes(needle) || row.question.question_id.toLowerCase().includes(needle)
}

/** The first distinct source as a new-tab link, and how many more; "–" for none. Only sources (parity P1 2). */
function Cited({ row }: { row: Row }) {
  const seen = new Map<string, Citation>()
  for (const r of row.question.repeats) for (const c of r.citations) if (namesASource(c) && !seen.has(c.url)) seen.set(c.url, c)
  const all = [...seen.values()]
  if (all.length === 0) return <>–</>
  const full = citationText(all[0])
  return (
    <span data-testid="g1e-q-citations">
      <span title={full} data-testid="g1e-q-citation-full">
        <CitationLabel citation={all[0]} className="break-all text-accent underline-offset-4 hover:underline">{shortReference(full)}</CitationLabel>
      </span>
      {all.length > 1 && <span className="text-secondary"> +{all.length - 1}</span>}
    </span>
  )
}

/** Each repeat: "Repeat 1", or "Repeat 2 errored: timeout". */
function repeatsCell(question: Row["question"]): string {
  return question.repeats.map((r) => r.status === "error" || r.status === "failed"
    ? `Repeat ${r.repeat} errored${r.error_code ? `: ${r.error_code}` : ""}`
    : `Repeat ${r.repeat}`).join(" · ") || "–"
}

/** The token's words for its pill: a cause's label, an owner's role, a measure's name. */
function tokenLabel(token: FilterToken, causes: ReturnType<typeof causeRows>, measureLabels: Readonly<Record<string, string>>): string {
  if (token === IS_UNCHANGED) return "Unchanged since the baseline"
  const chip = chipOfToken(token)
  if (chip != null) return CHIP_LABEL[chip]
  const [kind, ...rest] = token.split(":")
  const value = rest.join(":")
  if (kind === "cause") return `Cause: ${causes.find((c) => c.category === value)?.label ?? value}`
  if (kind === "owner") return `Owner: ${roleLabel(value)}`
  if (kind === "measure") return `Measure: ${Object.hasOwn(measureLabels, value) ? measureLabels[value] : value}`
  // A route_match reason (the Summary's off-route count sends route:off_route), in the app's own
  // words for it: the glossary's term, else the route check's reason text.
  if (kind === "route") return `Route: ${glossaryEntry(value)?.term ?? checkReasonText("route_match", value) ?? value}`
  return `Unknown filter: ${token}`
}

/** Index at a pixel offset; the final entry is the end of the last row. */
function rowAt(offsets: readonly number[], top: number) {
  let lo = 0
  let hi = offsets.length - 1
  while (lo + 1 < hi) {
    const mid = (lo + hi) >>> 1
    if (offsets[mid] <= top) lo = mid
    else hi = mid
  }
  return lo
}

/** Keep one set of coordinates for spacers, keyboard navigation and the visible anchor. */
function useQuestionWindow(order: readonly string[], viewKey: string, layout: object, active: boolean, openId: string | null) {
  const scroller = useRef<HTMLDivElement>(null)
  const [scrollTop, setScrollTop] = useState(0)
  const [viewport, setViewport] = useState(DEFAULT_VIEWPORT_PX)
  const [heights, setHeights] = useState<ReadonlyMap<string, number>>(new Map())
  const [cursor, setCursor] = useState<string | null>(null)
  const [moved, setMoved] = useState(false)
  const windowed = order.length > WINDOW_AFTER
  const offsets = useMemo(() => {
    const out = [0]
    for (const id of order) out.push(out[out.length - 1] + (heights.get(id) ?? ROW_PX))
    return out
  }, [order, heights])
  const start = windowed ? Math.max(0, rowAt(offsets, scrollTop) - OVERSCAN) : 0
  const end = windowed ? Math.min(order.length, rowAt(offsets, scrollTop + viewport - 1) + 1 + OVERSCAN) : order.length

  useLayoutEffect(() => {
    setCursor(null)
    setMoved(false)
    setScrollTop(0)
    if (scroller.current) scroller.current.scrollTop = 0
  }, [viewKey])

  // Changes to the layout invalidate even offscreen rows. Hidden tabs report zero sizes: ignore those.
  const [width, setWidth] = useState(0)
  const [fontRevision, setFontRevision] = useState(0)
  useLayoutEffect(() => {
    const refresh = () => setFontRevision((n) => n + 1)
    document.fonts?.addEventListener("loadingdone", refresh)
    return () => document.fonts?.removeEventListener("loadingdone", refresh)
  }, [])
  useLayoutEffect(() => {
    setHeights((prev) => prev.size ? new Map() : prev)
  }, [layout, width, fontRevision])

  useLayoutEffect(() => {
    const el = scroller.current
    if (!el || !active) return
    const scroll = () => setScrollTop(el.scrollTop)
    const resize = () => {
      if (el.clientWidth) setWidth(el.clientWidth)
      setViewport(Math.max(1, (el.clientHeight || DEFAULT_VIEWPORT_PX) - (el.querySelector("thead")?.offsetHeight ?? 0)))
    }
    resize()
    el.addEventListener("scroll", scroll)
    const observer = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(resize)
    observer?.observe(el)
    return () => {
      el.removeEventListener("scroll", scroll)
      observer?.disconnect()
    }
  }, [active, order.length])

  useLayoutEffect(() => {
    const el = scroller.current
    if (!el || !active || !windowed || typeof ResizeObserver === "undefined") return
    const observer = new ResizeObserver((entries) => {
      setHeights((prev) => {
        let next: Map<string, number> | undefined
        for (const entry of entries) {
          const id = (entry.target as HTMLElement).dataset.questionId
          const height = entry.borderBoxSize?.[0]?.blockSize ?? entry.contentRect.height
          if (!id || !height || prev.get(id) === height) continue
          next ??= new Map(prev)
          next.set(id, height)
        }
        return next ?? prev
      })
    })
    for (const row of el.querySelectorAll("[data-question-id]")) observer.observe(row)
    return () => observer.disconnect()
  }, [windowed, active, start, end, order, layout, width, fontRevision])

  const previous = useRef({ viewKey, order, offsets, openId, index: 0 })
  useLayoutEffect(() => {
    const prev = previous.current
    const at = openId ? order.indexOf(openId) : -1
    previous.current = { viewKey, order, offsets, openId, index: at < 0 ? prev.index : at }
    if (prev.viewKey !== viewKey || !active) return
    const el = scroller.current
    if (prev.openId && !openId) {
      const missing = !order.includes(prev.openId)
      setMoved(missing)
      setCursor(missing ? order[Math.min(prev.index, order.length - 1)] ?? null : prev.openId)
    }
    if (!el || !scrollTop || !prev.order.length || !order.length || prev.offsets === offsets) return
    const anchor = rowAt(prev.offsets, scrollTop)
    const next = order.indexOf(prev.order[anchor])
    if (next < 0) return
    const top = offsets[next] + Math.min(scrollTop - prev.offsets[anchor], offsets[next + 1] - offsets[next] - 1)
    if (top !== scrollTop) {
      el.scrollTop = top
      setScrollTop(el.scrollTop)
    }
  }, [viewKey, order, offsets, active, openId, scrollTop])

  useEffect(() => {
    if (!active || openId != null || !order.length) return
    const onKey = (event: KeyboardEvent) => {
      if (event.defaultPrevented || event.isComposing || event.metaKey || event.ctrlKey || event.altKey || isTyping(event.target)) return
      const key = event.key.toLowerCase()
      if (key !== "j" && key !== "k") return
      event.preventDefault()
      setCursor((id) => {
        const index = id ? order.indexOf(id) : -1
        return order[Math.max(0, Math.min(order.length - 1, index + (key === "j" ? 1 : -1)))]
      })
    }
    window.addEventListener("keydown", onKey)
    return () => window.removeEventListener("keydown", onKey)
  }, [active, openId, order])

  // Focus only on a deliberate move or return. Measurements and manual scrolling must not pull focus back.
  const focusId = useRef<string | null>(null)
  useLayoutEffect(() => {
    if (!active || openId || !cursor) {
      focusId.current = null
      return
    }
    const el = scroller.current
    const index = order.indexOf(cursor)
    if (!el || index < 0 || cursor === focusId.current) return
    const row = el.querySelector<HTMLElement>(`[data-index="${index}"]`)
    // Small lists are not windowed, so the browser already knows every row's position.
    const top = !windowed && row ? row.getBoundingClientRect().top - el.getBoundingClientRect().top
      + el.scrollTop - (el.querySelector("thead")?.offsetHeight ?? 0) : offsets[index]
    const height = !windowed && row ? row.offsetHeight : offsets[index + 1] - offsets[index]
    if (top < el.scrollTop || top + height > el.scrollTop + viewport) {
      el.scrollTop = Math.max(0, top - Math.max(0, viewport - height) / 2)
      setScrollTop(el.scrollTop)
    }
    const button = row?.querySelector<HTMLElement>("[data-open]")
    if (button) {
      button.focus({ preventScroll: true })
      focusId.current = cursor
    }
  }, [cursor, openId, order, offsets, active, viewport, start, windowed])
  return { scroller, start, end, offsets, cursor, setCursor, moved }
}

export function QuestionsTable({
  detail, tokens, sort, openId, active, onRouteChange, onOpen, onOrder, idsFilter = null, onClearIdsFilter, onOpenFixes, onForbidden,
  grants, onOpenGrant, yours = null,
}: QuestionsTableProps) {
  const deepLinks = deepLinksState(detail.deep_links)
  // every Genie One link carries the run's asking group as aid.
  const askingGroupId = primaryAskingGroupId(detail.asking_runs)
  const runId = detail.run.run_id
  const agentNames = useMemo(() => agentNamesOf(detail), [detail])
  const stopped = isTerminalStatus(detail.run.status) && detail.run.status !== "succeeded"
  const comparable = detail.run.vs_baseline?.comparable === true
  const withRunId = detail.run.vs_baseline?.with_run_id ?? null
  const [changesLoad, retryChanges] = useLoad(comparable && withRunId ? `${runId}|${withRunId}` : null,
    () => built(getGenieOneEvalRunChanges(runId)), onForbidden)
  // Recommendations and the scorecard load only once something reads them.
  const [wantRecs, setWantRecs] = useState(false)
  const needRecs = wantRecs || tokens.some((t) => t.startsWith("cause:") || t.startsWith("owner:"))
  const needMeasures = tokens.some((t) => t.startsWith("measure:"))
  const [recs, retryRecs] = useLoad(needRecs ? runId : null, () => listGenieOneEvalRunRecommendations(runId), onForbidden)
  const [scorecard, retryScorecard] = useLoad(needMeasures ? runId : null, () => getGenieOneEvalRunScorecard(runId), onForbidden)
  const [search, setSearch] = useState("")
  const [selected, setSelected] = useState<ReadonlySet<string>>(new Set())
  const [extra, setExtra] = useState<ReadonlySet<ExtraColumn>>(new Set())
  const [fixesOpen, setFixesOpen] = useState(false)
  const [copied, setCopied] = useState<string | null>(null)
  const [optionsOpen, setOptionsOpen] = useState(false)
  const optionsId = useId()

  // IDs from another pair (another run, or a baseline moved since) or with a list missing describe
  // other counts than the summary's: as with a failed call, the changes are then unavailable.
  const changesGone = useMemo(() => {
    if (!withRunId) return comparable
    if (changesLoad.status !== "ready") return false
    const comparison = comparisonFor(changesLoad.data, runId, withRunId, "baseline", detail)
    return comparison?.status !== "comparable" || !comparison.ids
  }, [changesLoad, comparable, runId, withRunId, detail])
  const changesUnavailable = !comparable || changesGone || changesLoad.status === "error" || changesLoad.status === "not_built"
  const changeMap = useMemo<ChangeMap | null>(() => changesUnavailable ? NO_CHANGES
    : changesLoad.status === "ready" ? changeIndex(changesLoad.data) : null, [changesUnavailable, changesLoad])
  const sources = useMemo<FilterSources>(() => ({
    recommendations: sourceOfLoad(recs, (data) => data.run_id === runId && data.ready
      ? flatRecommendations(data).filter((r) => r.run_id === runId) : UNAVAILABLE),
    measures: sourceOfLoad(scorecard, (data) => data.run_id === runId && data.ready
      ? Object.fromEntries(data.measures.map((m) => [m.id, m.failed_question_ids])) : UNAVAILABLE),
    changes: changesUnavailable ? UNAVAILABLE : changeMap,
  }), [recs, runId, scorecard, changesUnavailable, changeMap])
  const recList = sources.recommendations === UNAVAILABLE ? null : sources.recommendations
  const recsPending = recs.status === "ready" && recs.data.run_id === runId && !recs.data.ready
  const measureLabels = useMemo(() => scorecard.status === "ready" && sources.measures !== UNAVAILABLE
    ? Object.fromEntries(scorecard.data.measures.map((m) => [m.id, m.label])) : {}, [scorecard, sources.measures])
  // The sources a filter reads and couldn't be loaded; the changes say so in their own notices.
  const unreadable = ([["recommendations", needRecs, retryRecs, recs], ["measures", needMeasures, retryScorecard, scorecard]] as const)
    .filter(([key, needed]) => needed && sources[key] === UNAVAILABLE)

  // The one rule: your verdict decides where you gave one, else the judges' answer verdict.
  const rows: Row[] = useMemo(() => detail.questions.map((q) => ({
    question: q, ...finalAnswerOf(answerStateOf(q, stopped), yours?.get(q.question_id)),
    change: changeMap?.get(q.question_id) ?? null,
  })), [detail.questions, stopped, changeMap, yours])
  const reviewed = useMemo(() => rows.some((row) => row.by === "you"), [rows])
  const idSet = useMemo(() => idsFilter && new Set(idsFilter.questionIds), [idsFilter])
  const cohort = useMemo(() => idSet ? rows.filter((r) => idSet.has(r.question.question_id)) : rows, [rows, idSet])
  const cohortKey = useMemo(() => JSON.stringify([runId, idsFilter]), [runId, idsFilter])
  const [lastCohort, setLastCohort] = useState(cohortKey)
  if (lastCohort !== cohortKey) {
    setLastCohort(cohortKey)
    setSearch("")
  }
  // All clears only chips. Its count includes search, the exact cohort and any other active filters.
  const chipTokens = useMemo(() => tokens.filter((t) => chipOfToken(t) != null), [tokens])
  const base = useMemo(() => filterRows(cohort.filter((row) => matchesSearch(row, search)),
    tokens.filter((t) => chipOfToken(t) == null), sources), [cohort, search, tokens, sources])
  const matched = useMemo(() => base && filterRows(base, chipTokens, sources), [base, chipTokens, sources])
  const counts = useMemo(() => chipCounts(matched ?? [], sources.changes), [matched, sources.changes])
  const shown = useMemo(() => matched && sortRows(matched, sort), [matched, sort])
  const order = useMemo(() => shown?.map((r) => r.question.question_id) ?? [], [shown])
  const viewKey = useMemo(() => JSON.stringify([tokens, search, sort, cohortKey]), [tokens, search, sort, cohortKey])
  const layout = useMemo(() => ({ rows, extra }), [rows, extra])
  const { scroller, start, end, offsets, cursor, setCursor, moved } = useQuestionWindow(order, viewKey, layout, active, openId)

  // Keep the navigation sequence while grading moves a question out of the live review filter.
  const reported = useRef<{ order: readonly string[]; changeMap: ChangeMap | null; viewKey: string } | null>(null)
  useEffect(() => {
    const prev = reported.current
    if (prev?.viewKey === viewKey) {
      if (openId && prev.order.includes(openId) && !order.includes(openId)) return
      if (prev.changeMap === changeMap && prev.order.length === order.length && prev.order.every((id, i) => id === order[i])) return
    }
    reported.current = { order, changeMap, viewKey }
    onOrder?.(order, changeMap)
  }, [order, openId, changeMap, onOrder, viewKey])

  const setTokens = (next: FilterToken[]) => onRouteChange({ filters: [...new Set(next)].sort(), sort })
  const toggleChip = (chip: QuestionChip) => {
    const token = chipToken(chip)
    setTokens(tokens.includes(token) ? tokens.filter((t) => t !== token) : [...tokens, token])
  }
  const setPrefixed = (prefix: string, value: string) =>
    setTokens([...tokens.filter((t) => !t.startsWith(`${prefix}:`)), ...(value ? [`${prefix}:${value}`] : [])])
  const clearFilters = () => {
    setSearch("")
    setTokens([])
  }

  const toggleRow = (id: string) => setSelected((prev) => {
    const next = new Set(prev)
    if (next.has(id)) next.delete(id)
    else next.add(id)
    return next
  })
  // Bulk actions act on the selected rows still shown: a filter that hides a row takes it out of them.
  const selectedInOrder = useMemo(() => order.filter((id) => selected.has(id)), [order, selected])
  const selectedShown = useMemo(() => new Set(selectedInOrder), [selectedInOrder])
  const allShownSelected = order.length > 0 && order.length === selectedShown.size
  const toggleAll = () => setSelected((prev) => {
    const next = new Set(prev)
    for (const id of order) {
      if (allShownSelected) next.delete(id)
      else next.add(id)
    }
    return next
  })
  const related = useMemo(() => fixesOpen && recList
    ? recList.filter((r) => r.recommendation_id && fixQuestionIds(r).some((id) => selectedShown.has(id))) : [],
    [fixesOpen, recList, selectedShown])

  const copyQuestions = async () => {
    const selectedQuestions = detail.questions.filter((q) => selectedShown.has(q.question_id))
    const text = selectedQuestions.map((q) => q.question).join("\n")
    try {
      await navigator.clipboard.writeText(text)
      setCopied(`Copied ${questionsText(selectedQuestions.length)}.`)
    } catch {
      setCopied("Couldn't copy. Your browser blocked the clipboard.")
    }
  }

  const windowed = order.length > WINDOW_AFTER
  const visible = (shown ?? []).slice(start, end)
  const columns = 4 + Number(comparable) + extra.size

  const causes = useMemo(() => causeRows(recList ?? []), [recList])
  const owners = useMemo(() => [...new Set((recList ?? []).map((r) => r.owner_role))].sort(), [recList])
  const causeValue = tokens.find((t) => t.startsWith("cause:"))?.slice(6) ?? ""
  const ownerValue = tokens.find((t) => t.startsWith("owner:"))?.slice(6) ?? ""
  const chipShown = (c: QuestionChip) => {
    if (c === "regressed" || c === "improved") return comparable
    if (c === "not_asked") return (counts.not_asked ?? 0) !== 0 || tokens.includes(chipToken(c))
    return true
  }
  const unreadableToken = (t: FilterToken) => { const key = sourceOf(t); return key != null && sources[key] === UNAVAILABLE }
  const noMatchText = !comparable && tokens.some((t) => sourceOf(t) === "changes") ? NOT_COMPARED_FILTER_TEXT
    : tokens.some(unreadableToken) ? UNREADABLE_FILTER_TEXT : NO_MATCHES_TEXT
  const narrowed = tokens.length > 0 || search.trim() !== ""
  const wrongLabel = reviewed ? "✕ Wrong after your review" : CHIP_LABEL.wrong
  const primary = (key: QuestionChip) => key === "wrong" || key === "regressed" || key === "not_evaluable"
  const chipCount = (key: QuestionChip): ChipCount =>
    tokens.some(unreadableToken) ? UNAVAILABLE : matched == null ? null : counts[key]

  const chip = (key: QuestionChip | "all", n: ChipCount, pressed: boolean, onClick: () => void) => (
    <CountChip
      key={key}
      selected={pressed}
      onClick={onClick}
      label={key === "wrong" ? wrongLabel : CHIP_LABEL[key]}
      count={(
        <span data-testid={`g1e-q-chip-${key}-count`} data-unknown={n === UNAVAILABLE || undefined}>
          {n == null ? "…" : n === UNAVAILABLE ? <><span aria-hidden>–</span><span className="sr-only">unknown</span></> : n}
        </span>
      )}
      data-testid={`g1e-q-chip-${key}`}
    />
  )

  return (
    <div className="@container min-w-0 space-y-3 [overflow-wrap:anywhere]" data-testid="g1e-q">
      <div className="flex flex-wrap items-center gap-2">
        <label className="min-w-0 flex-1 basis-32 text-secondary">
          <span className="sr-only">Search questions</span>
          <input
            type="search"
            placeholder="Search questions…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            className={cn("w-full border border-default bg-transparent px-2 py-1 text-primary", RADIUS.control)}
            data-testid="g1e-q-search"
          />
        </label>
        <div className={cn("flex-wrap items-center gap-2", optionsOpen ? "flex" : "hidden @3xl:flex")}
          role="group" aria-label="Show questions" data-testid="g1e-q-chips">
          {chip("all", tokens.some((t) => !chipOfToken(t) && unreadableToken(t)) ? UNAVAILABLE : base?.length ?? null,
            chipTokens.length === 0, () => setTokens(tokens.filter((t) => chipOfToken(t) == null)))}
          {CHIPS.filter((key) => primary(key) && chipShown(key)).map((c) =>
            chip(c, chipCount(c), tokens.includes(chipToken(c)), () => toggleChip(c)))}
        </div>
        <Button size="sm" variant="secondary" aria-expanded={optionsOpen} aria-controls={optionsId}
          onClick={() => setOptionsOpen(!optionsOpen)} data-testid="g1e-q-options">
          Filters &amp; view
        </Button>
        {changesGone && (
          <span className="text-secondary" role="status" data-testid="g1e-q-changes-gone">{CHANGES_GONE_TEXT}</span>
        )}
        {changesLoad.status === "error" && (
          <span className="text-secondary" role="status" data-testid="g1e-q-changes-error">
            Couldn't load what changed since the baseline.{" "}
            <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={retryChanges}>Try again</button>
          </span>
        )}
        {unreadable.map(([key, , retry, load]) => (
          <span key={key} className="text-secondary" role="status" data-testid={`g1e-q-source-error-${key}`}>
            {key === "recommendations" && recsPending
              ? "Suggested fixes are not ready yet." : `Couldn't load ${SOURCE_TEXT[key]}, so its filters match nothing.`}{" "}
            {(load.status === "error" || (key === "recommendations" && recsPending)) && (
              <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={retry}>Try again</button>
            )}
          </span>
        ))}
      </div>

      <div id={optionsId} hidden={!optionsOpen} className="flex flex-wrap items-center gap-3 [&_label]:max-w-full [&_select]:min-w-0" data-testid="g1e-q-filters">
        {CHIPS.filter((key) => !primary(key) && chipShown(key)).map((c) =>
          chip(c, chipCount(c), tokens.includes(chipToken(c)), () => toggleChip(c)))}
        <label className="flex items-center gap-1 text-secondary">
          Cause
          <select value={causeValue} onChange={(e) => setPrefixed("cause", e.target.value)} onFocus={() => setWantRecs(true)} onMouseDown={() => setWantRecs(true)}
            className={cn("border border-default bg-transparent px-2 py-1 text-primary", RADIUS.control)} data-testid="g1e-q-filter-cause">
            <option value="">Any</option>
            {wantRecs && recList == null && <option value="" disabled>Loading…</option>}
            {causes.map((c) => <option key={c.category} value={c.category}>{c.label}</option>)}
            {causeValue && !causes.some((c) => c.category === causeValue) && <option value={causeValue}>{causeValue}</option>}
          </select>
        </label>
        <label className="flex items-center gap-1 text-secondary">
          Owner
          <select value={ownerValue} onChange={(e) => setPrefixed("owner", e.target.value)} onFocus={() => setWantRecs(true)} onMouseDown={() => setWantRecs(true)}
            className={cn("border border-default bg-transparent px-2 py-1 text-primary", RADIUS.control)} data-testid="g1e-q-filter-owner">
            <option value="">Any</option>
            {wantRecs && recList == null && <option value="" disabled>Loading…</option>}
            {owners.map((o) => <option key={o} value={o}>{roleLabel(o)}</option>)}
            {ownerValue && !owners.includes(ownerValue) && <option value={ownerValue}>{roleLabel(ownerValue)}</option>}
          </select>
        </label>
        <label className="flex items-center gap-1 text-secondary">
          Sort
          <select value={sort} onChange={(e) => onRouteChange({ filters: [...tokens], sort: e.target.value as QuestionSort })}
            className={cn("border border-default bg-transparent px-2 py-1 text-primary", RADIUS.control)} data-testid="g1e-q-sort">
            {(Object.keys(SORT_LABEL) as QuestionSort[]).map((s) => <option key={s} value={s}>{SORT_LABEL[s]}</option>)}
          </select>
        </label>
        <details className="relative ml-auto" data-testid="g1e-q-columns">
          <summary className={cn("cursor-pointer list-none border border-default px-2 py-1 text-secondary hover:text-primary", RADIUS.control)}>Columns ▾</summary>
          <div className={cn("absolute right-0 z-10 mt-1 w-52 space-y-1 border border-default bg-surface p-2 shadow-lg", RADIUS.control)}>
            {EXTRA_COLUMNS.map((c) => (
              <label key={c} className="flex items-center gap-2 text-primary">
                <input type="checkbox" checked={extra.has(c)} data-testid={`g1e-q-column-${c}`} onChange={() => setExtra((prev) => {
                  const next = new Set(prev)
                  if (next.has(c)) next.delete(c)
                  else next.add(c)
                  return next
                })} />
                {EXTRA_LABEL[c]}
              </label>
            ))}
          </div>
        </details>
      </div>

      {(idsFilter || narrowed) && (
        <div className="flex flex-wrap items-center gap-2">
          {idsFilter && (
            <span className={cn("inline-flex items-center gap-1 bg-elevated px-3 py-1 text-primary", RADIUS.round)} data-testid="g1e-q-ids-pill">
              {idsFilter.label}: {questionsText(idSet!.size)}
              {onClearIdsFilter && <button type="button" aria-label={`Remove ${idsFilter.label}`} className="text-muted hover:text-primary" onClick={onClearIdsFilter}>✕</button>}
            </span>
          )}
          {tokens.map((t) => {
            const label = t === "is:wrong" ? wrongLabel : tokenLabel(t, causes, measureLabels)
            return (
              <span key={t} className={cn("inline-flex items-center gap-1 bg-elevated px-3 py-1 text-primary", RADIUS.round)} data-testid="g1e-q-pill" data-token={t}>
                {label}
                <button type="button" aria-label={`Remove ${label}`} className="text-muted hover:text-primary"
                  onClick={() => setTokens(tokens.filter((x) => x !== t))}>✕</button>
              </span>
            )
          })}
          {shown && !tokens.some(unreadableToken) && (
            <span role="status" className="text-secondary" data-testid="g1e-q-shown">{shown.length} of {idSet?.size ?? rows.length} shown</span>
          )}
          {idSet && cohort.length < idSet.size && <span role="status">Some questions aren't available in this run.</span>}
          {narrowed && <Button variant="ghost" size="sm" onClick={clearFilters} data-testid="g1e-q-clear">
            {idsFilter ? "Reset within selection" : "Clear filters"}
          </Button>}
        </div>
      )}
      {moved && <p role="status" className="text-secondary" data-testid="g1e-q-moved">The question you reviewed no longer matches these filters.</p>}

      {selectedInOrder.length > 0 && (
        <div className={cn("flex flex-wrap items-center gap-2 border border-default bg-elevated p-2", RADIUS.control)} data-testid="g1e-q-bulk">
          <span className="text-secondary">With {selectedInOrder.length} selected:</span>
          <Button size="sm" variant="secondary" data-testid="g1e-q-bulk-open"
            onClick={() => onOpen(selectedInOrder[0], null, selectedInOrder)}>
            {selectedInOrder.length === 2 ? "Open both" : `Open ${selectedInOrder.length}`}
          </Button>
          <Button size="sm" variant="secondary" aria-expanded={fixesOpen} onClick={() => { setWantRecs(true); setFixesOpen(!fixesOpen) }} data-testid="g1e-q-bulk-fix">Related fixes</Button>
          <Button size="sm" variant="secondary" onClick={() => void copyQuestions()} data-testid="g1e-q-bulk-copy">Copy questions</Button>
          <Button size="sm" variant="ghost" onClick={() => setSelected(new Set())} data-testid="g1e-q-bulk-clear">Clear selection</Button>
          {copied && <span className="text-secondary" role="status" data-testid="g1e-q-bulk-copied">{copied}</span>}
          {fixesOpen && (
            <div className="basis-full" data-testid="g1e-q-bulk-fixes">
              {sources.recommendations === UNAVAILABLE ? (
                <p className="text-secondary" data-testid="g1e-q-bulk-fixes-error">
                  {recsPending ? "Suggested fixes are not ready yet." : "Couldn't load this run's fixes, so none can be listed."}{" "}
                  {(recs.status === "error" || recsPending) && <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={retryRecs}>Try again</button>}
                </p>
              ) : recList == null ? <Skeleton className="h-6 w-1/2" /> : related.length === 0 ? (
                <p className="text-secondary">No related fixes to show for this selection.</p>
              ) : (
                <ul className="space-y-1">
                  {related.map((r) => (
                    <li key={r.recommendation_id} className="flex flex-wrap items-center gap-2" data-testid="g1e-q-bulk-fix-row">
                      {isWithheldFix(r) ? <span className="text-secondary">{FIX_WITHHELD_TEXT}</span> : (
                        <>
                          <span className="text-primary">{recommendationTitle(r, agentNames)}</span>
                          <span className="text-secondary">{roleLabel(r.owner_role)} · {r.confidence}</span>
                          <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenFixes([r.recommendation_id])}>Review suggested fix</button>
                        </>
                      )}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          )}
        </div>
      )}

      {shown == null && <p role="status" className="text-secondary" data-testid="g1e-q-filtering">Filtering questions…</p>}
      {shown == null ? (
        <div className="space-y-2" data-testid="g1e-q-loading" aria-busy="true">
          {[0, 1, 2, 3].map((i) => <Skeleton key={i} className="h-12 w-full" />)}
        </div>
      ) : shown.length === 0 ? (
        <div className="flex flex-wrap items-center gap-3 py-4" data-testid="g1e-q-no-match">
          <p className="text-secondary">{noMatchText}</p>
          {narrowed && <Button variant="secondary" size="sm" onClick={clearFilters} data-testid="g1e-q-no-match-clear">
            {idsFilter ? "Reset within selection" : "Clear filters"}
          </Button>}
        </div>
      ) : (
        // Its own key: a sibling div in this slot must never hand the scroller its node and old scroll offset.
        <div key="scroller" ref={scroller} className={cn("max-h-[70vh] overflow-auto border border-default [overflow-anchor:none]", RADIUS.control)} data-testid="g1e-q-scroll">
          <table className="w-full table-fixed @max-3xl:block @max-3xl:[&_tbody]:block" data-testid="g1e-q-table" data-windowed={windowed || undefined}
            aria-label="Questions and answers" aria-rowcount={order.length + 1}>
            <thead className={cn("sticky top-0 z-[1] bg-surface text-left text-muted", TYPE.small)}>
              <tr className="@max-3xl:flex @max-3xl:[&>th:nth-child(n+3)]:sr-only">
                <th className="w-8 p-2"><input type="checkbox" aria-label="Select every shown question" checked={allShownSelected} onChange={toggleAll} data-testid="g1e-q-select-all" /></th>
                <th className="w-56 p-2">Question</th>
                <th className="w-36 p-2">Result</th>
                <th className="w-48 p-2">Why</th>
                {comparable && <th className="w-28 p-2">Change</th>}
                {EXTRA_COLUMNS.filter((c) => extra.has(c)).map((c) => <th key={c} className="w-40 p-2">{EXTRA_LABEL[c]}</th>)}
              </tr>
            </thead>
            <tbody>
              {start > 0 && <tr aria-hidden className="@max-3xl:block" style={{ height: offsets[start] }}><td colSpan={columns} /></tr>}
              {visible.map((row, i) => (
                <QuestionRow
                  key={row.question.question_id}
                  row={row}
                  index={start + i}
                  extra={extra}
                  deepLinks={deepLinks}
                  askingGroupId={askingGroupId}
                  grants={grants}
                  onOpenGrant={onOpenGrant}
                  selected={selected.has(row.question.question_id)}
                  open={openId === row.question.question_id}
                  cursor={cursor === row.question.question_id}
                  comparable={comparable}
                  changesLoading={changeMap == null}
                  onToggle={() => toggleRow(row.question.question_id)}
                  onOpen={(trigger) => { setCursor(row.question.question_id); onOpen(row.question.question_id, trigger, order) }}
                />
              ))}
              {windowed && end < shown.length && <tr aria-hidden className="@max-3xl:block" style={{ height: offsets[shown.length] - offsets[end] }}><td colSpan={columns} /></tr>}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}

/** Why, in plain words; a missing grant stays the link to its checklist row (ux-spec copy rules). */
function Why({ row, grants = [], onOpenGrant }: GrantLinks & { row: Row }) {
  const check = row.question.checks.find((c) => c.check_id === ANSWER_CHECK)
  if (row.state === "not_evaluable" && check != null && missingGrantOf(check.reason, grants) != null) {
    return <ReasonText code={check.reason} evidence={check} grants={grants} onOpenGrant={onOpenGrant} />
  }
  return <>{whyLine(row)}</>
}

function QuestionRow({ row, index, extra, deepLinks, askingGroupId = null, grants, onOpenGrant, selected, open, cursor, comparable, changesLoading, onToggle, onOpen }: GrantLinks & {
  row: Row
  deepLinks: DeepLinksState
  /** the run's asking group, whose aid every Genie One link carries. */
  askingGroupId?: string | null
  index: number
  extra: ReadonlySet<ExtraColumn>
  selected: boolean
  open: boolean
  cursor: boolean
  comparable: boolean
  changesLoading: boolean
  onToggle: () => void
  onOpen: (trigger: HTMLElement) => void
}) {
  const q = row.question
  const display = ANSWER_STATE_DISPLAY[row.state]
  const opener = useRef<HTMLButtonElement>(null)
  const onKeyDown = (event: ReactKeyboardEvent<HTMLButtonElement>) => {
    if (event.key === " ") { event.preventDefault(); if (!event.repeat) onToggle() }
  }
  return (
    <tr
      className={cn("border-t border-default align-top @max-3xl:grid @max-3xl:grid-cols-[2rem_minmax(0,1fr)] @max-3xl:[&>td:not(:first-child)]:col-start-2 @max-3xl:[&>td]:py-1",
        open && "bg-accent/5", cursor && "outline outline-1 -outline-offset-1 outline-accent/40")}
      aria-rowindex={index + 2}
      data-testid="g1e-q-row"
      data-question-id={q.question_id}
      data-index={index}
      data-state={row.state}
      data-errored={q.repeats_errored > 0 || undefined}
      data-cursor={cursor || undefined}
      aria-current={open || undefined}
    >
      <td className="p-2"><input type="checkbox" aria-label={`Select ${q.question_id}`} checked={selected} onChange={onToggle} data-testid="g1e-q-select" /></td>
      <td className="p-2">
        <button type="button" ref={opener} data-open onClick={(e) => {
          const selection = document.getSelection()
          if (e.detail && selection?.rangeCount && !selection.isCollapsed && selection.getRangeAt(0).intersectsNode(e.currentTarget)) return
          onOpen(e.currentTarget)
        }} onKeyDown={onKeyDown}
          className="max-w-full text-left whitespace-normal text-primary underline-offset-4 select-text hover:text-accent hover:underline"
          data-testid="g1e-q-open">
          {q.question}
        </button>
        <div className={cn("mt-0.5 flex flex-wrap gap-1.5 text-muted", TYPE.small)}>
          {q.kind === "must_never_break" && <span>Must never break</span>}
          {/* ADR-113 increment 4 (lane Q23): a conversation is one row; its line names its verdict and any wrong turn. */}
          {q.conversation && <span data-testid="g1e-q-conversation">{conversationRowText(q.conversation)}</span>}
          {q.repeats_errored > 0 && <span data-testid="g1e-q-errored">{q.repeats_errored} {q.repeats_errored === 1 ? "repeat" : "repeats"} errored</span>}
          {/* NIGHT-1 item 7: each repeat's conversation, on the row itself. */}
          <RepeatGenieOneLinks repeats={q.repeats} state={deepLinks} testId="g1e-q-row-genie-one" groupId={askingGroupId} />
        </div>
      </td>
      <td className="p-2">
        <StatusPill className="whitespace-normal" tone={display.tone} icon={display.icon}
          word={row.by === "you" ? display.word : resultLabel(q, display.word)} data-testid="g1e-q-outcome" />
        <span className={cn("ml-1 text-muted", TYPE.small)}>{row.by === "you" ? "Your review" : "This run"}</span>
        {q.inconsistent && <div className={cn("text-secondary", TYPE.small)} data-testid="g1e-q-varied">{variedLineText(q.repeats.length, q.answer_outcome)}</div>}
        <div><SavedGrade result={q} testId="g1e-q" onConfirm={() => { if (opener.current) onOpen(opener.current) }} /></div>
      </td>
      <td className="p-2 text-secondary" data-testid="g1e-q-why"><Why row={row} grants={grants} onOpenGrant={onOpenGrant} /></td>
      {comparable && <td className="p-2 text-secondary @max-3xl:before:content-['Change:_']" data-testid="g1e-q-vs">
        {changesLoading ? "…" : row.change ? CHANGE_CELL[row.change] : "–"}
      </td>}
      {EXTRA_COLUMNS.filter((c) => extra.has(c)).map((c) => (
        <td key={c} data-label={EXTRA_LABEL[c]} className="p-2 text-secondary @max-3xl:before:mr-1 @max-3xl:before:content-[attr(data-label)]" data-testid={c === "cited" ? "g1e-q-cited" : `g1e-q-cell-${c}`}>
          {c === "cited" ? <Cited row={row} /> : c === "question_id" ? <span className={cn(TYPE.code)}>{q.question_id}</span>
            : c === "repeats" ? repeatsCell(q)
              : c === "genie_one" ? <GenieOneCell question={q} deepLinks={deepLinks} groupId={askingGroupId} />
                : <CheckCell question={q} checkId={c} grants={grants} onOpenGrant={onOpenGrant} />}
        </td>
      ))}
    </tr>
  )
}

function CheckCell({ question, checkId, grants, onOpenGrant }: GrantLinks & { question: Row["question"]; checkId: string }) {
  const check = question.checks.find((x) => x.check_id === checkId)
  if (check == null) return <span className="text-muted">–</span>
  // A facts check the reference query's rows made unnecessary says so.
  const notNeeded = checkReasonText(checkId, check.reason, check, { rowsDecided: rowsDecided(question.checks) }) === ROWS_DECIDED_TEXT
  return (
    <>
      <OutcomeBadge outcome={check.outcome} />
      {(notNeeded || reasonText(check.reason, check)) && (
        <p className={cn("mt-1 text-muted", TYPE.small)} data-testid={`g1e-q-reason-${checkId}`}>
          {notNeeded ? ROWS_DECIDED_TEXT : <ReasonText code={check.reason} evidence={check} grants={grants} onOpenGrant={onOpenGrant} />}
        </p>
      )}
    </>
  )
}

/** The conversation the run left in Genie One (`deep_links`); not the M3-A "as the evaluation role". */
function GenieOneCell({ question, deepLinks, groupId = null }: { question: Row["question"]; deepLinks: DeepLinksState; groupId?: string | null }) {
  const href = question.repeats.find((r) => r.deep_link)?.deep_link ?? null
  return href ? <GenieOneLink href={href} state={deepLinks} testId="g1e-q-deep-link" groupId={groupId} /> : <span className="text-muted">–</span>
}
