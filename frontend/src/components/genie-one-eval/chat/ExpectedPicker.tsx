/**
 * chat-3ag one picker for a question's expected sources and tools, in the kinds people think in:
 * Table, Metric view, Genie Agent, Dashboard, Skill, MCP. Its search finds the workspace's tables, metric views,
 * Genie Agents and dashboards by name, through the scope picker's search (GET /scopes/assets, as the caller), and the
 * skills and MCP servers the user's runs have called (TL1's tools-seen). A name typed with no match is offered as a
 * skill or an MCP server by that name. Each result shows its kind as a chip, its name and its path.
 *
 * A picked asset, skill or MCP server becomes an expected source (ADR-116 section 12.1: an MCP server and a skill
 * are source kinds, never per-tool expectations), one draft edit with its whole list. A question's older expected tools
 * (question_set 1.20) are listed and removed beside them, and never added to. Type, radius and font come only from the
 * shared tokens and components.
 */
import { useEffect, useId, useRef, useState, type KeyboardEvent, type ReactNode, type RefObject } from "react"
import { Button } from "@/components/ui/button"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import type { DraftSource, DraftTool, ScopeAssetOption } from "@/types"
import { FIELD_FOCUS } from "./field-focus"
import { PATH_SHOWN, pathShown, picksFor, type Pick } from "./expected-picks"
import {
  SEARCH_SOURCES_TEXT, SKILL_UNGRADED_TEXT, EXPECT_HELP, EXPECT_KIND_WORD, EXPECT_NONE_TEXT, EXPECT_RESULTS_LABEL, EXPECT_SAVED_TEXT,
  EXPECT_SEARCHING_TEXT, EXPECT_SEARCH_LABEL, EXPECT_SEARCH_PLACEHOLDER, EXPECT_UNSEARCHED_TEXT, REMOVE_TEXT, SOURCE_KIND_WORD,
  SAVING_SOURCES_TEXT, sourceName, toolName, typedAsText,
} from "./chat-copy"

function KindChip({ word }: { word: string }) {
  return (
    <span className={cn(TYPE.small, RADIUS.round, "inline-flex flex-shrink-0 items-center border border-default bg-elevated px-2 font-medium text-secondary")}
      data-testid="g1e-chat-draft-expect-kind">{word}</span>
  )
}

interface SearchProps {
  sources: readonly DraftSource[]
  tools: readonly DraftTool[]
  busy: boolean
  searchAssets?: (q: string) => Promise<ScopeAssetOption[]>
  toolsSeen?: (q: string) => Promise<DraftTool[]>
}

export function ExpectedPicker({ question, sources, tools, busy, problem, graded, onSaveSources, onSaveTools, searchAssets, toolsSeen, actions }: SearchProps & {
  question: string
  graded?: boolean
  /** The draft's refusal in words, shown when a save fails. */
  problem: string | null
  /** One draft edit with the whole list; resolves true once saved. */
  onSaveSources: (sources: DraftSource[]) => Promise<boolean>
  onSaveTools: (tools: DraftTool[]) => Promise<boolean>
  /** The question's other actions (Try live), in the same row as the toggle. */
  actions?: ReactNode
}) {
  const box = useRef<HTMLInputElement>(null)
  const [open, setOpen] = useState(false)
  const [state, setState] = useState<"idle" | "saving" | "saved" | "failed">("idle")
  const submitting = useRef(false)
  const saving = state === "saving"
  const save = async (write: () => Promise<boolean>) => {
    if (busy || submitting.current) return false
    submitting.current = true
    setState("saving")
    const ok = await write().catch(() => false)
    submitting.current = false
    setState(ok ? "saved" : "failed")
    if (document.activeElement === document.body) box.current?.focus()
    return ok
  }
  const count = sources.length + tools.length

  return (
    <div className="space-y-1" data-testid="g1e-chat-draft-expect">
      <div className="flex flex-wrap items-center gap-1">
        {actions}
        <Button size="sm" variant="link" className="h-auto whitespace-normal px-0 py-1 text-left" aria-expanded={open} aria-label={`${SEARCH_SOURCES_TEXT}: ${question}`}
          disabled={saving} onClick={() => { setOpen((o) => !o); setState("idle") }} data-testid="g1e-chat-draft-expect-toggle">
          {SEARCH_SOURCES_TEXT}
        </Button>
      </div>
      {open && (
        <fieldset className={cn("min-w-0 space-y-2 border border-default px-3 py-2", RADIUS.control)} data-testid="g1e-chat-draft-expect-form">
          <legend className={cn(TYPE.small, "px-1 text-secondary")}>{EXPECT_HELP}</legend>
          {graded && <p className={cn(TYPE.small, "text-secondary")}>Changing sources keeps the answer text but clears its Right grade in the draft.</p>}
          {count > 0 && (
            <ul className="space-y-1" aria-busy={saving || undefined}>
              {sources.map((s) => (
                <li key={`s:${s.kind}:${s.ref}`} className={cn(TYPE.small, "flex flex-wrap items-center gap-2")} data-testid="g1e-chat-draft-expect-item">
                  <KindChip word={SOURCE_KIND_WORD[s.kind] ?? s.kind} />
                  <span className="min-w-0 flex-1 break-words text-primary">{sourceName(s)}{s.name && PATH_SHOWN.has(s.kind) && <span className="text-muted"> · {s.ref}</span>}</span>
                  <Button size="sm" variant="ghost" disabled={busy || saving} aria-label={`${REMOVE_TEXT} ${sourceName(s)}: ${question}`}
                    onClick={() => void save(() => onSaveSources(sources.filter((x) => !(x.kind === s.kind && x.ref === s.ref))))}
                    data-testid="g1e-chat-draft-expect-remove">{REMOVE_TEXT}</Button>
                </li>
              ))}
              {tools.map((t) => (
                <li key={`t:${t.kind}:${t.name}`} className={cn(TYPE.small, "flex flex-wrap items-center gap-2")} data-testid="g1e-chat-draft-expect-item">
                  <KindChip word={EXPECT_KIND_WORD[t.kind] ?? t.kind} />
                  <span className="min-w-0 flex-1 break-words text-primary">{toolName(t)}{t.display_name && <span className="text-muted"> · {t.name}</span>}</span>
                  <Button size="sm" variant="ghost" disabled={busy || saving} aria-label={`${REMOVE_TEXT} ${toolName(t)}: ${question}`}
                    onClick={() => void save(() => onSaveTools(tools.filter((x) => !(x.kind === t.kind && x.name === t.name))))}
                    data-testid="g1e-chat-draft-expect-remove">{REMOVE_TEXT}</Button>
                </li>
              ))}
            </ul>
          )}
          <SourceSearch inputRef={box} sources={sources} tools={tools} busy={busy || saving} saving={saving} searchAssets={searchAssets} toolsSeen={toolsSeen}
            onPick={(source) => save(() => onSaveSources([...sources, source]))}
            onPickTool={(tool) => save(() => onSaveTools([...tools, tool]))} />
          {(sources.some((s) => s.kind === "skill") || tools.some((t) => t.kind === "skill")) && (
            <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-expect-skill-ungraded">{SKILL_UNGRADED_TEXT}</p>
          )}
          <p className={cn(TYPE.small, "text-secondary empty:m-0")} role="status">{saving ? SAVING_SOURCES_TEXT : state === "saved" && EXPECT_SAVED_TEXT}</p>
          {state === "failed" && problem && <p className={cn(TYPE.small, "text-danger-foreground")} role="alert">{problem}</p>}
        </fieldset>
      )}
    </div>
  )
}

/** The draft writes a pick immediately. The answer editor stages it alongside the cited sources. */
export function SourceSearch({ sources, tools, busy, saving, searchAssets, toolsSeen, onPick, onPickTool, inputRef }: SearchProps & {
  saving?: boolean
  onPick: (source: DraftSource) => boolean | Promise<boolean>
  /** A plain tool a run called, picked as an expected tool; without it, plain tools aren't offered. */
  onPickTool?: (tool: DraftTool) => boolean | Promise<boolean>
  inputRef?: RefObject<HTMLInputElement | null>
}) {
  const ownRef = useRef<HTMLInputElement>(null)
  const box = inputRef ?? ownRef
  const listId = useId()
  const [typed, setTyped] = useState("")
  const [found, setFound] = useState<{ q: string; assets: ScopeAssetOption[]; seen: DraftTool[]; unsearched: boolean } | null>(null)
  const [active, setActive] = useState(0)
  const q = typed.trim()

  useEffect(() => {
    if (!q) return
    let live = true
    const timer = window.setTimeout(async () => {
      const [assets, seen] = await Promise.all([
        searchAssets ? searchAssets(q).then((a) => ({ a, ok: true }), () => ({ a: [] as ScopeAssetOption[], ok: false })) : { a: [], ok: true },
        toolsSeen?.(q).catch(() => [] as DraftTool[]) ?? [],
      ])
      if (live) setFound({ q, assets: assets.a, seen, unsearched: !assets.ok })
    }, 200)
    return () => { live = false; window.clearTimeout(timer) }
  }, [q, searchAssets, toolsSeen])

  const current = found && found.q === q ? found : null
  const picks = q && current ? picksFor(q, current.assets, current.seen, sources, tools, !!onPickTool) : []
  const optionId = (i: number) => `${listId}-${i}`
  const change = (value: string) => {
    setTyped(value)
    if (value.trim() !== q) setFound(null)
    setActive(0)
  }
  const pick = async (p: Pick) => {
    if (busy) return
    const ok = p.as === "tool" ? await onPickTool?.(p.tool) : await onPick(p.source)
    if (ok && box.current?.value === typed) change("")
    if (document.activeElement === document.body || document.activeElement?.closest('[role="listbox"]')?.id === listId) box.current?.focus()
  }
  const keys = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.nativeEvent.isComposing || saving) return
    if (e.key === "Escape" && typed) {
      e.preventDefault()
      e.stopPropagation()
      change("")
    } else if (picks.length && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
      e.preventDefault()
      const next = (active + (e.key === "ArrowDown" ? 1 : -1) + picks.length) % picks.length
      setActive(next)
      document.getElementById(optionId(next))?.scrollIntoView?.({ block: "nearest" })
    } else if (picks.length && e.key === "Enter") {
      e.preventDefault()
      void pick(picks[Math.min(active, picks.length - 1)])
    }
  }

  return (
    <div className="min-w-0 space-y-1">
      <input ref={box} autoFocus type="search" value={typed} onChange={(e) => change(e.target.value)}
        aria-busy={saving || (!!q && !current) || undefined} readOnly={saving}
        onKeyDown={keys} role="combobox" aria-autocomplete="list" aria-expanded={picks.length > 0}
        aria-controls={picks.length ? listId : undefined} aria-label={EXPECT_SEARCH_LABEL}
        aria-activedescendant={picks.length ? optionId(Math.min(active, picks.length - 1)) : undefined} placeholder={EXPECT_SEARCH_PLACEHOLDER}
        className={cn(TYPE.small, "block w-full min-w-0 border border-default bg-surface px-2.5 py-2 text-primary", FIELD_FOCUS, RADIUS.control)}
        data-testid="g1e-chat-draft-expect-search" />
      {q && !current && <p className={cn(TYPE.small, "text-muted")}>{EXPECT_SEARCHING_TEXT}</p>}
      {current?.unsearched && <p className={cn(TYPE.small, "text-muted")} role="status">{EXPECT_UNSEARCHED_TEXT}</p>}
      {q && current && !current.unsearched && picks.length === 0 && <p className={cn(TYPE.small, "text-muted")}>{EXPECT_NONE_TEXT}</p>}
      {picks.length > 0 && <p className={cn(TYPE.small, "text-muted")}>{picks.length} {picks.length === 1 ? "option" : "options"}</p>}
      {picks.length > 0 && (
        <div id={listId} role="listbox" aria-label={EXPECT_RESULTS_LABEL} className={cn("max-h-48 overflow-y-auto border border-default bg-surface p-1", RADIUS.control)}>
          {picks.map((p, i) => (
            <button key={`${p.as}:${p.kind}:${p.path}`} id={optionId(i)} type="button" role="option" tabIndex={-1}
              aria-selected={i === Math.min(active, picks.length - 1)} disabled={busy}
              onPointerMove={(e) => { if (e.movementX || e.movementY) setActive(i) }} onClick={() => void pick(p)}
              className={cn(TYPE.small, "flex w-full flex-wrap items-center gap-2 px-2 py-1.5 text-left text-primary", RADIUS.control,
                i === Math.min(active, picks.length - 1) ? "bg-elevated" : "hover:bg-elevated")}
              title={p.path && pathShown(p) && p.path !== p.name ? `${p.name}\n${p.path}` : p.name}
              data-testid="g1e-chat-draft-expect-result" data-kind={p.kind}>
              <KindChip word={EXPECT_KIND_WORD[p.kind] ?? p.kind} />
              <span className="min-w-0 flex-[1_1_8rem]">
                <span className="block break-words text-primary">{p.typed ? typedAsText(p.name, p.kind === "mcp_server" ? "mcp" : "skill") : p.name}</span>
                {!p.typed && pathShown(p) && <span className="block break-all text-muted">{p.path}</span>}
              </span>
            </button>
          ))}
        </div>
      )}
    </div>
  )
}
