import { useLayoutEffect, useRef, useState } from "react"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import type { DraftQuestion, DraftSource, DraftTool } from "@/types"
import type { CitedSource } from "./AnswerJudging"
import { SourceSearch } from "./ExpectedPicker"
import { CANCEL_TEXT, FIX_SOURCES_HELP, SAVE_SOURCES_TEXT, SAVING_SOURCES_TEXT, sourceName, toolName } from "./chat-copy"
import type { DraftClient } from "./draft-types"
import { asDraftSource } from "./live-ask"
import type { DraftActions } from "./useDraft"

const sourceKey = (s: DraftSource) => `${s.kind}:${s.ref}`
const toolKey = (t: DraftTool) => `${t.kind}:${t.name}`

function toggle(keys: Set<string>, key: string) {
  const next = new Set(keys)
  if (next.has(key)) next.delete(key)
  else next.add(key)
  return next
}

/** A citation is a suggestion, not an expectation. Match by identity, never by display name. */
function optionsFor(current: DraftSource[], cited: readonly CitedSource[], added: DraftSource[]) {
  const options = new Map(current.map((s) => [sourceKey(s), s]))
  const citations = new Set<string>()
  for (const c of cited) {
    const source = asDraftSource(c)
    if (!source) continue
    const key = sourceKey(source)
    citations.add(key)
    const existing = options.get(key)
    const name = existing?.name?.trim() || (c.label !== c.ref && c.label?.trim())
    options.set(key, name ? { ...source, name } : source)
  }
  for (const source of added) options.set(sourceKey(source), source)
  return { options, citations }
}

export function SourceCorrection({ id, question, cited, client, draft, pending, onClose, onSavingChange }: {
  id: string
  question: DraftQuestion
  cited: readonly CitedSource[]
  client?: Pick<DraftClient, "searchAssets" | "toolsSeen">
  draft: DraftActions
  pending: boolean
  onClose: (saved: boolean) => void
  onSavingChange?: (saving: boolean) => void
}) {
  const current = question.expected_sources
  const tools = question.expected_tools ?? []
  // Both lists are replaced as a whole. Don't overwrite changes made in the workspace while this editor was open.
  const snapshot = JSON.stringify([current, tools])
  const [initial] = useState(snapshot)
  const changedElsewhere = initial !== snapshot
  const [added, setAdded] = useState<DraftSource[]>([])
  const [selected, setSelected] = useState(() => new Set(current.map(sourceKey)))
  const [removedTools, setRemovedTools] = useState(() => new Set<string>())
  const [state, setState] = useState<"idle" | "saving" | "failed">("idle")
  const submitting = useRef(false)
  const form = useRef<HTMLFieldSetElement>(null)
  // Only reveal the focused editor as its results grow, not the end of the conversation.
  useLayoutEffect(() => {
    const el = form.current
    if (!el || typeof ResizeObserver === "undefined") return
    const observer = new ResizeObserver(() => {
      if (!el.matches(":focus-within")) return
      const pane = el.closest('[role="log"]')
      if (pane) el.scrollIntoView({ block: el.offsetHeight > pane.clientHeight ? "start" : "nearest" })
    })
    observer.observe(el)
    return () => observer.disconnect()
  }, [])
  const { options, citations } = optionsFor(current, cited, added)
  const picked = [...options.values()].filter((s) => selected.has(sourceKey(s)))
  const keptTools = tools.filter((t) => !removedTools.has(toolKey(t)))
  const sourcesChanged = current.length !== picked.length || current.some((s) => !selected.has(sourceKey(s)))
  const saving = state === "saving"
  const busy = draft.busy || pending || saving
  const canSave = !busy && !changedElsewhere && (sourcesChanged || removedTools.size > 0)
  const failure = !draft.problemAt || draft.problemAt === `sources:${question.id}` ? draft.problem : null
  const save = async () => {
    if (!canSave || submitting.current) return
    submitting.current = true
    onSavingChange?.(true)
    setState("saving")
    const ok = await draft.correct(question.id, {
      ...(sourcesChanged && { expected_sources: picked }),
      ...(removedTools.size > 0 && { expected_tools: keptTools }),
    }).catch(() => false)
    submitting.current = false
    onSavingChange?.(false)
    if (!form.current) return
    setState(ok ? "idle" : "failed")
    if (ok) onClose(true)
  }
  const add = (source: DraftSource) => {
    const key = sourceKey(source)
    if (!options.has(key)) setAdded((prev) => [...prev, source])
    setSelected((prev) => new Set(prev).add(key))
    return true
  }
  return (
    <fieldset id={id} ref={form} className={cn(TYPE.small, "min-w-0 scroll-my-2 space-y-2 border border-default px-3 py-3 text-primary", RADIUS.control)}
      data-testid="g1e-live-sources-form" onKeyDown={(e) => {
        if (e.key === "Escape" && !e.nativeEvent.isComposing) {
          e.stopPropagation()
          if (!submitting.current) onClose(false)
        }
      }}>
      <legend className="px-1 font-medium">{FIX_SOURCES_HELP}</legend>
      {(client?.searchAssets || client?.toolsSeen) && (
        <SourceSearch sources={picked} tools={keptTools} busy={busy} saving={saving} onPick={add}
          searchAssets={client.searchAssets} toolsSeen={client.toolsSeen} />
      )}
      <div className="max-h-52 overflow-y-auto">
        {[...options].map(([key, source]) => (
          <label key={key} className="flex min-h-8 cursor-pointer flex-wrap items-center gap-x-2 py-1">
            <input type="checkbox" className="size-4 accent-accent" checked={selected.has(key)} disabled={busy}
              onChange={() => setSelected((prev) => toggle(prev, key))} data-testid="g1e-live-source-option" />
            <span className="min-w-0 flex-1 [overflow-wrap:anywhere]">
              {sourceName(source)}
              {source.kind === "table_or_metric_view" && source.name && source.ref !== source.name &&
                <span className="block text-muted">{source.ref}</span>}
            </span>
            <span className="text-muted">{citations.has(key) ? "Cited" : current.some((s) => sourceKey(s) === key) ? "In draft" : "Added"}</span>
          </label>
        ))}
        {tools.map((tool) => (
          <label key={toolKey(tool)} className="flex min-h-8 items-center gap-2 [overflow-wrap:anywhere]">
            <input type="checkbox" className="size-4 accent-accent" checked={!removedTools.has(toolKey(tool))} disabled={busy}
              onChange={() => setRemovedTools((prev) => toggle(prev, toolKey(tool)))} />
            {toolName(tool)} <span className="text-muted">Tool</span>
          </label>
        ))}
      </div>
      {!saving && changedElsewhere && <p role="alert">Sources changed in the draft. Close and reopen to review them.</p>}
      {sourcesChanged && question.graded_by && <p className="text-secondary">This keeps the answer text but clears its Right grade in the draft.</p>}
      {state === "failed" && !changedElsewhere && <p className="text-danger-foreground" role="alert">{failure || "Couldn't save sources. Try again."}</p>}
      <div className="flex flex-wrap items-center gap-2">
        <Button type="button" size="sm" disabled={!canSave} aria-busy={saving || undefined}
          onClick={() => void save()} data-testid="g1e-live-save-sources">{SAVE_SOURCES_TEXT}</Button>
        <Button type="button" size="sm" variant="ghost" disabled={saving} onClick={() => { if (!submitting.current) onClose(false) }}
          data-testid="g1e-live-sources-cancel">{CANCEL_TEXT}</Button>
        <span role="status" className="text-secondary">{saving && SAVING_SOURCES_TEXT}</span>
      </div>
    </fieldset>
  )
}
