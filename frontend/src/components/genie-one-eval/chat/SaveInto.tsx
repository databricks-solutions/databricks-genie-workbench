/**
 * where the chat's draft saves. An authored benchmark (GET /benchmarks), whose newest version
 * the draft opens from, or a new benchmark, which the draft starts at its first save. A draft's target is set when the
 * draft is made (CreateDraftRequest.benchmark_id), so once the chat has a draft the picker shows its target, fixed.
 *
 * Before the chat has a draft, picking a benchmark opens one from it (client.create), and the face tells the chat
 * (draft_opened), so the agent's session adopts that draft rather than starting another. Type, radius and
 * font come only from the shared tokens and components.
 */
import { useEffect, useState, type RefObject } from "react"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import { FIELD_FOCUS } from "./field-focus"
import type { Benchmark, Draft } from "@/types"
import type { DraftClient } from "./draft-types"
import { NEW_BENCHMARK_TEXT, SAVE_INTO_LABEL } from "./chat-copy"

export function SaveInto({ client, draft, draftId, onOpened, name, selectRef }: {
  client: DraftClient
  draft: Draft | null
  draftId: string | null
  /** The panel opened a draft from a benchmark. */
  onOpened: (draft: Draft) => void
  name: string
  /** chat-3s: the picker, for the first screen's "Add to a benchmark" to focus and open. */
  selectRef?: RefObject<HTMLSelectElement | null>
}) {
  const [benchmarks, setBenchmarks] = useState<Benchmark[] | null>(null)
  const [opening, setOpening] = useState(false)
  const [problem, setProblem] = useState<string | null>(null)

  useEffect(() => {
    if (!client.benchmarks) return
    let live = true
    client.benchmarks().then((all) => { if (live) setBenchmarks(all.filter((b) => b.source === "authored")) }, () => {
      if (live) setBenchmarks([])
    })
    return () => { live = false }
  }, [client])

  const target = draft?.benchmark_id ?? ""
  const fixed = draftId != null
  const canOpen = !fixed && client.create != null

  const pick = async (benchmarkId: string) => {
    if (!canOpen || !client.create) return
    setOpening(true)
    setProblem(null)
    try {
      onOpened(await client.create(name, benchmarkId || null))
    } catch {
      setProblem("Couldn't open the benchmark. Try again.")
    } finally {
      setOpening(false)
    }
  }

  if (benchmarks == null) return null
  return (
    <div className="space-y-1" data-testid="g1e-chat-save-into">
      <label className="block space-y-1">
        <span className={TYPE.label}>{SAVE_INTO_LABEL}</span>
        <select ref={selectRef}
          className={cn("block w-full border border-default bg-surface px-2 py-1.5 text-primary disabled:opacity-70", FIELD_FOCUS, RADIUS.control)}
          value={target}
          disabled={!canOpen || opening}
          onChange={(e) => void pick(e.target.value)}
          data-testid="g1e-chat-save-into-picker"
        >
          <option value="">{NEW_BENCHMARK_TEXT}</option>
          {benchmarks.map((b) => <option key={b.benchmark_id} value={b.benchmark_id}>{b.name}</option>)}
          {target && !benchmarks.some((b) => b.benchmark_id === target) && <option value={target}>{target}</option>}
        </select>
      </label>
      {problem && <p className={cn(TYPE.small, "text-danger-foreground")} role="alert">{problem}</p>}
    </div>
  )
}
