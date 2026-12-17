/**
 * SU-1 (a): the benchmark home card's two parts that long names stress. The origin pill ("Generated
 * from <scope>") truncates with an ellipsis and carries its full text as its title; the card's title wraps at word
 * boundaries and breaks inside a word only when one word is longer than the line.
 */
import { StatusPill } from "../shell/visual"
import { originText } from "../benchmark-home/benchmark-page-view"
import { cn } from "@/lib/utils"
import type { Benchmark } from "@/types"

/** A benchmark's source glyph on its pill. */
const sourceIcon =(b: Pick<Benchmark, "source">) => (b.source === "generated" ? "◆" : b.source === "imported" ? "⇣" : "✎")

/**
 * Where its questions came from. On a card it's one line that truncates, the full text as its title (SU-1 (a)). In the
 * list view it wraps, as table has it (`wrap`).
 */
export function OriginPill({ benchmark: b, wrap = false }: { benchmark: Pick<Benchmark, "origin" | "source" | "name" | "kind">; wrap?: boolean }) {
  const full = originText(b)
  if (wrap) {
    return <StatusPill tone="neutral" icon={sourceIcon(b)} word={full} className="whitespace-normal" data-testid="g1e-benchmarks-origin-pill" />
  }
  return (
    <StatusPill
      tone="neutral"
      icon={sourceIcon(b)}
      word={<span className="block min-w-0 truncate" data-testid="g1e-benchmarks-origin-word">{full}</span>}
      title={full}
      className="max-w-full min-w-0"
      data-testid="g1e-benchmarks-origin-pill"
    />
  )
}

/** A benchmark's name as the card's title button: word wrap, never a break inside every word. */
export function BenchmarkTitle({ name, onOpen }: { name: string; onOpen: () => void }) {
  return (
    <button
      type="button"
      className={cn("min-w-0 break-words text-left font-medium text-primary hover:text-accent")}
      onClick={onOpen}
      data-testid="g1e-benchmarks-open"
    >
      {name}
    </button>
  )
}
