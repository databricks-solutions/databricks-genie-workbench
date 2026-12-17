import { Button } from "@/components/ui/button"
import type { BenchmarkItem } from "@/types"
import { retiredText } from "./benchmark-view"
import type { FixLink, OpenBenchmarkFix } from "./benchmark-view"

/**
 * A retired question's reason. Retired after key wrong, it links to its Benchmark fix: the run
 * that found it, opened on its Fixes. With no fix found it's the reason alone.
 */
export function RetiredLine({ item, fix, onOpenFix, className, ...rest }: {
  item: BenchmarkItem
  fix: FixLink | null
  onOpenFix?: OpenBenchmarkFix
  className?: string
  "data-testid": string
  "data-level"?: string
}) {
  const text = retiredText(item.retired_reason as string)
  if (!fix || !onOpenFix) return <span className={className} {...rest}>{text}</span>
  const { runId, recommendationIds: ids } = fix
  const label = !ids.length ? "View run fixes" : ids.length === 1 ? "Review suggested fix" : `Review ${ids.length} related fixes`
  return (
    <Button variant="link" className="h-auto whitespace-normal px-0 text-left" data-fix-run={runId} {...rest}
      onClick={() => ids.length ? onOpenFix(runId, ids) : onOpenFix(runId)}>
      {text} · {label}
    </Button>
  )
}
