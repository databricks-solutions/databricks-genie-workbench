/** The Benchmarks screen's load error, shared by the list and a benchmark's view (two modules, one card). */
import { Button } from "@/components/ui/button"
import { errorMessage, isUpstream } from "@/lib/genie-one-eval"
import { UpstreamError } from "../../UpstreamError"
import { Card } from "../shell/visual"
import { BENCHMARKS_LOAD_ERROR_TEXT } from "./benchmarks-view"

export function BenchmarksLoadError({ error, onRetry, text = BENCHMARKS_LOAD_ERROR_TEXT }: { error: unknown; onRetry: () => void; text?: string }) {
  if (isUpstream(error)) return <UpstreamError detail={text} onRetry={onRetry} testId="g1e-benchmarks-upstream" />
  return (
    <Card className="flex flex-wrap items-center gap-3" data-testid="g1e-benchmarks-error">
      <p className="text-primary">{text} {errorMessage(error, "")}</p>
      <Button variant="secondary" size="sm" onClick={onRetry}>Try again</Button>
    </Card>
  )
}
