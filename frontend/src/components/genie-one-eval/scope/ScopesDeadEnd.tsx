import { Button } from "@/components/ui/button"
import { BACK_TO_SCOPES_TEXT } from "@/lib/genie-one-eval-scope"

/**
 * A dead end nothing on the page changes (a 501, or a scope that isn't there): its reason and one way on, back to
 * Benchmarks (there is no scopes list). The way back is a link, not a filled primary.
 */
export function ScopesDeadEnd({ text, onBackToBenchmarks, testId }: { text: string; onBackToBenchmarks: () => void; testId: string }) {
  return (
    <div className="flex flex-wrap items-center gap-3" data-testid={testId}>
      <p className="text-secondary" data-testid={`${testId}-text`}>{text}</p>
      <Button variant="link" className="h-auto px-0" onClick={onBackToBenchmarks} data-testid={`${testId}-back`}>{BACK_TO_SCOPES_TEXT}</Button>
    </div>
  )
}
