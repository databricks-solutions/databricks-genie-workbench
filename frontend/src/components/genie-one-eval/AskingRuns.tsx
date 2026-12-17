/**
 * each asking run of a run, its status, its page link where the viewer is shown
 * one, and its error in words. Its results open in Genie One with `aid=<group_id>` (withAssumeId).
 */
import { askingRunWords, withAssumeId } from "@/lib/genie-one-eval-asking"
import type { AskingRun } from "@/types"

export function AskingRuns({ runs, openUrl }: { runs: AskingRun[]; openUrl?: string | null }) {
  if (runs.length === 0) return null
  return (
    <section aria-label="Asking runs" data-testid="g1e-asking-runs" className="space-y-2">
      {/* W78 (F-120 10.3): a section of the run page, directly under its h1, so an h2 (Lighthouse heading-order). */}
      <h2 className="text-sm font-medium">Asking runs</h2>
      <ul className="space-y-2">
        {runs.map((run, index) => {
          const words = askingRunWords(run)
          return (
            <li key={`${run.group_name}-${index}`} className="text-sm" data-testid="g1e-asking-run"
              data-group={run.group_name}>
              <p className="font-medium">{words.title}</p>
              <p className="text-muted">{words.status}</p>
              {words.clearing && (
                <p className="text-muted" data-testid="g1e-asking-run-clearing">{words.clearing}</p>
              )}
              {/* CV1 F: the asking group's child run is its own job run; the run page's one primary link is "Job run". */}
              {run.run_page_url && (
                <a href={run.run_page_url} target="_blank" rel="noreferrer" className="underline"
                  data-testid="g1e-asking-run-link">Asked as {run.group_name} (its own job run)</a>
              )}
              {words.error && (
                <p className="text-destructive" data-testid="g1e-asking-run-error">{words.error}</p>
              )}
              {openUrl && run.group_id && (
                <a href={withAssumeId(openUrl, run.group_id)} target="_blank" rel="noreferrer" className="underline"
                  data-testid="g1e-asking-run-genie-one">Open in Genie One</a>
              )}
            </li>
          )
        })}
      </ul>
    </section>
  )
}
