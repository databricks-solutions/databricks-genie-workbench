import { CheckCheck, Copy, ExternalLink } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import {
  HIDDEN_CARD_TEXT,
  HIDDEN_CATEGORY,
  openAssetText,
  questionCount,
  recommendationLabel,
  recommendationTitle,
} from "@/lib/genie-one-eval"
import type { Recommendation } from "@/types"
import { ArtifactDownloadButton } from "./ArtifactDownloadButton"
import { useCopiedFlag } from "@/hooks/useCopiedFlag"
import { safeHref } from "@/lib/safe-href"  // A stored link opens only an http(s) page

/** The question IDs a fix should change, from `expected_effect` (package/recommendation.yaml). */
function expectedQuestions(rec: Recommendation): string[] {
  const ids = rec.expected_effect?.question_ids
  return Array.isArray(ids) ? ids.filter((id): id is string => typeof id === "string") : []
}

function firstEvidence(rec: Recommendation): string | null {
  const items = rec.evidence?.items
  if (!Array.isArray(items)) return null
  const detail = (items[0] as { detail?: unknown } | undefined)?.detail
  return typeof detail === "string" && detail !== "" ? detail : null
}

function prerequisites(rec: Recommendation): string[] {
  const items = rec.prerequisites?.items
  if (!Array.isArray(items)) return []
  return items.map((i) => (i as { text?: unknown }).text).filter((t): t is string => typeof t === "string" && t !== "")
}

interface RecommendationCardProps {
  rec: Recommendation
  onForbidden: () => void
}

/**
 * One recommendation (ux-spec Recommendations tab): what to change,
 * Likely or Possible, the proposed content, and Copy, the download and the
 * asset link. Nobody here applies it.
 */
export function RecommendationCard({ rec, onForbidden }: RecommendationCardProps) {
  const [copied, markCopied] = useCopiedFlag()
  const hidden = rec.category === HIDDEN_CATEGORY
  const label = recommendationLabel(rec.confidence)
  const fixes = expectedQuestions(rec).length
  const evidence = firstEvidence(rec)
  const prereqs = prerequisites(rec)

  function copy() {
    void navigator.clipboard.writeText(rec.proposed_content)
    markCopied()
  }

  return (
    <Card className="space-y-2 p-4" data-testid="g1e-rec-card" data-recommendation-id={rec.recommendation_id} data-hidden={hidden || undefined}>
      <div className="flex items-start gap-2">
        <h4 className="min-w-0 flex-1 break-words text-sm font-medium text-primary" data-testid="g1e-rec-title">{recommendationTitle(rec)}</h4>
        {label && <Badge variant={label === "Likely" ? "default" : "secondary"} data-testid="g1e-rec-label">{label}</Badge>}
      </div>
      {hidden && <p className="text-sm text-secondary" data-testid="g1e-rec-hidden-note">{HIDDEN_CARD_TEXT}</p>}
      {(fixes > 0 || evidence) && (
        <p className="text-xs text-muted" data-testid="g1e-rec-meta">
          {fixes > 0 && <>Fixes {questionCount(fixes)}</>}
          {fixes > 0 && evidence && " · "}
          {evidence && <>Evidence: {evidence}</>}
        </p>
      )}
      {prereqs.length > 0 && (
        <ul className="list-disc pl-5 text-xs text-secondary" data-testid="g1e-rec-prerequisites">
          {prereqs.map((text) => <li key={text}>{text}</li>)}
        </ul>
      )}
      <pre className="max-h-48 overflow-auto whitespace-pre-wrap rounded-md bg-slate-800 p-3 text-xs text-slate-100" data-testid="g1e-rec-content">
        {rec.proposed_content}
      </pre>
      <div className="flex flex-wrap items-center gap-2">
        <Button variant="secondary" size="sm" onClick={copy} data-testid="g1e-rec-copy">
          {copied ? <CheckCheck className="mr-1 h-3.5 w-3.5" aria-hidden /> : <Copy className="mr-1 h-3.5 w-3.5" aria-hidden />}
          {copied ? "Copied" : hidden ? "Copy access request" : "Copy"}
        </Button>
        <ArtifactDownloadButton recommendationId={rec.recommendation_id} artifact={rec.artifact} onForbidden={onForbidden} />
        {rec.open_asset_url && (
          <a
            href={safeHref(rec.open_asset_url) ?? undefined}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1 text-sm text-accent underline-offset-4 hover:underline"
            data-testid="g1e-rec-open-asset"
          >
            {openAssetText(rec.target_ref)}
            <ExternalLink className="h-3 w-3" aria-hidden />
          </a>
        )}
      </div>
    </Card>
  )
}
