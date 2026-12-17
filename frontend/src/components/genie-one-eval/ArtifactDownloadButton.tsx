import { useState } from "react"
import { Download } from "lucide-react"
import { Button } from "@/components/ui/button"
import { downloadGenieOneEvalRecommendationArtifact } from "@/lib/api"
import { downloadText, errorMessage, isForbidden, saveTextFile } from "@/lib/genie-one-eval"
import type { Artifact } from "@/types"

interface ArtifactDownloadButtonProps {
  recommendationId: string
  artifact: Artifact
  onForbidden: () => void
}

/**
 * Downloads a recommendation's artifact (`GET /recommendations/{id}/artifact`).
 * A failure shows inline under this button only, so the other cards are
 * untouched (ux-spec Recommendations tab, Failed).
 */
export function ArtifactDownloadButton({ recommendationId, artifact, onForbidden }: ArtifactDownloadButtonProps) {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  async function download() {
    setBusy(true)
    setError(null)
    try {
      const result = await downloadGenieOneEvalRecommendationArtifact(recommendationId)
      if (!result.built) {
        setError("Downloads aren't in this version yet.")
        return
      }
      const { body, media_type, filename } = result.data
      saveTextFile(body, media_type || artifact.media_type, filename ?? artifact.filename)
    } catch (err) {
      if (isForbidden(err)) onForbidden()
      else setError(`Couldn't download the file. ${errorMessage(err, "")}`.trim())
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="contents">
      <Button variant="secondary" size="sm" onClick={() => void download()} disabled={busy} data-testid="g1e-rec-download">
        <Download className="mr-1 h-3.5 w-3.5" aria-hidden />
        {downloadText(artifact)}
      </Button>
      {error && (
        <p className="basis-full text-xs text-danger" role="alert" data-testid="g1e-rec-download-error">{error}</p>
      )}
    </div>
  )
}
