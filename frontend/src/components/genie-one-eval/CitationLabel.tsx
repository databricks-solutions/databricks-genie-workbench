/**
 * One citation as every surface shows it, Chat's included. Its label, linked only as
 * lib/safe-href's citationLink allows: a workspace object's only on the workspace's own host, and a web citation with
 * its site's host beside the label and an "external" mark. Anything else the citation holds is never shown.
 */
import type { ReactNode } from "react"
import { ExternalLink } from "lucide-react"
import { useWorkspaceHost } from "@/hooks/useWorkspaceHost"
import { citationLink } from "@/lib/safe-href"
import type { Citation } from "@/types"

export const EXTERNAL_WORD = "external"

export function CitationLabel({ citation, children, className = "text-accent underline-offset-4 hover:underline" }: {
  citation: Pick<Citation, "kind" | "url" | "label">
  /** The label as the surface words it; the citation's own label by default. */
  children?: ReactNode
  className?: string
}) {
  const host = useWorkspaceHost()
  const { href, externalHost } = citationLink(citation, host)
  const text = children ?? citation.label
  const external = externalHost != null && (
    <span className="text-muted" data-testid="g1e-citation-external">
      {" "}({externalHost ? `${externalHost}, ${EXTERNAL_WORD}` : EXTERNAL_WORD})
    </span>
  )
  if (href == null) return <>{text}{external}</>
  return (
    <>
      <a href={href} target="_blank" rel="noopener noreferrer" className={className} data-kind={citation.kind}>
        {text}
        <ExternalLink className="ml-0.5 inline h-3 w-3" aria-hidden />
      </a>
      {external}
    </>
  )
}

/** A list of citations in one line, "<lead>: a, b", each through CitationLabel; `empty` when there are none. */
export function CitationList({ citations, lead, empty, className, testId }: {
  citations: readonly Pick<Citation, "kind" | "url" | "label">[]
  lead: string
  empty: string
  className?: string
  testId?: string
}) {
  if (citations.length === 0) return <p className={className} data-testid={testId}>{empty}</p>
  return (
    <p className={className} data-testid={testId}>
      {lead}:{" "}
      {citations.map((c, i) => (
        <span key={`${c.kind}:${c.url}:${i}`}>{i > 0 && ", "}<CitationLabel citation={c} /></span>
      ))}
    </p>
  )
}
