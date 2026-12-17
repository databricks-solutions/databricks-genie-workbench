import { Copy, CheckCheck } from "lucide-react"
import { useCopiedFlag } from "@/hooks/useCopiedFlag"

interface CopyableCodeBlockProps {
  code: string
  /** Accessible name of the copy button. */
  copyLabel?: string
  testId?: string
  /** Called after each copy. */
  onCopy?: () => void
}

/** A dark code block with a copy button; shared by Auto-Optimize and Genie One Eval. */
export function CopyableCodeBlock({ code, copyLabel = "Copy to clipboard", testId, onCopy }: CopyableCodeBlockProps) {
  const [copied, markCopied] = useCopiedFlag()

  function handleCopy() {
    navigator.clipboard.writeText(code)
    markCopied()
    onCopy?.()
  }

  return (
    <div className="relative mt-2" data-testid={testId}>
      <pre className="rounded-md bg-slate-800 text-slate-100 text-xs p-3 pr-10 overflow-x-auto whitespace-pre-wrap">
        {code}
      </pre>
      <button
        type="button"
        onClick={handleCopy}
        className="absolute top-2 right-2 p-1 rounded bg-slate-700 hover:bg-slate-600 text-slate-300 transition-colors"
        title={copyLabel}
        aria-label={copyLabel}
      >
        {copied ? <CheckCheck className="w-3.5 h-3.5" /> : <Copy className="w-3.5 h-3.5" />}
      </button>
    </div>
  )
}
