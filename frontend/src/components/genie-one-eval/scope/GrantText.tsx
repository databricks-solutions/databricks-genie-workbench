import { CheckCheck, Copy } from "lucide-react"
import { useEffect, useState, type ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { COPIED_FLAG_MS } from "@/hooks/useCopiedFlag"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

/** Only the exact text shown can be copied. A rejected clipboard request never says "Copied". */
export function CopyGrantText({ text, label, testId, ownerLabel }: {
  text: string; label?: string; testId?: string; ownerLabel?: string
}) {
  const [state, setState] = useState<"idle" | "copying" | "copied" | "failed">("idle")
  useEffect(() => {
    if (state !== "copied") return
    const timer = setTimeout(() => setState("idle"), COPIED_FLAG_MS)
    return () => clearTimeout(timer)
  }, [state])
  const copy = async () => {
    setState("copying")
    try {
      await navigator.clipboard.writeText(text)
      setState("copied")
    } catch {
      setState("failed")
    }
  }
  const pending = state === "copying"
  const Icon = state === "copied" ? CheckCheck : Copy
  return (
    <>
      <Button variant="secondary" size="sm" className="h-auto min-h-8 max-w-full wrap-anywhere whitespace-normal"
        onClick={copy} disabled={pending} aria-busy={pending} aria-label={ownerLabel ?? label} data-testid={testId}>
        {!ownerLabel && <Icon className="mr-1 h-3.5 w-3.5" aria-hidden />}
        <span role="status">{pending ? "Copying…" : state === "copied" ? "Copied" : ownerLabel ?? "Copy"}</span>
      </Button>
      {state === "failed" && <p role="alert" className={cn("text-warning-foreground", TYPE.small)}>Couldn’t copy. Select the text and copy it manually.</p>}
    </>
  )
}

/** Source, group and persona SQL use the same display. Only the caller can add a confirmation action. */
export function GrantText({ text, testId, copyTestId, copyLabel, ownerLabel, children }: {
  text: string; testId?: string; copyTestId?: string; copyLabel?: string; ownerLabel?: string; children?: ReactNode
}) {
  return (
    <div className="min-w-0 space-y-2">
      <pre className={cn("max-h-48 overflow-auto whitespace-pre-wrap wrap-anywhere bg-slate-800 p-3 text-slate-100", RADIUS.control, TYPE.small)}
        data-code data-testid={testId}>{text}</pre>
      <div className="flex flex-wrap items-center gap-2">
        <CopyGrantText key={text} text={text} label={copyLabel} ownerLabel={ownerLabel} testId={copyTestId} />
        {children}
      </div>
    </div>
  )
}
