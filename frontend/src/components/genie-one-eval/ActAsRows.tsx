/**
 * the Setup rows for the groups in use, two per group. Each row's Fix is the manager request:
 * text to copy or send by email. The app sends nothing; the acknowledgement lasts for this session only.
 */
import { useState } from "react"

import {
  actAsPairs,
  acknowledgeManagerRequest,
  isManagerRequestAcknowledged,
  managerRequestText,
  type ActAsPair,
} from "@/lib/genie-one-eval-asking"
import type { ActAsRow } from "@/types"

function FixRow({ pair, groupName }: { pair: ActAsPair; groupName: string }) {
  const [open, setOpen] = useState(false)
  const [acked, setAcked] = useState(() => isManagerRequestAcknowledged(groupName))
  if (!pair.fix) return null
  const text = managerRequestText(pair.fix)
  const acknowledge = () => {
    acknowledgeManagerRequest(groupName)
    setAcked(true)
  }
  const copy = () => {
    void navigator.clipboard?.writeText(text)
    acknowledge()
  }
  const send = () => {
    const href = `mailto:?subject=${encodeURIComponent(pair.fix?.subject ?? "")}&body=${encodeURIComponent(text)}`
    window.location.href = href
    acknowledge()
  }
  return (
    <div className="mt-2 text-sm">
      <button type="button" className="underline" onClick={() => setOpen((value) => !value)}
        data-testid={`${pair.testId}-fix`}>
        Ask the group's manager
      </button>
      {open && (
        <div className="mt-2 space-y-2" data-testid={`${pair.testId}-request`}>
          <pre className="whitespace-pre-wrap rounded border p-2 text-xs">{text}</pre>
          <div className="flex gap-3">
            <button type="button" onClick={copy} data-testid={`${pair.testId}-copy`}>Copy</button>
            <button type="button" onClick={send} data-testid={`${pair.testId}-send`}>Send by email</button>
          </div>
          {acked && <p className="text-muted" data-testid={`${pair.testId}-waiting`}>Waiting for its manager</p>}
        </div>
      )}
    </div>
  )
}

/** The Act-as rows sit in the Setup card's own style, one card for all the groups in use. */
export function ActAsRows({ rows }: { rows: ActAsRow[] }) {
  if (rows.length === 0) return null
  return (
    <section aria-label="Act as this group" data-testid="g1e-act-as-rows" className="rounded-md border border-default">
      <h2 className="px-3 py-2 text-sm font-medium text-primary">Act as this group</h2>
      <div className="divide-y divide-default border-t border-default">
        {rows.map((row) => (
          <div key={row.group_name} className="space-y-3 px-3 py-3" data-testid={`g1e-act-as-group-${row.group_name}`}>
            {actAsPairs(row).map((pair) => (
              <div key={pair.testId} data-testid={pair.testId} data-state={pair.state}>
                <p className="text-sm font-medium">{pair.headline}</p>
                {pair.detail && <p className="text-sm text-muted">{pair.detail}</p>}
                {pair.state !== "ok" && <FixRow pair={pair} groupName={row.group_name} />}
              </div>
            ))}
          </div>
        ))}
      </div>
    </section>
  )
}
