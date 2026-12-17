/**
 * SU-1 (b) (api 1.206): Setup's default asking group, beside the Act as block: its current name,
 * where it came from, and (for an admin) a field to change or clear it. A save checks the app can act as the group, and
 * the steps it names are words (the account console), never SQL.
 */
import { useEffect, useState } from "react"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { getGenieOneEvalDefaultAskingGroup, saveGenieOneEvalDefaultAskingGroup } from "@/lib/api"
import type { DefaultAskingGroupSetting } from "@/types"
import { DEFAULT_GROUP_INTRO_TEXT, DEFAULT_GROUP_NONE_TEXT, defaultGroupSourceText } from "./default-asking-group-copy"

function errorText(error: unknown): string {
  return error instanceof Error && error.message ? error.message : "Something went wrong."
}

export function DefaultAskingGroupField({ admin, onChanged }: { admin: boolean; onChanged?: () => void }) {
  const [setting, setSetting] = useState<DefaultAskingGroupSetting | null>(null)
  const [value, setValue] = useState("")
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const show = (next: DefaultAskingGroupSetting) => {
    setSetting(next)
    setValue(next.group_name ?? "")
  }

  useEffect(() => {
    let live = true
    // In a promise, so a failed read is the field's own error line, never the page's
    Promise.resolve()
      .then(() => getGenieOneEvalDefaultAskingGroup())
      .then((next) => { if (live) show(next) })
      .catch((e: unknown) => { if (live) setError(errorText(e)) })
    return () => { live = false }
  }, [])

  const save = async (next: string | null) => {
    setBusy(true)
    setError(null)
    try {
      show(await saveGenieOneEvalDefaultAskingGroup(next))
      onChanged?.()
    } catch (e) {
      setError(errorText(e))
    } finally {
      setBusy(false)
    }
  }

  const changed = setting != null && value.trim() !== (setting.group_name ?? "")
  return (
    <section className="rounded-md border border-default px-3 py-3" data-testid="g1e-default-group">
      <h3 className="text-sm font-semibold text-primary">Default asking group</h3>
      <p className="mt-1 text-xs text-muted">{DEFAULT_GROUP_INTRO_TEXT}</p>
      {setting == null && error == null && <p className="mt-1 text-xs text-muted">Reading the setting…</p>}
      {setting != null && (
        <>
          <p className="mt-1 text-sm text-primary" data-testid="g1e-default-group-name">
            {setting.group_name ?? DEFAULT_GROUP_NONE_TEXT}
          </p>
          <p className="mt-0.5 text-xs text-muted" data-testid="g1e-default-group-source">{defaultGroupSourceText(setting)}</p>
          {admin && (
            <div className="mt-2 flex flex-wrap items-center gap-2">
              <Input
                aria-label="Default asking group"
                className="h-8 max-w-md text-sm"
                placeholder="Account group's display name"
                value={value}
                onChange={(e) => setValue(e.target.value)}
                disabled={busy}
                data-testid="g1e-default-group-input"
              />
              <Button size="sm" onClick={() => save(value.trim() || null)} disabled={busy || !changed} data-testid="g1e-default-group-save">
                Save
              </Button>
              {setting.group_name != null && (
                <Button size="sm" variant="ghost" onClick={() => save(null)} disabled={busy} data-testid="g1e-default-group-clear">
                  Clear
                </Button>
              )}
            </div>
          )}
          {setting.steps.length > 0 && (
            <ul className="mt-2 list-disc space-y-1 pl-5 text-sm text-secondary" data-testid="g1e-default-group-steps">
              {setting.steps.map((step) => <li key={step}>{step}</li>)}
            </ul>
          )}
        </>
      )}
      {error != null && <p className="mt-2 text-sm text-warning" role="alert" data-testid="g1e-default-group-error">{error}</p>}
    </section>
  )
}
