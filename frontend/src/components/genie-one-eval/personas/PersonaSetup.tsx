/** Setup and Access share one registry and checklist. Runs include all saved personas;
 * only suggestions and optional setup guidance can be hidden. */
import { type ReactNode, useState } from "react"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Skeleton } from "@/components/ui/skeleton"
import { GrantText } from "../scope/GrantText"
import {
  getGenieOneEvalScope,
  listGenieOneEvalPersonaSuggestions,
  listGenieOneEvalScopePersonas,
  upsertGenieOneEvalScopePersona,
} from "@/lib/api"
import { isNotFound } from "@/lib/genie-one-eval"
import { adoptScope } from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import type {
  Persona, PersonaSetupState, PersonaSetupStep, PersonaSuggestion, PersonaUpsertRequest, Scope, ScopeDomain,
} from "@/types"
import { RelativeTime } from "../RelativeTime"
import { SCOPE_LOAD_ERROR_TEXT } from "../scope/scope-copy"
import { useLoad, type Load } from "../v2/results/useLoad"
import { StatusPill, type Tone } from "../v2/shell/visual"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import {
  ADD_BY_HAND_TEXT,
  ADD_PERSONA_LABEL,
  AS_ME_TEXT,
  ASSUME_CONSOLE_TEXT,
  ASSUME_WHO_TEXT,
  CANCEL_LABEL,
  CHECK_AGAIN_LABEL,
  CHECKED_PREFIX,
  CHECKING_LABEL,
  CHECKLIST_TITLES,
  DOMAINS_LABEL,
  EDIT_PERSONA_LABEL,
  EVAL_ONLY_STATE_TEXT,
  GROUP_SUBSTEPS,
  NAME_LABEL,
  NAME_PROBLEM_TEXT,
  NAME_TAKEN_TEXT,
  NOT_CHECKED_TEXT,
  NO_SCOPE_DOMAINS_TEXT,
  NO_SUGGESTIONS_TEXT,
  PERSONAS_LOAD_FAILED_TEXT,
  PERSONAS_NOT_BUILT_TEXT,
  PERSONAS_WHY,
  ROLE_GROUP_LABEL,
  ROLE_GROUP_PROBLEM_TEXT,
  SAVED_HEADING,
  SAVED_TEXT,
  SAVE_LABEL,
  SAVE_NOT_BUILT_TEXT,
  SAVE_SUGGESTION_LABEL,
  SAVING_LABEL,
  SCOPE_GONE_TEXT,
  SETUP_STATE_WORDS,
  SHARED_ROLE_TEXT,
  SQL_NEVER_RUN_TEXT,
  STEP_ORDER,
  SUGGESTIONS_HEADING,
  SUGGESTIONS_INTRO,
  SUGGESTIONS_LOAD_FAILED_TEXT,
  SUGGESTIONS_REASON_TEXT,
  TRY_AGAIN_LABEL,
  assumeFlowSteps,
  domainNamer,
  domainsText,
  isRoleGroup,
  lockedScopeText,
  personaIdFrom,
  proposedRoleGroupText,
  roleGroupText,
  saveErrorText,
  setupStateOf,
  stepStatusOf,
  stepStatusWord,
  stepText,
  suggestionKindText,
} from "./personas-copy"

/** Saves one persona; null on success, else the words for why not. */
type SavePersona = (personaId: string, body: PersonaUpsertRequest) => Promise<string | null>

const STATE_TONE: Readonly<Record<PersonaSetupState, { tone: Tone; icon: string }>> = {
  ok: { tone: "right", icon: "✓" },
  missing: { tone: "warning", icon: "!" },
  unknown: { tone: "neutral", icon: "?" },
  shared_role: { tone: "warning", icon: "⚠" },
}

const small = cn("text-secondary", TYPE.small)

function LoadFailed({ text, testId, onRetry }: { text: string; testId: string; onRetry: () => void }) {
  return (
    <div className="flex flex-wrap items-center gap-2" role="alert" data-testid={`${testId}-error`}>
      <p className="text-secondary">{text}</p>
      <Button variant="ghost" size="sm" onClick={onRetry} data-testid={`${testId}-retry`}>{TRY_AGAIN_LABEL}</Button>
    </div>
  )
}

/** A read's loading, 501 and failure states; its data through `children`. */
export function Loaded<T>({ load, testId, failedText, onRetry, children }: {
  load: Load<T>; testId: string; failedText: string; onRetry: () => void; children: (data: T) => ReactNode
}) {
  if (load.status === "loading") return <Skeleton className="h-10 w-full" role="status" data-testid={`${testId}-loading`}>
    <span className="sr-only">{CHECKING_LABEL}</span>
  </Skeleton>
  if (load.status === "not_built") return <p className="text-secondary" data-testid={`${testId}-not-built`}>{PERSONAS_NOT_BUILT_TEXT}</p>
  if (load.status === "error") return <LoadFailed text={isNotFound(load.error) ? SCOPE_GONE_TEXT : failedText} testId={testId} onRetry={onRetry} />
  return <>{children(load.data)}</>
}

type FormState = null | { mode: "add" } | { mode: "edit"; persona: Persona }

/** `canEdit` is admin-only; the PUT's 403 is still the backstop. */
export function PersonaSetup({ scopeId, canEdit: admin, onForbidden, now, scopeLocked = false, scopeLoad: supplied }: {
  scopeId: string; canEdit: boolean; onForbidden: () => void; now?: number
  /** Access owns the current scope; standalone Setup reads its own. */
  scopeLoad?: Load<Scope>
  /** Fixed scope, named but never picked here. */
  scopeLocked?: boolean
}) {
  const [ownScope, retryScope] = useLoad(supplied ? null : `persona-scope:${scopeId}`, async () => {
    const result = await getGenieOneEvalScope(scopeId)
    if (result.built && !adoptScope(result.data, scopeId)) throw new Error("Invalid scope")
    return result
  }, onForbidden)
  const scopeLoad = supplied ?? ownScope
  const definition = scopeLoad.status === "ready" ? scopeLoad.data.definition : null
  const canEdit = admin === true && definition != null
  const scopeDomains = definition?.domains ?? []
  const scopeName = typeof definition?.name === "string" ? definition.name.trim() : ""
  const [savedLoad, retrySaved] = useLoad(`personas:${scopeId}`, async () => {
    const result = await listGenieOneEvalScopePersonas(scopeId)
    if (result.built && (result.data?.scope_id !== scopeId || !Array.isArray(result.data.personas)
      || result.data.personas.some((p) => p?.scope_id !== scopeId || !p.persona_id || !p.role_group))) {
      throw new Error("Invalid persona registry")
    }
    return result
  }, onForbidden)
  const saved = savedLoad.status === "ready" ? savedLoad.data.personas : null
  const configured = saved != null && saved.length > 0
  // Standalone Setup opens on its configured scope's suggestions. In the wizard only an
  // explicit request loads them; closing and reopening doesn't repeat that read.
  const [expanded, setExpanded] = useState<boolean | null>(null)
  const requested = expanded != null || (!scopeLocked && configured)
  const open = expanded ?? requested
  const [suggestLoad, retrySuggest] = useLoad(requested ? `persona-suggestions:${scopeId}` : null, async () => {
    const result = await listGenieOneEvalPersonaSuggestions(scopeId)
    if (result.built && (result.data?.scope_id !== scopeId || !Array.isArray(result.data.suggestions))) {
      throw new Error("Invalid persona suggestions")
    }
    return result
  }, onForbidden)
  const [form, setForm] = useState<FormState>(null)
  const domainName = domainNamer(scopeDomains)
  const savedIds = new Set(saved?.map((p) => p.persona_id))
  const save: SavePersona = async (personaId, body) => {
    try {
      const result = await upsertGenieOneEvalScopePersona(scopeId, personaId, body)
      if (!result.built) return SAVE_NOT_BUILT_TEXT
      retrySaved()
      return null
    } catch (error) {
      return saveErrorText(error)
    }
  }
  return (
    <div className="min-w-0 space-y-2 wrap-anywhere" data-testid="g1e-persona-setup" data-scope-locked={scopeLocked}>
      {scopeLocked && <p className={small} data-testid="g1e-persona-setup-scope">{lockedScopeText(scopeName)}</p>}
      {!supplied && <p className={small} data-testid="g1e-personas-as-me">{AS_ME_TEXT}</p>}
      {!supplied && scopeLoad.status !== "ready" && (
        <Loaded load={scopeLoad} testId="g1e-personas-scope" failedText={SCOPE_LOAD_ERROR_TEXT} onRetry={retryScope}>{() => null}</Loaded>
      )}
      <Loaded load={savedLoad} testId="g1e-personas-saved" failedText={PERSONAS_LOAD_FAILED_TEXT} onRetry={retrySaved}>
        {({ personas }) => (
          <>
            <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-1">
              {configured ? <h3 className={TYPE.h3}>{SAVED_HEADING}</h3> : (
                <p className="text-secondary" data-testid="g1e-personas-eval-only-state">{EVAL_ONLY_STATE_TEXT}</p>
              )}
              <div className="flex min-w-0 flex-wrap items-center gap-2">
                <Button variant="link" size="sm" className="h-auto whitespace-normal px-0" aria-expanded={open}
                  onClick={() => setExpanded(!open)} data-testid="g1e-personas-choice-setup">
                  {open ? "Hide suggestions" : configured ? "Show suggestions" : canEdit ? "Set up personas" : "About personas"}
                </Button>
                {canEdit && (configured || open) && !form && (
                  <Button variant="secondary" size="sm" onClick={() => setForm({ mode: "add" })} data-testid="g1e-personas-add">{ADD_PERSONA_LABEL}</Button>
                )}
              </div>
            </div>
            {(configured || open || form) && (
              <div className={small} data-testid="g1e-personas-why">
                {PERSONAS_WHY.map((line) => <p key={line}>{line}</p>)}
              </div>
            )}
            {canEdit && form && (
              <PersonaForm
                key={form.mode === "edit" ? form.persona.persona_id : "add"}
                initial={form.mode === "edit" ? form.persona : null}
                scopeDomains={scopeDomains}
                domainName={domainName}
                takenIds={savedIds}
                onSave={save}
                onDone={() => setForm(null)}
              />
            )}
            {(open || suggestLoad.status === "error" || suggestLoad.status === "not_built") && (
              <section className="space-y-2" data-testid="g1e-personas-suggestions">
                <h3 className={TYPE.h3}>{SUGGESTIONS_HEADING}</h3>
                <Loaded load={suggestLoad} testId="g1e-personas-suggestions" failedText={SUGGESTIONS_LOAD_FAILED_TEXT} onRetry={retrySuggest}>
                  {({ suggestions, reason }) => suggestions.length === 0 ? (
                    <>
                      <p className="text-secondary" role="status" data-testid="g1e-personas-suggestions-reason">
                        {(reason && SUGGESTIONS_REASON_TEXT[reason]) || NO_SUGGESTIONS_TEXT}
                      </p>
                      {canEdit && <p className={small} data-testid="g1e-personas-add-by-hand">{ADD_BY_HAND_TEXT}</p>}
                    </>
                  ) : (
                    <>
                      <p className={small}>{SUGGESTIONS_INTRO}</p>
                      <ul className="divide-y divide-default">
                        {suggestions.map((s) => (
                          <SuggestionRow key={s.persona_id} suggestion={s} domainName={domainName} saved={savedIds.has(s.persona_id)}
                            canEdit={canEdit} onSave={save} />
                        ))}
                      </ul>
                    </>
                  )}
                </Loaded>
              </section>
            )}
            {configured && (
              <ul className="space-y-3" data-testid="g1e-personas-saved">
                {personas.map((p) => (
                  <PersonaRow key={p.persona_id} persona={p} domainName={domainName} now={now} onCheckAgain={retrySaved}
                    onEdit={canEdit ? () => setForm({ mode: "edit", persona: p }) : undefined} />
                ))}
              </ul>
            )}
          </>
        )}
      </Loaded>
    </div>
  )
}

function SuggestionRow({ suggestion: s, domainName, saved, canEdit, onSave }: {
  suggestion: PersonaSuggestion; domainName: (key: string) => string; saved: boolean; canEdit: boolean; onSave: SavePersona
}) {
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const save = async () => {
    setSaving(true)
    setError(null)
    const problem = await onSave(s.persona_id, { name: s.name, role_group: s.proposed_role_group, description: null, domains: s.domains })
    setSaving(false)
    setError(problem)
  }
  return (
    <li className="flex flex-wrap items-start justify-between gap-3 py-2" data-testid="g1e-personas-suggestion" data-kind={s.kind}>
      <div className="min-w-0">
        <p className="font-medium text-primary">{s.name}</p>
        <p className={small} data-testid="g1e-personas-suggestion-kind">{suggestionKindText(s, domainName)}</p>
        <p className={cn("wrap-anywhere text-muted", TYPE.small)} data-testid="g1e-personas-suggestion-role-group">{proposedRoleGroupText(s.proposed_role_group)}</p>
        {error != null && <p className={small} role="alert" data-testid={`g1e-personas-suggestion-error-${s.persona_id}`}>{error}</p>}
      </div>
      {saved ? (
        <span className={small} data-testid={`g1e-personas-suggestion-saved-${s.persona_id}`}>{SAVED_TEXT}</span>
      ) : canEdit && (
        <Button variant="secondary" size="sm" disabled={saving} onClick={() => void save()} data-testid={`g1e-personas-save-${s.persona_id}`}>
          {saving ? SAVING_LABEL : SAVE_SUGGESTION_LABEL}
        </Button>
      )}
    </li>
  )
}

/** A step's SQL to copy: the data grant's only. Never the assume step's: Assume is granted on the group in the
 * workspace's or the account's group settings (api 1.76). Never the group step's, even from an older backend: an
 * account group is made in the account console, and CREATE GROUP makes a workspace-local group Unity Catalog can't
 * grant to (api 1.79). */
function stepSql(step: PersonaSetupStep): string | null {
  return step.step === "data_grant" && step.status === "missing" && typeof step.sql === "string" && step.sql.trim() ? step.sql : null
}

/** api 1.80: how to grant Assume, step by step, naming whom it goes to; words only, never SQL, never a button. */
function AssumeFlow({ personaId, missing }: { personaId: string; missing: boolean }) {
  return (
    <div className={cn("mt-1", small)} data-testid={`g1e-personas-assume-${personaId}`}>
      <p data-testid={`g1e-personas-assume-who-${personaId}`}>{ASSUME_WHO_TEXT}</p>
      <details open={missing}>
        <summary className="cursor-pointer">How to give the app Act as</summary>
        <ol className="list-decimal space-y-0.5 pl-5" data-testid={`g1e-personas-assume-flow-${personaId}`}>
          {assumeFlowSteps().map((line) => (
            <li key={line} data-testid={`g1e-personas-assume-flow-step-${personaId}`}>{line}</li>
          ))}
        </ol>
        <p className="mt-1" data-testid={`g1e-personas-assume-console-${personaId}`}>{ASSUME_CONSOLE_TEXT}</p>
      </details>
    </div>
  )
}

function StepRow({ personaId, step, now }: {
  personaId: string; step: PersonaSetupStep; now?: number
}) {
  const status = stepStatusOf(step.status)
  const sql = stepSql(step)
  const key = `${personaId}-${step.step}`
  // api 1.76: when the evaluation job last checked the assume step (the group and data steps are probed at each read).
  const checkedAt = step.step === "assume" && typeof step.checked_at === "string" && step.checked_at !== "" ? step.checked_at : null
  return (
    <li className="py-2" data-testid="g1e-personas-step" data-step={step.step} data-status={status}>
      <div className="flex flex-wrap items-baseline justify-between gap-x-3">
        <span className="font-medium text-primary">{CHECKLIST_TITLES[step.step]}</span>
        <span className={cn("text-muted", TYPE.small)} data-testid={`g1e-personas-step-status-${key}`}>{stepStatusWord(step.step, status, step.reason)}</span>
      </div>
      <p className={small} data-testid={`g1e-personas-step-text-${key}`}>{stepText(step.step, status, sql != null, step.reason)}</p>
      {step.step === "group" && (
        <details className={small} open={status === "missing"}>
          <summary className="cursor-pointer">Account group setup</summary>
          <ol className="list-decimal space-y-0.5 pl-5" data-testid={`g1e-personas-group-substeps-${personaId}`}>
            {GROUP_SUBSTEPS.map((line) => <li key={line}>{line}</li>)}
          </ol>
        </details>
      )}
      {step.step === "assume" && status !== "ok" && <AssumeFlow personaId={personaId} missing={status === "missing"} />}
      {checkedAt != null && (
        <p className={cn("text-muted", TYPE.small)} data-testid={`g1e-personas-step-checked-${key}`}>{CHECKED_PREFIX}<RelativeTime iso={checkedAt} now={now} /></p>
      )}
      {sql != null && (
        <>
          <p className={cn("mt-1 text-warning-foreground", TYPE.small)} data-testid={`g1e-personas-never-run-${personaId}`}>{SQL_NEVER_RUN_TEXT}</p>
          <div data-testid={`g1e-personas-sql-${key}`}>
            <GrantText text={sql} copyLabel="Copy the SQL for group read access" />
          </div>
        </>
      )}
    </li>
  )
}

function PersonaRow({ persona: p, domainName, now, onEdit, onCheckAgain }: {
  persona: Persona; domainName: (key: string) => string; now?: number; onEdit?: () => void; onCheckAgain: () => void
}) {
  const setup = p.setup
  // Only the steps this version names, in the order they're set up.
  const steps = setup == null || !Array.isArray(setup.steps) ? []
    : STEP_ORDER.flatMap((name) => setup.steps.filter((s) => s?.step === name))
  const complete = steps.length === STEP_ORDER.length && steps.every((s, i) => s.step === STEP_ORDER[i] && s.status === "ok")
  const state = setup == null ? null : setup.status === "ok" && !complete ? "unknown" : setupStateOf(setup.status)
  return (
    <li className={cn("min-w-0 border border-default p-3", RADIUS.control)} data-testid={`g1e-personas-saved-${p.persona_id}`} data-state={state ?? "not_checked"}>
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div className="min-w-0">
          <p className="font-medium text-primary">{p.name}</p>
          <p className={cn("wrap-anywhere", small)}>{roleGroupText(p.role_group)}</p>
          <p className={small}>{DOMAINS_LABEL}: {domainsText(Array.isArray(p.domains) ? p.domains : [], domainName)}</p>
        </div>
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          {state != null && (
            <StatusPill className="whitespace-normal" tone={STATE_TONE[state].tone} icon={STATE_TONE[state].icon}
              word={<span data-testid={`g1e-personas-state-${p.persona_id}`}>{SETUP_STATE_WORDS[state]}</span>} />
          )}
          <Button variant="secondary" size="sm" onClick={onCheckAgain} data-testid={`g1e-personas-check-again-${p.persona_id}`}>
            {CHECK_AGAIN_LABEL}
          </Button>
          {onEdit && <Button variant="ghost" size="sm" onClick={onEdit} data-testid={`g1e-personas-edit-${p.persona_id}`}>{EDIT_PERSONA_LABEL}</Button>}
        </div>
      </div>
      {setup == null ? (
        <p className={cn("mt-1", small)} data-testid={`g1e-personas-not-checked-${p.persona_id}`}>{NOT_CHECKED_TEXT}</p>
      ) : (
        <>
          {/* Walk 3 (L3-33): one checked time. A step with its own check time (Assume's job check) says it there, so the
              read's own time, always "just now", isn't shown beside it. */}
          {setup.probed_at && !steps.some((s) => typeof s.checked_at === "string" && s.checked_at !== "") && (
            <p className={cn("mt-1 text-muted", TYPE.small)}>{CHECKED_PREFIX}<RelativeTime iso={setup.probed_at} now={now} /></p>
          )}
          {state === "shared_role" && <p className={cn("mt-1 text-warning-foreground", TYPE.small)} data-testid={`g1e-personas-shared-${p.persona_id}`}>{SHARED_ROLE_TEXT}</p>}
          <ul className="mt-1 divide-y divide-default">
            {steps.map((s) => <StepRow key={s.step} personaId={p.persona_id} step={s} now={now} />)}
          </ul>
        </>
      )}
    </li>
  )
}

/** Adding a persona by hand, or editing a saved one (its ID kept); the registry is edited here whatever the suggestions say. */
function PersonaForm({ initial, scopeDomains, domainName, takenIds, onSave, onDone }: {
  initial: Persona | null
  scopeDomains: readonly ScopeDomain[]
  domainName: (key: string) => string
  takenIds: ReadonlySet<string>
  onSave: SavePersona
  onDone: () => void
}) {
  const [name, setName] = useState(initial?.name ?? "")
  const [roleGroup, setRoleGroup] = useState(initial?.role_group ?? "")
  const [domains, setDomains] = useState<string[]>(initial?.domains ?? [])
  const [error, setError] = useState<string | null>(null)
  const [saving, setSaving] = useState(false)
  // The scope's domains, and any the persona already names, so an edit never drops one silently.
  const choices = [...new Set([...scopeDomains.map((d) => d.tag_key), ...(initial?.domains ?? [])])]
  const toggle = (key: string) => setDomains((now) => (now.includes(key) ? now.filter((k) => k !== key) : [...now, key]))

  const submit = async () => {
    const trimmed = name.trim()
    const id = initial?.persona_id ?? personaIdFrom(trimmed)
    if (trimmed === "" || id == null) return setError(NAME_PROBLEM_TEXT)
    if (initial == null && takenIds.has(id)) return setError(NAME_TAKEN_TEXT)
    if (!isRoleGroup(roleGroup.trim())) return setError(ROLE_GROUP_PROBLEM_TEXT)
    setError(null)
    setSaving(true)
    const body: PersonaUpsertRequest = {
      name: trimmed, role_group: roleGroup.trim(), description: initial?.description ?? null,
      domains: choices.filter((k) => domains.includes(k)),
      // api 1.200 (L5): expect_defaults is retired (a persona's expectation is its group's access); never sent
    }
    const problem = await onSave(id, body)
    setSaving(false)
    if (problem == null) onDone()
    else setError(problem)
  }

  return (
    <div className={cn("min-w-0 space-y-3 border border-default p-3", RADIUS.control)} data-testid="g1e-personas-form">
      <div className="grid grid-cols-1 gap-3 min-[640px]:grid-cols-2">
        <label className="block min-w-0">
          <span className="font-medium text-primary">{NAME_LABEL}</span>
          <Input className="mt-1 h-9" value={name} onChange={(e) => setName(e.target.value)} maxLength={100} data-testid="g1e-personas-form-name" />
        </label>
        <label className="block min-w-0">
          <span className="font-medium text-primary">{ROLE_GROUP_LABEL}</span>
          <Input className="mt-1 h-9" value={roleGroup} onChange={(e) => setRoleGroup(e.target.value)} maxLength={128} data-testid="g1e-personas-form-role-group" />
        </label>
      </div>
      <fieldset className="min-w-0">
        <legend className="font-medium text-primary">{DOMAINS_LABEL}</legend>
        {choices.length === 0 ? (
          <p className={small}>{NO_SCOPE_DOMAINS_TEXT}</p>
        ) : (
          <div className="mt-1 flex flex-wrap gap-3">
            {choices.map((key) => (
              <label key={key} className="flex min-w-0 items-center gap-1.5 text-primary">
                <input type="checkbox" checked={domains.includes(key)} onChange={() => toggle(key)} data-testid={`g1e-personas-form-domain-${key}`} />
                {domainName(key)}
              </label>
            ))}
          </div>
        )}
      </fieldset>
      {error != null && <p className={small} role="alert" data-testid="g1e-personas-form-error">{error}</p>}
      <div className="flex flex-wrap gap-2">
        <Button variant="secondary" size="sm" disabled={saving} onClick={() => void submit()} data-testid="g1e-personas-form-save">
          {saving ? SAVING_LABEL : SAVE_LABEL}
        </Button>
        <Button variant="ghost" size="sm" onClick={onDone} data-testid="g1e-personas-form-cancel">{CANCEL_LABEL}</Button>
      </div>
    </div>
  )
}
