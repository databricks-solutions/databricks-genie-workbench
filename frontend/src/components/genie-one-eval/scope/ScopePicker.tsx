import { Fragment, useCallback, useEffect, useLayoutEffect, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { Card } from "../v2/shell/visual"
import { Input } from "@/components/ui/input"
import { Skeleton } from "@/components/ui/skeleton"
import { Tooltip } from "@/components/ui/tooltip"
import {
  createGenieOneEvalScope,
  getGenieOneEvalScope,
  getGenieOneEvalScopeAccess,
  listGenieOneEvalScopes,
  resolveGenieOneEvalScope,
  saveGenieOneEvalScope,
} from "@/lib/api"
import {
  EMPTY_DEFINITION_TEXT,
  EMPTY_RESOLUTION_TEXT,
  NEWER_VERSION_TEXT,
  NOT_RESOLVED_TEXT,
  NO_PLAN_SAVED_TEXT,
  PICK_SOMETHING_TEXT,
  DISCARD_TEXT,
  LOAD_LATEST_TEXT,
  REAPPLY_TEXT,
  STALE_TEXT,
  UNSAVED_CHANGES_HEADING,
  SCOPES_NOT_BUILT_TEXT,
  SCOPE_NOT_FOUND_TEXT,
  adoptResolve,
  adoptScope,
  adoptVersionRef,
  browserTimeZone,
  isScopeSummaryRow,
  pickKey,
  routeErrorOf,
  capEstimateOf,
  nameFromPicks,
  freeScopeName,
  nameTakenText,
  renamedToFreeText,
  USE_FREE_NAME_LABEL,
  deprecatedToLeaveOut,
  assetLabelsOf,
  excludesOf,
  isDeprecated,
  scopeCapHintText,
  scopeExcludeOf,
  scopeInputFrom,
  scopeAssetRefOf,
  scopeDomainOf,
  scopeErrorText,
  scopeIdFrom,
  scopeIdProblem,
} from "@/lib/genie-one-eval-scope"
import type { Readiness, Resolution, Scope, ScopeAssetOption, ScopeAssetRef, ScopeDefinition, ScopeDefinitionInput, ScopeDomain, ScopeExclude } from "@/types"
import { domainDisplayName, domainPathText } from "@/lib/genie-one-eval-display"
import { confirmationLost } from "@/lib/genie-one-eval"
import { PendingHelp } from "../PendingHelp"
import { UpstreamError } from "../UpstreamError"
import { AssetPicker } from "./AssetPicker"
import type { TreeLens } from "./AssetPicker"
import { ReadinessSummary } from "./ReadinessSummary"
import { YourScope } from "./YourScope"
import type { YourScopeFigures } from "./YourScope"
import { holdersOf } from "./selection"
import { accessViewOf } from "../v2/new-scope/access-view"
import { useLoad } from "../v2/results/useLoad"

const NO_FORBIDDEN = () => {}
const NO_TAKEN: ReadonlySet<string> = new Set()
import {
  SCOPE_LOAD_ERROR_TEXT,
  SCOPE_KEEP_EDITS_TEXT,
  SCOPE_REAPPLY_TEXT,
  SCOPE_RESOLVE_ERROR_TEXT,
  SCOPE_SAVE_ERROR_TEXT,
  DEPRECATED_TEXT,
  EMPTY_SELECTION_HELP,
  EXCLUDING_LABEL,
  PUT_BACK_TEXT,
  leftOutDeprecatedText,
  NAME_BLANK_TEXT,
  UNSENDABLE_PICK_TEXT,
  RENAME_CANCEL_LABEL,
  RENAME_LABEL,
  SAVE_AND_CHECK_HELP,
  SAVE_AND_CHECK_TEXT,
  YOUR_SCOPE_HEADING,
  assetKindText,
  failureKindOf,
  planVersionText,
  saveAsVersionText,
  scopeChangesText,
  selectedText,
  versionText,
} from "./scope-copy"
import type { FailureKind } from "./scope-copy"
import { ScopesDeadEnd } from "./ScopesDeadEnd"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

export interface ScopePickerProps {
  /** The scope to open, or null for a new scope (`?new_scope=1`). */
  scopeId: string | null
  /** A 403: the parent shows the shared no-access state. */
  onForbidden: () => void
  /** **Open it** on a 409 `scope_exists`: opens that scope. */
  onOpenScope: (scopeId: string) => void
  /** **Plan**: opens the plan step of this scope. */
  onOpenPlan: (scopeId: string) => void
  /** After the first successful check of a new scope (the URL change remounts this picker). */
  onCreated?: (scopeId: string) => void
  /** Back to Benchmarks, the one way on from a 501 or a scope that isn't there. */
  onBackToBenchmarks: () => void
  /** The plan button's word: New scope's wizard says Continue (UX-v2-11). */
  planLabel?: string
  /** Whether the asset list lists any domain, and whether the domain list was unreadable; see AssetPicker. */
  onDomainsListed?: (listed: boolean, unreadable: boolean) => void
  /** The tree's lens, the wizard's View by (Catalog when absent). */
  lens?: TreeLens
  onPickerIntent?: (lens: TreeLens) => void
  onPlannedChange?: (planned: boolean | null) => void
  /** A3 (pre-walk review 2): whether the picker holds picks, exclusions or a rename it hasn't saved; the wizard asks before leaving. */
  onUnsavedChange?: (unsaved: boolean) => void
}

/** One picked domain or asset; `domain` or `asset` is what's sent, and a pick with neither can't be saved. */
interface Picked {
  key: string
  kind: string
  ref: string
  name: string | null
  domain: ScopeDomain | null
  asset: ScopeAssetRef | null
  deprecated?: boolean
  /** A catalog or schema's resolvable-asset count when picked from the tree (api 1.35), for the inform-only cap hint; null otherwise. */
  childCount: number | null
}

type LoadState =
  | { kind: "ready"; scope: Scope }
  | { kind: "not_built" }
  | { kind: "error"; failure: FailureKind }

type ReadinessState =
  | { kind: "none" }
  | { kind: "unresolved" }
  | { kind: "resolving" }
  | { kind: "ready"; version: number; resolution: Resolution; readiness: Readiness }
  | { kind: "too_large"; text: string }
  | { kind: "not_built" }
  // A24 (pre-walk review 2): a refusal that names its cause carries its words.
  | { kind: "error"; failure: FailureKind; text?: string }

interface SaveError {
  text: string
  upstream?: boolean
  /** A 409 `scope_exists`: the scope **Open it** opens. */
  openIt?: string
}

interface LostSave {
  id: string
  previous: number | null
}

function pickOfOption(option: ScopeAssetOption): Picked {
  const key = pickKey(option)
  const childCount = typeof option.child_count === "number" && Number.isFinite(option.child_count) && option.child_count >= 0 ? option.child_count : null
  // A domain's name is its tag key's last segment, never the Domains API's resource path.
  if (option.kind === "domain") return { key, kind: option.kind, ref: option.ref, name: domainDisplayName(option.ref, option.subtitle), domain: scopeDomainOf(option), asset: null, childCount: null }
  return { key, kind: option.kind, ref: option.ref, name: option.name, domain: null, asset: scopeAssetRefOf(option), childCount, deprecated: isDeprecated(option) }
}

/** The definition's own picks: domains keep their stored `domain_id`; an asset of an unknown kind is shown by its code and blocks **Save**. */
function picksOfScope(scope: Scope): Picked[] {
  const picks = new Map<string, Picked>()
  const domains = Array.isArray(scope.definition.domains) ? scope.definition.domains : []
  const assets = Array.isArray(scope.definition.assets) ? scope.definition.assets : []
  for (const domain of domains) {
    if (domain == null || typeof domain.tag_key !== "string" || domain.tag_key === "") continue
    const key = pickKey({ kind: "domain", ref: domain.tag_key })
    // Named from its tag key; a scope saved before it may hold the resource path as its stored name.
    if (!picks.has(key)) picks.set(key, { key, kind: "domain", ref: domain.tag_key, name: domainDisplayName(domain.tag_key), domain, asset: null, childCount: null })
  }
  for (const asset of assets) {
    if (asset == null || typeof asset.kind !== "string" || typeof asset.ref !== "string") continue
    const key = pickKey(asset)
    if (!picks.has(key)) picks.set(key, { key, kind: asset.kind, ref: asset.ref, name: null, domain: null, asset: scopeAssetRefOf(asset), childCount: null })
  }
  return [...picks.values()]
}

/**
 * An asset left out of a picked catalog or schema. It's sent while one of its `holders`, the
 * picked catalogs and schemas it was left out of, is still picked. A stored one's holders are the definition's
 * catalogs and schemas whose ref leads its own, or null when none does, so it stays until checked again.
 */
interface LeftOut {
  key: string
  exclude: ScopeExclude
  name: string | null
  deprecated: boolean
  holders: string[] | null
}

/** Only the fields edited here. Never carry an old definition, version, plan or readiness into a new save. */
interface ScopeEdits {
  name: string | null
  picks: Picked[]
  before: Set<string> | null
  left: LeftOut[]
  back: ScopeExclude[]
  seeded: LeftOut[]
  autoLeft: LeftOut[]
  summary: string | null
}

/** Replay local pick changes, including the parents of edited exclusions, without rolling back unrelated edits. */
function reapplyPicks(latest: Picked[], edits: ScopeEdits): Picked[] {
  if (!edits.before) return edits.picks
  const selected = new Set(edits.picks.map((p) => p.key))
  const parents = new Set([...edits.left.map((e) => e.exclude), ...edits.back].flatMap((e) => holdersOf(e, selected)))
  const next = new Map(latest.map((p) => [p.key, p]))
  for (const key of edits.before) if (!selected.has(key)) next.delete(key)
  for (const pick of edits.picks) {
    if (!next.has(pick.key) && (!edits.before.has(pick.key) || parents.has(pick.key))) next.set(pick.key, pick)
  }
  return [...next.values()]
}

function leftOutOf(option: ScopeAssetOption, holders: string[]): LeftOut | null {
  const exclude = scopeExcludeOf(option)
  if (exclude == null) return null
  return { key: pickKey(exclude), exclude, name: typeof option.name === "string" ? option.name : null, deprecated: isDeprecated(option), holders }
}

/** The definition's stored `excludes`, each once. */
function leftOutOfScope(scope: Scope, picks: Picked[]): LeftOut[] {
  const containers = picks.filter((p) => p.kind === "catalog" || p.kind === "schema")
  const left = new Map<string, LeftOut>()
  for (const exclude of excludesOf(scope.definition)) {
    const key = pickKey(exclude)
    if (left.has(key)) continue
    const holders = containers.filter((p) => exclude.ref.startsWith(`${p.ref}.`)).map((p) => p.key)
    left.set(key, { key, exclude, name: null, deprecated: false, holders: holders.length > 0 ? holders : null })
  }
  return [...left.values()]
}

/** A stored resolution and readiness; `adoptScope` has already checked they are this version's. */
function readinessOfScope(scope: Scope): ReadinessState {
  if (scope.resolution == null || scope.readiness == null) return { kind: "unresolved" }
  return { kind: "ready", version: scope.version, resolution: scope.resolution, readiness: scope.readiness }
}

function planVersionOfScope(scope: Scope): number | null {
  const plan = scope.plan
  if (plan == null || plan.scope_id !== scope.scope_id) return null
  return typeof plan.plan_version === "number" && Number.isSafeInteger(plan.plan_version) && plan.plan_version >= 1 ? plan.plan_version : null
}

/**
 * Scope picker (W-05, ux-plan-f092 Screen 1): name a new scope
 * or open one, pick domains and assets, save and resolve, and read that
 * version's readiness. **Plan** opens only on a resolution checked for the
 * version shown, with assets. Mount with `key={scopeId}` so another scope
 * starts clean.
 */
export function ScopePicker({ scopeId, onForbidden, onOpenScope, onOpenPlan, onCreated, onBackToBenchmarks, planLabel = "Plan", onDomainsListed, lens = "catalog", onPickerIntent, onPlannedChange, onUnsavedChange }: ScopePickerProps) {
  const keepLens = onPickerIntent && (() => onPickerIntent(lens))
  // A workspace whose domain list answers with none says so in Your scope's summary.
  const [noDomains, setNoDomains] = useState(false)
  const onListed = useCallback((listed: boolean, unreadable: boolean) => {
    setNoDomains(!listed && !unreadable)
    onDomainsListed?.(listed, unreadable)
  }, [onDomainsListed])
  // Opening an existing scope; loading is derived from the key: a result for an older key is a load in progress.
  const [{ id: loadId, attempt, minimum }, setLoad] = useState({ id: scopeId, attempt: 0, minimum: 1 })
  const loadKey = `${loadId}:${attempt}`
  const [loaded, setLoaded] = useState<{ key: string; state: LoadState } | null>(null)
  const [newer, setNewer] = useState<number | null>(null)

  // The scope being edited: null until a new scope is created.
  const [currentId, setCurrentId] = useState<string | null>(scopeId)
  const [shownVersion, setShownVersion] = useState<number | null>(null)
  const [name, setName] = useState("")
  /** A new scope's name is the picks' names until the user types or renames it. */
  const [nameEdited, setNameEdited] = useState(false)
  /** Renaming a saved scope (UX-v2-11.4): the ✎ Name input is open; Save persists the new name. */
  const [renaming, setRenaming] = useState(false)
  /** Walk W14: a new scope's taken IDs (GET /scopes, then each create refused as scope_exists), so its name can be a free one. */
  const [takenIds, setTakenIds] = useState<ReadonlySet<string>>(NO_TAKEN)
  const [picks, setPicks] = useState<Picked[]>([])
  const [showSelected, setShowSelected] = useState(false)
  /** Assets the user unchecked inside a picked catalog or schema, and the stored ones. */
  const [leftOut, setLeftOut] = useState<LeftOut[]>([])
  /** Deprecated assets the tree showed inside a picked catalog or schema: left out by default. */
  const [seeded, setSeeded] = useState<LeftOut[]>([])
  /** Keys of deprecated assets the user checked again. */
  const [putBack, setPutBack] = useState<string[]>([])
  /** Deprecated assets the last save left out after resolving (daily item 26), offered back until the next save. */
  const [autoLeft, setAutoLeft] = useState<LeftOut[]>([])
  /** The definition a save starts from: the loaded one, then each one saved. */
  const [baseDefinition, setBaseDefinition] = useState<ScopeDefinition | ScopeDefinitionInput | null>(null)
  const [definitionEmpty, setDefinitionEmpty] = useState(false)
  const [planVersion, setPlanVersion] = useState<number | null>(null)
  const planned = loaded?.key === loadKey && loaded.state.kind === "ready" ? planVersion != null : null
  useEffect(() => { onPlannedChange?.(planned) }, [planned, onPlannedChange])
  const [readiness, setReadiness] = useState<ReadinessState>({ kind: "none" })
  const [saveError, setSaveError] = useState<SaveError | null>(null)
  // D6 (api 1.84a): the notices a save returned, one per stored Genie Agent or dashboard entry it removed; none when absent or empty.
  const [saveNotices, setSaveNotices] = useState<string[]>([])
  const [phase, setPhase] = useState<"Saving scope…" | "Checking data…" | "Checking save…" | null>(null)
  const [lostSave, setLostSave] = useState<LostSave | null>(null)
  const busy = phase != null
  /**
   * The stale state: a save, create or resolve reply was refused, so every action stays closed.
   * Only a separate, validated read can establish a version after lost confirmation.
   */
  const [stale, setStale] = useState<{ id: string; version?: number } | null>(null)
  const [carried, setCarried] = useState<ScopeEdits | null>(null)

  const busyRef = useRef(false)
  const selectionPanel = useRef<HTMLElement>(null)
  const alive = useRef(true)
  const notified = useRef(false)
  const resolveSeq = useRef(0)
  useEffect(() => {
    alive.current = true
    return () => { alive.current = false }
  }, [])

  // Walk W14: a new scope reads the listed scopes once, so the name it suggests is free. Best effort: the create's 409 still guards.
  useEffect(() => {
    if (scopeId != null) return
    let live = true
    listGenieOneEvalScopes().then(
      (list) => {
        if (!live || !list.built || !Array.isArray(list.data)) return
        const ids = list.data.filter(isScopeSummaryRow).map((r) => r.scope_id)
        setTakenIds((current) => new Set([...current, ...ids]))
      },
      () => { /* no list: no suggestion, and the create's 409 says the name is taken */ },
    )
    return () => { live = false }
  }, [scopeId])

  useEffect(() => {
    if (loadId == null) return
    let live = true
    const key = loadKey
    getGenieOneEvalScope(loadId).then(
      (reply) => {
        if (!live) return
        if (!reply.built) return setLoaded({ key, state: { kind: "not_built" } })
        // Not adopted whole (another scope, or identities that disagree): the failure state, nothing from it renders.
        if (!adoptScope(reply.data, loadId) || reply.data.version < minimum) {
          return setLoaded({ key, state: { kind: "error", failure: "failed" } })
        }
        const scope = reply.data
        const scopePicks = picksOfScope(scope)
        setLoaded({ key, state: { kind: "ready", scope } })
        setCurrentId(loadId)
        setShownVersion(scope.version)
        setName(typeof scope.definition.name === "string" ? scope.definition.name : "")
        setRenaming(false)
        setPicks(scopePicks)
        setLeftOut(leftOutOfScope(scope, scopePicks))
        setSeeded([])
        setPutBack([])
        setAutoLeft([])
        setBaseDefinition(scope.definition)
        setDefinitionEmpty(scopePicks.length === 0)
        setPlanVersion(planVersionOfScope(scope))
        setReadiness(readinessOfScope(scope))
        setSaveError(null)
        setSaveNotices([])
        setLostSave(null)
        // Only a load adopted whole, as a first load, leaves the stale state.
        setStale(null)
        // R-06 late: a newer version in GET /scopes is offered, never merged.
        listGenieOneEvalScopes().then(
          (list) => {
            if (!live || !list.built || !Array.isArray(list.data)) return
            const row = list.data.find((r) => isScopeSummaryRow(r) && r.scope_id === loadId)
            setNewer(row != null && row.version > scope.version ? row.version : null)
          },
          () => { /* the newer-version check is best effort; the scope still shows */ },
        )
      },
      (err: unknown) => {
        if (!live) return
        const failure = failureKindOf(err)
        if (failure === "forbidden") onForbidden()
        setLoaded({ key, state: { kind: "error", failure } })
      },
    )
    return () => { live = false }
  }, [loadId, loadKey, minimum, onForbidden])

  // "<asking group> can read N of M" is the Access step's count, for the group checked (ux-spec Screen 2);
  // until it's read for this version, "Not checked yet".
  // In the wizard a successful creation remounts this picker on its saved URL.
  // Let that destination own the check instead of starting a discarded read here.
  const movingToSavedScope = loadId == null && onCreated != null
  const accessVersion = !movingToSavedScope && readiness.kind === "ready" && currentId != null ? readiness.version : null
  const [accessLoad, retryAccess] = useLoad(
    accessVersion != null && readiness.kind === "ready"
      ? `your-scope-access:${currentId}:${accessVersion}:${readiness.resolution.resolved_at}` : null,
    () => getGenieOneEvalScopeAccess(currentId!),
    NO_FORBIDDEN,
  )
  const checked = accessLoad.status === "ready" && accessLoad.data?.scope_id === currentId
    && accessLoad.data.scope_version === accessVersion
    ? accessLoad.data
    : null
  const groupView = checked && readiness.kind === "ready"
    ? accessViewOf(checked, { resolution: readiness.resolution })
    : null
  const access = movingToSavedScope || accessLoad.status === "loading" ? null
    : !groupView || groupView.unavailable ? "unavailable" : groupView
  const askingGroup = groupView && !groupView.unavailable ? checked?.asking_group?.name : null

  const reload = () => {
    setNewer(null)
    setLoad({ id: currentId ?? stale?.id ?? loadId, attempt: attempt + 1,
      minimum: Math.max(minimum, shownVersion ?? 1, newer ?? 1, stale?.version ?? 1) })
  }

  const isNew = currentId == null
  // A new scope's name reads from its picks until typed; its ID is that name's slug, and there's no ID box.
  // A name that gives no usable ID says so under the name.
  // Walk W14: the picks' name, made free ("… 2") when a listed scope already has its ID.
  const pickedName = freeScopeName(nameFromPicks(picks.flatMap((p) => (p.name == null ? [] : [p.name]))), takenIds)
  const displayName = isNew && !nameEdited ? pickedName : name
  const scopeIdValue = scopeIdFrom(displayName)
  // A typed name whose ID is taken names a free one under it.
  const freeName = isNew && nameEdited && takenIds.has(scopeIdValue) ? freeScopeName(displayName, takenIds) : null
  const nameTaken = freeName != null && freeName !== displayName ? freeName : null
  const idProblem = isNew ? (displayName.trim() === "" ? NAME_BLANK_TEXT : scopeIdProblem(scopeIdValue)) : null
  // Shown once the name is edited, or once something is picked so Save's block has its reason; never before any
  // input (parity P1 6). Save is blocked by idProblem either way.
  const shownIdProblem = idProblem != null && (nameEdited || picks.length > 0) ? idProblem : null
  const pickedKeys = new Set(picks.map((p) => p.key))
  const unsendable = picks.some((p) => p.domain == null && p.asset == null)
  const waiting = busy || newer != null || stale != null || lostSave != null
  const editsOff = waiting || carried != null
  /** The picks differ from the definition last loaded or saved: the user's unsaved changes. */
  const basePicks = baseDefinition == null ? null : [
    ...(Array.isArray(baseDefinition.domains) ? baseDefinition.domains : []).map((d) => ({ key: pickKey({ kind: "domain", ref: d.tag_key }), kind: "domain" })),
    ...(Array.isArray(baseDefinition.assets) ? baseDefinition.assets : []).map((a) => ({ key: pickKey(a), kind: a.kind as string })),
  ]
  const basePickKeys = basePicks == null ? null : new Set(basePicks.map((p) => p.key))
  const picksChanged = basePickKeys != null && (picks.length !== basePickKeys.size || picks.some((p) => !basePickKeys.has(p.key)))
  /** Renaming a saved scope: the name differs from the one loaded or last saved, and isn't blank. */
  const baseName = baseDefinition != null && typeof baseDefinition.name === "string" ? baseDefinition.name : ""
  const nameBlank = !isNew && name.trim() === ""
  const nameChanged = !isNew && !nameBlank && name !== baseName

  // What's left out: each unchecked asset while a catalog or schema around it is picked, and each
  // deprecated one under a catalog or schema picked in this edit, unless checked again. A catalog or schema the
  // version opened already holds keeps its stored excludes, so opening and saving never changes what was decided.
  const held = (e: LeftOut) => e.holders == null || e.holders.some((h) => pickedKeys.has(h))
  const heldLeftOut = leftOut.filter(held)
  const heldKeys = new Set(heldLeftOut.map((e) => e.key))
  const newDefaults = seeded.filter((e) => !heldKeys.has(e.key)
    && (e.holders ?? []).some((h) => pickedKeys.has(h) && !basePickKeys?.has(h)))
  const excluding = [
    ...heldLeftOut,
    ...newDefaults.filter((e) => !putBack.includes(e.key)),
  ]
  const excludedKeys = new Set(excluding.map((e) => e.key))
  const baseExcludes = excludesOf(baseDefinition)
  const baseExcludeKeys = new Set(baseExcludes.map(pickKey))
  const deprecatedKeys = new Set([...leftOut, ...seeded, ...autoLeft].filter((e) => e.deprecated).map((e) => e.key))
  const droppedKeys = new Set(leftOut.filter((e) => !held(e)).map((e) => e.key))
  const left = excluding.filter((e) => !baseExcludeKeys.has(e.key))
  // Put back by checking it again; one dropped with the catalog or schema around it is that pick's change.
  const back = baseExcludes.filter((b) => !excludedKeys.has(pickKey(b)) && !droppedKeys.has(pickKey(b)))
  const unsaved = carried != null || (isNew ? picks.length > 0 || (nameEdited && name.trim() !== "")
    : picksChanged || left.length > 0 || back.length > 0 || name !== baseName)
  useEffect(() => { onUnsavedChange?.(unsaved) }, [unsaved, onUnsavedChange])

  // Change the URL before paint: the saved route remounts the picker and owns
  // Continue. Don't briefly offer an action on the outgoing picker.
  useLayoutEffect(() => {
    if (scopeId != null || currentId == null || notified.current || busy || stale || unsaved || saveError != null) return
    if (readiness.kind !== "ready" || readiness.version !== shownVersion) return
    notified.current = true
    if (loadId != null) onOpenScope(currentId)
    else onCreated?.(currentId)
  }, [scopeId, loadId, currentId, busy, stale, unsaved, saveError, readiness, shownVersion, onOpenScope, onCreated])

  const onDeprecated = useCallback((options: ScopeAssetOption[], holders: string[]) => {
    setSeeded((current) => {
      let next = current
      for (const option of options) {
        const entry = leftOutOf(option, holders)
        if (entry == null) continue
        const at = next.findIndex((e) => e.key === entry.key)
        if (at === -1) {
          next = [...next, entry]
          continue
        }
        const have = next[at].holders ?? []
        const more = holders.filter((h) => !have.includes(h))
        if (more.length > 0) next = next.map((e, i) => (i === at ? { ...e, holders: [...have, ...more] } : e))
      }
      return next
    })
  }, [])
  const excludeAsset = (option: ScopeAssetOption, holders: string[]) => {
    const entry = leftOutOf(option, holders)
    if (entry == null) return
    setPutBack((current) => current.filter((k) => k !== entry.key))
    setLeftOut((current) => [...current.filter((e) => e.key !== entry.key), entry])
  }
  const includeAsset = (option: ScopeAssetOption) => {
    const key = pickKey(option)
    setLeftOut((current) => current.filter((e) => e.key !== key))
    setPutBack((current) => (current.includes(key) ? current : [...current, key]))
  }
  const autoLeftShown = autoLeft.filter((e) => excludedKeys.has(e.key))
  /** Put back what the last save left out after resolving: an edit, saved as the next version. */
  const putBackDeprecated = () => {
    const keys = autoLeftShown.map((e) => e.key)
    setLeftOut((current) => current.filter((e) => !keys.includes(e.key)))
    setPutBack((current) => [...current, ...keys.filter((k) => !current.includes(k))])
  }

  /** Editing an existing scope: what this edit changes, and the version Save makes. */
  const changes = isNew || basePicks == null ? null : scopeChangesText(basePicks, picks, nameChanged, {
    left: left.map((e) => ({ kind: e.exclude.kind, deprecated: e.deprecated })),
    back: back.map((b) => ({ kind: b.kind, deprecated: deprecatedKeys.has(pickKey(b)) })),
  })
  const saveLabel = changes != null && shownVersion != null ? saveAsVersionText(shownVersion) : SAVE_AND_CHECK_TEXT

  // A refused create with no validated read still opens fresh. Otherwise keep the local intent
  // across both reload paths and across further failed reads, until the user makes a choice.
  const freshOpen = isNew && stale?.version == null
  const kept = carried ?? ((stale || newer != null) && unsaved && !freshOpen ? {
    name: isNew || name !== baseName ? displayName : null,
    picks, before: basePickKeys, left, seeded, autoLeft, summary: changes,
    // Checking a child again only changes a stored exclusion or a new default, not a newer editor's choices.
    back: [...back, ...newDefaults.filter((e) => putBack.includes(e.key) && !baseExcludeKeys.has(e.key)).map((e) => e.exclude)],
  } : null)
  const loadLatest = () => {
    if (busyRef.current || lostSave) return
    if (freshOpen) {
      if (stale) onOpenScope(stale.id)
      return
    }
    setCarried(kept)
    reload()
  }
  const reapply = () => {
    if (waiting || !carried) return
    if (carried.name != null) {
      setName(carried.name)
      setRenaming(true)
    }
    setPicks(reapplyPicks(picks, carried))
    const included = carried.back.map(pickKey)
    const changed = new Set([...included, ...carried.left.map((e) => e.key)])
    setLeftOut([...leftOut.filter((e) => !changed.has(e.key)), ...carried.left])
    setSeeded(carried.seeded)
    setPutBack(included)
    setAutoLeft(carried.autoLeft)
    setCarried(null)
  }
  // Disambiguate across both versions, without ever showing an agent ID or a domain's resource path.
  const assetLabels = assetLabelsOf([
    ...picks, ...(kept?.picks ?? []),
    ...[...excluding, ...(kept?.left ?? [])].map((e) => ({ key: e.key, ...e.exclude, name: e.name })),
    ...(kept?.back ?? []).map((e) => ({ key: pickKey(e), ...e, name: null })),
  ].filter((p) => p.kind !== "domain").map((p) => ({ key: p.key, ref: p.ref, kind: p.kind, title: p.name })))
  const labelOfPick = (p: Picked): string => (p.kind === "domain" ? domainPathText(p.ref) : assetLabels.get(p.key) ?? p.ref)
  const labelOfLeftOut = (e: LeftOut): string => assetLabels.get(e.key) ?? e.exclude.ref

  // every block on Save has its reason, an unsendable pick's included.
  const saveReason = picks.length === 0 ? PICK_SOMETHING_TEXT : nameBlank ? NAME_BLANK_TEXT : unsendable ? UNSENDABLE_PICK_TEXT : null
  const canSave = !editsOff && picks.length > 0 && !unsendable && idProblem == null && !nameBlank

  const addPick = (option: ScopeAssetOption) => {
    const pick = pickOfOption(option)
    // One key per pick: a second pick of the same entry adds nothing.
    setPicks((current) => (current.some((p) => p.key === pick.key) ? current : [...current, pick]))
  }
  const removePick = (key: string) => setPicks((current) => current.filter((p) => p.key !== key))
  // Unchecking a picked tree node removes it through the Picked panel's × path.
  const unpickOption = (option: ScopeAssetOption) => removePick(pickKey(option))

  /**
   * Resolve the scope; only the newest resolve's reply sets state, and only one stored on exactly `version`, the
   * version it resolves (a resolve writes no version). Returns that resolution, or null
   * when none was adopted.
   */
  const resolve = async (id: string, version: number): Promise<Resolution | null> => {
    const seq = ++resolveSeq.current
    const isCurrent = () => alive.current && seq === resolveSeq.current
    const resolvedAt = readiness.kind === "ready" && readiness.version === version ? readiness.resolution.resolved_at : null
    setPhase("Checking data…")
    setReadiness({ kind: "resolving" })
    try {
      const reply = await resolveGenieOneEvalScope(id, { resolvedAt, isCurrent })
      if (!isCurrent()) return null
      if (!reply.built) setReadiness({ kind: "not_built" })
      // Not exactly the version it resolved (another writer saved one, say): the stale state, and the resolve is never
      // re-sent (P1-6).
      else if (!adoptResolve(reply.data, id, version)) {
        setReadiness({ kind: "none" })
        setStale({ id })
      }
      else {
        setShownVersion(reply.data.version)
        setReadiness({ kind: "ready", version: reply.data.version, resolution: reply.data.resolution, readiness: reply.data.readiness })
        return reply.data.resolution
      }
      return null
    } catch (err) {
      if (!isCurrent()) return null
      const failure = failureKindOf(err)
      if (failure === "forbidden") onForbidden()
      const error = routeErrorOf(err, "resolveScope")
      if (error?.code === "scope_too_large") setReadiness({ kind: "too_large", text: scopeErrorText(error, SCOPE_RESOLVE_ERROR_TEXT) })
      else if (error != null) setReadiness({ kind: "error", failure: "failed", text: scopeErrorText(error, SCOPE_RESOLVE_ERROR_TEXT) })
      else setReadiness({ kind: "error", failure })
      return null
    }
  }

  // A timeout does not tell us whether a version was written. Read once. Even an exact
  // next version could belong to another editor; never resolve or adopt it as our own.
  const checkSave = async (lost: LostSave) => {
    setPhase("Checking save…")
    setLostSave(lost)
    try {
      const latest = await getGenieOneEvalScope(lost.id)
      if (!alive.current || !latest.built || !adoptScope(latest.data, lost.id)) return
      if (lost.previous != null && latest.data.version < lost.previous) return
      setLostSave(null)
      if (latest.data.version !== lost.previous) {
        setStale({ id: lost.id, version: latest.data.version })
      } else {
        setSaveError({ text: "We couldn’t confirm a new version. Your changes are here. Save again to retry." })
      }
    } catch (err) {
      if (!alive.current) return
      const failure = failureKindOf(err)
      if (failure === "forbidden") onForbidden()
      // Only a create has no prior version. A missing edit target is not permission to retry.
      if (failure === "not_found" && lost.previous === null) setLostSave(null)
    }
  }

  /**
   * Daily item 26: after a save's resolve, leave out the deprecated assets it included only through catalogs or
   * schemas picked in this edit and not checked again, then save and resolve once more. Nothing more when there's none.
   * `version` is the resolved one; a failure here leaves it standing, with the save error shown.
   */
  const leaveOutDeprecated = async (id: string, saved: ScopeDefinitionInput, resolution: Resolution, version: number) => {
    const newContainers = new Set(picks.filter((p) => (p.kind === "catalog" || p.kind === "schema") && !(basePickKeys?.has(p.key) ?? false)).map((p) => p.key))
    const found = deprecatedToLeaveOut(resolution, newContainers, new Set([...putBack, ...excludedKeys]))
    if (found.length === 0 || !alive.current) return
    const entries: LeftOut[] = found.map(({ exclude, holders }) => ({ key: pickKey(exclude), exclude, name: null, deprecated: true, holders }))
    const definition: ScopeDefinitionInput = { ...saved, excludes: [...excludesOf(saved), ...found.map((f) => f.exclude)] }
    try {
      setPhase("Saving scope…")
      const reply = await saveGenieOneEvalScope(id, { definition })
      if (!alive.current) return
      if (!reply.built) return setSaveError({ text: SCOPES_NOT_BUILT_TEXT })
      if (!adoptVersionRef(reply.data, id, version + 1)) {
        setStale({ id })
        return
      }
      setShownVersion(reply.data.version)
      setBaseDefinition(definition)
      setLeftOut([...excluding, ...entries])
      setAutoLeft(entries)
      await resolve(id, reply.data.version)
    } catch (err) {
      if (!alive.current) return
      const failure = failureKindOf(err)
      if (failure === "forbidden") return onForbidden()
      const error = failure === "upstream" ? null : routeErrorOf(err, "saveScope")
      setSaveError({ text: scopeErrorText(error, SCOPE_SAVE_ERROR_TEXT), upstream: failure === "upstream" || undefined })
      if (confirmationLost(err)) await checkSave({ id, previous: version })
    }
  }

  const begin = () => {
    if (busyRef.current) return false
    busyRef.current = true
    setPhase("Saving scope…")
    return true
  }
  const end = () => {
    busyRef.current = false
    if (alive.current) setPhase(null)
  }

  const save = async () => {
    if (!canSave || !begin()) return
    setSaveError(null)
    setSaveNotices([])
    const id = currentId ?? scopeIdValue
    const savedName = isNew ? displayName : name
    // A definition saved before api 1.42 has no `excludes`, and gains one only when something is left out.
    const sendExcludes = excluding.length > 0 || (baseDefinition != null && Object.hasOwn(baseDefinition, "excludes"))
    const screen = {
      domains: picks.flatMap((p) => (p.domain ? [p.domain] : [])),
      assets: picks.flatMap((p) => (p.asset ? [p.asset] : [])),
      ...(sendExcludes ? { excludes: excluding.map((e) => e.exclude) } : {}),
    }
    // An existing scope saves its whole definition with only this screen's fields changed; a new one, what it has
    // and the browser's time zone, which generate needs.
    // Without the loaded definition and version nothing is sent: a save from less would drop configuration.
    if (!isNew && (baseDefinition == null || shownVersion == null)) {
      end()
      return setSaveError({ text: SCOPE_SAVE_ERROR_TEXT })
    }
    // An existing scope carries its whole definition with this screen's picks and the (possibly renamed) name.
    const definition: ScopeDefinitionInput = isNew
      ? { name: savedName, ...screen, user_timezone: browserTimeZone() }
      // a scope saved with no time zone takes the browser's now; one it has is never replaced.
      : { ...scopeInputFrom(baseDefinition as ScopeDefinition, screen), name,
        user_timezone: (baseDefinition as ScopeDefinition).user_timezone ?? browserTimeZone() }
    // Exactly the next version: 1 for a create, the shown one + 1 for a save.
    const expected = isNew ? 1 : (shownVersion as number) + 1
    try {
      const reply = isNew
        ? await createGenieOneEvalScope({ scope_id: id, definition })
        : await saveGenieOneEvalScope(id, { definition })
      if (!alive.current) return
      if (!reply.built) return setSaveError({ text: SCOPES_NOT_BUILT_TEXT })
      // R-04 wrong owner: another scope, or not exactly the next version; no resolve is sent.
      // Not exactly the next version: the stale state, and Save stays closed so the write is never re-sent.
      if (!adoptVersionRef(reply.data, id, expected)) {
        setStale({ id })
        return
      }
      setCurrentId(id)
      if (isNew) setName(savedName)
      setShownVersion(reply.data.version)
      setSaveNotices(reply.data.notices ?? [])
      setBaseDefinition(definition)
      setLeftOut(excluding)
      setSeeded([])
      setPutBack([])
      setAutoLeft([])
      setRenaming(false)
      setPlanVersion(null)
      setDefinitionEmpty(false)
      const resolution = await resolve(id, reply.data.version)
      if (resolution != null) await leaveOutDeprecated(id, definition, resolution, reply.data.version)
    } catch (err) {
      if (!alive.current) return
      const failure = failureKindOf(err)
      if (failure === "forbidden") return onForbidden()
      if (confirmationLost(err)) {
        setSaveError({ text: SCOPE_SAVE_ERROR_TEXT, upstream: failure === "upstream" || undefined })
        await checkSave({ id, previous: shownVersion })
        return
      }
      if (failure === "upstream") return setSaveError({ text: SCOPE_SAVE_ERROR_TEXT, upstream: true })
      if (failure === "not_found" && !isNew) return setSaveError({ text: SCOPE_NOT_FOUND_TEXT })
      const error = routeErrorOf(err, isNew ? "createScope" : "saveScope")
      // Walk W14: a refused create's ID is taken, so the name it suggests next is a free one. The refusal wrote nothing.
      if (isNew && error?.code === "scope_exists") setTakenIds((current) => new Set([...current, id]))
      setSaveError({ text: scopeErrorText(error, SCOPE_SAVE_ERROR_TEXT), openIt: error?.code === "scope_exists" ? id : undefined })
    } finally {
      end()
    }
  }

  const runResolve = async () => {
    if (currentId == null || shownVersion == null || editsOff || !begin()) return
    try {
      await resolve(currentId, shownVersion)
    } finally {
      end()
    }
  }

  const editDetails = kept && (
    <div className="min-w-0 space-y-1 wrap-anywhere text-secondary">
      {kept.summary && <p>{kept.summary}</p>}
      {kept.name != null && <p>Name: {kept.name.trim() || NAME_BLANK_TEXT}</p>}
      {kept.left.length > 0 && <p>{EXCLUDING_LABEL} {kept.left.map(labelOfLeftOut).join(", ")}</p>}
      {kept.back.length > 0 && <p>{PUT_BACK_TEXT}: {kept.back.map((e) => assetLabels.get(pickKey(e))).join(", ")}</p>}
      <ul className="max-h-32 overflow-y-auto">
        {kept.picks.map((p) => (
          <li key={p.key} data-testid={stale || !carried ? "g1e-scope-unsaved-item" : "g1e-scope-carried-item"}>
            {assetKindText(p.kind)}: {labelOfPick(p)}
          </li>
        ))}
      </ul>
    </div>
  )

  /** The stale card: "Load the latest" only, with all local changes kept for comparison. */
  const staleCard = () => {
    return (
      <div className={cn("min-w-0 space-y-3 border border-danger bg-danger/5 p-3", RADIUS.card)} role="alert" data-testid="g1e-scope-stale">
        <div className="flex min-w-0 flex-wrap items-center gap-3">
          <p id="g1e-scope-stale-text" className="min-w-0 text-danger-foreground wrap-anywhere" data-testid="g1e-scope-stale-text">{STALE_TEXT}</p>
          <Button variant="secondary" size="sm" disabled={busy} onClick={loadLatest} data-testid="g1e-scope-load-latest">{LOAD_LATEST_TEXT}</Button>
        </div>
        {kept && (
          <div className="space-y-1" data-testid="g1e-scope-unsaved">
            <p className="font-medium text-primary">{UNSAVED_CHANGES_HEADING}</p>
            <p className={cn("text-muted", TYPE.small)}>{SCOPE_KEEP_EDITS_TEXT}</p>
            {editDetails}
          </div>
        )}
      </div>
    )
  }

  // ----- Opening an existing scope: its own states first. -----
  if (loadId != null && (loaded == null || loaded.key !== loadKey)) {
    return (
      <Card className="space-y-3 p-5" data-testid="g1e-scope-picker" data-state="loading" aria-busy="true">
        <Skeleton className="h-6 w-1/3" data-testid="g1e-scope-picker-loading" />
        <Skeleton className="h-10 w-full" />
        <Skeleton className="h-24 w-full" />
      </Card>
    )
  }
  if (loadId != null && loaded != null && loaded.state.kind !== "ready") {
    const { state } = loaded
    // A reload that didn't validate stays in the stale state.
    if ((stale || carried) && state.kind !== "not_built" && state.failure !== "forbidden") {
      return <Card className="p-5" data-testid="g1e-scope-picker" data-state="stale">{staleCard()}</Card>
    }
    if (state.kind === "not_built") return <ScopesDeadEnd text={SCOPES_NOT_BUILT_TEXT} onBackToBenchmarks={onBackToBenchmarks} testId="g1e-scope-picker-not-built" />
    if (state.failure === "forbidden") return <div data-testid="g1e-scope-picker" data-state="forbidden" />
    if (state.failure === "not_found") return <ScopesDeadEnd text={SCOPE_NOT_FOUND_TEXT} onBackToBenchmarks={onBackToBenchmarks} testId="g1e-scope-picker-not-found" />
    if (state.failure === "upstream") return <UpstreamError detail={SCOPE_LOAD_ERROR_TEXT} onRetry={reload} testId="g1e-scope-picker-upstream" />
    return (
      <Card className="p-5" data-testid="g1e-scope-picker-error">
        <p className="font-medium text-primary">{SCOPE_LOAD_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" className="mt-3" onClick={reload} data-testid="g1e-scope-picker-retry">Try again</Button>
      </Card>
    )
  }

  const planOpen = readiness.kind === "ready" && readiness.version === shownVersion && Array.isArray(readiness.resolution.assets)
    && readiness.resolution.assets.length > 0 && !editsOff && currentId != null
  /** One primary: saving while there's something to save (picks or a rename) or nothing resolved yet, then the plan. */
  const saveIsNext = isNew || unsaved || !planOpen
  const lockedReason = stale ? "g1e-scope-stale-text" : lostSave ? "g1e-scope-save-wait" : newer != null ? "g1e-scope-newer"
    : carried ? "g1e-scope-carried-help" : null
  const saveDescription = [
    lockedReason, !lockedReason && "g1e-scope-save-help",
    picks.length === 0 && "g1e-scope-empty-help", unsendable && "g1e-scope-save-reason",
    shownIdProblem && "g1e-scope-id-problem", nameBlank && "g1e-scope-name-blank",
  ].filter(Boolean).join(" ")
  const overlap = picks.filter((p) => holdersOf(p, pickedKeys).length > 0 && !excludedKeys.has(p.key))
  const planButton = currentId == null ? null : (
    <Button
      variant={saveIsNext ? "secondary" : "default"}
      className="h-auto max-w-full whitespace-normal"
      onClick={() => { if (planOpen) onOpenPlan(currentId) }}
      disabled={!planOpen}
      aria-describedby={planOpen ? undefined : lockedReason ?? "g1e-scope-check-status"}
      data-testid="g1e-scope-plan"
    >
      {planLabel}
    </Button>
  )

  // The inform-only cap hint: the known pre-resolve estimate over this scope's cap. It never
  // disables anything — the estimate over-counts (exclusions drop assets at resolve), so resolve's scope_too_large
  // stays the authoritative block. Only shown for a scope whose cap is known (a saved definition carries one).
  const capFromDefinition = ((): number | null => {
    const def = baseDefinition as { asset_cap?: unknown } | null
    return def != null && typeof def.asset_cap === "number" && Number.isFinite(def.asset_cap) ? def.asset_cap : null
  })()
  const capEstimate = capEstimateOf(picks)
  const overCapHint = capFromDefinition != null && picks.length > 0 && capEstimate > capFromDefinition

  const figures: YourScopeFigures | null = readiness.kind === "resolving"
    ? { kind: "counting" }
    : readiness.kind === "ready" && readiness.version === shownVersion
      ? { kind: "ready", resolution: readiness.resolution, readiness: readiness.readiness }
      : null
  // A stored pick has no name: it's counted, never shown by its ID.
  const agentPicks = picks.filter((p) => p.kind === "genie_agent")
  const unnamedAgents = agentPicks.filter((p) => p.name == null).length
  const routes = [
    ...agentPicks.flatMap((p) => (p.name == null ? [] : [p.name])),
    ...(unnamedAgents > 0 ? [`${unnamedAgents} ${assetKindText("genie_agent")}${unnamedAgents === 1 ? "" : "s"}`] : []),
  ]

  // Walk W14: a typed name whose ID a listed scope has names a free one, one press away.
  const nameTakenHint = nameTaken == null ? null : (
    <p className={cn("mt-1 flex min-w-0 flex-wrap items-center gap-2 text-warning-foreground", TYPE.small)} role="status" data-testid="g1e-scope-name-taken">
      <span className="min-w-0 wrap-anywhere">{nameTakenText(nameTaken)}</span>
      <Button variant="secondary" size="sm" disabled={busy} onClick={() => setName(nameTaken)} data-testid="g1e-scope-name-use-free">{USE_FREE_NAME_LABEL}</Button>
    </p>
  )

  return (
    <Card className="min-w-0 space-y-4 wrap-anywhere p-3 sm:p-4" data-testid="g1e-scope-picker" data-state="ready">
      {stale && staleCard()}

      {!stale && carried && (
        <div className={cn("min-w-0 space-y-2 border border-warning bg-warning/5 p-3", RADIUS.card)} role="note" data-testid="g1e-scope-carried">
          <p className="font-medium text-primary">{UNSAVED_CHANGES_HEADING}</p>
          <p className={cn("text-muted", TYPE.small)} id="g1e-scope-carried-help">{SCOPE_REAPPLY_TEXT}</p>
          {editDetails}
          <div className="flex flex-wrap gap-2">
            <Button variant="secondary" size="sm" disabled={waiting} onClick={reapply} data-testid="g1e-scope-reapply">{REAPPLY_TEXT}</Button>
            <Button variant="ghost" size="sm" onClick={() => setCarried(null)} data-testid="g1e-scope-discard">{DISCARD_TEXT}</Button>
          </div>
        </div>
      )}

      {newer != null && !stale && !lostSave && (
        <div id="g1e-scope-newer" className={cn("flex flex-wrap items-center gap-3 border border-warning bg-warning/5 p-3", RADIUS.card)} role="status" data-testid="g1e-scope-newer">
          <p className="text-primary">{NEWER_VERSION_TEXT}</p>
          <Button variant="secondary" size="sm" disabled={busy} onClick={loadLatest} data-testid="g1e-scope-open-latest">Open latest</Button>
        </div>
      )}

      <div className="grid min-w-0 grid-cols-1 gap-4 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]" data-testid="g1e-scope-panes">
        {/* The tree pane */}
        <div className="relative min-w-0" onFocusCapture={keepLens} onPointerDownCapture={keepLens}
          onKeyDownCapture={keepLens} onCompositionStartCapture={keepLens} onInputCapture={keepLens} onClickCapture={keepLens}
          onKeyDown={(event) => {
            // Leave Escape in search (including the native clear action) and dialogs alone.
            if (event.key !== "Escape" || event.defaultPrevented || !(event.target instanceof HTMLElement)
              || !event.target.matches('button, input[type="checkbox"], [role="checkbox"]')) return
            event.preventDefault()
            selectionPanel.current?.focus()
          }}>
          <button type="button" className={cn("sr-only scroll-mt-32 bg-surface text-accent focus:not-sr-only focus:absolute focus:inset-x-0 focus:top-0 focus:z-10 focus:p-2 focus:text-left", RADIUS.control)}
            data-testid="g1e-scope-skip-picker" aria-keyshortcuts="Escape" onClick={() => selectionPanel.current?.focus()}>
            Skip to your scope (Esc from a result)
          </button>
          <AssetPicker
            picked={pickedKeys}
            onPick={addPick}
            onUnpick={unpickOption}
            onForbidden={onForbidden}
            disabled={editsOff}
            excluded={excludedKeys}
            onExclude={excludeAsset}
            onInclude={includeAsset}
            onDeprecated={onDeprecated}
            onDomainsListed={onListed}
            lens={lens}
          />
        </div>

        {/* Your scope */}
        {/* The human's walk: Your scope stays in view while the asset panel scrolls (two columns only; stacked, it flows). */}
        <section ref={selectionPanel} tabIndex={-1}
          className={cn("min-w-0 scroll-mt-32 space-y-2 border border-default bg-elevated p-3 lg:sticky lg:top-16 lg:max-h-[calc(100dvh-5rem)] lg:self-start lg:overflow-y-auto", RADIUS.card)}
          aria-labelledby="g1e-your-scope-heading" data-testid="g1e-scope-yours">
          <div className="flex min-w-0 flex-wrap items-baseline justify-between gap-x-2">
            <h2 id="g1e-your-scope-heading" className={TYPE.h3}>{YOUR_SCOPE_HEADING}</h2>
            <div className={cn("text-secondary", TYPE.small)} role="status">
              {phase && <span className="sr-only">{phase} </span>}
              {!lockedReason && !saveError && (unsaved ? (
                <span data-testid="g1e-scope-unsaved-status">Unsaved changes</span>
              ) : shownVersion != null && (
                <span data-testid="g1e-scope-saved">
                  {readiness.kind === "ready" ? "Saved and checked" : readiness.kind === "error" ? "Saved · Check failed" : "Saved"}
                </span>
              ))}
            </div>
          </div>
          {isNew && (renaming || picks.length === 0) ? (
            <div className="grid min-w-0 grid-cols-1 gap-1">
              <label className="block min-w-0">
                <span className={cn("text-muted", TYPE.small)}>Scope name</span>
                <Input
                  value={name}
                  placeholder="Suggested when you select data"
                  onChange={(e) => { setName(e.target.value); setNameEdited(true); setRenaming(true) }}
                  disabled={editsOff}
                  aria-invalid={shownIdProblem != null}
                  aria-describedby={shownIdProblem ? "g1e-scope-id-problem" : undefined}
                  data-testid="g1e-scope-name"
                />
              </label>
              {shownIdProblem && <span id="g1e-scope-id-problem" className={cn("block text-danger-foreground", TYPE.small)} data-testid="g1e-scope-id-problem">{shownIdProblem}</span>}
              {nameTakenHint}
            </div>
          ) : (
            <div className="min-w-0" data-testid="g1e-scope-header">
              {renaming ? (
                <div className="flex min-w-0 items-center gap-2">
                  <Input
                    value={name}
                    onChange={(e) => setName(e.target.value)}
                    disabled={editsOff}
                    maxLength={200}
                    autoFocus
                    aria-label="Scope name"
                    aria-invalid={nameBlank}
                    aria-describedby={nameBlank ? "g1e-scope-name-blank" : undefined}
                    data-testid="g1e-scope-rename-name"
                  />
                  <Button
                    variant="ghost"
                    size="sm"
                    disabled={editsOff}
                    onClick={() => { setName(baseName); setRenaming(false) }}
                    aria-label={RENAME_CANCEL_LABEL}
                    data-testid="g1e-scope-rename-cancel"
                  >
                    ×
                  </Button>
                </div>
              ) : (
                <div className="flex min-w-0 items-center gap-2">
                  <p className={cn("min-w-0 wrap-anywhere", TYPE.h4)} data-testid="g1e-scope-header-name">{isNew ? displayName : name}</p>
                  <Button
                    variant="ghost"
                    size="sm"
                    disabled={editsOff}
                    onClick={() => {
                      // A new scope's rename starts from the name it reads (the picks'), then is the typed one.
                      if (isNew && !nameEdited) setName(pickedName)
                      setNameEdited(true)
                      setRenaming(true)
                    }}
                    aria-label="Rename scope"
                    data-testid="g1e-scope-rename"
                  >
                    {RENAME_LABEL}
                  </Button>
                </div>
              )}
              {nameBlank && <p id="g1e-scope-name-blank" className={cn("mt-1 text-danger-foreground", TYPE.small)} data-testid="g1e-scope-name-blank">{NAME_BLANK_TEXT}</p>}
              {isNew && shownIdProblem && <p id="g1e-scope-id-problem" className={cn("mt-1 text-danger-foreground", TYPE.small)} data-testid="g1e-scope-id-problem">{shownIdProblem}</p>}
              {nameTakenHint}
              {!isNew && (
                <div className={cn("flex min-w-0 flex-wrap gap-x-3 text-secondary", TYPE.small)}>
                  {shownVersion != null && <span data-testid="g1e-scope-header-version">{versionText(shownVersion)}</span>}
                  <details className="min-w-0">
                    <summary className="cursor-pointer">Scope details</summary>
                    <p>Scope ID: <span className="wrap-anywhere" data-testid="g1e-scope-header-id">{currentId}</span></p>
                    <p data-testid="g1e-scope-plan-status">{planVersion == null ? NO_PLAN_SAVED_TEXT : planVersionText(planVersion)}</p>
                  </details>
                </div>
              )}
            </div>
          )}

          <div data-testid="g1e-scope-picked">
            {picks.length === 0 ? (
              <div className="text-secondary" id="g1e-scope-empty-help" data-testid="g1e-scope-empty-help">
                {definitionEmpty && <p data-testid="g1e-scope-definition-empty">{EMPTY_DEFINITION_TEXT}</p>}
                <p>{EMPTY_SELECTION_HELP}</p>
              </div>
            ) : (
              <>
                <div className={cn("flex min-w-0 flex-wrap items-center justify-between gap-x-2", TYPE.small)}>
                  <h3 className="font-medium text-primary" data-testid="g1e-scope-selection-count" aria-live="polite">{selectedText(picks)}</h3>
                  <button type="button" className="text-accent underline-offset-2 hover:underline" aria-controls="g1e-scope-chips"
                    aria-expanded={showSelected} onClick={() => setShowSelected((open) => !open)} data-testid="g1e-scope-selection-detail">
                    {showSelected ? "Hide details" : "See selected data"}
                  </button>
                </div>
                <ul id="g1e-scope-chips" className={cn("mt-1 flex min-w-0 flex-wrap gap-1", !showSelected && "max-h-28 overflow-y-auto")}>
                {picks.map((p) => (
                  <li
                    key={p.key}
                    className={cn("flex min-w-0 max-w-full items-center gap-1.5 border border-default bg-surface py-0.5 pl-2.5 pr-1",
                      showSelected ? `w-full ${RADIUS.control}` : RADIUS.round)}
                    data-testid="g1e-scope-chip"
                    data-key={p.key}
                  >
                    <div className="min-w-0 flex-1 wrap-anywhere">
                      <span className={cn("text-muted", TYPE.small)}>{assetKindText(p.kind)} </span>
                      <span className="min-w-0 wrap-anywhere text-primary" data-testid="g1e-scope-chip-label">{labelOfPick(p)}</span>
                      {p.deprecated && <span className={cn("text-warning-foreground", TYPE.small)}> {DEPRECATED_TEXT}</span>}
                      {showSelected && !p.domain && (
                        <div className={cn("text-secondary", TYPE.small)}>
                          {p.kind === "genie_agent" || p.kind === "dashboard" ? "From a previous version"
                            : p.asset && <code className="whitespace-normal wrap-anywhere">{p.ref}</code>}
                        </div>
                      )}
                    </div>
                    <Button
                      variant="ghost"
                      size="sm"
                      className="h-6 w-6 shrink-0 p-0"
                      disabled={editsOff}
                      onClick={() => removePick(p.key)}
                      aria-label={`Remove ${labelOfPick(p)}`}
                      data-testid="g1e-scope-chip-remove"
                    >
                      ×
                    </Button>
                  </li>
                ))}
                </ul>
                {overlap.length > 0 && (unsaved || readiness.kind !== "ready") && (
                  <p className={cn("mt-1 text-secondary", TYPE.small)} data-testid="g1e-scope-overlap">
                    Also included by a catalog or schema, counted once: {overlap.map(labelOfPick).join(", ")}.
                  </p>
                )}
              </>
            )}
            {excluding.length > 0 && (
              <p className="mt-2 min-w-0 wrap-anywhere text-secondary" data-testid="g1e-scope-excluding">
                {EXCLUDING_LABEL}{" "}
                {excluding.map((e, index) => (
                  <Fragment key={e.key}>
                    {index > 0 && ", "}
                    <span data-testid="g1e-scope-excluding-item">{labelOfLeftOut(e)}</span>
                  </Fragment>
                ))}
              </p>
            )}
            {autoLeftShown.length > 0 && (
              <div className="mt-2 flex min-w-0 flex-wrap items-center gap-3" role="status" data-testid="g1e-scope-left-deprecated">
                <p className="min-w-0 wrap-anywhere text-secondary" data-testid="g1e-scope-left-deprecated-text">{leftOutDeprecatedText(autoLeftShown.length)}</p>
                <Button variant="secondary" size="sm" disabled={editsOff} onClick={putBackDeprecated} data-testid="g1e-scope-put-back">{PUT_BACK_TEXT}</Button>
              </div>
            )}
          </div>

          {overCapHint && (
            <p className={cn("min-w-0 wrap-anywhere text-warning-foreground", TYPE.small)} role="status" data-testid="g1e-scope-cap-hint">
              {scopeCapHintText(capEstimate, capFromDefinition!)}
            </p>
          )}

          <div className="min-w-0 space-y-2">
            {changes != null && <p className={cn("wrap-anywhere text-secondary", TYPE.small)} data-testid="g1e-scope-changes">{changes}</p>}
            {unsendable && <p id="g1e-scope-save-reason" className={cn("text-danger-foreground", TYPE.small)} data-testid="g1e-scope-save-reason">{UNSENDABLE_PICK_TEXT}</p>}
            <div className="flex min-w-0 flex-wrap items-center gap-2">
              {!saveIsNext && planButton}
              <Tooltip content={saveReason ?? ""} wrapperClassName="inline-flex max-w-full" className={saveReason ? "max-w-full" : "hidden"}>
                <span className="min-w-0">
                  <Button variant={saveIsNext ? "default" : "secondary"} className="h-auto max-w-full whitespace-normal"
                    onClick={() => void save()} disabled={!canSave} aria-busy={busy} aria-label={phase ?? saveLabel}
                    aria-describedby={saveDescription} data-reason={saveReason ?? undefined} data-testid="g1e-scope-save">
                    {phase ?? saveLabel}
                  </Button>
                </span>
              </Tooltip>
              {saveIsNext && planButton}
              {readiness.kind === "too_large" && (
                <span id="g1e-scope-check-status" className={cn("min-w-0 wrap-anywhere text-danger-foreground", TYPE.small)} role="alert" data-testid="g1e-scope-too-large">{readiness.text}</span>
              )}
            </div>
            {busy && <PendingHelp>Keep this page open while we confirm your changes. No need to save again.</PendingHelp>}
            {lostSave && (
              <div role="status" id="g1e-scope-save-wait" className="flex flex-wrap items-center gap-2 text-secondary">
                {busy ? "Checking the latest version…" : <>
                  <span>We couldn’t confirm the save. Check the latest version before saving again.</span>
                  <Button variant="secondary" size="sm" data-testid="g1e-scope-check-save"
                    onClick={() => { if (begin()) void checkSave(lostSave).finally(end) }}>Check again</Button>
                </>}
              </div>
            )}
            {!lockedReason && (
              <p id="g1e-scope-save-help" className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-save-help">
                {saveIsNext ? SAVE_AND_CHECK_HELP : "Saving again creates a new version and checks the data."}
              </p>
            )}
            {saveError && !lostSave && !stale && (saveError.upstream ? (
              <UpstreamError detail={saveError.text} testId="g1e-scope-save-upstream" />
            ) : (
              <div className="flex flex-wrap items-center gap-3" role="alert" data-testid="g1e-scope-save-error">
                <p className="min-w-0 wrap-anywhere text-danger-foreground" data-testid="g1e-scope-save-error-text">{saveError.text}</p>
                {/* Walk W14: a name read from the picks has moved to a free one; saving again uses it. */}
                {isNew && !nameEdited && saveError.openIt != null && scopeIdValue !== saveError.openIt && (
                  <p className="min-w-0 wrap-anywhere text-secondary" data-testid="g1e-scope-save-renamed">{renamedToFreeText(displayName)}</p>
                )}
                {saveError.openIt != null && (
                  <Button variant="secondary" size="sm" onClick={() => onOpenScope(saveError.openIt!)} data-testid="g1e-scope-open-existing">Open it</Button>
                )}
              </div>
            ))}
            {saveNotices.length > 0 && (
              <div className={cn("min-w-0 space-y-1 border border-border p-3", RADIUS.control, TYPE.small)} role="status" data-testid="g1e-scope-save-notices">
                {saveNotices.map((notice, i) => (
                  <p key={i} className="wrap-anywhere text-primary" data-testid="g1e-scope-save-notice">{notice}</p>
                ))}
              </div>
            )}
          </div>

          {unsaved && figures?.kind === "ready" && shownVersion != null && (
            <p className={cn("font-medium text-warning-foreground", TYPE.small)} data-testid="g1e-scope-previous-check">Last check · {versionText(shownVersion)}</p>
          )}
          {figures && <YourScope figures={figures} routes={routes} access={access} askingGroup={askingGroup} noDomains={noDomains} />}
          {(access === "unavailable" || groupView?.incomplete) && (
            <Button variant="link" size="sm" className="h-auto whitespace-normal px-0" onClick={retryAccess}
              disabled={editsOff} data-testid="g1e-scope-retry-access">Check group access again</Button>
          )}
          {!planOpen && currentId != null && readiness.kind !== "too_large" && (
            <div id="g1e-scope-check-status">
              {phase ? <span className="sr-only">{phase}</span> : readiness.kind === "ready" && !lockedReason && (
                <span className="sr-only">{EMPTY_RESOLUTION_TEXT}</span>
              )}
              <CheckFeedback readiness={readiness} disabled={editsOff} onCheck={() => void runResolve()} />
            </div>
          )}
        </section>
      </div>

      {/* What resolved: the scope check, each asset, and what was excluded */}
      {readiness.kind === "ready" && readiness.version === shownVersion && (
        <section className="min-w-0 space-y-2" data-testid="g1e-scope-readiness-section" data-state={readiness.kind}>
          {unsaved && <p className="text-warning-foreground">This check covers the saved version. Save to check your changes.</p>}
          <ReadinessSummary resolution={readiness.resolution} readiness={readiness.readiness} onRecheck={() => void runResolve()} />
        </section>
      )}
    </Card>
  )
}

/** Retrying a failed check reads the saved selection, never resubmits a save. */
function CheckFeedback({ readiness, disabled, onCheck }: { readiness: ReadinessState; disabled: boolean; onCheck: () => void }) {
  if (readiness.kind === "unresolved") return (
    <div className="flex flex-wrap items-center gap-2" data-testid="g1e-scope-unresolved">
      <p className="text-secondary">{NOT_RESOLVED_TEXT}</p>
      <Button variant="secondary" size="sm" disabled={disabled} onClick={onCheck} data-testid="g1e-scope-resolve">Check saved data</Button>
    </div>
  )
  if (readiness.kind === "resolving") return (
    <div aria-busy="true" data-testid="g1e-scope-resolving"><Skeleton className="h-2 w-full" /></div>
  )
  if (readiness.kind === "not_built") return <p className="text-secondary" data-testid="g1e-scope-resolve-not-built">{SCOPES_NOT_BUILT_TEXT}</p>
  if (readiness.kind !== "error" || readiness.failure === "forbidden") return null
  if (readiness.failure === "not_found") return <p role="alert" className="text-secondary" data-testid="g1e-scope-resolve-not-found">{SCOPE_NOT_FOUND_TEXT}</p>
  if (readiness.failure === "upstream") return (
    <UpstreamError detail={SCOPE_RESOLVE_ERROR_TEXT} onRetry={onCheck} retryDisabled={disabled} testId="g1e-scope-resolve-upstream" />
  )
  return (
    <div role="alert" data-testid="g1e-scope-resolve-error">
      <p className="font-medium text-primary">{SCOPE_RESOLVE_ERROR_TEXT}</p>
      {readiness.text && <p className="mt-1 text-secondary" data-testid="g1e-scope-resolve-error-why">{readiness.text}</p>}
      <Button variant="secondary" size="sm" className="mt-2" disabled={disabled} onClick={onCheck} data-testid="g1e-scope-resolve-retry">Try again</Button>
    </div>
  )
}
