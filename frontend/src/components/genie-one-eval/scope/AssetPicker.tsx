import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react"
import type { ChangeEvent, ReactNode, RefObject } from "react"
import { Button } from "@/components/ui/button"
import { Checkbox } from "@/components/ui/checkbox"
import { Input } from "@/components/ui/input"
import { Skeleton } from "@/components/ui/skeleton"
import { listGenieOneEvalScopeAssets } from "@/lib/api"
import { NO_ASSETS_TEXT, NO_DOMAINS_SETUP_TEXT, NO_DOMAINS_TEXT, SCOPES_NOT_BUILT_TEXT, assetLabelsOf, isCertifiedMetricView, isDeprecated, isPickable, pickKey, scopeExcludeOf } from "@/lib/genie-one-eval-scope"
import { assetDisplayName, displayProblems, domainDisplayName, domainPathText, isDomainResourcePath, isSubDomainKey } from "@/lib/genie-one-eval-display"
import type { ScopeAssetOption, ScopeAssetOptionKind } from "@/types"
import { UpstreamError } from "../UpstreamError"
import {
  ASSETS_LOAD_ERROR_TEXT,
  ASSET_KIND_ORDER,
  ASSET_PAGE_LIMIT,
  CERTIFIED_TEXT,
  COUNTING_TEXT,
  DEPRECATED_EXCLUDED_TEXT,
  DEPRECATED_TEXT,
  DOMAIN_DESCRIPTION_LABEL,
  DOMAIN_SEARCH_LABEL,
  DOMAIN_UNDER_PREFIX,
  LIST_VIEW_LABEL,
  ROUTE_ONLY_TEXT,
  SEEN_IN_RUNS_TEXT,
  SEARCH_DEBOUNCE_MS,
  TREE_NODE_LOAD_ERROR_TEXT,
  TREE_NO_CHILDREN_TEXT,
  TREE_VIEW_LABEL,
  assetKindGroupText,
  assetKindText,
  childCountText,
  dashboardRecordText,
  failureKindOf,
  fullPageText,
  pageFullText,
  nothingMatchesText,
  recordedAgoText,
  unlistedKindText,
  assetUseText,
  textOf,
  NOT_CONFIGURED_TEXT,
} from "./scope-copy"
import type { FailureKind } from "./scope-copy"
import { FOUND_FROM_TABLES_TEXT } from "./scope-copy"
import { holdersOf } from "./selection"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

/** S2 (pre-walk review 2): the assets routes' 404, an install with no catalog set, says what to set; no Try again. */
function NotConfigured() {
  return <p className="text-secondary" role="status" data-testid="g1e-scope-assets-not-configured">{NOT_CONFIGURED_TEXT}</p>
}

export interface AssetPickerProps {
  /** `pickKey`s already picked: their **Add** is off. */
  picked: ReadonlySet<string>
  /** Called with a pickable option only. */
  onPick: (option: ScopeAssetOption) => void
  onForbidden: () => void
  /** Edits off (busy, or a newer version exists). */
  disabled?: boolean
  /** `pickKey`s of the data assets left out of a picked catalog or schema. */
  excluded?: ReadonlySet<string>
  /** The tree unchecks a data asset inside a picked catalog or schema; `holders` are the `pickKey`s of those picked around it. */
  onExclude?: (option: ScopeAssetOption, holders: string[]) => void
  /** The tree checks a left-out data asset again. */
  onInclude?: (option: ScopeAssetOption) => void
  /** The tree unchecks a picked node; the same removal as the Picked panel's ×. Off when edits are off. */
  onUnpick?: (option: ScopeAssetOption) => void
  /** The tree shows deprecated data assets inside a picked catalog or schema, so they're left out by default. */
  onDeprecated?: (options: ScopeAssetOption[], holders: string[]) => void
  /** Reports whether the unfiltered flat list lists any domain, and whether the domain list was unreadable. */
  onDomainsListed?: (listed: boolean, unreadable: boolean) => void
  /** The Tree's lens, the wizard's View by: catalog › schema › asset, or domain › sub-domain › asset. */
  lens?: TreeLens
}

export type TreeLens = "catalog" | "domain"

/** What the tree needs to leave assets out of a picked catalog or schema. */
interface Excluding {
  excluded: ReadonlySet<string>
  onExclude: (option: ScopeAssetOption, holders: string[]) => void
  onInclude: (option: ScopeAssetOption) => void
  onDeprecated: (options: ScopeAssetOption[], holders: string[]) => void
}

const NO_EXCLUDED: ReadonlySet<string> = new Set()
const NOOP = () => {}

type KindFilter = "all" | ScopeAssetOptionKind

type ResultState =
  | { kind: "ready"; options: unknown[]; unlisted: string[] }
  | { kind: "not_built" }
  | { kind: "error"; failure: FailureKind }

/** An option the picker can add: string fields (the server's, whatever the type says) and `isPickable`. */
function canPick(option: unknown): option is ScopeAssetOption {
  if (option == null || typeof option !== "object") return false
  const o = option as Record<string, unknown>
  return typeof o.kind === "string" && typeof o.ref === "string" && typeof o.name === "string"
    && isPickable({ kind: o.kind as ScopeAssetOptionKind, ref: o.ref })
}

const kindOf = (option: unknown): string =>
  option != null && typeof option === "object" ? textOf((option as Record<string, unknown>).kind) : ""

/** An option's key for `assetLabelsOf`: its kind and ref, as `pickKey` keys a pick. */
const labelKeyOf = (option: unknown): string => {
  const fields = (option ?? {}) as Record<string, unknown>
  return `${textOf(fields.kind)}:${textOf(fields.ref)}`
}

// A tree node owns one disclosure and one checkbox per pick. Keep the raw page length for truncation warnings.
function treeRows<T>(options: readonly T[]): T[] {
  return [...new Map(options.map((option) => [labelKeyOf(option), option])).values()]
}

/** A group's record time: every row of one group shares its record (api 1.68), so the first row's `recorded_at`. */
function recordedAtOf(rows: unknown[]): string | null {
  const first = (rows[0] ?? {}) as Record<string, unknown>
  return typeof first.recorded_at === "string" ? first.recorded_at : null
}

/** Groups in the contract's kind order, then any unknown kind by its code. */
function groupsOf(options: unknown[]): [string, unknown[]][] {
  const groups = new Map<string, unknown[]>()
  for (const option of options) {
    const kind = kindOf(option)
    const group = groups.get(kind)
    if (group) group.push(option)
    else groups.set(kind, [option])
  }
  const known = ASSET_KIND_ORDER.filter((kind) => groups.has(kind)).map((kind): [string, unknown[]] => [kind, groups.get(kind)!])
  const unknown = [...groups].filter(([kind]) => !(ASSET_KIND_ORDER as readonly string[]).includes(kind))
  return [...known, ...unknown]
}

/**
 * A listing's domain answer, as (listed, unreadable). Unreadable is the list naming domain as
 * unlisted (tags or the Domains list couldn't be read); no domain with none unlisted is a workspace with none.
 */
function domainsAnswer(reply: { data: ScopeAssetOption[]; unlisted?: unknown }): [boolean, boolean] {
  const unlisted = Array.isArray(reply.unlisted) ? reply.unlisted : []
  return [reply.data.some((o) => o.kind === "domain"), unlisted.includes("domain")]
}

/** Invalidate matches as soon as the input changes. Debounce only the network read.
 * A request's identity distinguishes A → B → A, even before B has answered. */
function useAssetSearch(
  kind: KindFilter,
  onForbidden: () => void,
  listOpen?: boolean,
  initial?: RefObject<ReturnType<typeof listGenieOneEvalScopeAssets> | null>,
  onListed?: RefObject<AssetPickerProps["onDomainsListed"]>,
) {
  const [query, setQuery] = useState("")
  const [composing, setComposing] = useState(false)
  const [pending, setPending] = useState(false)
  const [attempt, setAttempt] = useState(0)
  const q = query.trim()
  const active = listOpen ?? (q !== "")
  useEffect(() => {
    if (composing || !pending) return
    const timer = setTimeout(() => setPending(false), SEARCH_DEBOUNCE_MS)
    return () => clearTimeout(timer)
  }, [q, composing, pending])

  const waiting = composing || pending
  const request = useMemo(() => active && !waiting ? { kind, q, attempt } : null, [active, waiting, kind, q, attempt])
  const [loaded, setLoaded] = useState<{ request: typeof request; state: ResultState } | null>(null)
  useEffect(() => {
    if (!request) return
    let live = true
    const { kind, q, attempt } = request
    const unfiltered = kind === "all" && q === ""
    const reuse = unfiltered && attempt === 0 ? initial?.current : null
    const read = reuse ?? listGenieOneEvalScopeAssets({ kind: kind === "all" ? undefined : kind, q: q || undefined, limit: ASSET_PAGE_LIMIT })
    read.then(
      (reply) => {
        if (!live) return
        if (!reply.built) setLoaded({ request, state: { kind: "not_built" } })
        else if (!Array.isArray(reply.data)) setLoaded({ request, state: { kind: "error", failure: "failed" } })
        else {
          setLoaded({ request, state: { kind: "ready", options: reply.data, unlisted: Array.isArray(reply.unlisted) ? reply.unlisted : [] } })
          if (unfiltered && !reuse) onListed?.current?.(...domainsAnswer(reply))
        }
      },
      (err: unknown) => {
        if (!live) return
        const failure = failureKindOf(err)
        if (failure === "forbidden") onForbidden()
        setLoaded({ request, state: { kind: "error", failure } })
      },
    )
    return () => { live = false }
  }, [request, onForbidden, initial, onListed])
  const result = loaded && loaded.request === request ? loaded.state : null
  const input = {
    value: query,
    onChange: (e: ChangeEvent<HTMLInputElement>) => {
      const value = e.target.value
      setQuery(value)
      if (value.trim() !== q) setPending(value.trim() !== "")
    },
    onCompositionStart: () => setComposing(true),
    onCompositionEnd: () => setComposing(false),
  }
  const count = result?.kind === "ready" && q !== ""
    ? (listOpen ? result.options : treeRows(result.options)).length : null
  return { q, input, result, count, pendingList: listOpen && !result, retry: () => setAttempt((n) => n + 1) }
}

function Unlisted({ kinds, retry }: { kinds: string[]; retry: () => void }) {
  if (kinds.length === 0) return null
  return (
    <div className={cn("flex min-w-0 flex-wrap items-center gap-2 wrap-anywhere border border-warning bg-warning/5 p-3", RADIUS.card)} role="status" data-testid="g1e-scope-assets-unlisted">
      <ul className="min-w-0 text-primary">
        {kinds.map((k) => <li key={k} data-testid="g1e-scope-assets-unlisted-kind" data-kind={k}>{unlistedKindText(k)}</li>)}
      </ul>
      <Button variant="secondary" size="sm" onClick={retry} data-testid="g1e-scope-assets-unlisted-retry">Try again</Button>
    </div>
  )
}

/** A failed read can be retried; a complete list with no domains is a setup state. */
function NoDomains({ unreadable, retry, testId }: { unreadable: boolean; retry: () => void; testId: string }) {
  return (
    <div className="flex flex-wrap items-center gap-2" role="status">
      <p className={unreadable ? "text-warning-foreground" : "text-secondary"} data-testid={testId}>
        {unreadable ? NO_DOMAINS_TEXT : NO_DOMAINS_SETUP_TEXT}
      </p>
      {unreadable && <Button variant="secondary" size="sm" onClick={retry} data-testid="g1e-scope-domains-retry">Try again</Button>}
    </div>
  )
}

/**
 * Asset picker (W-05, ux-plan-f092 Screen 1 step 2): `GET /scopes/assets` with
 * a debounced search and a kind filter, grouped by kind. Only the newest
 * query's reply renders (R-03 late), and an error here never touches the picks.
 */
export function AssetPicker({
  picked, onPick, onUnpick = NOOP, onForbidden, disabled = false, excluded = NO_EXCLUDED, onExclude = NOOP, onInclude = NOOP, onDeprecated = NOOP,
  onDomainsListed, lens = "catalog",
}: AssetPickerProps) {
  const domainsListedRef = useRef(onDomainsListed)
  useEffect(() => { domainsListedRef.current = onDomainsListed }, [onDomainsListed])
  // One unfiltered read on mount decides the domains note, with the tree first. The List reuses it on its first open.
  const unfilteredRef = useRef<ReturnType<typeof listGenieOneEvalScopeAssets> | null>(null)
  useEffect(() => {
    let live = true
    const read = listGenieOneEvalScopeAssets({ kind: undefined, q: undefined, limit: ASSET_PAGE_LIMIT })
    unfilteredRef.current = read
    read.then(
      // Walk 3: an answer that lists nothing readable, or a failed read, says the domains can't be read, so
      // View by's Domain says why it's off; the tree's own read still reports the failure.
      (reply) => {
        if (!live) return
        if (reply.built && Array.isArray(reply.data)) domainsListedRef.current?.(...domainsAnswer(reply))
        else domainsListedRef.current?.(false, true)
      },
      () => { if (live) domainsListedRef.current?.(false, true) },
    )
    return () => { live = false }
  }, [])
  const excluding: Excluding = { excluded, onExclude, onInclude, onDeprecated }
  // The List and the Tree coexist; the checkbox Tree is the first view, the flat List one click away.
  const [view, setView] = useState<"list" | "tree">("tree")
  const [kind, setKind] = useState<KindFilter>("all")
  const search = useAssetSearch(kind, onForbidden, view === "list", unfilteredRef, domainsListedRef)
  const { result, q, retry } = search

  let body: ReactNode
  if (result == null) {
    body = (
      <div className="space-y-2" data-testid="g1e-scope-assets-loading" aria-busy="true">
        {!q && <p className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-assets-counting">{COUNTING_TEXT}</p>}
        <Skeleton className="h-8 w-full" />
        <Skeleton className="h-8 w-full" />
        <Skeleton className="h-8 w-full" />
      </div>
    )
  } else if (result.kind === "not_built") {
    body = <p className="text-secondary" data-testid="g1e-scope-assets-not-built">{SCOPES_NOT_BUILT_TEXT}</p>
  } else if (result.kind === "error") {
    const { failure } = result
    body = failure === "forbidden" ? null
      : failure === "not_found" ? <NotConfigured />
      : failure === "upstream" ? <UpstreamError detail={ASSETS_LOAD_ERROR_TEXT} onRetry={retry} testId="g1e-scope-assets-upstream" />
        : (
          <div data-testid="g1e-scope-assets-error">
            <p className="font-medium text-primary">{ASSETS_LOAD_ERROR_TEXT}</p>
            <Button variant="secondary" size="sm" className="mt-2" onClick={retry} data-testid="g1e-scope-assets-retry">Try again</Button>
          </div>
        )
  } else if (result.options.length === 0 && result.unlisted.length === 0) {
    body = <p className="text-secondary" data-testid="g1e-scope-assets-empty">{q ? nothingMatchesText(q) : NO_ASSETS_TEXT}</p>
  } else {
    const { options, unlisted } = result
    // Each asset is named in words (the display rule); two tables of one name say which schema they're in.
    const labels = assetLabelsOf(options.map((o) => {
      const fields = (o ?? {}) as Record<string, unknown>
      return { key: labelKeyOf(o), ref: textOf(fields.ref), kind: textOf(fields.kind), title: textOf(fields.name) }
    }))
    // api 1.34: a kind that couldn't be listed says so beside the rest; domains keep their own line.
    const groups = groupsOf(options)
    // R-03 partial: tags_unreadable gives no domains while the other kinds list.
    const noDomains = kind === "all" && q === "" && !groups.some(([k]) => k === "domain")
    body = (
      <div className="space-y-3">
        {noDomains && (
          <section data-testid="g1e-scope-assets-group" data-kind="domain">
            <h4 className={TYPE.label}>{assetKindGroupText("domain")}</h4>
            <NoDomains unreadable={unlisted.includes("domain")} retry={retry} testId="g1e-scope-assets-no-domains" />
          </section>
        )}
        {groups.map(([groupKind, rows]) => (
          <section key={groupKind} data-testid="g1e-scope-assets-group" data-kind={groupKind}>
            <h4 className={cn("flex min-w-0 items-baseline gap-2 wrap-anywhere", TYPE.label)}>
              <span className="min-w-0 wrap-anywhere" data-testid="g1e-scope-assets-group-name">{assetKindGroupText(groupKind)}</span>
              {/* api 1.35: each group's count (what's shown here; the full tree's totals come with the tree). */}
              <span className="text-muted" data-testid="g1e-scope-assets-group-count">{rows.length}</span>
            </h4>
            <ul className="mt-1 space-y-1">
              {rows.map((option, index) => {
                const pickable = canPick(option)
                const fields = (option ?? {}) as Record<string, unknown>
                const already = pickable && picked.has(pickKey(option))
                const discovered = groupKind === "dashboard" || groupKind === "genie_agent"
                const label = labels.get(labelKeyOf(option)) ?? ""
                const use = assetUseText(fields.use_30d as number | null | undefined)
                const children = childCountText(fields.child_count as number | null | undefined)
                const meta = use ?? children
                return (
                  <li key={index} className="flex min-w-0 items-center gap-2" data-testid="g1e-scope-asset" data-ref={textOf(fields.ref)} data-pickable={pickable ? "true" : "false"}>
                    <div className="min-w-0 flex-1">
                      <p className="flex min-w-0 flex-wrap items-baseline gap-x-2 wrap-anywhere">
                        <span className="min-w-0 wrap-anywhere text-primary" data-testid="g1e-scope-asset-name">{label}</span>
                        {isDeprecated(fields) && <span className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-scope-asset-deprecated">{DEPRECATED_TEXT}</span>}
                      </p>
                      {/* Lane Q26: a domain's path and subtitle, as the tree shows them. */}
                      {canPick(option) && option.kind === "domain" && <DomainLines option={option} showPath />}
                      {discovered && <p className={cn("text-secondary", TYPE.small)}>{FOUND_FROM_TABLES_TEXT}</p>}
                      <RefLine meta={meta} certified={isCertifiedMetricView(fields)} testId="g1e-scope-asset" />
                    </div>
                    {!discovered && (
                      <Button
                        variant="secondary"
                        size="sm"
                        disabled={disabled || !pickable || already}
                        onClick={() => { if (pickable) onPick(option) }}
                        aria-label={`${already ? "Selected" : "Add"} ${assetKindText(groupKind)} ${label}`}
                        data-testid="g1e-scope-asset-add"
                      >
                        {already ? "Selected" : "Add"}
                      </Button>
                    )}
                  </li>
                )
              })}
            </ul>
            {groupKind === "dashboard" && (() => {
              // The app's snapshot, with its age; no record, no line.
              const ago = recordedAgoText(recordedAtOf(rows))
              return ago ? <p className={cn("mt-2 text-secondary", TYPE.small)} data-testid="g1e-scope-assets-dashboard-record">{dashboardRecordText(ago)}</p> : null
            })()}
          </section>
        ))}
        <Unlisted kinds={unlisted.filter((k) => k !== "domain" || !noDomains)} retry={retry} />
        {options.length === ASSET_PAGE_LIMIT && (
          <p className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-assets-full">{fullPageText(ASSET_PAGE_LIMIT)}</p>
        )}
      </div>
    )
  }

  return (
    <div className="min-w-0 space-y-2 wrap-anywhere" data-testid="g1e-scope-assets">
      <div className="flex flex-wrap gap-1" role="group" aria-label="View">
        {(["list", "tree"] as const).map((v) => (
          <Button
            key={v}
            variant={view === v ? "secondary" : "ghost"}
            size="sm"
            aria-pressed={view === v}
            onClick={() => setView(v)}
            data-testid={`g1e-scope-assets-view-${v}`}
          >
            {v === "list" ? LIST_VIEW_LABEL : TREE_VIEW_LABEL}
          </Button>
        ))}
      </div>
      {view === "list" ? (
        <>
          <Input
            type="search"
            {...search.input}
            maxLength={200}
            placeholder={kind === "all" ? "Search by name" : `Search ${assetKindGroupText(kind).toLowerCase()}`}
            aria-label="Search assets"
            data-testid="g1e-scope-assets-search"
          />
          <div className="flex flex-wrap gap-1" role="group" aria-label="Kind">
            {(["all", ...ASSET_KIND_ORDER] as KindFilter[]).map((k) => (
              <Button
                key={k}
                variant={kind === k ? "secondary" : "ghost"}
                size="sm"
                aria-pressed={kind === k}
                onClick={() => setKind(k)}
                data-testid={`g1e-scope-assets-kind-${k}`}
              >
                {k === "all" ? "All" : assetKindGroupText(k)}
              </Button>
            ))}
          </div>
          <ScrollPanel testId="g1e-scope-assets-panel" search={search}>{body}</ScrollPanel>
        </>
      ) : lens === "domain" ? (
        <DomainTree picked={picked} onPick={onPick} onUnpick={onUnpick} onForbidden={onForbidden} disabled={disabled} excluding={excluding} />
      ) : (
        <CatalogTree picked={picked} onPick={onPick} onUnpick={onUnpick} onForbidden={onForbidden} disabled={disabled} excluding={excluding} />
      )}
    </div>
  )
}

/** The lowest the asset panel goes, and the room it leaves under itself, in pixels. */
const PANEL_MIN_HEIGHT = 288
const PANEL_BOTTOM_GAP = 24

/**
 * The human's(New scope step 1): a long list scrolls inside its own panel, never the page. The panel runs from
 * where it starts down to the bottom of the screen (at least `PANEL_MIN_HEIGHT`), measured when it opens and on every
 * resize; the search box and the List and Tree toggle stay above it. It adds no role or tab stop, so keyboard and
 * screen-reader order are the list's own; a checkbox the keyboard reaches scrolls into view as before.
 */
function ScrollPanel({ children, testId, search }: { children: ReactNode; testId: string; search: ReturnType<typeof useAssetSearch> }) {
  const ref = useRef<HTMLDivElement>(null)
  const browseTop = useRef(0)
  const [maxHeight, setMaxHeight] = useState<number | null>(null)
  const { q, result, count, pendingList } = search
  const updating = q !== "" && !result
  const status = updating ? "Updating results…" : count ? `${count} ${count === 1 ? "result" : "results"} shown`
    : count === 0 && result?.kind === "ready" && !result.unlisted.length ? nothingMatchesText(q) : ""
  // A new query starts at its first hit. Restore browse only once its rows are
  // back (the flat list loads them asynchronously). Never move the input focus.
  useLayoutEffect(() => {
    const panel = ref.current
    if (!panel) return
    if (q) { panel.scrollTop = 0; return }
    if (pendingList) return
    panel.scrollTop = browseTop.current
    return () => { if (panel.scrollTop) browseTop.current = panel.scrollTop }
  }, [q, pendingList])
  useLayoutEffect(() => {
    const fit = () => {
      const el = ref.current
      if (el == null || typeof window === "undefined") return
      const top = Math.max(el.getBoundingClientRect().top, 0)
      setMaxHeight(Math.max(PANEL_MIN_HEIGHT, Math.floor(window.innerHeight - top - PANEL_BOTTOM_GAP)))
    }
    fit()
    window.addEventListener("resize", fit)
    return () => window.removeEventListener("resize", fit)
  }, [status])
  return (
    <>
      <p role="status" className={cn("text-secondary", TYPE.small, !count && !updating && "sr-only")} data-testid="g1e-scope-search-status">{status}</p>
      <div
        ref={ref}
        onScroll={(event) => { if (!q && !pendingList) browseTop.current = event.currentTarget.scrollTop }}
        aria-busy={updating}
        className="min-h-0 min-w-0 overflow-y-auto overscroll-contain pr-1"
        style={{ maxHeight: maxHeight != null ? `${maxHeight}px` : `max(${PANEL_MIN_HEIGHT}px, 70dvh)` }}
        data-testid={testId}
      >
        {children}
      </div>
    </>
  )
}

/** The children of one tree node: its own lazy load, so a failed branch never empties the rest. */
type ChildState =
  | { ok: true; options: ScopeAssetOption[]; unlisted: string[] }
  | { ok: false; failure: FailureKind }

const metaOf = (option: ScopeAssetOption): string | null =>
  assetUseText(option.use_30d) ?? childCountText(option.child_count)

/**
 * An asset's line under its name, the same in the flat list and the tree: its ref, then its use or child count.
 * A ref that is its name (a catalog, a domain whose name is its tag key) isn't said twice.
 */
function RefLine({ meta, certified = false, testId }: { meta: string | null; certified?: boolean; testId: string }) {
  if (meta == null && !certified) return null
  return (
    <p className={cn("flex min-w-0 flex-wrap items-baseline gap-x-2 wrap-anywhere text-muted", TYPE.small)}>
      {meta != null && <span data-testid={`${testId}-meta`}>{meta}</span>}
      {certified && <span className="text-primary" data-testid={`${testId}-certified`}>{CERTIFIED_TEXT}</span>}
    </p>
  )
}

const NO_OPTIONS: readonly ScopeAssetOption[] = []

/** What a node's box says, from the picks and the containers around it: the one state both views draw. */
interface NodeState {
  pickable: boolean
  already: boolean
  holders: string[]
  /** In a picked container, and not picked itself: its box says whether it's in. */
  inside: boolean
  /** A data asset in a picked container: its box leaves it out, or puts it back. */
  leavable: boolean
  left: boolean
}

/** `holders`: the picked containers around it, by ref in the catalog tree; the domain tree passes its picked domains. */
function nodeStateOf(option: ScopeAssetOption, picked: ReadonlySet<string>, excluding: Excluding,
  holders: string[] = holdersOf(option, picked)): NodeState {
  const pickable = isPickable(option)
  const key = pickKey(option)
  const already = pickable && picked.has(key)
  const inside = holders.length > 0 && !already
  const leavable = inside && scopeExcludeOf(option) != null
  const left = leavable && excluding.excluded.has(key)
  return { pickable, already, holders, inside, leavable, left }
}

/**
 * A deprecated data asset inside a picked catalog or schema is left out by default, unless checked again.
 * One rule for the tree's loaded children and for search matches: the same holders, the same call.
 */
function useLeftOutDeprecated(
  options: readonly ScopeAssetOption[],
  picked: ReadonlySet<string>,
  onDeprecated: (options: ScopeAssetOption[], holders: string[]) => void,
) {
  useEffect(() => {
    const groups = new Map<string, { holders: string[]; items: ScopeAssetOption[] }>()
    for (const option of options) {
      if (!isDeprecated(option) || scopeExcludeOf(option) == null) continue
      const holders = holdersOf(option, picked)
      if (holders.length === 0) continue
      const group = groups.get(holders.join("\n"))
      if (group) group.items.push(option)
      else groups.set(holders.join("\n"), { holders, items: [option] })
    }
    for (const group of groups.values()) onDeprecated(group.items, group.holders)
  }, [options, picked, onDeprecated])
}

/**
 * The box for one asset, the same in the tree and in search. Inside a picked container a data asset's box leaves it
 * out or puts it back; a schema inside one is checked and off. Otherwise it picks, or unpicks through the Picked panel's path.
 */
function NodeCheckbox({
  option,
  state,
  disabled,
  onPick,
  onUnpick,
  excluding,
  testId,
}: {
  option: ScopeAssetOption
  state: NodeState
  disabled: boolean
  onPick: (option: ScopeAssetOption) => void
  onUnpick: (option: ScopeAssetOption) => void
  excluding: Excluding
  testId: string
}) {
  const { pickable, already, holders, inside, leavable, left } = state
  const name = `${assetKindText(option.kind)} ${option.kind === "domain" ? domainDisplayName(option.ref, option.subtitle) : option.name}`
  if (leavable) {
    return (
      <Checkbox
        checked={!left}
        disabled={disabled}
        aria-label={`Include ${name}`}
        onCheckedChange={(checked) => {
          if (disabled) return
          if (checked) excluding.onInclude(option)
          else excluding.onExclude(option, holders)
        }}
        data-testid={testId}
      />
    )
  }
  if (inside) return <Checkbox checked disabled aria-label={`Include ${name}`} data-testid={testId} />
  // A picked node unchecks to unpick, through the Picked panel's removal; an unpicked one checks to pick.
  return (
    <Checkbox
      checked={already}
      disabled={disabled || !pickable}
      aria-label={`${already ? "Remove" : "Add"} ${name}`}
      onCheckedChange={(checked) => {
        if (disabled) return
        if (checked && pickable && !already) onPick(option)
        else if (!checked && already) onUnpick(option)
      }}
      data-testid={testId}
    />
  )
}

/**
 * One tree node: a checkbox that picks the node, its name, ref
 * and count/use, and — for a catalog or schema — a lazy ▸ that lists its children
 * over api 1.36's `under`. A branch that fails to load says so under itself with
 * **Try again** (the list's per-kind rule), never an empty branch; the newest
 * expand's reply renders (R-03 late) and a 403 anywhere tells the screen.
 *
 * Inside a picked catalog or schema a node's checkbox says whether it's in: a data asset
 * unchecks to be left out and checks to come back, and a deprecated one is left out by default, struck through.
 */
function TreeNode({
  option,
  depth,
  picked,
  onPick,
  onUnpick,
  onForbidden,
  disabled,
  excluding,
}: {
  option: ScopeAssetOption
  depth: number
  picked: ReadonlySet<string>
  onPick: (option: ScopeAssetOption) => void
  onUnpick: (option: ScopeAssetOption) => void
  onForbidden: () => void
  disabled: boolean
  excluding: Excluding
}) {
  const expandable = option.kind === "catalog" || option.kind === "schema"
  const [expanded, setExpanded] = useState(false)
  const state = nodeStateOf(option, picked, excluding)
  const deprecated = isDeprecated(option)

  return (
    <li data-testid="g1e-scope-tree-node" data-kind={option.kind} data-ref={option.ref} data-depth={depth} data-pickable={state.pickable ? "true" : "false"}>
      <div className="flex items-center gap-2" style={{ paddingLeft: `${depth * 16}px` }}>
        {expandable ? (
          <DisclosureToggle name={option.name} expanded={expanded} onToggle={() => setExpanded((e) => !e)} />
        ) : (
          <NoDisclosure />
        )}
        <NodeCheckbox option={option} state={state} disabled={disabled} onPick={onPick} onUnpick={onUnpick} excluding={excluding} testId="g1e-scope-tree-node-checkbox" />
        <div className="min-w-0 flex-1" data-excluded={state.left ? "true" : undefined}>
          <p className="flex min-w-0 flex-wrap items-baseline gap-x-2 wrap-anywhere">
            <span className={cn("min-w-0 wrap-anywhere", state.left ? "text-muted line-through" : "text-primary")} data-testid="g1e-scope-tree-node-name">{assetDisplayName(textOf(option.ref), option.kind, textOf(option.name))}</span>
            <span className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-tree-node-kind">{assetKindText(option.kind)}</span>
            {deprecated && (
              <span className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-scope-tree-node-deprecated">
                {state.left ? DEPRECATED_EXCLUDED_TEXT : DEPRECATED_TEXT}
              </span>
            )}
          </p>
          <RefLine meta={metaOf(option)} certified={isCertifiedMetricView(option)} testId="g1e-scope-tree-node" />
        </div>
      </div>
      {expandable && expanded && (
        <TreeChildren parent={option.ref} total={childTotalOf(option)} depth={depth} picked={picked} onPick={onPick} onUnpick={onUnpick} onForbidden={onForbidden} disabled={disabled} excluding={excluding} />
      )}
    </li>
  )
}

/**
 * The one disclosure control: a catalog's or schema's ▸ or ▾. The browse tree's nodes and the search's
 * catalog and schema rows both draw this button, so its label, its aria-expanded and its keys are one rule.
 */
function DisclosureToggle({ name, expanded, onToggle }: { name: string; expanded: boolean; onToggle: () => void }) {
  return (
    <Button
      variant="ghost"
      size="sm"
      className="h-6 w-6 shrink-0 p-0"
      aria-expanded={expanded}
      aria-label={expanded ? `Collapse ${name}` : `Expand ${name}`}
      onClick={onToggle}
      data-testid="g1e-scope-tree-node-expand"
    >
      {expanded ? "▾" : "▸"}
    </Button>
  )
}

/** The space an asset keeps where a catalog or schema has its toggle, so names line up in the tree and the search. */
function NoDisclosure() {
  return <span className="h-6 w-6 shrink-0" aria-hidden="true" />
}

/**
 * A catalog's or schema's children, read lazily over `under` when it opens. The browse tree and a
 * name-matched search row both open through this, so they read the same children and draw them with the same rules.
 * A branch that fails to load says so under itself with **Try again** (the list's per-kind rule), never an empty branch;
 * the newest expand's reply renders (R-03 late) and a 403 anywhere tells the screen.
 */
function TreeChildren({
  parent,
  total = null,
  depth,
  picked,
  onPick,
  onUnpick,
  onForbidden,
  disabled,
  excluding,
}: {
  parent: string
  /** How many children the parent has, when known (a schema's child_count), so a cut-short list can say "of N". */
  total?: number | null
  depth: number
  picked: ReadonlySet<string>
  onPick: (option: ScopeAssetOption) => void
  onUnpick: (option: ScopeAssetOption) => void
  onForbidden: () => void
  disabled: boolean
  excluding: Excluding
}) {
  const [attempt, setAttempt] = useState(0)
  // Keyed by attempt so a retry shows loading without a synchronous setState in the effect (R-03 late).
  const [loaded, setLoaded] = useState<{ key: number; state: ChildState } | null>(null)

  useEffect(() => {
    let live = true
    const key = attempt
    listGenieOneEvalScopeAssets({ under: parent, limit: ASSET_PAGE_LIMIT }).then(
      (reply) => {
        if (!live) return
        if (!reply.built || !Array.isArray(reply.data)) setLoaded({ key, state: { ok: false, failure: "failed" } })
        else setLoaded({ key, state: { ok: true, options: reply.data, unlisted: Array.isArray(reply.unlisted) ? reply.unlisted : [] } })
      },
      (err: unknown) => {
        if (!live) return
        const failure = failureKindOf(err)
        if (failure === "forbidden") onForbidden()
        setLoaded({ key, state: { ok: false, failure } })
      },
    )
    return () => { live = false }
  }, [attempt, parent, onForbidden])

  const children = loaded != null && loaded.key === attempt ? loaded.state : null
  useLeftOutDeprecated(children != null && children.ok ? children.options : NO_OPTIONS, picked, excluding.onDeprecated)

  if (children == null) {
    return (
      <div className="space-y-2 py-1" data-testid="g1e-scope-tree-children-loading" aria-busy="true">
        <Skeleton className="h-6 w-full" />
        <Skeleton className="h-6 w-full" />
      </div>
    )
  }
  if (!children.ok) {
    // The per-kind rule: this branch alone says it couldn't load, with its own Try again.
    if (children.failure === "forbidden") return null
    return (
      <div className="flex flex-wrap items-center gap-3 py-1" role="status" data-testid="g1e-scope-tree-children-error">
        <p className="min-w-0 text-primary">{TREE_NODE_LOAD_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" onClick={() => setAttempt((n) => n + 1)} data-testid="g1e-scope-tree-children-retry">
          Try again
        </Button>
      </div>
    )
  }
  if (children.options.length === 0 && !children.unlisted.length) return <p className="py-1 text-secondary" data-testid="g1e-scope-tree-children-empty">{TREE_NO_CHILDREN_TEXT}</p>
  return (
    <>
      <Unlisted kinds={children.unlisted} retry={() => setAttempt((n) => n + 1)} />
      <ul className="space-y-1" data-testid="g1e-scope-tree-children">
        {treeRows(children.options).map((child) => (
          <TreeNode
            key={pickKey(child)}
            option={child}
            depth={depth + 1}
            picked={picked}
            onPick={onPick}
            onUnpick={onUnpick}
            onForbidden={onForbidden}
            disabled={disabled}
            excluding={excluding}
          />
        ))}
      </ul>
      <PageFull shown={children.options.length} total={total} depth={depth + 1} testId="g1e-scope-tree-children-full" />
    </>
  )
}

/** A schema's child_count is its children in the tree (its data assets); a catalog's counts tables, not its schemas. */
function childTotalOf(option: ScopeAssetOption): number | null {
  const count = (option as { child_count?: unknown }).child_count
  return option.kind === "schema" && typeof count === "number" && Number.isInteger(count) && count >= 0 ? count : null
}

/**
 * Walk W15: a list the server cut at the page limit says so, under the branch, and points to search; never a list
 * that silently stops. With the parent's count known it says "of N".
 */
function PageFull({ shown, total = null, depth = 0, testId }: { shown: number; total?: number | null; depth?: number; testId: string }) {
  if (shown < ASSET_PAGE_LIMIT) return null
  return (
    <p className={cn("py-1 text-muted", TYPE.small)} style={{ paddingLeft: `${depth * 16}px` }} data-testid={testId}>
      {pageFullText(ASSET_PAGE_LIMIT, total)}
    </p>
  )
}

/** A dotted ref as the path a person reads: `main.demo` is "main › demo". */
const pathTextOf = (ref: string) => ref.split(".").join(" › ")
/** A holder's ref, from its pick key (`schema:main.demo` is `main.demo`). */
const refOfHolder = (key: string) => key.slice(key.indexOf(":") + 1)

/** The kinds a search nests under a schema; the other kinds have no catalog path and list flat. */
const TREE_ASSET_KINDS: ReadonlySet<string> = new Set(["table", "view", "metric_view"])

/** A search's match tree: a catalog holds its schemas, a schema holds its assets. `matched` is false for an ancestor the search didn't match. */
interface SearchSchema { option: ScopeAssetOption; matched: boolean; assets: ScopeAssetOption[] }
interface SearchCatalog { option: ScopeAssetOption; matched: boolean; schemas: SearchSchema[] }

/**
 * AC-WI-UX2-24.2, nested the way Catalog Explorer shows it: a match goes under its schema, which goes under its catalog.
 * An ancestor the search didn't match is made from its ref, so it's shown only to hold its matches. A kind outside the
 * catalog tree (a domain, a Genie Agent, a dashboard, a Page) has no path and stays flat.
 */
function nestedMatches(options: readonly ScopeAssetOption[]): { catalogs: SearchCatalog[]; flat: ScopeAssetOption[] } {
  const catalogs: SearchCatalog[] = []
  const catalogAt = new Map<string, SearchCatalog>()
  const schemaAt = new Map<string, SearchSchema>()
  const catalogOf = (ref: string, option: ScopeAssetOption | null): SearchCatalog => {
    let node = catalogAt.get(ref)
    if (node == null) {
      node = { option: option ?? { kind: "catalog", ref, name: ref }, matched: option != null, schemas: [] }
      catalogAt.set(ref, node)
      catalogs.push(node)
    } else if (option != null && !node.matched) {
      node.option = option
      node.matched = true
    }
    return node
  }
  const schemaOf = (ref: string, option: ScopeAssetOption | null): SearchSchema => {
    let node = schemaAt.get(ref)
    if (node == null) {
      const [catalog, schema = ""] = ref.split(".")
      node = { option: option ?? { kind: "schema", ref, name: schema }, matched: option != null, assets: [] }
      schemaAt.set(ref, node)
      catalogOf(catalog, null).schemas.push(node)
    } else if (option != null && !node.matched) {
      node.option = option
      node.matched = true
    }
    return node
  }
  const flat: ScopeAssetOption[] = []
  for (const option of options) {
    const parts = option.ref.split(".")
    if (option.kind === "catalog") catalogOf(option.ref, option)
    else if (option.kind === "schema" && parts.length === 2) schemaOf(option.ref, option)
    else if (TREE_ASSET_KINDS.has(option.kind) && parts.length === 3) schemaOf(`${parts[0]}.${parts[1]}`, null).assets.push(option)
    else flat.push(option)
  }
  return { catalogs, flat }
}

const escapeRegExp = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")

/** The search's text in a name, marked: every case-insensitive match, the rest plain. */
function Highlighted({ text, needle }: { text: string; needle: string }) {
  if (needle === "") return <>{text}</>
  const parts = text.split(new RegExp(`(${escapeRegExp(needle)})`, "i"))
  return (
    <>
      {parts.map((part, index) => (index % 2 === 1
        ? <mark key={index} className="bg-accent/20 text-primary" data-testid="g1e-scope-tree-search-highlight">{part}</mark>
        : part))}
    </>
  )
}

/** The props every search row and branch shares: the tree's picks, and the search text to highlight. */
interface SearchRowProps {
  option: ScopeAssetOption
  /** A search match (highlighted, with its own box) rather than an ancestor shown only to hold its matches. */
  matched: boolean
  picked: ReadonlySet<string>
  onPick: (option: ScopeAssetOption) => void
  onUnpick: (option: ScopeAssetOption) => void
  disabled: boolean
  excluding: Excluding
  needle: string
  onForbidden: () => void
}

/**
 * One row of the search. A catalog or schema row takes the browse tree's toggle (`disclosure`); an asset
 * row keeps the same space. A match draws the same box a tree node does (`NodeCheckbox`, the same `nodeStateOf`), and inside a
 * picked container it says so ("in main") rather than adding a pick of its own. An ancestor draws its box too, so it picks.
 */
function SearchRow({ option, matched, picked, onPick, onUnpick, disabled, excluding, needle, disclosure }: SearchRowProps & { disclosure?: ReactNode }) {
  const state = nodeStateOf(option, picked, excluding)
  const innermost = state.holders[state.holders.length - 1]
  // A sub-domain the search found says where it sits ("Example Airline Commercial › Loyalty").
  const path = state.inside && innermost != null ? `in ${pathTextOf(refOfHolder(innermost))}`
    : option.kind === "domain" && isSubDomainKey(option.ref) ? domainPathText(option.ref) : null
  const name = assetDisplayName(textOf(option.ref), option.kind, textOf(option.name))
  return (
    <div
      className="flex items-center gap-2"
      data-testid={matched ? "g1e-scope-tree-search-result" : "g1e-scope-tree-search-ancestor"}
      data-ref={option.ref}
      data-kind={option.kind}
      data-pickable={state.pickable ? "true" : "false"}
      data-inside={state.inside ? "true" : undefined}
    >
      {disclosure ?? <NoDisclosure />}
      <NodeCheckbox
        option={option}
        state={state}
        disabled={disabled}
        onPick={onPick}
        onUnpick={onUnpick}
        excluding={excluding}
        testId={matched ? "g1e-scope-tree-search-checkbox" : "g1e-scope-tree-search-ancestor-checkbox"}
      />
      <div className="min-w-0 flex-1" data-excluded={state.left ? "true" : undefined}>
        <p className="flex min-w-0 flex-wrap items-baseline gap-x-2 wrap-anywhere">
          <span className={cn("min-w-0 wrap-anywhere", state.left ? "text-muted line-through" : "text-primary")} data-testid="g1e-scope-tree-search-name">
            {matched ? <Highlighted text={name} needle={needle} /> : name}
          </span>
          <span className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-tree-search-kind">{assetKindText(option.kind)}</span>
          {matched && isDeprecated(option) && (
            <span className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-scope-tree-search-deprecated">{state.left ? DEPRECATED_EXCLUDED_TEXT : DEPRECATED_TEXT}</span>
          )}
        </p>
        {path != null && <p className={cn("min-w-0 wrap-anywhere text-muted", TYPE.small)} data-testid="g1e-scope-tree-search-path">{path}</p>}
      </div>
    </div>
  )
}

/**
 * A catalog or schema in the search: its row with the browse tree's toggle, then what it holds.
 * An ancestor, shown only to hold its matches, starts open. A name-matched one starts closed, and opening it lists its
 * children through the browse tree's own read (`TreeChildren`), not the search's matches, so ticking inside it is the tree's.
 */
function SearchBranch({ children, ...row }: SearchRowProps & { children: ReactNode }) {
  const { option, matched, picked, onPick, onUnpick, onForbidden, disabled, excluding } = row
  const [expanded, setExpanded] = useState(!matched)
  return (
    <li data-testid="g1e-scope-tree-search-branch" data-kind={option.kind} data-ref={option.ref} data-match={matched ? "true" : "false"}>
      <SearchRow
        {...row}
        disclosure={<DisclosureToggle name={option.name} expanded={expanded} onToggle={() => setExpanded((e) => !e)} />}
      />
      {expanded && (matched
        ? <TreeChildren parent={option.ref} total={childTotalOf(option)} depth={0} picked={picked} onPick={onPick} onUnpick={onUnpick} onForbidden={onForbidden} disabled={disabled} excluding={excluding} />
        : children)}
    </li>
  )
}

/** The nested search results: catalogs, each with its schemas, each with its matching assets, then the flat kinds. */
function SearchTree({ options, ...shared }: Omit<SearchRowProps, "option" | "matched"> & { options: ScopeAssetOption[] }) {
  const { catalogs, flat } = nestedMatches(options)
  return (
    <>
      {catalogs.map((catalog) => (
        <SearchBranch key={catalog.option.ref} option={catalog.option} matched={catalog.matched} {...shared}>
          {catalog.schemas.length > 0 && (
            <ul className="ml-5 space-y-1">
              {catalog.schemas.map((schema) => (
                <SearchBranch key={schema.option.ref} option={schema.option} matched={schema.matched} {...shared}>
                  {schema.assets.length > 0 && (
                    <ul className="ml-5 space-y-1">
                      {schema.assets.map((asset) => (
                        <li key={pickKey(asset)}>
                          <SearchRow option={asset} matched {...shared} />
                        </li>
                      ))}
                    </ul>
                  )}
                </SearchBranch>
              ))}
            </ul>
          )}
        </SearchBranch>
      ))}
      {flat.map((option) => (
        <li key={pickKey(option)}>
          <SearchRow option={option} matched {...shared} />
        </li>
      ))}
    </>
  )
}

/**
 * The tree's search: the List's server search (`q`, every kind), nested as Catalog Explorer nests it:
 * catalog, then schema, then asset, each ancestor open, the match highlighted. A match draws the same box a tree node does
 * (`NodeCheckbox`, one rule with the browse tree), and inside a picked container it says so ("in main") rather than adding a
 * pick of its own. The browse tree returns when the search clears.
 */
function TreeSearch({
  search,
  picked,
  onPick,
  onUnpick,
  onForbidden,
  disabled,
  excluding,
}: {
  search: ReturnType<typeof useAssetSearch>
  picked: ReadonlySet<string>
  onPick: (option: ScopeAssetOption) => void
  onUnpick: (option: ScopeAssetOption) => void
  onForbidden: () => void
  disabled: boolean
  excluding: Excluding
}) {
  const { q, result, retry } = search
  const matches = result?.kind === "ready" ? (result.options as ScopeAssetOption[]) : NO_OPTIONS
  useLeftOutDeprecated(matches, picked, excluding.onDeprecated)

  if (result == null) {
    return (
      <div className="space-y-2" data-testid="g1e-scope-tree-search-loading" aria-busy="true">
        <Skeleton className="h-6 w-full" />
        <Skeleton className="h-6 w-full" />
      </div>
    )
  }
  if (result.kind === "not_built") return <p className="text-secondary" data-testid="g1e-scope-tree-search-not-built">{SCOPES_NOT_BUILT_TEXT}</p>
  if (result.kind === "error") {
    if (result.failure === "forbidden") return null
    if (result.failure === "not_found") return <NotConfigured />
    return (
      <div role="alert" data-testid="g1e-scope-tree-search-error">
        <p className="font-medium text-primary">{ASSETS_LOAD_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" className="mt-2" onClick={retry} data-testid="g1e-scope-tree-search-retry">Try again</Button>
      </div>
    )
  }
  if (result.options.length === 0 && result.unlisted.length === 0) return <p className="text-secondary" data-testid="g1e-scope-tree-search-empty">{nothingMatchesText(q)}</p>

  const options = treeRows(result.options)
  return (
    <div className="space-y-2">
      <Unlisted kinds={result.unlisted} retry={retry} />
      <ul className="space-y-1" data-testid="g1e-scope-tree-search-results">
        <SearchTree
          options={options.filter(canPick)}
          picked={picked}
          onPick={onPick}
          onUnpick={onUnpick}
          onForbidden={onForbidden}
          disabled={disabled}
          excluding={excluding}
          needle={q}
        />
        {options.filter((item) => !canPick(item)).map((item, index) => {
          const fields = (item ?? {}) as Record<string, unknown>
          const kind = textOf(fields.kind)
          return (
            <li key={index} className="flex items-center gap-2" data-testid="g1e-scope-tree-search-result" data-ref={textOf(fields.ref)} data-kind={kind} data-pickable="false">
              {/* W5 (AC-WI-M3G-16.5): no checkbox for a kind that isn't picked by name; its reason, in one muted line. */}
              <div className="min-w-0 flex-1">
                <p className="flex min-w-0 flex-wrap items-baseline gap-x-2 wrap-anywhere">
                  <span className="min-w-0 wrap-anywhere text-primary" data-testid="g1e-scope-tree-search-name">{textOf(fields.name)}</span>
                  <span className={cn("text-muted", TYPE.small)}>{assetKindText(textOf(fields.kind))}</span>
                </p>
                <p className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-tree-search-note">{FOUND_FROM_TABLES_TEXT}</p>
              </div>
            </li>
          )
        })}
      </ul>
      {result.options.length === ASSET_PAGE_LIMIT && (
        <p className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-tree-search-full">{fullPageText(ASSET_PAGE_LIMIT)}</p>
      )}
    </div>
  )
}

/**
 * The browse tree (api 1.36), the Catalog lens (the Domain lens is `DomainTree`)
 * over the top-level catalogs, each a `TreeNode` that lazily expands. Its
 * top-level load shows the same states as the flat list, and a 403 tells the screen.
 * A search box above it asks the server (`TreeSearch`); the catalogs at the page limit say so.
 */
function CatalogTree({
  picked,
  onPick,
  onUnpick,
  onForbidden,
  disabled,
  excluding,
}: {
  picked: ReadonlySet<string>
  onPick: (option: ScopeAssetOption) => void
  onUnpick: (option: ScopeAssetOption) => void
  onForbidden: () => void
  disabled: boolean
  excluding: Excluding
}) {
  const [attempt, setAttempt] = useState(0)
  // Keyed by attempt so a retry shows loading without a synchronous setState in the effect.
  const [loaded, setLoaded] = useState<{ key: number; state: ResultState } | null>(null)
  const search = useAssetSearch("all", onForbidden)

  useEffect(() => {
    let live = true
    const key = attempt
    listGenieOneEvalScopeAssets({ kind: "catalog", limit: ASSET_PAGE_LIMIT }).then(
      (reply) => {
        if (!live) return
        if (!reply.built) setLoaded({ key, state: { kind: "not_built" } })
        else if (!Array.isArray(reply.data)) setLoaded({ key, state: { kind: "error", failure: "failed" } })
        else setLoaded({ key, state: { kind: "ready", options: reply.data, unlisted: Array.isArray(reply.unlisted) ? reply.unlisted : [] } })
      },
      (err: unknown) => {
        if (!live) return
        const failure = failureKindOf(err)
        if (failure === "forbidden") onForbidden()
        setLoaded({ key, state: { kind: "error", failure } })
      },
    )
    return () => { live = false }
  }, [attempt, onForbidden])

  const retry = () => setAttempt((n) => n + 1)
  const result = loaded != null && loaded.key === attempt ? loaded.state : null
  const searching = search.q !== ""

  let body: ReactNode
  if (result == null) {
    body = (
      <div className="space-y-2" data-testid="g1e-scope-tree-loading" aria-busy="true">
        <Skeleton className="h-6 w-full" />
        <Skeleton className="h-6 w-full" />
        <Skeleton className="h-6 w-full" />
      </div>
    )
  } else if (result.kind === "not_built") {
    body = <p className="text-secondary" data-testid="g1e-scope-tree-not-built">{SCOPES_NOT_BUILT_TEXT}</p>
  } else if (result.kind === "error") {
    body = result.failure === "forbidden" ? null
      : result.failure === "not_found" ? <NotConfigured />
      : result.failure === "upstream" ? <UpstreamError detail={ASSETS_LOAD_ERROR_TEXT} onRetry={retry} testId="g1e-scope-tree-upstream" />
        : (
          <div data-testid="g1e-scope-tree-error">
            <p className="font-medium text-primary">{ASSETS_LOAD_ERROR_TEXT}</p>
            <Button variant="secondary" size="sm" className="mt-2" onClick={retry} data-testid="g1e-scope-tree-retry">Try again</Button>
          </div>
        )
  } else if (result.options.length === 0 && !result.unlisted.length) {
    body = <p className="text-secondary" data-testid="g1e-scope-tree-empty">{NO_ASSETS_TEXT}</p>
  } else {
    body = (
      <>
        <Unlisted kinds={result.unlisted} retry={retry} />
        <ul className="space-y-1" data-testid="g1e-scope-tree-roots">
          {treeRows(result.options as ScopeAssetOption[]).map((option) => (
            <TreeNode
              key={pickKey(option)}
              option={option}
              depth={0}
              picked={picked}
              onPick={onPick}
              onUnpick={onUnpick}
              onForbidden={onForbidden}
              disabled={disabled}
              excluding={excluding}
            />
          ))}
        </ul>
        {/* W1c: the root list stops at the page limit; say so, and point to search. */}
        {result.options.length === ASSET_PAGE_LIMIT && (
          <p className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-tree-full">{fullPageText(ASSET_PAGE_LIMIT)}</p>
        )}
      </>
    )
  }

  return (
    <div className="space-y-3" data-testid="g1e-scope-tree">
      <Input
        type="search"
        {...search.input}
        maxLength={200}
        placeholder="Search by name, e.g. orders"
        aria-label="Search assets"
        data-testid="g1e-scope-tree-search"
      />
      <ScrollPanel testId="g1e-scope-tree-panel" search={search}>
        {searching && <TreeSearch search={search} picked={picked} onPick={onPick} onUnpick={onUnpick} onForbidden={onForbidden} disabled={disabled} excluding={excluding} />}
        <div hidden={searching} data-testid="g1e-scope-tree-browse">
          {body}
        </div>
      </ScrollPanel>
    </div>
  )
}

/** The props every node of the domain tree shares. */
interface DomainTreeProps {
  picked: ReadonlySet<string>
  onPick: (option: ScopeAssetOption) => void
  onUnpick: (option: ScopeAssetOption) => void
  onForbidden: () => void
  disabled: boolean
  excluding: Excluding
}

/**
 * The Domain lens (api 1.69): the top-level domains (`kind=domain`), a sub-domain under its parent
 * (`parent_ref`) and never as a root, each lazily expanding over `under=domain:<tag_key>`. Its top-level load shows
 * the catalog tree's states, and a 403 tells the screen.
 */
function DomainTree(props: DomainTreeProps) {
  const { onForbidden } = props
  const [attempt, setAttempt] = useState(0)
  const [loaded, setLoaded] = useState<{ key: number; state: ResultState } | null>(null)
  // The Catalog lens's search box, here over the domains and sub-domains.
  const search = useAssetSearch("domain", onForbidden)

  useEffect(() => {
    let live = true
    const key = attempt
    listGenieOneEvalScopeAssets({ kind: "domain", limit: ASSET_PAGE_LIMIT }).then(
      (reply) => {
        if (!live) return
        if (!reply.built) setLoaded({ key, state: { kind: "not_built" } })
        else if (!Array.isArray(reply.data)) setLoaded({ key, state: { kind: "error", failure: "failed" } })
        else setLoaded({ key, state: { kind: "ready", options: reply.data, unlisted: Array.isArray(reply.unlisted) ? reply.unlisted : [] } })
      },
      (err: unknown) => {
        if (!live) return
        const failure = failureKindOf(err)
        if (failure === "forbidden") onForbidden()
        setLoaded({ key, state: { kind: "error", failure } })
      },
    )
    return () => { live = false }
  }, [attempt, onForbidden])

  const retry = () => setAttempt((n) => n + 1)
  const result = loaded != null && loaded.key === attempt ? loaded.state : null
  let body: ReactNode
  if (result == null) {
    body = (
      <div className="space-y-2" data-testid="g1e-scope-tree-loading" aria-busy="true">
        <Skeleton className="h-6 w-full" />
        <Skeleton className="h-6 w-full" />
      </div>
    )
  } else if (result.kind === "not_built") {
    body = <p className="text-secondary" data-testid="g1e-scope-tree-not-built">{SCOPES_NOT_BUILT_TEXT}</p>
  } else if (result.kind === "error") {
    body = result.failure === "forbidden" ? null : (
      <div data-testid="g1e-scope-tree-error">
        <p className="font-medium text-primary">{ASSETS_LOAD_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" className="mt-2" onClick={retry} data-testid="g1e-scope-tree-retry">Try again</Button>
      </div>
    )
  } else {
    const domains = domainsOf(result.options)
    const refs = new Set(domains.map((o) => o.ref))
    // By display name, as the catalog tree; a sub-domain whose parent isn't listed is a root, named by its path.
    const roots = byDomainName(domains.filter((o) => o.parent_ref == null || !refs.has(o.parent_ref)))
    body = roots.length === 0
      ? <NoDomains unreadable={result.unlisted.includes("domain")} retry={retry} testId="g1e-scope-tree-empty" />
      : (
        <>
          <Unlisted kinds={result.unlisted} retry={retry} />
          <ul className="space-y-1" data-testid="g1e-scope-domain-roots">
            {roots.map((option) => <DomainNode key={pickKey(option)} option={option} depth={0} ancestors={[]} showPath={isSubDomainKey(option.ref)} {...props} />)}
          </ul>
          <PageFull shown={result.options.length} testId="g1e-scope-domain-full" />
        </>
      )
  }
  const listed = result?.kind === "ready" ? domainsOf(result.options) : NO_OPTIONS
  const searching = search.q !== ""
  return (
    <div className="space-y-3" aria-label="Domains" data-testid="g1e-scope-domain-tree">
      <Input
        type="search"
        {...search.input}
        maxLength={200}
        placeholder={DOMAIN_SEARCH_LABEL}
        aria-label={DOMAIN_SEARCH_LABEL}
        data-testid="g1e-scope-domain-search"
      />
      <ScrollPanel testId="g1e-scope-domain-panel" search={search}>
        {searching && <DomainSearch search={search} listed={listed} {...props} />}
        <div hidden={searching} data-testid="g1e-scope-domain-browse">
          {body}
        </div>
      </ScrollPanel>
    </div>
  )
}

/** The domains of a reply, each a domain option with string fields (the server's, whatever the type says). */
function domainsOf(options: readonly unknown[]): ScopeAssetOption[] {
  return treeRows((options as ScopeAssetOption[]).filter((o) => o != null && o.kind === "domain" && typeof o.ref === "string" && o.ref !== ""))
}

/** Domains by the name a person reads, then by tag key, so two of one name keep one order. */
function byDomainName(domains: readonly ScopeAssetOption[]): ScopeAssetOption[] {
  return [...domains].sort((a, b) =>
    domainDisplayName(a.ref, a.subtitle).localeCompare(domainDisplayName(b.ref, b.subtitle), undefined, { sensitivity: "base" })
    || a.ref.localeCompare(b.ref))
}

/**
 * A domain's picked ancestors' keys, outermost first: its `parent_ref` chain through the listed domains, else (a parent
 * the list doesn't name) its tag path's prefixes. The tree passes its own chain; the search builds it here.
 */
function domainAncestorsOf(option: ScopeAssetOption, listed: readonly ScopeAssetOption[]): string[] {
  const byRef = new Map(listed.map((o) => [o.ref, o]))
  const chain: string[] = []
  const seen = new Set<string>([option.ref])
  let parent = byRef.get(option.ref)?.parent_ref ?? option.parent_ref ?? null
  while (parent != null && !seen.has(parent)) {
    seen.add(parent)
    chain.unshift(pickKey({ kind: "domain", ref: parent }))
    parent = byRef.get(parent)?.parent_ref ?? null
  }
  if (chain.length > 0) return chain
  const segments = option.ref.split("/")
  return segments.slice(1).map((_, i) => pickKey({ kind: "domain", ref: segments.slice(0, i + 1).join("/") }))
}

/**
 * The By domain lens's search, as the Catalog lens's (`TreeSearch`): the server's `q` over the domains alone
 * (`kind=domain`), which matches a domain or sub-domain by name, path or subtitle. Each hit is the tree's own node,
 * named and highlighted, with its path under it ("Example Airline Commercial › Loyalty"), and opens to its children.
 * The newest search's reply renders (R-03 late); a list cut at the page limit says so.
 */
function DomainSearch({ search, listed, ...props }: DomainTreeProps & { search: ReturnType<typeof useAssetSearch>; listed: readonly ScopeAssetOption[] }) {
  const { q, result, retry } = search
  if (result == null) {
    return (
      <div className="space-y-2" data-testid="g1e-scope-domain-search-loading" aria-busy="true">
        <Skeleton className="h-6 w-full" />
        <Skeleton className="h-6 w-full" />
      </div>
    )
  }
  if (result.kind === "not_built") return <p className="text-secondary" data-testid="g1e-scope-domain-search-not-built">{SCOPES_NOT_BUILT_TEXT}</p>
  if (result.kind === "error") {
    if (result.failure === "forbidden") return null
    return (
      <div role="alert" data-testid="g1e-scope-domain-search-error">
        <p className="font-medium text-primary">{ASSETS_LOAD_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" className="mt-2" onClick={retry} data-testid="g1e-scope-domain-search-retry">Try again</Button>
      </div>
    )
  }
  const hits = byDomainName(domainsOf(result.options))
  if (hits.length === 0 && result.unlisted.length === 0) return <p className="text-secondary" data-testid="g1e-scope-domain-search-empty">{nothingMatchesText(q)}</p>
  return (
    <div className="space-y-2">
      <Unlisted kinds={result.unlisted} retry={retry} />
      <ul className="space-y-1" data-testid="g1e-scope-domain-search-results">
        {hits.map((option) => (
          <DomainNode key={pickKey(option)} option={option} depth={0} ancestors={domainAncestorsOf(option, listed)} showPath needle={q} {...props} />
        ))}
      </ul>
      <PageFull shown={result.options.length} testId="g1e-scope-domain-search-full" />
    </div>
  )
}

/**
 * One node of the domain tree. A domain or sub-domain has a box that picks it and a ▸ over `under=domain:<tag_key>`;
 * inside a picked domain or sub-domain (its `ancestors`, outermost first) a data asset's box leaves it out or puts it
 * back, and a sub-domain is checked and off, as AC-WI-UX2-11.3 in the catalog tree. A Genie Agent is a route only and
 * a Page only seen in runs: neither has a box.
 */
function DomainNode({ option, depth, ancestors, showPath = false, needle = "", ...props }: DomainTreeProps & {
  option: ScopeAssetOption
  depth: number
  ancestors: string[]
  /** A search hit, or a root whose parent isn't listed, says where it sits ("A › B") under its name. */
  showPath?: boolean
  /** A search hit's text, marked in its name. */
  needle?: string
}) {
  const { picked, onPick, onUnpick, onForbidden, disabled, excluding } = props
  const isDomain = option.kind === "domain"
  const [expanded, setExpanded] = useState(false)
  const [attempt, setAttempt] = useState(0)
  const [loaded, setLoaded] = useState<{ key: number; state: ChildState } | null>(null)

  useEffect(() => {
    if (!expanded || !isDomain) return
    let live = true
    const key = attempt
    listGenieOneEvalScopeAssets({ under: `${DOMAIN_UNDER_PREFIX}${option.ref}`, limit: ASSET_PAGE_LIMIT }).then(
      (reply) => {
        if (!live) return
        if (!reply.built || !Array.isArray(reply.data)) setLoaded({ key, state: { ok: false, failure: "failed" } })
        else setLoaded({ key, state: { ok: true, options: reply.data, unlisted: Array.isArray(reply.unlisted) ? reply.unlisted : [] } })
      },
      (err: unknown) => {
        if (!live) return
        const failure = failureKindOf(err)
        if (failure === "forbidden") onForbidden()
        setLoaded({ key, state: { ok: false, failure } })
      },
    )
    return () => { live = false }
  }, [expanded, attempt, isDomain, option.ref, onForbidden])

  const indent = { paddingLeft: `min(${depth * 16}px, 25%)` }
  // A domain by its tag key's last segment (never the Domains API's resource path); anything else by its name.
  const name = isDomain ? domainDisplayName(option.ref, option.subtitle) : textOf(option.name) || textOf(option.ref)
  const nodeAttrs = { "data-testid": "g1e-scope-domain-node", "data-kind": option.kind, "data-ref": option.ref, "data-depth": depth }

  if (option.kind === "genie_agent") {
    // The prototype's route row: "↪ name · Genie Agent · route only", and no add or include box.
    return (
      <li {...nodeAttrs} data-pickable="false">
        <div className="flex flex-wrap items-center gap-2" style={indent}>
          <span className="h-6 w-6 shrink-0 text-center text-muted" aria-hidden="true">↪</span>
          <span className="min-w-0 wrap-anywhere text-primary" data-testid="g1e-scope-tree-node-name">{name}</span>
          <span className={cn("text-muted", TYPE.small)}>{assetKindText(option.kind)}</span>
          <span className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-domain-route">{ROUTE_ONLY_TEXT}</span>
        </div>
      </li>
    )
  }
  if (option.kind === "page") {
    return (
      <li {...nodeAttrs} data-pickable="false">
        <div className="flex flex-wrap items-center gap-2" style={indent}>
          <span className="h-6 w-6 shrink-0" aria-hidden="true" />
          <span className="min-w-0 wrap-anywhere text-primary" data-testid="g1e-scope-tree-node-name">{name}</span>
          <span className={cn("text-muted", TYPE.small)}>{assetKindText(option.kind)}</span>
          <span className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-domain-seen">{SEEN_IN_RUNS_TEXT}</span>
        </div>
      </li>
    )
  }

  const holders = ancestors.filter((a) => picked.has(a))
  const state = nodeStateOf(option, picked, excluding, holders)
  const children = loaded != null && loaded.key === attempt ? loaded.state : null
  let branch: ReactNode = null
  if (isDomain && expanded) {
    if (children == null) {
      branch = (
        <div className="space-y-2 py-1" data-testid="g1e-scope-tree-children-loading" aria-busy="true">
          <Skeleton className="h-6 w-full" />
        </div>
      )
    } else if (!children.ok) {
      branch = children.failure === "forbidden" ? null : (
        <div className="flex flex-wrap items-center gap-3 py-1" role="status" data-testid="g1e-scope-tree-children-error">
          <p className="min-w-0 text-primary">{TREE_NODE_LOAD_ERROR_TEXT}</p>
          <Button variant="secondary" size="sm" onClick={() => setAttempt((n) => n + 1)} data-testid="g1e-scope-tree-children-retry">Try again</Button>
        </div>
      )
    } else if (children.options.length === 0 && !children.unlisted.length) {
      branch = <p className="py-1 text-secondary" data-testid="g1e-scope-tree-children-empty">{TREE_NO_CHILDREN_TEXT}</p>
    } else {
      const inner = [...ancestors, pickKey(option)]
      // The sub-domains first, by name, then the assets in the server's order.
      const subDomains = byDomainName(domainsOf(children.options))
      const ordered = [...subDomains, ...treeRows(children.options.filter((child) => child != null && child.kind !== "domain"))]
      branch = (
        <>
          <Unlisted kinds={children.unlisted} retry={() => setAttempt((n) => n + 1)} />
          <ul className="space-y-1" data-testid="g1e-scope-tree-children">
            {ordered.map((child) => (
              <DomainNode key={pickKey(child)} option={child} depth={depth + 1} ancestors={inner} {...props} />
            ))}
          </ul>
          <PageFull shown={children.options.length} depth={depth + 1} testId="g1e-scope-tree-children-full" />
        </>
      )
    }
  }

  return (
    <li {...nodeAttrs} data-pickable={state.pickable ? "true" : "false"}>
      <div className="flex items-center gap-2" style={indent}>
        {isDomain ? (
          <DisclosureToggle name={name} expanded={expanded} onToggle={() => {
            if (!expanded) setAttempt((n) => n + 1)
            setExpanded((e) => !e)
          }} />
        ) : (
          <NoDisclosure />
        )}
        <NodeCheckbox option={option} state={state} disabled={disabled} onPick={onPick} onUnpick={onUnpick} excluding={excluding} testId="g1e-scope-tree-node-checkbox" />
        <div className="min-w-0 flex-1" data-excluded={state.left ? "true" : undefined}>
          <p className="flex min-w-0 flex-wrap items-baseline gap-x-2 wrap-anywhere">
            <span className={cn("min-w-0 wrap-anywhere", isDomain && "font-semibold", state.left ? "text-muted line-through" : "text-primary")} data-testid="g1e-scope-tree-node-name">
              {isDomain ? <Highlighted text={name} needle={needle} /> : assetDisplayName(textOf(option.ref), option.kind, textOf(option.name))}
            </span>
            {!isDomain && <span className={cn("text-muted", TYPE.small)}>{assetKindText(option.kind)}</span>}
            {isDeprecated(option) && (
              <span className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-scope-tree-node-deprecated">
                {state.left ? DEPRECATED_EXCLUDED_TEXT : DEPRECATED_TEXT}
              </span>
            )}
          </p>
          {isDomain && <DomainLines option={option} showPath={showPath} />}
          <RefLine meta={metaOf(option)} certified={isCertifiedMetricView(option)} testId="g1e-scope-tree-node" />
        </div>
      </div>
      {branch}
    </li>
  )
}

/**
 * A domain row's lines under its name: its path where the row needs it ("Example Airline Commercial ›
 * Loyalty"), its subtitle, and its description collapsed. Never its resource path; a subtitle that names the domain
 * (its name's fallback) isn't said twice.
 */
function DomainLines({ option, showPath }: { option: ScopeAssetOption; showPath: boolean }) {
  const name = domainDisplayName(option.ref, option.subtitle)
  const path = showPath && isSubDomainKey(option.ref) ? domainPathText(option.ref) : null
  const subtitle = cleanDomainText(option.subtitle)
  const description = cleanDomainText(option.description)
  return (
    <>
      {path != null && <p className={cn("min-w-0 wrap-anywhere text-muted", TYPE.small)} data-testid="g1e-scope-domain-path">{path}</p>}
      {subtitle != null && subtitle !== name && (
        <p className={cn("min-w-0 wrap-anywhere text-secondary", TYPE.small)} data-testid="g1e-scope-domain-subtitle">{subtitle}</p>
      )}
      {description != null && (
        <details className={cn("min-w-0 text-secondary", TYPE.small)} data-testid="g1e-scope-domain-description">
          <summary className="cursor-pointer text-muted">{DOMAIN_DESCRIPTION_LABEL}</summary>
          <p className="mt-1 whitespace-pre-line wrap-anywhere">{description}</p>
        </details>
      )}
    </>
  )
}

/** A domain's subtitle or description as words a person reads, or null: never a resource path or an ID. */
function cleanDomainText(value: unknown): string | null {
  const text = typeof value === "string" ? value.trim() : ""
  return text !== "" && !isDomainResourcePath(text) && displayProblems(text).length === 0 ? text : null
}
