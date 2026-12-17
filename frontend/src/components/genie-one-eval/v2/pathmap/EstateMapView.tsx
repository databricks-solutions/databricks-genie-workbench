/**
 * the estate map, the run's scope's domains, sub-domains and assets, every one
 * drawn (no cull, no paging; the backend caps the graph at about 2,000 nodes), with each asset no question of this run touched marked as a coverage gap. Its own
 * lazy chunk: the Path map tab imports it only when "The scope's estate" is chosen, and the scope page's Map tab only
 * when it opens. It reads `GET /runs/{run_id}/map?scope=estate`, an owner's of the scope or an admin's only: a
 * 403 here says so in place and never sends the page to its no-access state. HW-3: the map is the ladder of layers
 * (EstateLadder), top down, with zoom; the cap banner shows the counts. Lane Q26d: search narrows the map to the
 * domains, sub-domains and assets that match (estate-search), which is how a capped map narrows to a sub-domain.
 *
 * Scope mode (ScopeEstateMapView): the scope's own map, read from its newest finished run that has one; a run
 * without one is passed over for the next, and with none, the tab says no run has built one yet.
 */
import { useMemo, useState } from "react"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalRunMap } from "@/lib/api"
import type { NotBuiltOr } from "@/lib/api"
import { isForbidden, isNotFound, isUpstream, plainErrorWords } from "@/lib/genie-one-eval"
import { runLabel } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { RunMap, RunSummary } from "@/types"
import { UpstreamError } from "../../UpstreamError"
import { useLoad } from "../results/useLoad"
import type { Load } from "../results/useLoad"
import { Card } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"
import {
  CHECK_AGAIN, DOMAINS_UNREADABLE, ESTATE_CAPPED_HINT, ESTATE_LABEL, ESTATE_LOAD_ERROR, ESTATE_LOADING, ESTATE_NONE, ESTATE_NOT_OWNER,
  ESTATE_RUNNING, ESTATE_SEARCH_LABEL, ESTATE_SEARCH_PLACEHOLDER, NOT_BUILT, SCOPE_ESTATE_NONE, SCOPE_ESTATE_NOT_OWNER, TRY_AGAIN,
  estateSearchCount, estateSearchEmpty, gapsNote, scopeEstateFrom,
} from "./pathmap-copy"
import { searchEstate } from "./estate-search"
import { EstateLadder } from "./EstateLadder"
import { MissedSources } from "./MissedSources"
import type { QuestionFilter } from "../../QuestionTable"

/** The estate's 403 is its own: the run stays readable, so the page never goes to no access. */
const STAY = () => {}

interface EstateWords { notOwner: string; none: string }
const RUN_WORDS: EstateWords = { notOwner: ESTATE_NOT_OWNER, none: ESTATE_NONE }
const SCOPE_WORDS: EstateWords = { notOwner: SCOPE_ESTATE_NOT_OWNER, none: SCOPE_ESTATE_NONE }

export function EstateMapView({ runId }: { runId: string }) {
  const [load, retry] = useLoad(`${runId}/estate`, () => getGenieOneEvalRunMap(runId, "estate"), STAY)
  return <EstateState load={load} retry={retry} words={RUN_WORDS} />
}

/** P12 (pre-walk review 2): how many runs' estate maps are read at once, newest first. */
const ESTATE_BATCH = 5

/**
 * The scope's newest estate map among `runs` (newest first), with the run it came from; null when none has one. The
 * runs are read a batch at a time, together, so a scope with many runs and no map isn't many reads one after another;
 * the first batch with a map stops it, and the newest run in that batch with one wins (a run without one is a 404).
 */
async function newestEstate(runs: readonly RunSummary[]): Promise<NotBuiltOr<{ run: RunSummary; map: RunMap } | null>> {
  for (let at = 0; at < runs.length; at += ESTATE_BATCH) {
    const batch = runs.slice(at, at + ESTATE_BATCH)
    const replies = await Promise.all(batch.map(async (run) => {
      try {
        return { run, reply: await getGenieOneEvalRunMap(run.run_id, "estate") }
      } catch (error) {
        if (isNotFound(error)) return { run, reply: null }
        throw error
      }
    }))
    for (const { run, reply } of replies) {
      if (reply == null) continue
      if (!reply.built) return reply
      return { built: true, data: { run, map: reply.data } }
    }
  }
  return { built: true, data: null }
}

export function ScopeEstateMapView({ scopeId, runs, onOpenQuestions }: {
  scopeId: string
  /** The scope's finished runs, newest first. */
  runs: readonly RunSummary[]
  /** CM-5 (b): opens a run's questions the Coverage table names; absent, the table is not shown. */
  onOpenQuestions?: (runId: string, filter: QuestionFilter) => void
}) {
  const [load, retry] = useLoad(`scope-estate:${scopeId}:${runs.map((r) => r.run_id).join(",")}`, () => newestEstate(runs), STAY)
  if (load.status === "ready" && load.data == null) {
    return <p className="text-secondary" role="status" data-testid="g1e-estate-none">{SCOPE_ESTATE_NONE}</p>
  }
  const mapLoad: Load<RunMap> = load.status === "ready" ? { status: "ready", data: load.data!.map } : load
  const from = load.status === "ready" ? scopeEstateFrom(runLabel(load.data!.run.started_at)) : null
  const missed = load.status === "ready" && onOpenQuestions != null ? load.data! : null
  return (
    <div className="space-y-6">
      {missed && <MissedSources runId={missed.run.run_id} map={missed.map} onOpenQuestions={onOpenQuestions!} />}
      <EstateState load={mapLoad} retry={retry} words={SCOPE_WORDS} from={from} />
    </div>
  )
}

function EstateState({ load, retry, words, from = null }: { load: Load<RunMap>; retry: () => void; words: EstateWords; from?: string | null }) {
  if (load.status === "loading") {
    return (
      <div className="space-y-3" data-testid="g1e-estate-loading" aria-busy="true">
        <span className="sr-only">{ESTATE_LOADING}</span>
        <Skeleton className="h-72 w-full" />
      </div>
    )
  }
  if (load.status === "not_built") return <p className="text-secondary" data-testid="g1e-estate-not-built">{NOT_BUILT}</p>
  if (load.status === "error") {
    if (isForbidden(load.error)) return <p className="text-secondary" role="status" data-testid="g1e-estate-not-owner">{words.notOwner}</p>
    if (isNotFound(load.error)) return <p className="text-secondary" role="status" data-testid="g1e-estate-none">{words.none}</p>
    if (isUpstream(load.error)) return <UpstreamError detail={plainErrorWords(load.error, "")} onRetry={retry} testId="g1e-estate-upstream" />
    return (
      <Card className="p-4" role="alert" data-testid="g1e-estate-error">
        <p className="font-medium text-primary">{ESTATE_LOAD_ERROR}</p>
        <span className={cn("mt-1 block text-muted", TYPE.small)}>{plainErrorWords(load.error, "")}</span>
        <Button variant="secondary" size="sm" className="mt-3" onClick={retry}>{TRY_AGAIN}</Button>
      </Card>
    )
  }
  if (load.data.status === "running") {
    return (
      <Card className="p-4" role="status" data-testid="g1e-estate-running">
        <p className="text-secondary">{ESTATE_RUNNING}</p>
        <Button variant="secondary" size="sm" className="mt-3" onClick={retry}>{CHECK_AGAIN}</Button>
      </Card>
    )
  }
  return <ReadyEstate map={load.data} from={from} />
}

function ReadyEstate({ map, from }: { map: RunMap; from: string | null }) {
  const assets = map.graph.assets.nodes.filter((n) => n.kind !== "missing_definition")
  const gaps = useMemo(() => assets.filter((n) => (n.size ?? 0) === 0).length, [assets])
  // Search narrows the map to what matches; the gaps line and the cap stay the whole estate's.
  const [query, setQuery] = useState("")
  const searched = useMemo(() => searchEstate(map.graph, query), [map.graph, query])
  const searching = query.trim() !== ""
  const capped = map.graph.domains.truncated || map.graph.assets.truncated
  return (
    <div className="space-y-3" data-testid="g1e-estate" data-gaps={gaps} data-assets={assets.length}>
      {from && <p className={cn("text-muted", TYPE.small)} data-testid="g1e-estate-from">{from}</p>}
      <p className="text-secondary" data-testid="g1e-estate-gaps">{gapsNote(gaps, assets.length)}</p>
      {map.reason === "domains_unreadable" && <p className={cn("text-secondary", TYPE.small)} role="status">{DOMAINS_UNREADABLE}</p>}
      <Input
        type="search"
        value={query}
        onChange={(e) => setQuery(e.target.value)}
        maxLength={200}
        placeholder={ESTATE_SEARCH_PLACEHOLDER}
        aria-label={ESTATE_SEARCH_LABEL}
        className="max-w-md"
        data-testid="g1e-estate-search"
      />
      {capped && !searching && <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-estate-capped-hint">{ESTATE_CAPPED_HINT}</p>}
      {searching && searched.matched > 0 && (
        <p className={cn("text-secondary", TYPE.small)} role="status" data-testid="g1e-estate-search-count">
          {estateSearchCount(searched.matched, map.graph.assets.nodes.length, query.trim())}
        </p>
      )}
      {searching && searched.matched === 0
        ? <p className="text-secondary" role="status" data-testid="g1e-estate-search-empty">{estateSearchEmpty(query.trim())}</p>
        : <EstateLadder graph={searched.graph} label={ESTATE_LABEL} />}
    </div>
  )
}
