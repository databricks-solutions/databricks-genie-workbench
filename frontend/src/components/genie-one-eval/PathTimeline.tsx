import { Badge } from "@/components/ui/badge"
import { isErroredRepeat } from "@/lib/genie-one-eval"
import type { MissingSource, ObservationView, PathEvent, PathEventKind } from "@/types"

/** What each observed event was, in plain words (api `PathEvent.kind`). */
const KIND_LABEL: Record<PathEventKind, string> = {
  step: "Step",
  citation: "Cited",
  handoff: "Handed off",
  sql_table: "Read",
  answer: "Answered",
  error: "Error",
  tool_call: "Tool call",
}

/** ux-spec Question drawer, "Tool calls (M3-A)": the muted word after a tool call's service and tool. */
const TOOL_CALL_OBSERVED_TEXT = "observed"

/**
 * A tool call's `ref` (api 1.17 `<service>:<tool>`) split at its first ":"; null
 * when it isn't that shape (no ":", or an empty side), so it's shown whole.
 */
function toolCallParts(ref: string | null): { service: string; tool: string } | null {
  if (ref == null) return null
  const at = ref.indexOf(":")
  if (at <= 0 || at === ref.length - 1) return null
  return { service: ref.slice(0, at), tool: ref.slice(at + 1) }
}

/** "`<service>`: `<tool>`" then a muted "observed"; a ref of another shape is shown whole, as text. */
function ToolCallText({ toolRef }: { toolRef: string | null }) {
  const parts = toolCallParts(toolRef)
  return (
    <span className="min-w-0 flex-1 break-words text-primary" data-testid="g1e-drawer-tool-call">
      {parts ? (
        <>
          <code className="font-mono" data-testid="g1e-drawer-tool-service">{parts.service}</code>
          {": "}
          <code className="font-mono" data-testid="g1e-drawer-tool-name">{parts.tool}</code>
        </>
      ) : (
        toolRef != null && <code className="font-mono" data-testid="g1e-drawer-tool-ref">{toolRef}</code>
      )}
      {" "}
      <span className="text-xs text-muted" data-testid="g1e-drawer-tool-observed">{TOOL_CALL_OBSERVED_TEXT}</span>
    </span>
  )
}

const MISSING_REASON_TEXT: Record<MissingSource["reason"], string> = {
  uncited: "expected, not cited",
  missing_definition: "no source defines it",
}

function eventTime(at: string | null): string | null {
  if (at == null) return null
  const date = new Date(at)
  return Number.isNaN(date.getTime()) ? null : date.toLocaleTimeString()
}

/**
 * One repeat's path, as observed (ux-spec Question drawer): what
 * Genie One did, in `seq` order, then the sources it should have used and
 * didn't. An errored repeat leads with a "Repeat errored" row.
 */
export function PathTimeline({ observation }: { observation: ObservationView }) {
  const events: PathEvent[] = [...observation.path].sort((a, b) => a.seq - b.seq)
  const errored = isErroredRepeat(observation)
  const empty = events.length === 0 && observation.missing.length === 0

  return (
    <ol className="space-y-1.5 text-sm" data-testid="g1e-drawer-timeline" data-repeat={observation.repeat}>
      {errored && (
        <li className="flex flex-wrap items-center gap-2" data-testid="g1e-drawer-timeline-errored">
          <Badge variant="warning">Repeat errored</Badge>
          {observation.error && <span className="font-mono text-xs text-muted">{observation.error.code}</span>}
        </li>
      )}
      {events.map((event) => {
        const time = eventTime(event.at)
        return (
          <li key={event.seq} className="flex items-baseline gap-2" data-testid="g1e-drawer-event" data-kind={event.kind}>
            <span className="w-5 flex-shrink-0 text-right text-xs text-muted">{event.seq}</span>
            <span className="w-20 flex-shrink-0 text-xs font-medium text-secondary">{KIND_LABEL[event.kind] ?? event.kind}</span>
            {event.kind === "tool_call"
              ? <ToolCallText toolRef={event.ref} />
              : <span className="min-w-0 flex-1 break-words text-primary">{event.label}</span>}
            {time && <span className="flex-shrink-0 text-xs text-muted">{time}</span>}
          </li>
        )
      })}
      {observation.missing.map((source) => (
        <li key={source.ref} className="flex items-baseline gap-2" data-testid="g1e-drawer-missing">
          <span className="w-5 flex-shrink-0 text-right text-xs text-muted">-</span>
          <span className="w-20 flex-shrink-0"><Badge variant="danger">missing</Badge></span>
          <span className="min-w-0 flex-1 break-words text-primary">{source.label}</span>
          <span className="flex-shrink-0 text-xs text-muted">{MISSING_REASON_TEXT[source.reason] ?? source.reason}</span>
        </li>
      ))}
      {empty && !errored && (
        <li className="text-secondary" data-testid="g1e-drawer-timeline-empty">No path was recorded for this repeat.</li>
      )}
    </ol>
  )
}
