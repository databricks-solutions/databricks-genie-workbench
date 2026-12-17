/**
 * A fake of the live ask (api 1.90's shapes), for the card's tests and shots. It plays a script of events in order, one
 * per tick, through the typed handlers, then ends as the script does: with its done or error, or, with `drop`, by
 * dropping. Synthetic data only.
 */
import { playLiveAsk, type LiveAskClient, type LiveAskEvent, type LiveAskRequest, type VerdictRequest, type VerdictResponse } from "./live-ask"

export interface FakeLiveAsk extends LiveAskClient {
  asked: LiveAskRequest[]
  verdicts: { ref: string; body: VerdictRequest }[]
}

export function fakeLiveAsk(script: readonly LiveAskEvent[], options: { drop?: boolean; tick?: number; recorded?: boolean } = {}): FakeLiveAsk {
  const asked: LiveAskRequest[] = []
  const verdicts: { ref: string; body: VerdictRequest }[] = []
  let last: VerdictRequest["verdict"] | null = null
  return {
    asked,
    verdicts,
    stream(body, handlers) {
      asked.push(body)
      let stopped = false
      let i = 0
      const next = () => {
        if (stopped) return
        if (i < script.length) {
          playLiveAsk(handlers, script[i++])
          setTimeout(next, options.tick ?? 0)
        } else if (options.drop) {
          handlers.onDrop()
        }
      }
      setTimeout(next, options.tick ?? 0)
      return () => { stopped = true }
    },
    async verdict(ref, body): Promise<VerdictResponse> {
      verdicts.push({ ref, body })
      const recorded = options.recorded ?? body.verdict !== last
      last = body.verdict
      return { ref, verdict: body.verdict, recorded, trace_id: "tr-1", assessment_id: recorded ? "a-1" : null }
    },
    async current(ref) {
      return { ref, verdict: last, assessment_id: last ? "a-1" : null, trace_id: "tr-1" }
    },
  }
}

/** A whole answer: started, two commentary items (the first replaced), a citation of each sort, the final answer
 * replaced once, and done. */
export function answerScript(over: { possibly?: boolean; end?: "done" | "error" | "incomplete" } = {}): LiveAskEvent[] {
  const ref = "obs-1"
  const end: LiveAskEvent = over.end === "error"
    ? { event: "error", data: { observation_ref: ref, code: "GENIE_ONE_FAILED", message: "Genie One couldn't finish this answer." } }
    : { event: "done", data: { observation_ref: ref, trace_id: "tr-1", status: over.end === "incomplete" ? "incomplete" : "completed", trace_status: "ok" } }
  return [
    { event: "started", data: { run_id: "run-i1", observation_ref: ref, question_id: "q1", contamination: { possibly: over.possibly ?? false, marked_run_id: over.possibly ? "run-i0" : null } } },
    { event: "commentary", data: { index: 0, text: "Looking for revenue…" } },
    { event: "commentary", data: { index: 0, text: "Looking for revenue in the sales tables." } },
    { event: "citation", data: { kind: "table_or_metric_view", ref: "main.sales.orders", label: "sales.orders", url: "", names_a_source: true } },
    { event: "commentary", data: { index: 1, text: "Summing net amounts for last quarter." } },
    { event: "citation", data: { kind: "web", ref: "https://example.com/q", label: "A search result", url: "https://example.com/q", names_a_source: false } },
    { event: "citation", data: { kind: "agent", ref: "agent-sales", label: "Sales agent", url: "", names_a_source: true } },
    { event: "citation", data: { kind: "table_or_metric_view", ref: "main.sales.orders", label: "sales.orders", url: "", names_a_source: true } },
    { event: "final_answer", data: { text: "Revenue last quarter was" } },
    { event: "final_answer", data: { text: "Revenue last quarter was **$4.2M**, up 8% on the quarter before." } },
    end,
  ]
}
