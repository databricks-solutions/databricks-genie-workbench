// TS-1 (api 1.194): the Trace table setting's words, in their own module so TraceTableField.tsx exports only its
// component (react-refresh) and a test reads the same strings the screen shows.
import type { TraceTableSetting } from "@/types"

/** Where the setting came from, in words. */
export const TRACE_SOURCE_WORDS: Record<TraceTableSetting["source"], string> = {
  app: "Set here",
  app_yaml: "From app.yaml at install",
  installer: "Set by the installer",
  none: "Not set",
}

export const TRACE_OFF_TEXT =
  "Off: runs grade from the system tables. Set a trace table (or a view over it) to grade from Genie One's own traces."
/** SU-1 (c): what turning the trace table on needs, while it is off (the "What to grant" section's line). */
export const TRACE_TURN_ON_TEXT =
  "Trace table: off. To turn it on, an admin needs SELECT on the trace table itself. Then the view's statements, which Setup shows once a table is set, run once as an admin to create the filtered view and let the app read it."
export const TRACE_STATEMENTS_TEXT =
  "The app reads this table through a filtered view in the engine schema. Run these once, as an admin, to create the view and let the app read it."

/** A setting that names a table the app reads through the filtered view (its `reads` is the view, not the value). */
function readsThroughView(setting: TraceTableSetting): boolean {
  return setting.reads != null && setting.trace_table != null && setting.reads !== setting.trace_table
}

/**
 * What runs read, the one sentence Setup's Trace table field and What to grant both show. Its one source
 * is the setting's `reads` (the filtered view when the setting names a table); the value is named only as what it's over.
 */
export function traceReadsText(setting: TraceTableSetting): string {
  if (setting.reads == null) return TRACE_OFF_TEXT
  return readsThroughView(setting)
    ? `Runs read ${setting.reads}, a filtered view over ${setting.trace_table}.`
    : `Runs read ${setting.reads}.`
}

/** What to grant's trace line: what runs read, then whose SELECT is on what (the view, and the table under it). */
export function traceGrantText(setting: TraceTableSetting): string {
  if (setting.reads == null) return TRACE_TURN_ON_TEXT
  const after = "Its statements, if any are still needed, are in the SQL lines below."
  return readsThroughView(setting)
    ? `${traceReadsText(setting)} The app needs SELECT on the view only; the admin who creates the view needs SELECT on ${setting.trace_table}, the source table under it. ${after}`
    : `${traceReadsText(setting)} The app needs SELECT on it. ${after}`
}

/** The Setup row's status id for the trace table (api 1.197). */
export const TRACE_TABLE_ROW_ID = "app_sp.trace_table.select"

function utcWords(iso: string): string {
  const at = new Date(iso)
  if (Number.isNaN(at.getTime())) return iso
  return `${at.toISOString().slice(0, 16).replace("T", " ")} UTC`
}

/**
 * api 1.197: what an ok trace row says once the table reads: whether a span of the engine's own asks arrived, when the
 * last one did, and whether a Genie One turn among them did. Plain words; no environment variable name.
 */
export function traceArrivalWords(reason: string | null | undefined, observedAt: string | null | undefined): string {
  const when = observedAt ? utcWords(observedAt) : null
  switch (reason) {
    case "trace_turn_arrived":
      return when
        ? `Readable. The newest run saw the last span of the engine's asks at ${when}, and Genie One turns for them in the view.`
        : "Readable. The newest run saw Genie One turns for the engine's asks in the view."
    case "trace_no_turn_arrived":
      return when
        ? `Readable. The newest run saw the last span of the engine's asks at ${when}, but no Genie One turn for them. The engine's asks reach this table; Genie One's tool calls come from the system tables, which fill in a run or two later.`
        : "Readable. The newest run saw the engine's asks in the view, but no Genie One turn for them. Genie One's tool calls come from the system tables, which fill in a run or two later."
    case "trace_no_span_arrived":
      return "Readable. The newest run saw no span of the engine's asks in the view."
    case "trace_arrival_not_checked":
      return "Readable. Not checked yet: no run has recorded what arrived in this table. The next run's grade reads the view and records it here."
    case "trace_arrival_unread":
      return "Readable. The newest run's record of what arrived can't be read just now."
    default:
      return "Readable."
  }
}
