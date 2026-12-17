/**
 * Who Genie One answered as (the spec's "Who Genie One answers as"): on a scope or run view's header. A
 * group run names its asking group; an app run (before asking groups) and an evaluation principal run (history) say
 * how they asked, and the app's ⚠ stays on the app run.
 *
 * api 1.85: each persona that asked shows its name, its role group and its last
 * Assume check (never a token); the run's zone shows beside them.
 */
import { ANSWERED_AS_WORDS, answeredAsOf, answeredAsText } from "@/lib/genie-one-eval-v2"
import type { RunPersona } from "@/types"
import { accessReasonWords } from "../questions/persona-verdict-words"
import { TermText } from "./Term"

export function AnsweredAs({ evalIdentity, askingGroupName, personas, userTimezone }: {
  evalIdentity: string | null | undefined
  /** The asking group's display name a group run recorded (askingGroupNameOf); never its ID. */
  askingGroupName?: string | null
  personas?: RunPersona[] | null
  userTimezone?: string | null
}) {
  const who = answeredAsOf(evalIdentity)
  if (who === "app") {
    return (
      <p className="text-warning-foreground" data-testid="g1e-answered-as" data-identity={who}>
        {ANSWERED_AS_WORDS.app} <span role="img" aria-label="warning">⚠</span>
      </p>
    )
  }
  if (who === "eval_sp") {
    return <p className="text-secondary" data-testid="g1e-answered-as" data-identity={who}>{ANSWERED_AS_WORDS.eval_sp}</p>
  }
  // Walk 3: the one helper's words; no "no role" (a persona's role, when one asked, is its own line below).
  const named = answeredAsText(evalIdentity, askingGroupName)
  return (
    <>
      <p className="text-secondary" data-testid="g1e-answered-as" data-identity={who}>
        {who === "group" && named != null
          ? <TermText>{named}</TermText>
          : "Answered as: not recorded"}
      </p>
      {who === "group" && (personas ?? []).map((p) => (
        <p key={p.persona_id} className="text-secondary" data-testid="g1e-persona-answered-as">
          {/* PX2 (api 1.209): the run's access read for the persona, and why it's unknown when it is */}
          {`Persona ${p.name} as role ${p.role_group || "not recorded"} (access: ${
            p.access_reason ? `unknown, ${accessReasonWords(p.access_reason)}`
              : (p.cant_tell ?? []).length > 0 ? `${(p.cant_tell ?? []).length} of the scope's assets couldn't be told`
                : p.status.replace("_", " ")})`}
        </p>
      ))}
      {userTimezone ? (
        <p className="text-secondary" data-testid="g1e-timezone">{`Timezone: ${userTimezone}`}</p>
      ) : null}
    </>
  )
}
