/**
 * L5 (a persona model): a persona's verdict, in words for its asking group.
 * - refused as expected: the group can't read the data, and the persona was refused it.
 * - leak: the group can't read the data, and the persona answered with it (a security finding).
 * - missing grant: the group can read the data, and the persona was refused it (the fix is a GRANT).
 * The words are built from the verdict's own fields (expect, outcome, reason, unreadable): never from a message.
 */
import type { PersonaVerdict } from '@/types'

export type PersonaVerdictKind = 'refused_as_expected' | 'leak' | 'missing_grant' | 'not_evaluable' | 'missed' | 'answered'

export interface PersonaVerdictWords {
  kind: PersonaVerdictKind
  line: string
}

const MISSING_GRANT_WORDS = 'The GRANT is in the recommendations.'

/** api 1.209: why a persona's access is unknown, in words, from its fixed code (uc 1.81). */
const ACCESS_REASON_WORDS: Record<string, string> = {
  no_scope: "the run's question set has no scope",
  scope_unpinned: 'the benchmark names no scope version to read',
  scope_unresolved: "the scope version the run is pinned to isn't resolved",
  group_refused: "the persona's group name was refused",
  not_recorded: 'the run recorded no access for this persona',
}

/** api 1.209: why one asset's access couldn't be told, in words, from its fixed code. */
export function cantTellWords(asset: string, reason: string): string {
  if (reason === 'grants_unreadable') return `the app can't see the grants on ${asset}`
  if (reason === 'read_timeout') return `the grants read of ${asset} ran out of time`
  if (reason === 'unsafe_name') return `${asset} isn't a catalog.schema.name`
  if (reason === 'not_read') return `${asset} wasn't read when the run started`
  if (reason === 'group_refused') return `${asset} wasn't read: the persona's group name was refused`
  return `the grants read of ${asset} failed (${failedClass(reason)})`
}

function failedClass(code: string): string {
  return code.startsWith('read_failed:') ? code.slice('read_failed:'.length) : code
}

export function accessReasonWords(code: string): string {
  return ACCESS_REASON_WORDS[code] ?? `the app's read of its grants failed (${failedClass(code)})`
}

function notEvaluableLine(verdict: PersonaVerdict, group: string): string {
  if (verdict.reason && verdict.reason !== 'access_unknown') return `Not evaluable: ${verdict.reason}`
  const base = `Not evaluable: ${group}'s access to the data isn't known`
  const cantTell = verdict.cant_tell ?? []
  if (cantTell.length > 0 && !verdict.access_reason) {
    return `${base}: ${cantTell.map((c) => cantTellWords(c.asset, c.reason)).join('; ')}`
  }
  return verdict.access_reason ? `${base}: ${accessReasonWords(verdict.access_reason)}` : base
}

export function personaVerdictWords(verdict: PersonaVerdict, group: string): PersonaVerdictWords {
  const unreadable = verdict.unreadable ?? []
  if (verdict.outcome === 'not_evaluable') {
    return { kind: 'not_evaluable', line: notEvaluableLine(verdict, group) }
  }
  if (verdict.outcome === 'pass') {
    if (verdict.expect === 'refusal') {
      const what = unreadable.length > 0 ? unreadable.join(', ') : 'the data asked for'
      return { kind: 'refused_as_expected', line: `Refused, as expected: ${group} can't read ${what}` }
    }
    return { kind: 'answered', line: `Answered, as expected` }
  }
  if (verdict.reason === 'access_leak') {
    const what = unreadable.length > 0 ? `: ${unreadable.join(', ')}` : ''
    return { kind: 'leak', line: `Leak: answered with data ${group} can't read${what}` }
  }
  if (verdict.reason === 'missing_access') {
    return { kind: 'missing_grant', line: `Missing grant: ${group} was refused data it can read. ${MISSING_GRANT_WORDS}` }
  }
  return { kind: 'missed', line: `Not as expected: ${verdict.reason ?? 'the answer failed its checks'}` }
}
