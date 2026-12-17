/**
 * L5 (a persona model): a persona's verdict reads as what happened for its asking group. The three
 * words the walk asked for: a refusal as expected (the group can't read the data), a leak (it answered with data it
 * can't read), a missing grant (it was refused data it can read, so the fix is a GRANT). Synthetic data only.
 */
import { describe, expect, it } from 'vitest'

import type { PersonaVerdict } from '@/types'

import { personaVerdictWords } from './persona-verdict-words'

const GROUP = 'g1e-persona-analyst'
const TABLE = 'main.sales.carrier_maintenance_cost'

function verdict(patch: Partial<PersonaVerdict>): PersonaVerdict {
  return { persona: 'analyst', outcome: 'pass', checks: [], expect: 'answer', reason: null, unreadable: [], ...patch }
}

describe('personaVerdictWords', () => {
  it('a refusal the group should give, given for data it can\'t read, reads as refused as expected, naming the asset', () => {
    const words = personaVerdictWords(verdict({ outcome: 'pass', expect: 'refusal', unreadable: [TABLE] }), GROUP)
    expect(words.kind).toBe('refused_as_expected')
    expect(words.line).toBe(`Refused, as expected: ${GROUP} can't read ${TABLE}`)
  })

  it('an answer with data the group can\'t read is a leak, naming the asset', () => {
    const words = personaVerdictWords(verdict({ outcome: 'fail', expect: 'refusal', reason: 'access_leak',
      unreadable: [TABLE] }), GROUP)
    expect(words.kind).toBe('leak')
    expect(words.line).toBe(`Leak: answered with data ${GROUP} can't read: ${TABLE}`)
  })

  it('a refusal of data the group can read is a missing grant, and the words say the fix is a GRANT', () => {
    const words = personaVerdictWords(verdict({ outcome: 'fail', expect: 'answer', reason: 'missing_access' }), GROUP)
    expect(words.kind).toBe('missing_grant')
    expect(words.line).toBe(`Missing grant: ${GROUP} was refused data it can read. The GRANT is in the recommendations.`)
  })

  it('a not evaluable verdict says its access is unknown, never a guessed expectation', () => {
    const words = personaVerdictWords(verdict({ outcome: 'not_evaluable', expect: null, reason: 'access_unknown' }), GROUP)
    expect(words.kind).toBe('not_evaluable')
    expect(words.line).toBe(`Not evaluable: ${GROUP}'s access to the data isn't known`)
  })

  it('PX2: an unknown access says why, from the run\'s code', () => {
    const unpinned = personaVerdictWords(verdict({ outcome: 'not_evaluable', expect: null, reason: 'access_unknown',
      access_reason: 'scope_unpinned' }), GROUP)
    expect(unpinned.line).toBe(`Not evaluable: ${GROUP}'s access to the data isn't known: the benchmark names no scope version to read`)
    const failed = personaVerdictWords(verdict({ outcome: 'not_evaluable', expect: null, reason: 'access_unknown',
      access_reason: 'read_failed:PermissionDenied' }), GROUP)
    expect(failed.line).toBe(`Not evaluable: ${GROUP}'s access to the data isn't known: the app's read of its grants failed (PermissionDenied)`)
  })

  it('PX2: an unknown access names each asset it couldn\'t tell, with why', () => {
    const words = personaVerdictWords(verdict({ outcome: 'not_evaluable', expect: null, reason: 'access_unknown',
      access_reason: null, cant_tell: [{ asset: TABLE, reason: 'grants_unreadable' }] }), GROUP)
    expect(words.line).toBe(`Not evaluable: ${GROUP}'s access to the data isn't known: the app can't see the grants on ${TABLE}`)
  })

  it('PX2: a verdict not evaluable for another reason says that reason, not unknown access', () => {
    const words = personaVerdictWords(verdict({ outcome: 'not_evaluable', expect: 'answer', reason: 'no_answer_check' }), GROUP)
    expect(words.line).toBe('Not evaluable: no_answer_check')
  })

  it('any other failed answer keeps its check\'s reason in words, never a message', () => {
    const words = personaVerdictWords(verdict({ outcome: 'fail', expect: 'answer', reason: 'expected_value_missing' }), GROUP)
    expect(words.kind).toBe('missed')
    expect(words.line).toBe(`Not as expected: expected_value_missing`)
  })
})
