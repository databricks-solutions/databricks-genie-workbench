/**
 * A count a person reads: `Known(n)` or `Unknown(reason)`. The port of
 * `genie_one_eval.rules.known` (ADR-059 AD-5), proven against `g1e-known.fixture.json`,
 * which the rules write; never edit the fixture by hand.
 *
 * Neither kind is a number. TypeScript refuses `count + 1` and `count === 0`; at run time,
 * formatting, adding, comparing and serializing a count throw, and React refuses one as a
 * child. The ways out are `kind`, `countOf`, `total`, `shownCount` and `knownValue`.
 */

const REASON = /^[a-z][a-z0-9_]*$/
export const NOT_COUNTED = "not_counted"

function refuse(): never {
  throw new TypeError("a count is read with kind, countOf, total, shownCount or knownValue")
}

const COUNT = Object.freeze({ [Symbol.toPrimitive]: refuse, toString: refuse, valueOf: refuse, toJSON: refuse })

export interface Known {
  readonly kind: "known"
  readonly value: number
}

export interface Unknown {
  readonly kind: "unknown"
  readonly reason: string
}

export type Count = Known | Unknown

export function known(value: number): Known {
  if (typeof value !== "number" || !Number.isFinite(value)) throw new TypeError(`Known holds a finite number, not ${typeof value}`)
  return Object.freeze(Object.assign(Object.create(COUNT), { kind: "known" as const, value }))
}

export function unknown(reason: string): Unknown {
  if (typeof reason !== "string" || !REASON.test(reason)) throw new TypeError("Unknown's reason is a lower_snake reason code")
  return Object.freeze(Object.assign(Object.create(COUNT), { kind: "unknown" as const, reason }))
}

/** A count read off the wire: Known for a non-negative safe integer, else Unknown(reason). */
export function countOf(value: unknown, reason: string = NOT_COUNTED): Count {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? known(value) : unknown(reason)
}

/** The sum, or the first Unknown part. No parts is the caller's decision, so it throws. */
export function total(parts: readonly Count[]): Count {
  if (parts.length === 0) throw new RangeError("total of no parts: say whether that is known(0) or unknown")
  let sum = 0
  for (const part of parts) {
    if (part.kind === "unknown") return part
    sum += part.value
  }
  return known(sum)
}

/** A count's digits, or the screen's `unknownText`. A rate is formatted by its screen. */
export function shownCount(count: Count, unknownText: string): string {
  if (count.kind === "unknown") return unknownText
  if (!Number.isInteger(count.value)) throw new TypeError("shownCount shows a count; a rate is formatted by its screen")
  return String(count.value)
}

/** A field that is a number or null: the value, or null for an Unknown. */
export function knownValue(count: Count): number | null {
  return count.kind === "known" ? count.value : null
}
