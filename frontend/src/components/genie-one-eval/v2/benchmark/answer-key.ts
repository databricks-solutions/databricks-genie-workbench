/**
 * ADR-058's ground truth labels on screen, package/benchmark.yaml §1b's map.
 * The API sends a level (certified, defined, inferred) or, for a version stored before
 * F-141, ADR-044's strength, relabelled, never re-graded: governed and trusted read
 * Certified, corroborated Inferred; routing is the Hand-off check and draft is Not scored.
 */
import { GLOSSARY } from "@/lib/genie-one-eval-glossary"
import type { Tone } from "@/lib/genie-one-eval-v2"
import type { KeyStrength } from "@/types"

export type AnswerKeyLevel = "certified" | "defined" | "inferred"
export type AnswerKeyWord = AnswerKeyLevel | "handoff" | "not_scored"

export const LEVELS: readonly AnswerKeyLevel[] = ["certified", "defined", "inferred"]
export const LEVEL_UNAVAILABLE_TEXT = "Level unavailable"

export const WORD_OF: Readonly<Record<KeyStrength, AnswerKeyWord>> = {
  governed: "certified",
  trusted: "certified",
  corroborated: "inferred",
  routing: "handoff",
  draft: "not_scored",
  certified: "certified",
  defined: "defined",
  inferred: "inferred",
}

/** The glossary is the one home of each label and its explanation (a 2026-11-21). */
export const GLOSSARY_KEY_OF: Readonly<Record<AnswerKeyWord, string>> = {
  certified: "certified", defined: "defined", inferred: "inferred", handoff: "handoff_check", not_scored: "not_scored",
}

/** api 1.61's LevelAccuracy.level (the glossary keys) back to the word a marker shows: GLOSSARY_KEY_OF inverted, never a second map. */
export const WORD_OF_LEVEL: Readonly<Record<string, AnswerKeyWord>> = Object.fromEntries(
  Object.entries(GLOSSARY_KEY_OF).map(([word, key]) => [key, word as AnswerKeyWord]),
)

/** What a screen shows only it can say: the marker's tone and icon. The word and the explanation are the glossary's. */
const MARK: Readonly<Record<AnswerKeyWord, { tone: Tone; icon: string }>> = {
  certified: { tone: "right", icon: "✓" },
  defined: { tone: "accent", icon: "◆" },
  inferred: { tone: "warning", icon: "◇" },
  handoff: { tone: "info", icon: "↪" },
  not_scored: { tone: "neutral", icon: "○" },
}

const glossaryEntry = (key: string) => {
  const entry = GLOSSARY.find((e) => e.key === key)
  if (entry == null) throw new Error(`the glossary has no ${key}`)
  return entry
}

export const KEY_DISPLAY: Readonly<Record<AnswerKeyWord, { word: string; tone: Tone; icon: string; vouches: string }>> =
  Object.fromEntries((Object.keys(MARK) as AnswerKeyWord[]).map((w) => {
    const entry = glossaryEntry(GLOSSARY_KEY_OF[w])
    return [w, { ...MARK[w], word: entry.term, vouches: entry.explanation }]
  })) as Record<AnswerKeyWord, { word: string; tone: Tone; icon: string; vouches: string }>

/** Unknown is not the stored "draft" value. Only that value means Not scored. */
export const knownKeyWordOf = (strength: string): AnswerKeyWord | null => (Object.hasOwn(WORD_OF, strength) ? WORD_OF[strength as KeyStrength] : null)
export const keyWordOf = knownKeyWordOf
