/** Compare's words (CM-5 (a)). Every grade has a word and a mark, so colour is never the only signal. */
import type { CompareGrade } from "./compare-model"

export const COMPARE_LABEL = "Compare: what happened beside what should have happened"
export const COMPARE_VIEW = "Compare"
export const COMPARE_BEFORE = "What happened"
export const COMPARE_SHOULD = "What should have happened"
export const COMPARE_NONE_USED = "No use recorded"
export const COMPARE_NONE_EXPECTED = "Not expected"
export const COMPARE_TEXT_TOGGLE = "Graph or text"
export const COMPARE_GRAPH = "Graph"
export const COMPARE_TEXT = "Text"
export const COMPARE_LEGEND = "Solid: matched. Dashed: missing or held out. Grey: extra, in scope. Red outline: extra, out of scope. Each mark also has its word."
/** The run's map IS built; a domain is unplaced when its scope's domains couldn't be read, so say that. */
export const COMPARE_NOT_PLACED = "Domains and sub-domains can't be placed for this run: its scope's domains couldn't be read."
export const COMPARE_TOOLS_OBSERVED_NONE = "Not observable yet: this answer's MCP and skill calls aren't recorded yet."
export const COMPARE_TOOLS_EXPECTED_NONE = "Not observable yet: the question doesn't name its expected MCP servers or skills."
/** A band with nothing on either side is still drawn, as one quiet line. */
export const COMPARE_BAND_EMPTY = "Nothing in this band on either side."
export const COMPARE_SNIPPETS = "Knowledge snippets: shown, not judged"
/** Said once for a snippet list whose record holds no text for a snippet. */
export const COMPARE_SNIPPET_NO_TEXT = "Genie One didn't return the snippet's text."
export const COMPARE_SNIPPETS_NOTE = "A snippet has no ID a later run can match, so it isn't graded. Its text is what Genie One cited."
export const COMPARE_NOTE_CLOSE = "Close the note"
export const COMPARE_NOTE_HAPPENED = "What happened"
export const COMPARE_NOTE_GRADE = "Grade"
export const COMPARE_NOTE_CAUSE = "Cause"
export const COMPARE_NOTE_FIX = "For this question"
export const COMPARE_NOTE_NO_FIX = "No fix is recorded for this question."
export const COMPARE_NOTE_NO_CAUSE = "No cause is recorded for this question."
export const COMPARE_NOTE_NOT_ON_PATH = "Not on the observed path"
export const COMPARE_NOTE_EXPECTED = "This is the expectation, not an observed step."
export const COMPARE_SHOW_STEP = "Show the strip at this step"
export const COMPARE_NOT_READABLE = "The asking group can't read this asset."
export const COMPARE_NO_ROWS = "Nothing to compare: this answer used nothing the inventory grades."
export const COMPARE_HELD_OUT = "This question is held out: its differences are shown and not counted against the answer."

export const GRADE_WORD: Readonly<Record<CompareGrade, string>> = {
  matched: "Matched",
  failed: "Used, check failed",
  missing: "Missing",
  held_out: "Held out",
  extra_in: "Extra, in scope",
  extra_out: "Extra, out of scope",
  extra: "Extra, scope not known",
  not_checked: "Not checked",
}

export const GRADE_MARK: Readonly<Record<CompareGrade, string>> = {
  matched: "━",
  failed: "✕",
  missing: "┄",
  held_out: "~",
  extra_in: "+",
  extra_out: "✕",
  extra: "?",
  not_checked: "·",
}

export const GRADE_SENTENCE: Readonly<Record<CompareGrade, string>> = {
  matched: "The answer used it, and a right answer uses it.",
  failed: "The answer used it, and the check behind it failed.",
  missing: "A right answer uses it, and the answer didn't.",
  held_out: "A right answer uses it. The question is held out, so it isn't counted.",
  extra_in: "The answer used it, and a right answer doesn't. A finding, not a miss.",
  extra_out: "The answer used a source outside the scope. When the question misses, this is the cause.",
  extra: "The answer used it, and a right answer doesn't. Its scope isn't known.",
  not_checked: "No check grades this line.",
}

export const WRONG_ORDER_WORD = "Wrong order"
export const WRONG_ORDER_SENTENCE = "Reached before a layer that should come first in the order."
