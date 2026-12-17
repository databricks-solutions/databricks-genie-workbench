/**
 * The one level marker: the Benchmark's ✓ Certified, ◆ Defined, ◇ Inferred, shape and colour with the
 * word, read from the ground truth labels (`answer-key.ts`, KEY_DISPLAY). Every screen that shows a level renders this
 * marker, never its own. The two words that aren't levels keep their shapes here, for the Benchmark's question rows.
 */
import { KEY_DISPLAY, LEVEL_UNAVAILABLE_TEXT, type AnswerKeyWord } from "../benchmark/answer-key"
import { StatusPill } from "../shell/visual"

export function LevelMarker({ word }: { word: AnswerKeyWord | null }) {
  if (word == null) return <span className="text-secondary">{LEVEL_UNAVAILABLE_TEXT}</span>
  const d = KEY_DISPLAY[word]
  return <StatusPill tone={d.tone} icon={d.icon} word={d.word} data-testid="g1e-level-marker" data-level={word} />
}
