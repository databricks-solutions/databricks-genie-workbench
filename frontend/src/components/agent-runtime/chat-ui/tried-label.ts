/**
 * chat-3al a refused tool step reads as tried, not done ("Adding questions to the draft", never
 * "Added…"). From the step's own label, by English's rule for its first word, so no face keeps a second label per
 * tool: a past tense in -ed (or -ied) becomes its -ing form, an irregular one from the short list below, and a label
 * that doesn't start with a past tense it knows is left as it is.
 */
const IRREGULAR: Readonly<Record<string, string>> = {
  read: "reading", set: "setting", ran: "running", put: "putting", found: "finding", made: "making", wrote: "writing",
  got: "getting", gave: "giving", took: "taking", sent: "sending", built: "building", saw: "seeing", kept: "keeping",
  left: "leaving", began: "beginning", brought: "bringing", chose: "choosing", drew: "drawing", held: "holding",
}

function tried(word: string): string | null {
  const lower = word.toLowerCase()
  if (IRREGULAR[lower]) return IRREGULAR[lower]
  if (lower.length > 4 && lower.endsWith("ied")) return `${lower.slice(0, -3)}ying`
  if (lower.length > 3 && lower.endsWith("ed") && !lower.endsWith("eed")) return `${lower.slice(0, -2)}ing`
  return null
}

export function triedLabel(label: string): string {
  const m = /^(\S+)(.*)$/s.exec(label)
  if (!m) return label
  const ing = tried(m[1])
  if (!ing) return label
  const cased = m[1][0] === m[1][0].toUpperCase() ? ing[0].toUpperCase() + ing.slice(1) : ing
  return cased + m[2]
}
