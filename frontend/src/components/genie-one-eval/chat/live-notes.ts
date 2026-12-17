/**
 * chat-3ah (a; api 1.130): the live card's own events as notes, so the agent knows the
 * card's state: queue live_asked and live_answered together only after done confirms a stored observation.
 * They ride with the user's next turn, never starting one.
 *
 * chat-3ai: on, now that the contract has the kinds. The switch stays so a test can check the card without them.
 */
export const LIVE_NOTES = { on: true }

export const LIVE_NOTE_KINDS: ReadonlySet<string> = new Set(["live_asked", "live_answered"])
