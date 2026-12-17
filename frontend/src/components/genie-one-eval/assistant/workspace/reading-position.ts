export interface ReadingPosition {
  scrollTop: number
  turn?: string
  offset?: number
  expanded: string[]
  control?: string
  controlOffset?: number
  selection?: [number, number, HTMLTextAreaElement["selectionDirection"]]
  draftTop?: number
}

export const entries = (log: HTMLElement) => [...log.querySelectorAll<HTMLElement>("[data-review-turn]")]

/** Only geometry and opaque control identity cross a detour. No source labels, DOM or replies. */
export function capturePosition(log: HTMLElement, input: HTMLTextAreaElement | null, button?: HTMLElement): ReadingPosition {
  const top = log.getBoundingClientRect().top
  const turns = entries(log)
  const anchor = button?.closest<HTMLElement>("[data-review-turn]") ?? turns.find(item => item.getBoundingClientRect().bottom > top)
  return {
    scrollTop: log.scrollTop,
    turn: anchor?.dataset.reviewTurn,
    offset: anchor && anchor.getBoundingClientRect().top - top,
    expanded: turns.filter(item => item.querySelector("details[open]")).map(item => item.dataset.reviewTurn!),
    control: button?.dataset.reviewControl,
    controlOffset: button && button.getBoundingClientRect().top - top,
    selection: input ? [input.selectionStart, input.selectionEnd, input.selectionDirection] : undefined,
    draftTop: input?.scrollTop,
  }
}

export function restorePosition(log: HTMLElement, input: HTMLTextAreaElement | null, saved: ReadingPosition) {
  const turns = entries(log)
  for (const item of turns) {
    const sources = item.querySelector("details")
    if (sources) sources.open = saved.expanded.includes(item.dataset.reviewTurn!)
  }
  const entry = turns.find(node => node.dataset.reviewTurn === saved.turn)
  const control = entry && [...entry.querySelectorAll<HTMLElement>("[data-review-control]")]
    .find(node => node.dataset.reviewControl === saved.control)
  // Reflow can move the action inside a long answer, even with the same turn at the top.
  const anchor = control ?? entry
  const offset = control ? saved.controlOffset : saved.offset
  const target = anchor && log.clientHeight && offset != null
    ? log.scrollTop + anchor.getBoundingClientRect().top - log.getBoundingClientRect().top - offset : saved.scrollTop
  if (input && saved.selection) {
    input.setSelectionRange(...saved.selection)
    input.scrollTop = saved.draftTop ?? 0
  }
  if (control && (document.activeElement === input || document.activeElement === document.body)) {
    control.focus({ preventScroll: true })
  }
  return target
}
