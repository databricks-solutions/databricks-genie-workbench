import { createContext } from "react"

/** A started offer keeps its Try slot when saving introduces a separate Ask again slot. */
export const PinLiveSlot = createContext<(() => void) | null>(null)
