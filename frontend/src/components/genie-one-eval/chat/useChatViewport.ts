import { useLayoutEffect, useRef, useState } from "react"

const CHAT_MIN = 600
const GRIP = 24
const RAIL = 224
const DOCK_MIN = CHAT_MIN + 360 + GRIP

/** Preserve the preferred width even if a narrower viewport temporarily bounds it. */
export function useWriteColumns(dockWidth: number, history: boolean, open: boolean) {
  const [collapsed, setCollapsed] = useState(false)
  const [preferred, setPreferred] = useState<number>()
  const historyWidth = !history ? 0 : collapsed ? 48 : RAIL
  const available = dockWidth - historyWidth
  const max = Math.min(600, available - CHAT_MIN - GRIP)
  const width = Math.min(max, preferred ?? Math.min(464, Math.round(available * .41)))
  const dock = open && dockWidth > 0
  const gridTemplateColumns = `${historyWidth ? `${historyWidth}px ` : ""}minmax(0,1fr)${dock ? ` ${GRIP}px ${width}px` : ""}`
  return {
    gridTemplateColumns, collapsed, toggle: () => setCollapsed(!collapsed),
    grip: dock && { width, max, setWidth: setPreferred },
  }
}

/** Measure the space left by the actual app header, including wrapped navigation. */
export function useChatViewport(visible: boolean) {
  const face = useRef<HTMLDivElement>(null)
  const [dockWidth, setDockWidth] = useState(0)
  const [historyFits, setHistoryFits] = useState(false)
  useLayoutEffect(() => {
    const el = face.current
    if (!visible || !el) return
    const viewport = window.visualViewport
    const form = el.querySelector<HTMLElement>("[data-testid=chat-composer]")
    const welcome = form?.parentElement
    // On the first screen the introduction and import options can scroll. Resizing a focused
    // textarea does not make the browser reveal Send, so reveal the whole form inside that scrollbox.
    const reveal = () => {
      if (!form || !welcome || !form.contains(document.activeElement) || welcome.scrollHeight <= welcome.clientHeight) return
      const bounds = welcome.getBoundingClientRect()
      const field = form.getBoundingClientRect()
      if (field.bottom > bounds.bottom - 4) welcome.scrollTop += field.bottom - bounds.bottom + 4
      else if (field.top < bounds.top + 4) welcome.scrollTop += field.top - bounds.top - 4
    }
    const measure = () => {
      const { top, width } = el.getBoundingClientRect()
      const height = viewport?.height ?? window.innerHeight
      const offset = viewport?.offsetTop ?? 0
      const available = Math.max(0, Math.floor(height - Math.max(0, top - offset) - 16))
      el.style.setProperty("--sheet-top", `${offset}px`)
      el.style.setProperty("--sheet-height", `${height}px`)
      el.style.setProperty("--chat-height", `${available}px`)
      el.toggleAttribute("data-short-chat", available < 360)
      reveal()
      const fits = width >= DOCK_MIN && height >= 440
      setDockWidth(fits ? Math.floor(width) : 0)
      const rem = parseFloat(getComputedStyle(document.documentElement).fontSize) || 16
      setHistoryFits(fits && window.innerWidth >= 80 * rem && width >= DOCK_MIN + RAIL)
    }
    measure()
    const observer = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(measure)
    observer?.observe(el)
    const fields = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(reveal)
    if (form && welcome) {
      fields?.observe(form)
      fields?.observe(welcome)
      form.addEventListener("focusin", reveal)
    }
    for (let node: HTMLElement | null = el; node && node !== document.body; node = node.parentElement) {
      for (let before = node.previousElementSibling; before; before = before.previousElementSibling) observer?.observe(before)
    }
    window.addEventListener("resize", measure)
    viewport?.addEventListener("resize", measure)
    viewport?.addEventListener("scroll", measure)
    return () => {
      observer?.disconnect()
      fields?.disconnect()
      form?.removeEventListener("focusin", reveal)
      window.removeEventListener("resize", measure)
      viewport?.removeEventListener("resize", measure)
      viewport?.removeEventListener("scroll", measure)
    }
  }, [visible])
  return { face, wide: dockWidth > 0, dockWidth, historyFits }
}
