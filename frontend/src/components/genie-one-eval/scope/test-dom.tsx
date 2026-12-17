/** jsdom helpers for W-05's tests, as ReportTab.test.tsx does it: createRoot, act, test IDs. */
import { act } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { expect } from "vitest"
import { ApiError } from "@/lib/api"

let host: HTMLDivElement | null = null
let root: Root | null = null

export function setUp() {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
}

export async function tearDown() {
  const r = root
  if (r) await act(async () => r.unmount())
  host?.remove()
  host = null
  root = null
}

export async function flush() {
  for (let i = 0; i < 5; i++) await act(async () => { await Promise.resolve() })
}

export async function render(ui: ReactNode) {
  await act(async () => root!.render(ui))
  await flush()
}

export const q = (testId: string, from: ParentNode = document) => from.querySelector(`[data-testid="${testId}"]`) as HTMLElement | null
export const qa = (testId: string, from: ParentNode = document) => [...from.querySelectorAll(`[data-testid="${testId}"]`)] as HTMLElement[]
export const text = (testId: string) => q(testId)?.textContent ?? null

export function get(testId: string, from: ParentNode = document): HTMLElement {
  const el = q(testId, from)
  expect(el, testId).not.toBeNull()
  return el!
}

export async function clickEl(el: HTMLElement) {
  await act(async () => { el.dispatchEvent(new MouseEvent("click", { bubbles: true })) })
  await flush()
}

export async function click(testId: string, from: ParentNode = document) {
  await clickEl(get(testId, from))
}

export async function type(testId: string, value: string) {
  const el = get(testId) as HTMLInputElement
  const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!
  await act(async () => {
    setter.call(el, value)
    el.dispatchEvent(new Event("input", { bubbles: true }))
  })
  await flush()
}

export const isDisabled = (testId: string, from: ParentNode = document) => (get(testId, from) as HTMLButtonElement).disabled

/** A promise and its resolver, for replies that arrive late. */
export function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

export const apiError = (status: number, body: unknown = null, message = "server said <b>no</b>") =>
  new ApiError(message, status, null, body)

/** A FastAPI 422: no `code`, so `scopeErrorOf` reads null. */
export const fastApi422 = () => apiError(422, { detail: [{ loc: ["body"], msg: "bad" }] })

/** The quality gate's offline legs run in both themes; the app's dark mode is the `dark` class on `<html>` (useTheme). */
export const THEMES = ["light", "dark"] as const
export type GateTheme = (typeof THEMES)[number]
export const applyTheme = (theme: GateTheme) => document.documentElement.classList.toggle("dark", theme === "dark")

/** AC-WI-UX2-10.2's empty, error and dead-end states: the reason shows, and one next action in the state. */
export function expectDeadEnd(state: HTMLElement | null, reason: string, action: string) {
  expect(state, "the state").not.toBeNull()
  expect(state!.textContent).toContain(reason)
  const actions = [...state!.querySelectorAll<HTMLElement>("button:not(:disabled), a[href]")].map((a) => a.textContent?.trim() ?? "")
  expect(actions).toEqual([action])
}
