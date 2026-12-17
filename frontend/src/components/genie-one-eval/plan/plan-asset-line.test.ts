// A plan row whose asset the scope's resolution doesn't list (a Genie Agent reached only as a route) never
// shows its raw ID as its name. Behaviour only; synthetic refs.
import { describe, expect, it } from "vitest"
import { displayProblems } from "@/lib/genie-one-eval-display"
import { assetLineOf } from "./plan-view"

const AGENT = "0123456789abcdef0123456789abcdef"

describe("lane Q9: a plan row's name", () => {
  it("names an agent ID of unknown kind as a Genie Agent, never by its ID", () => {
    const line = assetLineOf(AGENT, undefined)
    expect(line.name).not.toContain(AGENT)
    expect(displayProblems(`${line.name} ${line.sub}`)).toEqual([])
    expect(line).toEqual(assetLineOf(AGENT, "genie_agent"))
  })

  it("still names a three-part data asset of unknown kind by its last part", () => {
    expect(assetLineOf("main.demo.orders", undefined).name).toBe("orders")
  })
})
