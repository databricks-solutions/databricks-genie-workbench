import { describe, expect, it } from "vitest"
import { chatSessionKey, forgetChatSession, readChatSession, rememberChatSession } from "./session-memory"

const SID = "c".repeat(32)

function store(): Storage & { data: Map<string, string> } {
  const data = new Map<string, string>()
  return {
    data,
    get length() { return data.size },
    clear: () => data.clear(),
    getItem: (k) => data.get(k) ?? null,
    key: (i) => [...data.keys()][i] ?? null,
    removeItem: (k) => { data.delete(k) },
    setItem: (k, v) => { data.set(k, v) },
  }
}

describe("the chat's session, remembered per signed-in user (as the face choice is)", () => {
  it("is kept under a key naming the user, case and spaces aside", () => {
    const s = store()
    rememberChatSession(s, " Alice@Example.com ", SID)

    expect(s.data.get(chatSessionKey("alice@example.com"))).toBe(SID)
    expect(readChatSession(s, "alice@example.com")).toBe(SID)
    expect(readChatSession(s, "bob@example.com")).toBeNull()
  })

  it("only a session id is read back; anything else reads as none", () => {
    const s = store()
    s.setItem(chatSessionKey("alice@example.com"), "not-a-session")

    expect(readChatSession(s, "alice@example.com")).toBeNull()
  })

  it("is forgotten for that user only", () => {
    const s = store()
    rememberChatSession(s, "alice@example.com", SID)
    rememberChatSession(s, "bob@example.com", SID)
    forgetChatSession(s, "alice@example.com")

    expect(readChatSession(s, "alice@example.com")).toBeNull()
    expect(readChatSession(s, "bob@example.com")).toBe(SID)
  })

  it("with no user or no storage, nothing is read or written", () => {
    const s = store()
    rememberChatSession(s, null, SID)

    expect(s.data.size).toBe(0)
    expect(readChatSession(null, "alice@example.com")).toBeNull()
    expect(readChatSession(s, null)).toBeNull()
  })

  it("a storage that throws reads as none and writes nothing", () => {
    const broken = { getItem: () => { throw new Error("denied") }, setItem: () => { throw new Error("full") }, removeItem: () => { throw new Error("denied") } }

    expect(readChatSession(broken, "alice@example.com")).toBeNull()
    expect(() => rememberChatSession(broken, "alice@example.com", SID)).not.toThrow()
    expect(() => forgetChatSession(broken, "alice@example.com")).not.toThrow()
  })
})
