import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { CONTRACTS_DIR, loadContract } from "../../test-support/g1e-contract"

let root: string
beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), "g1e-contract-"))
})
afterEach(() => {
  rmSync(root, { recursive: true, force: true })
})

function contractsWith(files: Record<string, string>): string {
  const contracts = join(root, "contracts")
  for (const [relative, text] of Object.entries(files)) {
    const path = join(contracts, relative)
    mkdirSync(join(path, ".."), { recursive: true })
    writeFileSync(path, text)
  }
  mkdirSync(contracts, { recursive: true })
  return contracts
}

describe("wi_m2_28 the contract loader fails when a contract is missing or broken", () => {
  it("wi_m2_28 throws where the contracts folder is absent, so a suite can't pass by skipping", () => {
    expect(() => loadContract("api/openapi.yaml", join(root, "contracts"))).toThrow(/contract api\/openapi.yaml is missing/)
  })

  it("wi_m2_28 parses a present contract", () => {
    const contracts = contractsWith({ "api/openapi.yaml": "info:\n  version: '1.4'\n" })
    expect(loadContract("api/openapi.yaml", contracts)).toEqual({ info: { version: "1.4" } })
  })

  it("wi_m2_28 throws where the folder is present but the contract is missing", () => {
    const contracts = contractsWith({})
    expect(() => loadContract("api/openapi.yaml", contracts)).toThrow(/contract api\/openapi.yaml is missing/)
  })

  it("wi_m2_28 throws on a malformed contract", () => {
    const contracts = contractsWith({ "api/openapi.yaml": "info: {version: [1.4\n" })
    expect(() => loadContract("api/openapi.yaml", contracts)).toThrow()
  })

  it("wi_m2_28 throws on a contract that isn't a mapping", () => {
    const contracts = contractsWith({ "api/openapi.yaml": "" })
    expect(() => loadContract("api/openapi.yaml", contracts)).toThrow(/doesn't parse to a mapping/)
  })

  it("wi_m2_28 defaults to the repo's contracts/ beside frontend/", () => {
    expect(CONTRACTS_DIR).toBe(resolve(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "contracts"))
  })

  it("wi_m2_28 the real contract loads", () => {
    expect(loadContract("api/openapi.yaml")).not.toBeNull()
  })
})
