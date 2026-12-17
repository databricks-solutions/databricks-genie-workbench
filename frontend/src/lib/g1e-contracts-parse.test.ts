// Every contract under contracts parses with js-yaml, the strictest of our parsers, so a file
// the frontend can't read fails the suite (api/openapi.yaml held merge-conflict markers at 3fc5a4015 that Python's
// loader let through). The markers in the planted copy are built from parts, so this file holds none.
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { CONTRACTS_DIR, contractFiles, loadContract } from "../../test-support/g1e-contract"

const files = contractFiles()

let root: string
beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), "g1e-contracts-"))
})
afterEach(() => {
  rmSync(root, { recursive: true, force: true })
})

describe("every contract parses with js-yaml", () => {
  it("finds the contracts, the api and the package's among them", () => {
    expect(files).toContain("api/openapi.yaml")
    expect(files).toContain("package/mlflow_conventions.yaml")
  })

  for (const relative of files) {
    it(`${relative} parses to a mapping`, () => {
      expect(() => loadContract(relative)).not.toThrow()
    })
  }
})

describe("a planted conflict fails", () => {
  it("a temp copy of api/openapi.yaml with conflict markers doesn't parse", () => {
    const contracts = join(root, "contracts")
    mkdirSync(join(contracts, "api"), { recursive: true })
    const copy = join(contracts, "api", "openapi.yaml")
    copyFileSync(join(CONTRACTS_DIR, "api", "openapi.yaml"), copy)
    const lines = readFileSync(copy, "utf8").split("\n")
    const at = lines.findIndex((line) => line.startsWith("        right: {type: [integer, \"null\"]"))
    expect(at).toBeGreaterThan(0)
    lines.splice(at, 0, `${"<".repeat(7)} HEAD`, lines[at], "=".repeat(7))
    lines.splice(at + 4, 0, `${">".repeat(7)} lane-x`)
    writeFileSync(copy, lines.join("\n"))
    expect(contractFiles(contracts)).toEqual(["api/openapi.yaml"])
    expect(() => loadContract("api/openapi.yaml", contracts)).toThrow()
  })
})
