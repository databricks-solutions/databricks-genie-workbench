/**
 * The five d3 modules the ported map renderer uses, and
 * their type packages, are pinned exactly in package.json, and the lockfile resolves each one
 * to that same version. The human ran the install (commit 410b736ba); this test guards the
 * pins from drifting to a range.
 */
import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import { describe, expect, it } from "vitest"

const frontend = resolve(__dirname, "../../../..")
const pkg = JSON.parse(readFileSync(resolve(frontend, "package.json"), "utf8")) as {
  dependencies: Record<string, string>
  devDependencies: Record<string, string>
}
const lock = JSON.parse(readFileSync(resolve(frontend, "package-lock.json"), "utf8")) as {
  packages: Record<string, { version?: string; dependencies?: Record<string, string>; devDependencies?: Record<string, string> }>
}

const DEPENDENCIES: Record<string, string> = {
  "d3-hierarchy": "3.1.2",
  "d3-zoom": "3.0.0",
  "d3-drag": "3.0.0",
  "d3-selection": "3.0.0",
  "d3-shape": "3.2.0",
}

const DEV_DEPENDENCIES: Record<string, string> = {
  "@types/d3-hierarchy": "3.1.7",
  "@types/d3-zoom": "3.0.8",
  "@types/d3-drag": "3.0.7",
  "@types/d3-selection": "3.0.11",
  "@types/d3-shape": "3.2.0",
}

describe("wi_m3b_08 d3 pins", () => {
  it("wi_m3b_08 pins each d3 module exactly in dependencies", () => {
    for (const [name, version] of Object.entries(DEPENDENCIES)) {
      expect(pkg.dependencies[name], name).toBe(version)
      expect(pkg.devDependencies[name], `${name} is not a devDependency`).toBeUndefined()
    }
  })

  it("wi_m3b_08 pins each d3 type package exactly in devDependencies", () => {
    for (const [name, version] of Object.entries(DEV_DEPENDENCIES)) {
      expect(pkg.devDependencies[name], name).toBe(version)
      expect(pkg.dependencies[name], `${name} is not a runtime dependency`).toBeUndefined()
    }
  })

  it("wi_m3b_08 uses no range on any d3 pin", () => {
    const all = { ...pkg.dependencies, ...pkg.devDependencies }
    for (const name of [...Object.keys(DEPENDENCIES), ...Object.keys(DEV_DEPENDENCIES)]) {
      expect(all[name], name).toMatch(/^\d+\.\d+\.\d+$/)
    }
  })

  it("wi_m3b_08 has the lockfile resolve each pin to the pinned version", () => {
    const root = lock.packages[""]
    for (const [name, version] of Object.entries(DEPENDENCIES)) {
      expect(root.dependencies?.[name], `lock root ${name}`).toBe(version)
      expect(lock.packages[`node_modules/${name}`]?.version, `lock ${name}`).toBe(version)
    }
    for (const [name, version] of Object.entries(DEV_DEPENDENCIES)) {
      expect(root.devDependencies?.[name], `lock root ${name}`).toBe(version)
      expect(lock.packages[`node_modules/${name}`]?.version, `lock ${name}`).toBe(version)
    }
  })
})
