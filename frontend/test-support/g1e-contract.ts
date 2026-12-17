/**
 * Contract files for the Genie One Eval parity tests. Outside src/, so the app
 * build doesn't type-check its Node and js-yaml imports.
 *
 * The contracts live in the repository's contracts/ folder, beside frontend/.
 * A missing folder, a missing contract or a malformed one throws, so a suite
 * that reads them fails rather than skips.
 */
import { existsSync, readFileSync, readdirSync } from "node:fs"
import { dirname, join, relative as relativeTo, sep } from "node:path"
import { fileURLToPath } from "node:url"
import { load } from "js-yaml"

export const CONTRACTS_DIR = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "contracts")

/** Every `**\/*.yaml` under `contractsDir`, relative and sorted. Throws when the folder is missing. */
export function contractFiles(contractsDir: string = CONTRACTS_DIR): string[] {
  if (!existsSync(contractsDir)) throw new Error(`the contracts folder ${contractsDir} is missing`)
  const out: string[] = []
  const walk = (dir: string) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name)
      if (entry.isDirectory()) walk(path)
      else if (entry.isFile() && entry.name.endsWith(".yaml")) out.push(relativeTo(contractsDir, path).split(sep).join("/"))
    }
  }
  walk(contractsDir)
  return out.sort()
}

/** The parsed `<contractsDir>/<relative>`. Throws when it is missing or doesn't parse to a mapping. */
export function loadContract<T>(relative: string, contractsDir: string = CONTRACTS_DIR): T {
  const path = join(contractsDir, relative)
  if (!existsSync(path)) throw new Error(`contract ${relative} is missing from ${contractsDir}`)
  const doc = load(readFileSync(path, "utf8"), { filename: path }) as unknown
  if (doc == null || typeof doc !== "object") throw new Error(`contract ${relative} doesn't parse to a mapping`)
  return doc as T
}
