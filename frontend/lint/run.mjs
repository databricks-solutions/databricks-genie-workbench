// `npm run lint`: ESLint from frontend/lint, over the frontend. Installs nothing: a missing lint install says how.
import { existsSync } from 'node:fs'
import { spawnSync } from 'node:child_process'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const eslint = join(here, 'node_modules', 'eslint', 'bin', 'eslint.js')
if (!existsSync(eslint)) {
  console.error('The lint tools are not installed. Run: npm --prefix lint ci (from frontend/)')
  process.exit(2)
}
const result = spawnSync(process.execPath, [eslint, '.', ...process.argv.slice(2)], { cwd: join(here, '..'), stdio: 'inherit' })
process.exit(result.status ?? 1)
