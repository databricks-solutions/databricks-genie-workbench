// The lint tools live in frontend/lint (its own package and lockfile), out of the app's install.
import { js, globals, reactHooks, reactRefresh, tseslint, defineConfig, globalIgnores } from './lint/plugins.js'

export default defineConfig([
  globalIgnores(['dist', 'lint']),
  {
    files: ['**/*.{ts,tsx}'],
    extends: [
      js.configs.recommended,
      tseslint.configs.recommended,
      reactHooks.configs.flat.recommended,
      reactRefresh.configs.vite,
    ],
    languageOptions: {
      ecmaVersion: 2020,
      globals: globals.browser,
    },
  },
])
