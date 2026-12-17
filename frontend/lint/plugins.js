// The lint tools, resolved from frontend/lint/node_modules: eslint.config.js imports them from here, so the app's own
// install (npm ci in frontend/, and deploy.sh) never needs them. Install with `npm --prefix lint ci`.
export { default as js } from '@eslint/js'
export { default as globals } from 'globals'
export { default as reactHooks } from 'eslint-plugin-react-hooks'
export { default as reactRefresh } from 'eslint-plugin-react-refresh'
export { default as tseslint } from 'typescript-eslint'
export { defineConfig, globalIgnores } from 'eslint/config'
