/**
 * The Personas section's fixtures: the contract's shapes (api 1.74's PersonaSuggestions, PersonaRegistry),
 * with setup steps as `genie_one_eval_personas.probe_setup` returns them. Synthetic names only.
 */
import type { Persona, PersonaRegistry, PersonaSetupStatus, PersonaSuggestions } from "@/types"
import { SCOPE_ID } from "../fixtures-m3"

const GROUP = "genie-eval-finance-revenue-finance"

export const PERSONA_SUGGESTIONS: PersonaSuggestions = {
  scope_id: SCOPE_ID,
  reason: null,
  suggestions: [
    { persona_id: "finance", kind: "domain", name: "Finance", proposed_role_group: GROUP, domains: ["finance"] },
    { persona_id: "exec", kind: "exec", name: "Executive", proposed_role_group: "genie-eval-finance-revenue-exec", domains: ["finance"] },
    { persona_id: "outsider", kind: "outsider", name: "Outsider", proposed_role_group: "genie-eval-finance-revenue-outsider", domains: [] },
  ],
}

export const suggestionsEmpty = (reason: PersonaSuggestions["reason"]): PersonaSuggestions =>
  ({ scope_id: SCOPE_ID, suggestions: [], reason })

/** What a backend before api 1.79 sent with a missing group: SQL that makes a workspace-local group. Never shown. */
export const OLD_CREATE_GROUP_SQL = `CREATE GROUP \`${GROUP}\`;`
export const GRANT_SQL = `GRANT USE CATALOG ON CATALOG \`main\` TO \`${GROUP}\`;\nGRANT USE SCHEMA, SELECT ON SCHEMA \`main\`.\`demo\` TO \`${GROUP}\`;`

/** A role group that doesn't exist (api 1.79): group missing with no SQL (an account group is made in
 * the account console), data grant missing with its SQL, Assume unknown. */
export const SETUP_MISSING: PersonaSetupStatus = {
  status: "missing",
  probed_at: "2026-11-24T09:00:00Z",
  steps: [
    { step: "group", status: "missing", sql: null },
    { step: "assume", status: "unknown", sql: null },
    { step: "data_grant", status: "missing", sql: GRANT_SQL },
  ],
}

/** api 1.79: a group of the persona's name that exists only in this workspace (SCIM WorkspaceGroup): missing, reason
 * workspace_local, no SQL. */
export const SETUP_WORKSPACE_LOCAL: PersonaSetupStatus = {
  ...SETUP_MISSING,
  steps: [
    { step: "group", status: "missing", sql: null, reason: "workspace_local" },
    { step: "assume", status: "unknown", sql: null },
    { step: "data_grant", status: "missing", sql: GRANT_SQL },
  ],
}

export const SETUP_SHARED: PersonaSetupStatus = {
  status: "shared_role",
  probed_at: "2026-11-24T09:00:00Z",
  steps: [
    { step: "group", status: "ok", sql: null },
    { step: "assume", status: "unknown", sql: null },
    { step: "data_grant", status: "ok", sql: null },
  ],
}

/** api 1.76: the assume step as the evaluation job last checked it (uc 1.37), with group and data grant in place. */
export const assumeChecked = (step: { status: "ok" | "missing" | "unknown"; reason?: string | null; sql?: string | null },
  state: PersonaSetupStatus["status"] = step.status === "ok" ? "ok" : step.status): PersonaSetupStatus => ({
  status: state,
  probed_at: "2026-11-24T09:00:00Z",
  steps: [
    { step: "group", status: "ok", sql: null },
    { step: "assume", status: step.status, sql: step.sql ?? null, checked_at: "2026-11-24T08:30:00Z", reason: step.reason ?? null },
    { step: "data_grant", status: "ok", sql: null },
  ],
})

export function persona(overrides: Partial<Persona> = {}): Persona {
  return {
    scope_id: SCOPE_ID, persona_id: "finance", name: "Finance", role_group: GROUP, description: null,
    domains: ["finance"], expect_defaults: {}, setup: SETUP_MISSING, created_by: "<user>", updated_at: "2026-11-24T08:55:00Z",
    ...overrides,
  }
}

export const registry = (...personas: Persona[]): PersonaRegistry => ({ scope_id: SCOPE_ID, personas })
