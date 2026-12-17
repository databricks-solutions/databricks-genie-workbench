# Contracts

Versioned data shapes that the engine and app exchange. The only place two builders meet.

**Repository:** `contracts/` at the repo root (not deployed; never synced to workspace).

**Key rule:** Every file has a version. Any content change bumps the version and requires a CHANGELOG.md entry. Consumers pin major versions in `consumers.yaml`. Parity tests verify code (Pydantic, TypeScript) matches the YAML.

For detailed versioning rules, breaking changes, examples, and how to change an API safely, see [`docs/docs/platform/genie-one-eval/contracts.md`](../docs/docs/platform/genie-one-eval/contracts.md).

## Folder layout

| Folder | What it holds | Enforced by |
|---|---|---|
| `api/` | OpenAPI spec for `/api/genie-one-eval/*` routes | `scripts/guards/contracts_changelog.py` |
| `package/` | Engine data shapes (Question set, Observation, Score, Diagnosis, Recommendation, Persona, Scope, Benchmark item, Job params) | Checked by hand; parity tests verify consistency |
| `serving/` | Contracts with model endpoints (Genie One MCP, decision models, Genie One API) | `scripts/guards/contracts_changelog.py` |
| `uc/` | Unity Catalog table specs (the Delta tables every job reads and writes) | `scripts/guards/contracts_changelog.py` |
| `CHANGELOG.md` | Versioning log (what changed and when) | Guard enforces it's complete (entries never drop) |
| `consumers.yaml` | Which builders use which contracts and their pinned major versions | Informational; not enforced |
| `README.md` | This file | — |

## Versioning rules

- **Every file** has a `version:` field (top-level in UC, serving, package; `info.version` in OpenAPI)
- **Any content change** bumps the version and requires a CHANGELOG.md entry
- **Breaking change** (major bump):
  - Removing or renaming a table, column, route, or response field
  - Changing a field's type or nullability
  - Adding a required request field
  - `scripts/guards/contracts_changelog.py` detects these before commit
- **Added optional/nullable fields** (non-breaking; minor or patch bump)
- **Consumers** pin majors in `consumers.yaml` (e.g., `app-backend: 1`); after a major bump, each consumer re-pins when adapted

## Parity tests

Verify code matches contracts:

- `tests/contract/g1e/` — Pydantic models match `package/*.yaml` schemas; TypeScript types match Pydantic; parity tests for scorecard and graph contracts

Run with `./scripts/test.sh -k contract`.

## Examples

### UC table spec (`uc/genie_one_eval.yaml`)

```yaml
version: 1
owner: ai-engineer
catalog: main
schema: genie_one_eval
tables:
  - name: observations
    kind: table
    comment: One answer per question per repeat
    columns:
      - {name: run_id, type: STRING, nullable: false, comment: Run ID}
      - {name: question_id, type: STRING, nullable: false, comment: Question ID}
      - {name: repeat, type: INT, nullable: false, comment: Repeat number (0-indexed)}
      - {name: observation, type: STRING, nullable: false, comment: Observation JSON}
```

### Package schema (`package/observation.yaml`)

```yaml
version: "1.35"
owner: ai-engineer
consumers: {ai-engineer: 1, app-backend: 1, qa: 1}
schema:
  type: object
  required: [run_id, question_id, repeat, observation]
  properties:
    run_id: {type: string}
    question_id: {type: string}
    repeat: {type: integer}
    observation: {type: string, description: "JSON-encoded Observation"}
examples:
  - run_id: "run-001"
    question_id: "q-1"
    repeat: 0
    observation: '{"status": "completed", "final_answer": "...", ...}'
```

### OpenAPI route (`api/openapi.yaml`)

```yaml
info:
  version: 1.0
  title: Genie One Eval API
paths:
  /api/genie-one-eval/runs:
    post:
      x-auth: app
      requestBody:
        content:
          application/json:
            schema: {$ref: '#/components/schemas/RunRequest'}
      responses:
        '200':
          description: Run started
          content:
            application/json:
              schema: {$ref: '#/components/schemas/RunResponse'}
              example: {run_id: "...", job_run_id: "..."}
```

## CHANGELOG format

```markdown
## <filename> v<version> (YYYY-MM-DD)

Summary of what changed. One or two sentences.

Detailed notes if breaking or complex. References to work items, design docs.

## <filename> v<version-2> (YYYY-MM-DD)

Earlier entry.
```

## consumers.yaml

Maps each contract to the builders that use it and their pinned major versions:

```yaml
package/observation.yaml: {ai-engineer: 1, app-backend: 1, qa: 1}
api/openapi.yaml: {app-frontend: 1, app-backend: 1}
uc/genie_one_eval.yaml: {ai-engineer: 1}
serving/genie_one_mcp.yaml: {ai-engineer: 1}
```

After a major version bump, only builders that have adapted re-pin. The architect updates this file at merge time.
