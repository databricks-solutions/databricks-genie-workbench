# Genie One Eval

Convenience layer for evaluating Genie One with MLflow. Asks questions through Genie One MCP, grades answers with rule-based checks first (row match, citations, freshness, facts), joins gateway logs for cost tracking, and diagnoses which step of the answer's path broke.

## What it does

1. **Ask**: Calls Genie One via the Unity Gateway for each question in a benchmark, collecting answers, citations, and query results.
2. **Grade**: Runs exact checks (row comparison, citation parsing, freshness from UC metadata). When a check can't decide, a decision model votes. If votes disagree, an MLflow judge is called.
3. **Attribute**: Walks the answer's path and finds which step broke (Finding sources? Routing? Querying? Answering?). That step is the diagnosis.
4. **Recommend**: For each diagnosis, drafts ready-to-apply content (comment edits, Pages, metric views, domain assignments, access grants, agent configuration).

All results are stored in Delta tables (`<catalog>.genie_one_eval`). Traces and judges go to MLflow. The app reads from Delta and shows a scorecard, recommendations, and observed paths.

## Package structure

```
packages/genie-one-eval/
  src/genie_one_eval/
    ask.py                 Main asking loop (concurrency, records observations)
    pipeline.py            Orchestrates prepare → ask → grade → publish phases
    targets/               Calls Genie One MCP or API; defines EvalTarget protocol
    datasets/              Loads question sets (YAML, MLflow evaluation datasets)
    scorers/               Exact checks, decision models, AI judges
    rules/                 Diagnosis rule engine
    recommend/             Drafts ready-to-apply content (levers)
    contracts/             Versioned data shapes (Observation, Score, etc.)
    store/                 DDL and read/write to Delta tables
    tracing/               MLflow traces, gateway log joins for cost
    attribution/           Combine repeats, apply diagnosis rules
    report/                Markdown report and cost accounting
    map/                   Run and estate graphs, observed path per observation
    generate/              Scope definition, item generation, qualification
    advisor/               Eval Advisor assistant
    jobs/                  Notebook entry points (run_prepare.py, run_ask.py, run_grade.py, run_publish.py)
  tests/
    unit/                  Offline tests (no Databricks workspace)
    contract/              Parity tests (Pydantic matches contracts YAML)
    fixtures/              Recorded MCP poll sequences for mocking
  databricks.yml           Bundle config for the two serverless jobs
  pyproject.toml           Python dependencies (pins mlflow==3.17.2)
  requirements-job.txt     Transitive pins for serverless job environment
```

## How it's tested

**Offline suites** (no workspace needed):
- `tests/unit/` — module unit tests with injected fakes
- `tests/contract/` — parity tests (Pydantic models match YAML)
- `tests/journey*.py` — full pipeline with recorded (mocked) MCP asks

Run with `./scripts/test.sh -k genie_one_eval` or `./scripts/test.sh packages/genie-one-eval/tests`.

**Live opt-in** (requires workspace):
- `tests/unit/test_task7_trial_live.py` — end-to-end against a real workspace (env-gated, see test for `G1E_TASK7_*` vars)

**Plants** (mutation testing):
- `tests/mutation/` — seed known faults in demo data, run benchmark, verify diagnosis and fix come back (see `tests/mutation/README.md`)

## Documentation

- **[Architecture](https://databricks-solutions.github.io/databricks-genie-workbench/docs/platform/genie-one-eval/architecture)** — how it works end to end
- **[Module map](https://databricks-solutions.github.io/databricks-genie-workbench/docs/platform/genie-one-eval/module-map)** — each module's ownership and I/O boundary
- **[Contracts](https://databricks-solutions.github.io/databricks-genie-workbench/docs/platform/genie-one-eval/contracts)** — versioned data shapes
- **[Contributing and testing](https://databricks-solutions.github.io/databricks-genie-workbench/docs/platform/genie-one-eval/contributing-and-testing)** — test layers, guards, how to write tests
- **[MLflow practices](https://databricks-solutions.github.io/databricks-genie-workbench/docs/platform/genie-one-eval/mlflow-practices)** — how traces and judges are used

## Key design principles

1. **Contracts first, never internal APIs.** Every exchange with the app goes through a versioned contract (YAML file in `contracts/`).
2. **Delta tables, not MLflow for results.** MLflow holds evaluation experiments (traces, judges); Delta holds the app's view of results.
3. **Rules-first diagnosis.** The diagnosis walks the answer's path and applies deterministic rules. No ML classifier overrides the rules.
4. **Ask → trace; don't trace live.** The ask phase records observations. After the run, traces are built and sent to MLflow in one batch.
5. **One DDL, never drop or rename.** Delta tables evolve by adding nullable columns only. Old code runs against new data.
6. **Recommend only, never change.** The engine proposes content but never modifies the workspace.

## Development workflow

```bash
# Install from uv.lock
uv sync --frozen --extra dev --all-packages

# Run offline tests
./scripts/test.sh packages/genie-one-eval/tests

# Or a subset
./scripts/test.sh -k test_ask_concurrency

# Full check (all suites)
./scripts/check.sh
```

For more, see [Contributing and testing](https://databricks-solutions.github.io/databricks-genie-workbench/docs/platform/genie-one-eval/contributing-and-testing).
