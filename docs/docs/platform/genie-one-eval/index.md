---
sidebar_position: 1
description: "Genie One Eval: document map and glossary. Start here."
---

# Genie One Eval

Genie One Eval checks Genie One's answers to a set of questions about your data. You pick a scope (a domain or use case), generate or supply questions, ask Genie One to answer them, grade the answers with rule-based checks first and AI judges when exact checks can't decide, attribute each failure to the layer that owns it (sources, routing, the query, or the answer itself), and get ready-to-apply fixes for each owner.

One evaluation traced end to end: **Scope** → **Benchmark** (questions) → **Ask** (Genie One answers) → **Grade** (checks and diagnosis) → **Recommend** (fixes for each owner) → **Verify** (re-ask after the fix is applied).

The engine runs as a serverless Databricks job. All results are stored in Delta tables. MLflow holds traces of every ask and judge call. The app shows a scorecard, recommendations, and observed paths from question to answer.

## Document map

| Document | What it covers | Read it if you're |
|---|---|---|
| **[Architecture](./architecture.md)** | How a run flows end to end, the components, identity and access, tracing, storage, design reasons | building, reviewing, or debugging the engine |
| **[Module map](./module-map.md)** | Each engine package, what it owns, its I/O boundary, entry points, and main tests | adding a feature to a module or understanding module layout |
| **[Contracts](./contracts.md)** | Versioned data shapes, versioning rules, the CHANGELOG, parity tests, how to change an API safely | changing a data contract or understanding how the engine and app decouple |
| **[Contributing and testing](./contributing-and-testing.md)** | The full check pipeline, test suites and layers, guards, plants, live opt-in tests | writing tests or running the full check suite |
| **Guide** | Installation, setup, permissions, the five-step journey, figures and scoring, how to fix things | setting it up or running an evaluation |
| **[Permissions](./permissions.md)** | Who can do what, which identity does what, every grant, how missing grants are shown | setting up access or troubleshooting permissions |
| **[Runbook](./runbook.md)** | How to start a run, read results, re-run a failed task, turn the feature off | operating Genie One Eval |
| **[MLflow practices](./mlflow-practices.md)** | How evaluation datasets, traces, assessments, prompts, and versions are used | building the engine's MLflow parts |
| **[Chat](./chat.md)** | Interactive runs (live ask), how they're stored and scored | using the chat feature |
| **[Genie One MCP reference](./genie-one-mcp.md)** | The Genie One MCP server, how it authenticates, the calls and response shapes | calling Genie One MCP or connecting it to another client |

## Reading order

**To set it up:** Runbook, then Permissions, then the guide.

**To build on it:** Architecture (the whole thing), Module map (which module), Contracts (what data shape), Contributing and testing (how to test).

**To debug:** Architecture first (which step broke?), then Module map and Contributing and testing (where does it fail?).

**To understand a specific area:** Chat, Permissions, MLflow practices, or Runbook.

## Glossary

| Term | Meaning |
|---|---|
| **Scope** | The domain, schema, or use case a benchmark covers. There's one scope per benchmark, and scopes are independent. |
| **Benchmark** | A set of questions about a scope, each with expectations (facts, reference query, expected sources, expected route). |
| **Question** | One question in a benchmark, with its expected answer, citations, and expected route. A generated question also has a provenance (how it was built) and qualification gates (checks it passed). |
| **Repeat** | One of the times a question is asked in a run (2 by default). With 2 repeats, the engine can detect inconsistency. |
| **Observation** | Everything recorded for one repeat of one question: the answer, citations, progress steps, SQL, result rows, any hand-off, and the trace. |
| **Check** | One test on an observation (e.g., "rows match the reference" or "cited the expected source"). Outcomes: pass, fail, not evaluable, or uncalibrated. |
| **Score** | The outcome of one check on one observation, with evidence and reason. |
| **Miss** | A question where any check fails on any repeat. |
| **Diagnosis** | For each miss: which step of the answer's path broke, the owner, the category, and confidence. |
| **Recommendation** | One action for one owner, with evidence (the questions that would improve if the fix is applied) and a confidence label. |
| **Verified / No effect / Regressed** | Labels after an owner applies a fix and the engine re-asks: it helped, nothing changed, or it made things worse. |
| **Likely / Possible** | Confidence labels before a fix is applied. Likely: an exact check placed the step. Possible: only an uncalibrated AI judge did. |
| **Lever** | A kind of fix the engine can recommend: comment, Page, metric view, domain assignment, skill, workspace instruction, agent configuration, access grant, or Run Auto-Optimize. |
| **Asking group** | The group whose access Genie One uses for the benchmark. The caller chooses which group, and must be a member of it. |
| **Persona** | A role saved for a scope. Genie One answers the same questions with that role's access as well as the main group's. |
| **Persona × domain matrix** | The scorecard by persona (rows) and domain (columns), with a cross-domain row. |
| **Starter personas** | The suggested personas the registry offers from a scope's domains: one per domain, an exec persona, and an outsider. |
| **Scope owner** | A person or group that sees a scope's results unredacted: the question set's listed owners, the domains' technical and business owners (read from the Domains API), admins, and the creator of a generated benchmark. |
| **Run map** | The run's part of the estate (domains, assets, citations, observed path, expected-but-uncited sources). |
| **Estate map** | A wider, bounded view of the scope's domains and assets. |
| **Context layer** | One of the five steps Genie One traverses to answer: Finding the sources (Tables, Metric views, Pages), Routing to the right agent, Querying the data, Answering, and Keeping track (memory). |
| **Missing versus hidden** | Missing context: an asset doesn't exist. Hidden context: the asset exists but the asking group can't read it. |
| **Stale context** | A cited source changed after the baseline run started, or is older than an uncited expected source. |
| **Hand-off** | Genie One passing a question to a Genie Agent (a Conversation API message in the agent's thread). |
| **Setup checklist** | The screen that lists every grant Genie One Eval needs, its status (ok, missing, unknown), and the SQL to fix it. |
| **Context snapshot** | A recorded state of a scope's context (assets and when each last changed), so runs before and after a fix can be compared. |
| **Contract** | A versioned data shape that the engine and app exchange (Question set, Observation, Score, Diagnosis, Recommendation, etc.). |
| **Parity test** | A test verifying that code (Pydantic models, TypeScript types) matches a contract (YAML file). |
