---
sidebar_position: 10
description: "How Genie One Eval uses MLflow 3.17.2: what lives in MLflow and what lives in Delta, experiments, evaluation datasets, the trace contract, evaluation runs, context snapshots, grader prompts, review, and the guard tests."
---

# MLflow practices

| | |
|---|---|
| **Status** | In use: datasets, traces, `evaluate`, context snapshots, the Prompt Registry and MLflow judges (sections 5, 7 and 11). |
| **MLflow version** | 3.17.2, the repo-wide pin (the root and `packages/genie-one-eval/pyproject.toml`). The APIs in the table at the end were checked against that install. A note that says 3.11.1 describes the API as it was first checked. |

This page is the contract for how Genie One Eval uses MLflow. It says which MLflow API each module may call, what each record looks like, and which newer MLflow features aren't adopted yet (section 12).

Auto-Optimize uses MLflow for tracing only. It removed the Prompt Registry because the extra grants broke installs, and a guard test keeps it out. Genie One Eval is different: grading is its core job, so it uses MLflow's evaluation features. It gets its own written contract and its own guard test instead of borrowing Auto-Optimize's.

## 1. What MLflow is for, and what it isn't

**The Delta tables are the system of record.** Every result lives in `<catalog>.genie_one_eval`. The app reads only those tables, through the SQL warehouse.

**MLflow holds the same results in a form people can inspect.** Traces, assessments, evaluation datasets, and evaluation runs go to MLflow so you can:

- open one ask and see its steps, citations, SQL, and verdicts on one screen
- compare 2 runs side by side
- hand a sample to curators for labels
- trace a score back to the dataset version, scorer version, and prompt version that produced it

| Question | Answer |
|---|---|
| Where does the UI read from? | Delta only |
| Where is a score first written? | Both, from the same in-memory result |
| How do the two join? | `trace_id` on each `scores` row; `g1e.run_id`, `g1e.question_id`, `g1e.repeat` tags on each trace |
| What if they disagree? | Delta wins. A parity test fails the build if a code path writes one and not the other |
| What if MLflow is down? | The repeat still records an observation and its Delta scores. The trace is marked missing and can be rebuilt from the observation |

## 2. Experiment layout

One experiment per scope. A scope is the domain or use case a question set covers.

| Item | Value |
|---|---|
| Experiment path | `/Users/<app-sp-application-id>/genie-one-eval/<scope>` by default, from the `experiment_folder` job parameter (M2). Never under `/Shared`: folders there inherit access for all users, and inherited access can't be removed |
| Created by | the `prepare` task, as the job's identity, if it doesn't exist |
| Who can read it | admins and the optional eval group only; see [Permissions](./permissions.md) |
| One MLflow run per | Genie One Eval `run_id` |
| MLflow run name | `g1e-<scope>-<run_id first 8 chars>` |
| Stored on `runs` | `mlflow_experiment_id`, `mlflow_run_id` |
| `<scope>` in these names | The scope key: the scope with `-` written as `_` (`finance-revenue` gives `.../finance_revenue`), for YAML and dataset runs alike, so every version and kind of a scope shares one experiment. A dataset name can't give back the `-`, so the key is the one form both kinds of run can compute (question_set 1.4, mlflow_conventions 1.5). The `g1e.scope` tags and the context snapshot's name use it too. |

Tags on each MLflow run:

| Tag | Value |
|---|---|
| `g1e.run_id` | the Genie One Eval run ID (a UUID) |
| `g1e.scope` | the scope |
| `g1e.question_set_version` | the dataset digest (M2) or the YAML file's SHA-256 (M1) |
| `g1e.dataset_id` | the MLflow dataset ID (M2) |
| `g1e.eval_identity` | the evaluation identity's application ID |
| `g1e.repeats` | number of repeats per question |
| `g1e.scorer_versions` | JSON map of `check_id` to scorer version |
| `g1e.context_snapshot` | the context snapshot's model ID (section 6) |

Question text sits in the experiment as trace inputs. We don't redact it there, because the experiment carries the same restricted access as the Delta tables. Anyone who can read the experiment can already read the `questions` table.

## 3. Evaluation datasets

| Source | Question set |
|---|---|
| YAML | A file in the `question_sets` volume. An importer turns it into a dataset. |
| MLflow evaluation dataset | Backed by a Unity Catalog table, one per benchmark version. |
| Multi-turn | Conversation records; suggested questions seeded from existing conversations. |

### Record shape

| Field | Content | Notes |
|---|---|---|
| `inputs.question` | the question text | |
| `inputs.turns` | ordered user turns | multi-turn only |
| `inputs.question_id` | stable ID from the YAML | key for joins back to Delta |
| `expectations.expected_facts` | list of strings | the name MLflow's built-in judges read |
| `expectations.reference_sql` | string | read by our row-match scorer |
| `expectations.expected_sources` | list of `{kind, ref}` | read by our source scorer |
| `expectations.expected_route` | `{kind, ref}` or null | read by our route scorer |
| `tags.set_kind` | `target` or `must_never_break` | |
| `tags.persona` | persona name | `default` without personas |
| `tags.owner` | owner role for the question | |

`expected_facts` uses MLflow's reserved name on purpose, so `Correctness` and `is_context_sufficient` can read it without a mapping.

### Rules

- **One dataset per scope and set kind**, named `<catalog>.genie_one_eval.dataset_<scope>` for a `target` set and `<catalog>.genie_one_eval.dataset_<scope>__must_never_break` for a `must_never_break` set, with `-` in the scope written as `_`. The two kinds never share a dataset: an import or a pin whose records don't all carry the kind the name implies is refused. In 3.11.1 the Unity Catalog table name is the `name` argument of `mlflow.genai.create_dataset`; `uc_table_name` is deprecated.
- **Linked to the scope's experiment** with `experiment_id` at creation, or `mlflow.genai.datasets.add_dataset_to_experiments` later.
- **Pinned per run.** `prepare` reads the dataset once, records `dataset_id` and `digest` on the MLflow run and on `runs.question_set_version`, and snapshots the records into `questions`. Later tasks read `questions`, not the dataset.
- **Never edited mid-run.** Edits (`merge_records`, `delete_records`) produce a new digest. A run that started on the old digest finishes on it.
- **Dataset tags are not used for state.** The 3.11.1 docstring says `tags` on `create_dataset` aren't supported on Databricks, so we keep `set_kind`, `persona`, and `owner` on each record instead.

```python
import mlflow.genai

suffix = "__must_never_break" if question_set.kind == "must_never_break" else ""
ds = mlflow.genai.create_dataset(
    name=f"{catalog}.genie_one_eval.dataset_{scope}{suffix}",
    experiment_id=experiment_id,
)
ds.merge_records(records_from_yaml(question_set))  # importer in datasets/mlflow_uc.py
pin = {"g1e.dataset_id": ds.dataset_id, "g1e.question_set_version": ds.digest}
```

### Seeding (M3)

`generate_test_cases` exists in 3.11.1, at `mlflow.genai.simulators.generate_test_cases(sessions, *, model)`, not at `mlflow.genai`. It distills test cases from existing session traces. We only have traces for conversations we asked, so it seeds follow-up variants of our own questions. Production conversations leave no question text in the benchmark, so seeding from agent conversation lists suggests topics for a curator to write, never ready-made expectations.

## 4. Tracing contract

One trace per ask: one question, one repeat.

**Traces are built after the fact.** The `ask` task records the Observation first. Then `tracing/build.py` turns the Observation into a trace, using the recorded timestamps. Tracing is never on the call path to Genie One. A tracing failure is logged, recorded on the observation as `trace_status = failed`, and never fails a repeat. `grade` retries any missing trace before it evaluates.

We don't autolog the MCP client. We build every span explicitly, so the tree is the same whichever transport asked the question.

### Span tree

| Span | Type | Inputs | Outputs | Attributes |
|---|---|---|---|---|
| `genie_one.ask` (root) | `CHAIN` | `{question}` | `{final_answer}` | `status`, `latency_ms`, `polls`, `deep_link` |
| `poll.<n>` | `CHAIN` | `{poll_index}` | `{progress_text}` | one per distinct progress step. A step of the ask, not a tool: MLflow's tool-call judges read `TOOL` spans as tools |
| `citations` | `RETRIEVER` | `{question}` | list of `Document` | one document per citation |
| `handoff` | `AGENT` | `{question_as_handed_off}` | `{agent_conversation_id, message_id}` | `agent_id`, `statement_id`; only when a hand-off exists |
| `sql.<item_id>` | `CHAIN` | `{sql}` | `{row_count, rows_hash}` | `source` (`mcp` or `handoff`), `statement_id`. A query item of the ask, not a tool call |
| `genie_one.turn` | `CHAT_MODEL` | `{question}` | `{final_answer, tool_calls}` | `mlflow.chat.tools`: the tools Genie One can call (`GENIE_ONE_TOOLS`, plus any tool a call named). `tool_calls` is `observed`, `partial` or `unknown` |
| `<tool>` | `TOOL` | `{call: {tool_name, service}}` | `{status, latency_ms}` | `source`, `seq`. One per tool Genie One called on its own, in order; no arguments, which the observation doesn't hold |

The span types are MLflow 3.17.2's `mlflow.entities.SpanType` members (`CHAIN`, `TOOL`, `RETRIEVER`, `AGENT`, `CHAT_MODEL`). The right-tool check (`scorers/right_tool.py`) reads the `TOOL` spans against `expected_tool_calls`, and is not evaluable unless `tool_calls` is `observed`.

**Citations as documents.** Each citation becomes an `mlflow.entities.Document`:

| `Document` field | Value |
|---|---|
| `page_content` | the cited text we can read (a table or metric-view description, a Page body when readable), else the citation label |
| `id` | the citation `ref` |
| `metadata.doc_uri` | the citation link |
| `metadata.kind` | `page`, `table`, `metric_view`, `agent`, or `query_result` |
| `metadata.updated_at` | the asset's update time, when known |

`doc_uri` is the metadata key MLflow's trace utilities read for retrieved context. The retrieval judges read the last `RETRIEVER` span, so `citations` is the only retriever span in the tree.

### Trace tags and metadata

| Key | Kind | Value |
|---|---|---|
| `g1e.run_id`, `g1e.question_id`, `g1e.repeat` | tag | join keys back to Delta |
| `g1e.scope`, `g1e.persona`, `g1e.set_kind` | tag | filters in the MLflow UI |
| `g1e.observation_schema_version` | tag | the Observation's `schema_version` |
| `mlflow.trace.session` | metadata | `conversation_id`, for multi-turn conversations |
| `mlflow.modelId` | metadata | the context snapshot's model ID (section 6) |

The session key is `TraceMetadataKey.TRACE_SESSION` in 3.11.1. For single questions we leave it unset, so 2 repeats of one question don't read as one conversation.

### Building a trace from an Observation

`mlflow.start_span_no_context` takes `start_time_ns`, `parent_span`, `tags`, `metadata`, and `experiment_id`, and `LiveSpan.end` takes `end_time_ns`, so recorded timings carry over. A sketch:

```python
import mlflow
from mlflow.entities import Document, SpanType

def build_trace(obs, experiment_id, model_id):
    root = mlflow.start_span_no_context(
        name="genie_one.ask", span_type=SpanType.CHAIN,
        inputs={"question": obs.question}, experiment_id=experiment_id,
        start_time_ns=obs.asked_at_ns,
        tags={"g1e.run_id": obs.run_id, "g1e.question_id": obs.question_id,
              "g1e.repeat": str(obs.repeat)},
        metadata={"mlflow.modelId": model_id},
    )
    cit = mlflow.start_span_no_context(
        name="citations", span_type=SpanType.RETRIEVER, parent_span=root,
        inputs={"question": obs.question}, start_time_ns=obs.asked_at_ns,
    )
    cit.end(outputs=[Document(page_content=c.text or c.label, id=c.ref,
                              metadata={"doc_uri": c.url, "kind": c.kind})
                     for c in obs.citations], end_time_ns=obs.completed_at_ns)
    # poll, handoff, and sql spans follow the same pattern
    root.end(outputs={"final_answer": obs.final_answer}, end_time_ns=obs.completed_at_ns)
    return root.trace_id
```

**Flush before reading back.** Trace export is asynchronous: `mlflow.get_trace(trace_id)` returned nothing right after the spans ended, and worked after `mlflow.flush_trace_async_logging()`. `tracing/build.py` flushes once per batch before `grade` reads traces back, and retries a missing trace a few times before marking it `trace_status = failed`. A spike also confirmed on serverless v4, as the app service principal, that backdated span times are kept and that `mlflow.genai.evaluate` over these recorded traces, with no prediction function, writes assessments onto them.

An experiment accepts a trace whose spans start in the past; the tracing tests check it against recorded fixtures.

## 5. Evaluation

`grade` runs `mlflow.genai.evaluate` once per run, over the recorded traces.

- **No `predict_fn`.** Asking happens in `ask` and must not happen again. In 3.11.1, `data` accepts a DataFrame with a `trace` column, a `list[Trace]`, or a dataset.
- **Expectations come with the data.** We pass a DataFrame with `trace` and `expectations` columns, built from `questions`. (MLflow can also read expectations from trace assessments when no `expectations` column is present; we don't rely on that.)
- **Linked to the context snapshot** with `model_id`, which `evaluate` takes in 3.11.1.
- **The grading cascade is unchanged** ([Architecture](./architecture.md#3-grading)). Scorers run in tier order. A later-tier scorer returns no verdict when an earlier tier already decided.

```python
import mlflow.genai

result = mlflow.genai.evaluate(
    data=traces_df,             # columns: trace, expectations
    scorers=cascade_scorers(config),
    model_id=snapshot_model_id,
)
```

### Comparing an attempt with a published result

Compare MLflow feedback with the same run, question, asker, repeat, turn, trace and check. A trace shows an attempt. It isn't the denominator for a benchmark score. An answer can match the expected rows and still fail a separate source check. Missing required feedback doesn't count as a pass.

`scripts/genie_one_eval_trace_qualification.py` checks this correspondence offline. It doesn't fetch evidence, ask Genie One, grade answers or enable publication. `qualify(snapshot)` expects one complete, successful, published run of single-turn target or must-never-break questions asked as the base group. It needs every repeat and the unredacted question details. It can't establish this chain for other personas or scripted conversations.

1. **Start with the ask.** Keep the run, question, repeat, group identity, conversation ID and response ID independently at ask time. Don't reconstruct them from the final observation. Match each ask to one completed observation and each conversation and response pair to one completed Genie One root in the unified trace table. Neither a timestamp, a requester nor the conversation alone identifies a response.
2. **Check the complete turn.** Supply candidate roots and descendants before deduplication. Follow parent span IDs back to that root and compare tool calls, SQL attempts and hand-offs with the observation. Preserve SQL exactly, including case and whitespace inside literals. An ambiguous root, a pending join, a truncated payload or a missing child leaves the attempt unconfirmed. A later arrival needs a matching updated observation too.
3. **Check the MLflow trace separately.** Use the observation's `trace_id`, not the unified trace ID. Match `mlflow.sourceRun` to the run's MLflow run ID, the `g1e.*` tags to the attempt and the spans to the recorded question, answer and actions. `project_trace` takes an already loaded trace. Keep the SQL statement ID field even when explicitly null for MCP. A hand-off needs matching agent, conversation and message IDs and, for SQL, the same statement ID on the hand-off and query. For each trace-linked score, require one matching feedback assessment with the same trace, source run, check, outcome and scorer version. Check the prompt, hash and verdict where applicable. Personal reviews and expectations don't supply grades. A check skipped by the grading cascade doesn't need invented feedback.
4. **Check the saved result and display.** Compare the per-attempt scores with the combined checks (`repeat = 0`, no trace). Verify the complete committed question and measure rows, then rebuild the publication from its inputs and verification evidence and compare its ID. Match the question-detail response to that revision and policy, including each attempt's trace, answer, checks and reasons. Compare the answer verdict and the all-checks verdict separately.

Supply two independent, top-level snapshot fields: `evaluation_id` captured at grade time for the specific `evaluate` call, and `grader_model` from the grade-time configuration when any trace-linked score is AI-graded. The evaluation ID isn't the MLflow run ID. Never infer either field from feedback, even if all assessments agree. Without the required independent capture the run cannot qualify.

Keep the snapshot in memory. Don't put evidence in arguments, files or logs. The checker reports counts only when the whole chain matches. Otherwise it returns a reason and `null` counts, not zero. A failed correlation doesn't by itself mean Genie One answered incorrectly.

For a [published run](./guide/reference.md#publishing-evaluation-results), use its committed measures for the stated population. Keep the main score, all-question results and held-out results separate. A later personal assessment, benchmark edit or retest doesn't rewrite the original grade. A guide citation or an Advisor response isn't a new assessment.

### Scorers

| Kind | How it's built | Checks | Status |
|---|---|---|---|
| Exact | `@scorer` wrapping the deterministic functions in `scorers/exact.py`, `sources.py`, `freshness.py` | rows, citations, status, freshness | counts as soon as they run |
| Judge | `mlflow.genai.make_judge` with the prompt's registered text, on the gateway route, called by an `@scorer` so we control inputs, the cascade skip and our metadata | groundedness, sufficiency, correctness, reference-wrong; intent and route later | uncalibrated until κ ≥ 0.7 |

**The AI checks** are are `make_judge` judges inside `evaluate`. `grade` runs the cascade twice over the same evidence. The first pass records each AI check's fields and writes its row not evaluable `no_trace`, so the exact checks reach Delta before any MLflow call. `evaluate` then runs each AI check's judge on that repeat's verified trace (`scorers/judges.py`), and the second pass rebuilds the rows from the judges' answers, which are the rows written and linked. A repeat with no verified trace isn't judged and stays `no_trace`; a judge that fails is `grader_error`, or its named cause. Either way the run goes on.

Why not the built-in judges (`RetrievalGroundedness()`, `Correctness()`): in 3.17.2 they still take no `base_url` or headers (neither the scorers nor the judges module names one), so they can't call the gateway route. A built-in with no model reaches the Databricks managed judge, and one with an `openai:/` model goes straight to OpenAI. The way through is `make_judge`, which takes `model`, `base_url` and headers, so the judge is built on the one route function in `scorers/ai.py`. The built-in's own instruction text is re-templated to `make_judge`'s variables (`{{ inputs }}` and the rest) and hash-pinned. One judge departs from a single built-in's text: Correctness (`correctness@6`) holds the facts the way `Correctness` does and the expected answer the way `Equivalence` does, without `Equivalence`'s format clause. No built-in judges both together, and `Equivalence` requires the answer's format to match the expected one, which a Genie One answer never repeats. Section 11 has the guard that refuses the built-ins outside that route. The generate job's question-quality check is a `make_judge` judge too, called directly with no trace. On the classic route (`GENIE_LLM_ROUTE=classic`), which names no model, no judge is built (`judge_needs_gateway`). Every AI check is then not evaluable `grader_error`, and every generated question's quality check is undecidable `completer_error`.

### What every Feedback carries

| Field | Value |
|---|---|
| `name` | the `check_id` |
| `value` | `pass`, `fail`, `not_evaluable`, or `uncalibrated` |
| `rationale` | the template sentence filled with evidence, or the judge's rationale |
| `source` | `CODE` for exact and decision scorers, `LLM_JUDGE` for judges, `HUMAN` for labels |
| `metadata.check_id` | the check |
| `metadata.scorer_version` | the scorer's version |
| `metadata.prompt` | `prompt_id@version`, for judges |
| `metadata.prompt_hash` | SHA-256 of the prompt text |
| `metadata.prompt_uri` | `prompts:/<catalog>.<schema>.<prompt_id>/<n>`, the registry version the judge read, for judges |
| `metadata.verdict` | the judge's own answer (`pass`, `fail`, or a pick), for judges; `value` stays the row's outcome |
| `metadata.probability` | for decision verdicts |

`scores` rows are written from the same `EvaluationResult`, with `trace_id`. The parity test checks that every Feedback has exactly one `scores` row with the same outcome, and the other way round.

## 6. Context snapshots

Answers change when context changes. To compare before and after a fix, each scope's state of context is recorded as an **external LoggedModel**. MLflow's UI then groups evaluation runs by model, so a before-and-after comparison is two LoggedModels side by side.

| Item | Value |
|---|---|
| API | `mlflow.create_external_model(name, params, tags, model_type, experiment_id)` (present in 3.11.1) |
| Name | `g1e-<scope>` |
| `params.context_hash` | SHA-256 over sorted `(asset_fqn, updated_at)` for every asset in scope, plus Page IDs and Genie Agent IDs |
| Other params | `asset_count`, `page_count`, `agent_count` |
| Tags | `g1e.scope`, `g1e.first_run_id` |
| Full manifest | stays in Delta, in the run's `config_json` (params are short strings) |
| When a new one is made | at `prepare`, when the hash differs from the latest snapshot for the scope |
| How runs link | `evaluate(model_id=...)` and `mlflow.modelId` on each trace |

Lookup uses `mlflow.search_logged_models` over the scope's experiment. When filtering by `params.context_hash` in `filter_string` isn't available, the engine lists the scope's models and compares in code.

Verification after a fix (`verify/`) reads the same snapshots: a changed hash is one of the change signals, and the baseline and verify runs sit under two models.

## 7. Prompts

**The registry is the source a run reads; the package holds the seeds.**
- Every prompt is registered in the Unity Catalog prompt registry, in the engine's schema, with `mlflow.genai.register_prompt`. That covers graders, judges' instructions and generators (plan, route, phrase, round trip, quality, repair, drafts).
- Each version is registered once, tagged `g1e_version` and `g1e_sha256`. Unity Catalog refuses a dot in a prompt's tag key, so these two aren't `g1e.` keys like the run, trace and Feedback keys. Only the version's tags are read: MLflow also puts the first pin's tags on the prompt itself and never updates them.
- The Prompt Registry is optional (PR-1, `mlflow_conventions` 1.55). When it's on, a run loads each prompt with `mlflow.genai.load_prompt` by name, at the version the package pins, never by alias. An edit in the registry changes no run until the package names the new version.
- When it's off, or can't be read, the package's pinned text is sent. The pin (its ID, version and SHA-256) is the one source of the text, not a fallback. Every record of it names the pin and the status `off`, and no generate or grade run stops for the registry.
- A registered text whose hash differs from the pin isn't used, and its checks are not evaluable with `prompt_mismatch`. That's the one case that still refuses.

The seeds stay in `packages/genie-one-eval/src/genie_one_eval/scorers/prompts/` and beside their callers, as versioned constants:

```python
from dataclasses import dataclass

@dataclass(frozen=True)
class GraderPrompt:
    id: str        # "groundedness"
    version: int   # 3
    text: str

GROUNDEDNESS_V3 = GraderPrompt("groundedness", 3, "...")
```

- Each assessment records `prompt_id@version` and the SHA-256 of the text.
- A unit test pins each version's hash. Changing the text without a version bump fails the build.
- Changing a version re-opens calibration for that grader.


## 8. Human review and calibration

| Step | MLflow feature (3.11.1) | Our use |
|---|---|---|
| Label schemas | `mlflow.genai.label_schemas.create_label_schema` | one schema per check that needs calibration |
| Sessions | `mlflow.genai.create_labeling_session(name, assigned_users, label_schemas)` | a sampled set of traces per grader, across outcomes (review queues, section 12, aren't adopted yet) |
| Review UI | `mlflow.genai.get_review_app` / `ReviewApp` | curators label in the Review App |
| Agreement | our code | Cohen's κ between grader and curator-confirmed labels only; bar κ ≥ 0.7. Drafted labels never count |
| Alignment | `Judge.align(traces, optimizer)` with an `AlignmentOptimizer` | for `make_judge` graders below the bar |
| Disputes | `mlflow.log_expectation` on the trace, then a dataset update | a curator's correction becomes an expectation in a new dataset version |

Alignment needs care. `Judge.align` and the `AlignmentOptimizer` base exist in 3.11.1, but the bundled optimizers (`mlflow.genai.judges.optimizers`, including MemAlign and SIMBA) fail to import without DSPy, which isn't in the lockfile. DSPy is optional. The default way to tune is to edit the prompt or the structured inputs from the curator labels and bump the prompt version. When automatic alignment is worth it, run it in a separate notebook with DSPy installed, outside the app's and job's lockfiles, and commit the resulting prompt as a new version. Adding DSPy to the lockfile is never required.

**Which workflow is used, and when.** Labels come from labeling sessions today (`review/queue.py`); review queues with label schemas (3.14.0, section 12) would replace them. Drafted labels are imported with `drafted_by: ai` and their evidence, and a curator confirms each one in the queue. Only confirmed labels are written back.

Labels are written back to Delta `scores` with `grader_kind = human`, the same as every other verdict.

## 9. Multi-turn

- `ConversationSimulator` is not used. The engine keeps its own scripted-session driver in `simulate/`, which runs the turns through our target, with the simulated user and the goal check on the gateway seam. `grade` evaluates the resulting traces. MLflow's simulator drives turns outside `evaluate`, but its goal check calls the model outside any seam we can route, and its traces carry none of our run tags.
- Each turn is a trace; `mlflow.trace.session` groups them by `conversation_id`.
- Session judges: the instruction text of `KnowledgeRetention` and `ConversationCompleteness` (under `mlflow.genai.scorers` in 3.17.2), re-templated and run through `make_judge` on the route, so the built-in classes aren't used (SC2 and SC3). They count only after calibration. Other session judges aren't built yet.

## 10. What we don't use, and why

| Feature | Why not |
|---|---|
| Scheduled scorers and production monitoring (`Scorer.register`, `Scorer.start`) | We grade questions we ask, not production traffic. Scheduled re-runs would re-run our job; they don't attach scorers to production traces. The app registers no scorer on any experiment either: Databricks creates a trace-metrics job for each experiment with registered scorers, and grade calls its judges directly. |
| `mlflow.genai.optimize_prompts` | We don't own Genie One's prompts. Our output is context recommendations for owners. |
| Autologging of the MCP client | Tracing must never be on the call path; spans are built explicitly from the Observation. |
| `predict_fn` and `to_predict_fn` | Asking twice would double cost and break repeat semantics. |
| Dataset-level tags | Not supported on Databricks in 3.11.1. Tags live on records. |
| MLflow as the only store | The app's reads, joins, and additive DDL work on Delta. |

## 11. Guard tests

An AST-based guard mirrors Auto-Optimize's `test_no_prompt_registry_runtime.py`. It walks every module under `src/genie_one_eval/`, resolves each `mlflow.*` call and `from mlflow... import`, and fails on anything outside the module's allowlist.

| Module | Allowed MLflow calls |
|---|---|
| `datasets/` | `mlflow.genai.create_dataset`, `get_dataset`, `search_datasets`, `mlflow.genai.datasets.add_dataset_to_experiments`; dataset methods `merge_records`, `delete_records`, `to_df` |
| `tracing/experiment.py` | `mlflow.set_experiment`, `mlflow.get_experiment_by_name`, `mlflow.create_experiment` (the `prepare` task creates the scope's experiment) |
| `tracing/` | `mlflow.start_span_no_context`, `mlflow.start_span`, `mlflow.update_current_trace`, `mlflow.set_trace_tag`, `mlflow.get_trace`, `mlflow.search_traces`, `mlflow.flush_trace_async_logging`; `mlflow.entities` imports |
| `scorers/run.py` | `mlflow.genai.evaluate`, `mlflow.set_experiment`, `mlflow.start_run`, `mlflow.set_tags` |
| `scorers/` (scorer modules) | `mlflow.genai.scorer`, `mlflow.genai.make_judge`, `mlflow.genai.judges.*`; `mlflow.entities` imports. Judges are built only in `scorers/ai.py`, on the one route function |
| `versions/` (context snapshots) | `mlflow.create_external_model`, `mlflow.search_logged_models`, `mlflow.get_logged_model` |
| `review/` | `mlflow.genai.create_labeling_session`, `get_review_app`, `label_schemas.create_label_schema`, `mlflow.log_expectation` |
| `scorers/prompts/registry.py` | `mlflow.genai.register_prompt`, `mlflow.genai.load_prompt`, `mlflow.genai.search_prompts`, and `MlflowClient` for `search_prompt_versions` only |
| `recommend/`, `targets/`, `attribution/`, `store/`, `map/`, `generate/qualify.py` | none (qualify takes the quality judge as a callable) |
| anywhere else | prompt registry calls (`register_prompt`, `load_prompt`, `search_prompts`, `set_prompt_alias`) |

The guard is a lint against accidental drift, not a security boundary. It also refuses four named reflection forms, each with a test: module-registry access (`sys.modules[...]`), format-string field lookup (`string.Formatter().get_field`), `match` patterns on dunder attributes, and `__getattr__` or `__getattribute__` definitions. Any other deliberate reflection, such as names computed at run time, is out of scope.

The model-surface checks (lane U, audit items B1 to B4) are in the same test, over the engine and `backend/` (tests excluded). They refuse: (a) a built-in judge or scorer that calls a model, or `get_all_scorers`, named anywhere, `scorers/ai.py` included (a built-in there has no `base_url` either, and the route builds its judges with `make_judge`); (b) a `make_judge` call with no explicit `model`, a `**` splat, or a `None` model; (c) an `openai:/` model string in a call with no `base_url`; (d) the tool-call built-ins (`ToolCallCorrectness`, `ToolCallEfficiency`, and their conversational and judge forms) anywhere, until tool spans exist. The `mlflow.genai.judges.*` row above admits the built-in judge functions, so check (a) is what keeps them out. `RegexMatch`, `PIIDetection` and `ResponseLength` call no model and are allowed. The lists are pinned to MLflow 3.17.2, and a pin test reads the installed package, so a built-in that a later MLflow adds fails until someone classifies it.

A second check fails if a prompt registry call appears outside `scorers/prompts/registry.py`. The [module map](./module-map.md) lists every module.

## 12. Newer MLflow features, and upgrading

The upgrade to 3.17.2 has landed, so the features below are available. Only the prompt registry is in use today; the rest aren't adopted yet, and the table says what each would replace. Versions are from the MLflow release notes. Section 8 describes labeling sessions, the curator workflow today; review queues replace them when that feature lands.

| Feature | MLflow version | Replaces |
|---|---|---|
| `RegexMatch` scorer | 3.14.0 | hand-written regex checks inside `@scorer` |
| Review queues | 3.14.0 | labeling sessions built per sample |
| `@mlflow.test` | 3.14.0 | ad hoc CI runs of the must-never-break set |
| `scorer_ensemble` | 3.15.2 | our own per-check verdict combiner |
| Unity Catalog model services as judge models | 3.16.0 | judge calls routed through our gateway client |
| System One judges (OpenJev) via `make_judge` | 3.17.0 | `ai_decide` called from `@scorer` |
| Run lineage | 3.17.2 | lineage tags we set by hand (`g1e.dataset_id`, `g1e.context_snapshot`) |
| Prompt registry | 3.11.1 already | no longer waits for the upgrade: prompts are stored in MLflow's registry |

A test maps each row of this table to the APIs it names, so a row added here without a corresponding check fails the test.

### Upgrading MLflow: the procedure

Use this procedure for every MLflow version change, up or down, from 3.17.2. Picking the version and running checks that need a workspace follow a formal process coordinated among the team's service owners.

1. **Agree on the target version first.** The team names the target version and confirms that Auto-Optimize's owners and the core team agree to it.
2. **Move every pin together.** Set the same exact version in the root `pyproject.toml` (`mlflow==`), `packages/genie-space-optimizer/pyproject.toml` and `packages/genie-one-eval/pyproject.toml` (both `mlflow[databricks]==`). Then raise `MIN_MLFLOW` in `backend/tests/test_wi_m3a_01_upgrade_checks.py`, and update the version asserts that name 3.17.2 in related tests and the allowlist's pin test.
3. **Relock and regenerate.** Run `uv lock --upgrade-package mlflow` against `https://pypi.org/simple`. Then regenerate `requirements.txt` and both `requirements-job.txt` files with the commands in the project guide's "Updating a Python dep".
4. **Run the offline checks** (in the table below). Each must pass before the commit.
5. **Stop rule.** If a check passes only after changing engine behaviour, or after changing a run-critical test's expectation, escalate the issue. Never pin back to the old version: an API the new version removed must be fixed in its caller.
6. **Run the checks that need a workspace** (in the table below), recorded by a team member with workspace access.

| Check | How | Where it runs |
|---|---|---|
| One version everywhere, at least the minimum, and it's the one installed | `test_wi_m3a_01_every_mlflow_pin_names_one_version_at_least_3_17_2` reads the three pyprojects, `uv.lock` (`mlflow`, `mlflow-skinny`, `mlflow-tracing`), both `requirements-job.txt` files and `mlflow.__version__` | offline |
| Auto-Optimize's tracing and autolog tests pass | `./scripts/test.sh packages/genie-space-optimizer` | offline |
| A recorded Auto-Optimize trace has the same span names as before | One Auto-Optimize run on dev, before and after; compare the span names of one trace each | live workspace |
| Startup never fails on git-based version tracking | `test_wi_m3a_01_git_version_tracking_guarded`, with the missing-call and present-call cases beside it | offline; the deployed app's startup log is the live check |
| Section 12's APIs, and every API section 13 names, exist with the parameters we use | `test_wi_m3a_01_every_section_12_api_exists_on_the_pinned_version`, `test_wi_m2_27_every_m2_mlflow_api_exists_on_the_pinned_version` | offline |
| The three test suites are green, with the dev extra | `./scripts/test.sh` (never `uv run --frozen pytest` without `--extra dev`) | offline |
| The requirements exports match the lock, and the lock changed only for MLflow | `backend/tests/test_gso_job_requirements.py`; `git diff -- uv.lock` reviewed by hand | offline, then reviewed by hand |
| No litellm anywhere | `backend/tests/test_wi_m3a_01_no_litellm.py` | offline |
| Every locked package comes from the public registry | `test_wi_m3a_01_every_locked_package_comes_from_the_public_registry`; `scripts/preflight.sh` checks the same before a deploy | offline |
| Judge parity and prompt hash pins unchanged; plants, `check.sh` and the leak scan pass | `./scripts/test.sh`, `./scripts/check.sh`, the plant runners for the judge, tracing and dataset files, the leak scan | offline |
| The engine's MLflow behaviours on a real workspace | One Genie One Eval run on dev after the deploy, and an Auto-Optimize smoke (its job builds, with no Auto-Optimize run) | live workspace |

## 13. Tests

All offline, run with `./scripts/test.sh`.

| Test | What it checks |
|---|---|
| Span tree shape | recorded, scrubbed fixtures build the tree in section 4: span names, types, parents, citation documents with `doc_uri` and `kind` |
| Tracing never fails a repeat | a tracing exception leaves the observation and its Delta row intact, with `trace_status = failed` |
| Dataset record schema | importer output matches the record table in section 3; `expected_facts` keeps its reserved name |
| Dataset pin | a run reads the dataset once; a later edit doesn't change its `questions` |
| Assessment and Delta parity | each Feedback maps to exactly one `scores` row with the same outcome, and back |
| Feedback metadata | every Feedback carries `check_id`, `scorer_version`, and, for judges, `prompt` and `prompt_hash` |
| Prompt hash pin | each `GraderPrompt` version's SHA-256 matches its pinned value |
| Context hash | same assets give the same hash; a changed `updated_at` or Page ID changes it |
| Guard allowlist | section 11, AST-based |
| API existence | every MLflow API this page names exists in the pinned version (`hasattr` plus signature checks), so an upgrade or downgrade that removes one fails fast |

## Verified against MLflow 3.17.2

Notes dated before 2026-12-03 were verified on 3.11.1.

Checked on MLflow 3.17.2, the pin, on 2026-12-03 with `hasattr` and `inspect.signature`, read-only. The rows first checked on 3.11.1 were checked again here.

| API | Result |
|---|---|
| `mlflow.genai.evaluate(data, scorers, predict_fn=None, model_id=None)` | present; `data` accepts a DataFrame with `trace`, `list[Trace]`, datasets, `ConversationSimulator` |
| `mlflow.genai.create_dataset(name, experiment_id, tags)` | present; `name` is the UC table name; `uc_table_name` deprecated; tags unsupported on Databricks |
| `get_dataset`, `search_datasets`, `set_dataset_tags`, `datasets.add_dataset_to_experiments` | present |
| `EvaluationDataset.digest`, `merge_records`, `delete_records`, `to_df` | present |
| `mlflow.genai.scorer`, `Scorer.register`, `Scorer.start` | present |
| `mlflow.genai.make_judge`, `judges.is_grounded`, `is_context_sufficient`, `is_context_relevant`, `is_correct`, `is_tool_call_correct`, `meets_guidelines` | present; all take `model=` |
| `Judge.align(traces, optimizer)`, `judges.AlignmentOptimizer` | present; bundled optimizers need DSPy (not installed) |
| `mlflow.genai.scorers.Correctness`, `RetrievalGroundedness`, `RetrievalSufficiency`, `RetrievalRelevance`, `Equivalence`, `ExpectationsGuidelines`, `ToolCallCorrectness`, `KnowledgeRetention`, `ConversationCompleteness` | present |
| `scorers.RegexMatch`, `mlflow.test`, `make_scorer_ensemble` | present (3.14.0, 3.14.0, 3.15.2); not used yet |
| `register_prompt`, `load_prompt`, `set_prompt_alias` | present |
| `create_labeling_session`, `ReviewApp`, `get_review_app`, `label_schemas.create_label_schema` | present |
| `ConversationSimulator(test_cases, max_turns, user_model)` | present; not used (SC3) |
| `simulators.generate_test_cases(sessions, *, model)` | present (not exported at `mlflow.genai`) |
| `discovery.pipeline.discover_issues` | present (not exported at `mlflow.genai` or `mlflow.genai.discovery`) |
| `mlflow.start_span(name, span_type, attributes)`, `start_span_no_context(..., start_time_ns, tags, metadata, experiment_id)`, `LiveSpan.end(outputs, end_time_ns)` | present |
| `SpanType` `CHAIN`, `TOOL`, `RETRIEVER`, `AGENT`, `CHAT_MODEL` | present |
| `mlflow.chat.tools` attribute (`SpanAttributeKey.CHAT_TOOLS`) on a `CHAT_MODEL` span | present; read by `extract_available_tools_from_trace` without the default-model fallback |
| `entities.Document(page_content, metadata, id)` | present; `metadata.doc_uri` read by trace utilities |
| `update_current_trace(tags, metadata, model_id)`; session key `mlflow.trace.session` | present |
| `create_external_model(name, source_run_id, tags, params, model_type, experiment_id)`, `search_logged_models`, `get_logged_model` | present |
| `log_feedback`, `log_expectation`, `set_active_model` | present |
