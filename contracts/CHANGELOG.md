# Contracts changelog

One entry per version of each contract file: `## <file> v<version> (<date>)`, then what changed, why, and the request it came from.

## api/openapi.yaml v1 (2026-10-29)
First version: the six M1 routes under `/api/genie-one-eval` (config with grant probes, question sets, list and start runs, run detail, progress), their models and the M1 grant IDs. From design §5.3, permissions.md §2 and §5, ADR-105. Intake, slice 000.

## uc/genie_one_eval.yaml v1 (2026-10-29)
First version: `runs`, `questions`, `observations`, `scores` and the `question_sets` and `raw` volumes. From design §4.3, ADR-010, ADR-105. Intake, slice 000.

## serving/genie_one_mcp.yaml v1 (2026-10-29)
First version: the Genie One MCP wire contract through Unity Gateway, examples from the SPK-06 fixtures. From design §5.6 and §6.1. Intake, slice 000.

## package/question_set.yaml v1 (2026-10-29)
First version: question-set YAML schema, schema_version 1. From design §4.1. Intake, slice 000.

## package/observation.yaml v1 (2026-10-29)
First version: Observation JSON, M1 fields, schema_version 1; M2 fields reserved. From design §4.2 and §6.2. Intake, slice 000.

## package/job_params.yaml v1 (2026-10-29)
First version: the M1 job parameters of `genie-one-eval-runner`. From design §5.2. Intake, slice 000.

## uc/genie_one_eval.yaml v1.1 (2026-10-29)
Additive, no column change: DDL ownership written down. `store/ddl.py::ensure_tables()` owns and evolves every table; the router may only bootstrap `runs` with `CREATE TABLE IF NOT EXISTS` and exactly the v1 columns. `runs.error` also takes the `start` phase. No new privilege. Pins hold at 1.
Request: requests/done/2026-10-29-lead-runs-ddl-owner-and-502.md

## api/openapi.yaml v1.1 (2026-10-29)
Additive: a 502 `Upstream` response (ErrorResponse) on `GET /question-sets`, `GET /runs`, `POST /runs`, `GET /runs/{run_id}` and `GET /runs/{run_id}/progress`, for a failed Databricks call; on `POST /runs` the row is marked failed with `start: <message>`. `GET /config` doesn't return 502. Pins hold at 1.
Request: requests/done/2026-10-29-lead-runs-ddl-owner-and-502.md

## package/observation.yaml v1.1 (2026-10-30)
Additive, no schema change: the citation rules now cover links with no host. `#snippet-<id>` with no host and no path is `snippet`, ref = the ID as written; any other link with no host is `unknown`, ref = URL. Hostless links are checked before path rules. The q13 example gains a snippet citation, as in the SPK-06 fixture. This is what the engine's `classify_url` already does. Pins hold at 1.
Request: requests/done/2026-10-30-qa-observation-snippet-link-rule.md

## api/openapi.yaml v2 (2026-10-30, withdrawn: replaced the same day by the additive version below)
The M2 API set (WI-M2-28, F-057). Nothing from 1.1 is removed or retyped. It's a major bump so every consumer re-pins once for M2.
- New routes, each `x-auth: app`, `x-milestone: M2` and a 501 `NotBuilt` response until the item in `x-filled-by` lands: `GET /runs/{run_id}/questions/{question_id}` (QuestionDetail: both repeats with path, missing, hand-off and scores, plus the diagnosis), `GET /runs/{run_id}/scorecard` (the 6 measures with coverage, misses by layer, cost), `GET /runs/{run_id}/recommendations` (grouped by owner, then lever), `GET /runs/{run_id}/report` (Markdown or null with status), `GET /runs/{run_id}/compare?with=` (deltas; 409 for a different set or version), `GET /recommendations/{recommendation_id}/artifact` (download typed by lever).
- `GET /runs` takes `?question_set_ref`. `RunSummary` gains `set_kind` and `answer_accuracy`. `QuestionSetInfo` gains `source` (volume | dataset), and datasets are listed from Delta.
- `x-grant-ids` entries carry `x-milestone`, and the M2 rows of permissions.md §3 are added.
- The description now gives the access lookup order of the hotfix (d5985306), plus the header-trust rule of ADR-014: `X-Forwarded-Groups` is never read inside Databricks Apps.
Request: .harness/sprints/002/brief.md (Stage 1); qa m1-post-apply.md finding 3.

## uc/genie_one_eval.yaml v2 (2026-10-30, withdrawn: replaced the same day by the additive version below)
Additive, with a major bump so the M2 set moves together. New tables `diagnoses` (key run_id, question_id) and `recommendations` (key recommendation_id), with exactly the design §4.3 columns. `scores.trace_id` STRING is appended as nullable. No v1 column changed, so M1 rows read as they are. The comments say what M2 writes to `runs` (dataset ref and digest, eval_sp, MLflow IDs, cost_json shape, context manifest), where the report file goes (`raw/<run_id>/report.md`), and that `check_id` values are listed in package/diagnosis.yaml.
Request: .harness/sprints/002/brief.md (Stage 1).

## package/observation.yaml v2 (2026-10-30, withdrawn: replaced the same day by the additive version below)
Breaking for readers: M2 writes `schema_version` 2, and readers accept 1 and 2 and raise on anything else. New fields are optional and nullable, so an M1 document parses with them null (AC-WI-M2-28.3; both v1 examples validate under v2): `handoff` (with `status` matched | ambiguous), `gateway` (`join_status`, `reason`, `ambiguous`, `usage_rows`, `audit_turn`, `query_history`), `path` (adds kind `error` for an errored repeat), `missing`, `path_reasons`, `trace_id`, `trace_status`. A v2 example was added.
Request: .harness/sprints/002/brief.md (Stage 1).

## package/job_params.yaml v2 (2026-10-30, withdrawn: replaced the same day by the additive version below)
Breaking: three new required keys, `llm_endpoint`, `experiment_folder` (never under `/Shared`) and `eval_secret_scope`, filled by the router from `G1E_*` settings. The job must declare them before an M2 router calls it (WI-M2-15, human-applied). `eval_identity` adds `eval_sp`. `question_set_ref` may be a dataset name `<catalog>.<schema>.dataset_<scope>`, with `-` in the scope written as `_`.
Request: .harness/sprints/002/brief.md (Stage 1).

## package/diagnosis.yaml v1 (2026-10-30)
First version: the Diagnosis shape (design §6.5) and the shared value lists that the engine and the backend both read: check IDs with tier, step and measure, the 6 measures, categories with step, owner role and layer, owner roles, layers and sub-layers, and ref kinds. `confidence` is the deciding tier (`exact` | `ai`), per AC-WI-M2-09.5.
Request: .harness/sprints/002/brief.md (Stage 1).

## package/recommendation.yaml v1 (2026-10-30)
First version: the Recommendation shape (design §6.7). It covers the M2 label rule (`confidence` Likely | Possible, `verification_status` pending), how `recommendation_id` is derived, the P0 levers with their download media type and extension, actions, and the owner fallback reason codes.
Request: .harness/sprints/002/brief.md (Stage 1).

## api/openapi.yaml v1.2 (2026-10-30)
Replaces the withdrawn v2. The content is the same, but every field added for M2 is optional, so an M1 backend's bodies stay valid and M1 clients read the same responses. `RunSummary.set_kind` and `RunSummary.answer_accuracy` aren't required (absent or null from an M1 backend). `QuestionSetInfo.source` isn't required, and absent means `volume`. Nothing is removed, retyped or newly required in a request, so this is a minor bump and the major pins hold. The six M2 routes are new operations, which is additive.
Request: lead's decision after slice-002 integration round 1 (54 failures); .harness/sprints/002/architect/v2-failures.md.

## uc/genie_one_eval.yaml v1.2 (2026-10-30)
Replaces the withdrawn v2, with the same content: two new tables and the nullable `scores.trace_id`. The change was always additive, so this is a minor bump; M1 rows read as they are.
Request: as above.

## package/observation.yaml v1.2 (2026-10-30)
Replaces the withdrawn v2. `schema_version` stays 1 in M2, because every M2 field (`handoff`, `gateway`, `path`, `missing`, `path_reasons`, `trace_id`, `trace_status`) is optional and nullable. An M1 document parses with them null (AC-WI-M2-28.3). An M1 reader, which ignores unknown keys, still reads an M2 document. The v2 rule that "readers accept 1 and 2" is dropped, and the M2 example now carries `schema_version: 1`.
Request: as above.

## package/job_params.yaml v1.1 (2026-10-30)
Replaces the withdrawn v2. `llm_endpoint`, `experiment_folder` and `eval_secret_scope` are optional, each with default `""` (none). `required` is back to the M1 key set, so the parameters an M1 router sends stay valid. `examples[0]` is that M1 set again. `eval_identity` adds `eval_sp`, and `question_set_ref` may be a dataset name; both are additive. What remains is a deploy-order rule, not a schema break: the router sends the new keys only once the job declares them (WI-M2-15).
Request: as above.

## api/openapi.yaml v1.3 (2026-10-30)
Additive, descriptions plus one grant ID. `RunSummary.answer_accuracy` is filled from the M1 fix WI-M1-19: questions with an evaluable answer check (`rows_match` in M1; `rows_match` or `facts_match` from M2), over those that pass. `citation_match` never counts (ADR-030). `questions_passed` and `questions_evaluable` are described as the outcome over every check, not accuracy. New grant ID `app_sp.reference_data.select` (optional, `x-milestone: M2` for the `/config` row; prepare's preflight records it from M1, ADR-032). Pins hold.
Request: requests/done/2026-10-30-lead-architect-m1-run-findings.md

## uc/genie_one_eval.yaml v1.3 (2026-10-30)
Additive, comment only: `runs.config_json` also carries `preflight.reference_access`, a list of `{question_id, status: ok | no_access | failed, object}` written by `prepare` from the M1 fix WI-M1-20 (ADR-032). No column change. Pins hold.
Request: requests/done/2026-10-30-lead-architect-m1-run-findings.md

## package/question_set.yaml v1.1 (2026-10-30)
Additive: an optional per-question `rows_match: projection | exact`, default `projection` (ADR-034). Existing sets stay valid. A loader older than WI-M1-22 rejects a set that uses the key, so authors add it only once WI-M1-22 lands. Pins hold.
Request: requests/done/2026-10-30-lead-architect-rows-match-and-mcp-probe.md

## uc/genie_one_eval.yaml v1.4 (2026-10-30)
Additive, comment only: `runs.config_json.preflight.genie_one_mcp` `{status, http_status, tools}`, written by `prepare` from the M1 fix WI-M1-23 (ADR-035). Pins hold.
Request: requests/done/2026-10-30-lead-architect-rows-match-and-mcp-probe.md

## api/openapi.yaml v1.4 (2026-10-30)
Additive: `eval_identity.genie_one_mcp.access` drops "always unknown in M1". From WI-M1-24, `GET /config` shows the latest run's recorded probe, or `unknown` before any run. The backend makes no MCP call (ADR-020, ADR-035). No schema change. Pins hold.
Request: requests/done/2026-10-30-lead-architect-rows-match-and-mcp-probe.md

## api/openapi.yaml v1.5 (2026-10-30)
Additive: an optional, nullable `CheckOutcome.object`. It is set only when `reason` is `reference_no_access`, and holds the object the app service principal can't read, exactly as the question set's own `reference_sql` names it. It never comes from the raw error, and never holds a column, value or host. app-backend fills it from the combined repeat-0 score's `evidence_json.object` (ADR-032). Pins hold.
Request: requests/done/2026-10-30-ai-engineer-architect-check-outcome-object.md

## uc/genie_one_eval.yaml v1.5 (2026-10-30)
Additive, comment only: for `rows_match` / `reference_no_access`, `scores.evidence_json` on the repeat-0 row also carries `identity` and `object`, copied by `attribution/combine.py` from the per-repeat rows. The repeat-0 row is the API's source. Pins hold.
Request: requests/done/2026-10-30-ai-engineer-architect-check-outcome-object.md

## api/openapi.yaml v1.6 (2026-10-30)
Additive: `GrantStatus` gains three optional fields. `source` (`config` | `run`, default `config`) says where `status` comes from. `recorded_run_id` and `recorded_at` (nullable) name the run whose record gives the status, and that run's `started_at`, for `source: run` rows. They are null before any run. Rule change: a row with `source: run` never blocks Start. `can_start` and the `POST /runs` 409 count only required `source: config` rows that are `missing`. Before, a recorded Genie One `missing` blocked every run, including the one that would record the fix. `prepare` still probes again and fails the run before any ask, so a run never asks without access (ADR-035 amendment). Also, qa's pins on this file and `uc/genie_one_eval.yaml` move from `1.1` to `1` (qa's pin tests now hold majors). Pins hold.
Request: requests/done/2026-10-30-app-backend-architect-genie-one-start-block.md

## package/diagnosis.yaml v1.1 (2026-10-30)
Additive: a machine-readable `context_sublayer_by_ref_kind` map: `page` → `pages`, `metric_view` → `metric_views`, `table` and `column` → `comments`, `domain` → `domains`. The kind is the text before the first `:` of `asset_ref`. Any other kind, or a null `asset_ref`, gives sublayer null and still counts under `context`. A category whose layer isn't `context` has sublayer null. The rule was already in the file's comment; the map lets `report/layers.py` and the backend's misses by layer read it instead of hard-coding it. No existing key changes. Pins hold.
Request: requests/done/2026-10-30-app-backend-architect-context-sublayer.md

## package/job_params.yaml v1.2 (2026-10-30)
Additive: a top-level `eval_secret_keys: {client_id: client-id, client_secret: client-secret}`. These are the two secret names inside `eval_secret_scope`: a person stores the evaluation service principal's OAuth client ID and secret under them, and every task reads them when the scope is set. A missing or empty key fails `prepare` before any ask, naming the key and never its value. The names are fixed, not job parameters, so the parameter schema and key set don't change. Pins hold.
Request: requests/done/2026-10-30-platform-architect-wi-m2-15-questions.md

## serving/genie_one_mcp.yaml v1.1 (2026-10-30)
Additive: `genie_cancel_response` joins the tool enum. The target calls it once, with its only argument `conversation_id` (as the server's `tools/list` declares it in fixture `fail-bogus-poll.json`), when the 60th poll hasn't finished; the repeat is still recorded as `error` / `timeout`. Best effort: a failed cancel is recorded and changes nothing else. No existing test reads the tool enum exactly (the target's test is a subset check). Pins hold.
Request: the human's SPK-25 decisions (ADR-003 amendment), placed as WI-M2-31 / F-067 in .harness/sprints/002/architect/m2-slice-cut.md

## uc/genie_one_eval.yaml v1.6 (2026-10-30)
Additive, comment only: `runs.config_json` may carry `preflight.genie_one_history` `{status: cleared | not_cleared | skipped, reason, deleted, kept_recent, guard_at}`, written once per run by `prepare` before any ask (ADR-037, WI-M2-29). Counts only: never conversation IDs, titles or content. No DDL change. Pins hold.
Request: the human's SPK-25 decisions (ADR-037), placed as WI-M2-29 / F-065 in .harness/sprints/002/architect/m2-slice-cut.md

## package/diagnosis.yaml v1.2 (2026-10-30)
One value change, plus notes. `facts_match` never passes (ADR-030, the human's option A): it fails with reason `expected_value_missing`, or is not_evaluable with `values_found`, `no_expected_values` or `no_expected_facts`.
- **The addition:** an optional `in_measure` on `check_ids` entries, default true. `facts_match` gets `in_measure: false` (the lead's clarification). Its `measure` stays `answer_accuracy`, but none of its outcomes enter that measure, in the numerator or the denominator. A fail still makes the question a miss. In M2, Answer accuracy is evaluable only through `rows_match`.
- **Why a new key** rather than `measure: null`: I tried `measure: null` first. It turned `backend/tests/test_wi_m2_13_genie_one_eval_m2_routes.py::test_wi_m2_13_value_lists_match_the_contracts` red, and the engine's `test_wi_m2_11_check_and_measure_tables_match_diagnosis_yaml` would follow. Both compare the code's map with `measure`. The pre-push check refuses a red branch, so no single branch could ever have landed that change. With the new key, no test turns red (648 contract and accuracy tests pass), and each consumer adopts it in its own round.
- **`facts_match` step:** `null` becomes `5` (the lead's decision). A facts-only miss is placed at step 5 as `unsupported_claim`, confidence Possible, so it gets a diagnosis and counts in misses by layer (design §6.5; AC-WI-M2-09.6, F-038). No code reads the check map's `step`, so no test turns red.
- **Notes:** `correctness` now runs only when `facts_match` is not_evaluable with `values_found` or `no_expected_values`. The old note said it ran when `facts_match` failed, which this reverses.
- **Consumers** (no red tests; each changes in its own commit):
  - app-backend: compute Answer accuracy from the checks whose `in_measure` isn't false, and rewrite `test_wi_m1_19_facts_match_is_an_answer_check_from_m2` in that commit.
  - ai-engineer: the same in `report/scorecard.py`, updating the two `wi_m2_11` fixture tests that use a facts fail to fail Answer accuracy.
- The `earlier_conversation` check planned as 1.2 for slice 005 becomes 1.3. Pins hold: the major is unchanged, and the key is optional.

Request: the human's slice-003 decision batch (item 1), .harness/plan.md "Open decisions with the human (slice-003)"; the lead's clarification of 2026-10-30 (facts misses stay out of Answer accuracy)

## api/openapi.yaml v1.7 (2026-10-30)
Description only: `RunSummary.answer_accuracy` is `rows_match` only, in M1 and M2, and `facts_match` never enters it (ADR-030, option A, the lead's clarification). No schema change, and no test turns red. The api bump planned as 1.7 for slice 005 (F-068) becomes 1.8. Pins hold.
Request: the lead's clarification of 2026-10-30

## serving/genie_one_api.yaml v1 (2026-10-30)
New: the Genie One API calls history clearing makes (WI-M2-29, ADR-037 Accepted). It pins three calls: the list `GET /api/2.0/genie/one/conversations` (`page_size` 1..100, `page_token` from `next_page_token`, most recently updated first), the single-conversation GET, and the DELETE. Each conversation has `conversation_id`, `title`, `create_time` and `update_time`; times are RFC 3339 UTC with milliseconds. Only those fields are pinned, from the human's scrubbed sample of two GETs on the dev workspace. `title` is never stored, logged or compared. 404 means the preview is off, or the conversation isn't the caller's. The DELETE body and the last page's token are unsampled, so success is any 2xx and the token is marked [confirm]. Consumers ai-engineer and qa; nothing reads it yet, so no test turns red.
Request: the human's slice-003 decision batch (item 3)

## package/diagnosis.yaml v1.3 (2026-10-31)
Rule text only; no key, value list or order changes. The `fix_confidence` rule now pins its two inputs, qa's proposal on both points:
- **Which questions are misses:** a miss is a question with a `diagnoses` row for the run, Benchmark fix included. A failed question that no rule places has no diagnosis and isn't counted. `misses_total` and misses by layer already count the same way.
- **Which field links a recommendation to its misses:** a miss has a Likely recommendation when a Likely recommendation lists it in `expected_effect.question_ids`, never `evidence.question_ids`.

The backend already follows both rules, so it doesn't change. No test turns red now: 1271 contract and scorecard tests pass.
- **The engine changes** (`report/scorecard.py`, F-040, new AC-WI-M2-11.6): `compute_measures` takes the run's diagnoses, and reads `expected_effect`.
- **Tests that change in that same round** (the ld-04 rule):
  - ai-engineer: `test_wi_m2_11_fix_confidence_is_the_share_of_misses_with_a_likely_recommendation`, and the two fixture tests that compare against `EXPECTED`;
  - qa: `tests/contract/g1e/test_wi_m2_13_scorecard_parity.py`, because its `compute_measures` call (line 201) must pass the `diagnoses` rows; otherwise `test_wi_m2_13_engine_scorecard_matches_the_oracle[fix_confidence]` and `test_wi_m2_13_scorecard_equals_report_scorecard[fix_confidence]` turn red.
- **Slice 005:** the `earlier_conversation` check moves to 1.4 (since moved to 1.5: 1.4 went to the facts evidence and label rule, 2026-10-31). Pins hold.

Request: requests/done/2026-10-31-qa-architect-fix-confidence-inputs.md

## serving/genie_one_mcp.yaml v1.2 (2026-10-31)
Comment only: a failed `genie_cancel_response` (an HTTP error, an `isError` result, or no answer within the call timeout) is logged with the run, question and repeat, changes nothing on the observation, and isn't retried, as AC-WI-M2-31.2 says. 1.1's "recorded on the observation" is withdrawn: `package/observation.yaml` 1.2 has no field for it. The repeat is still `error` / `timeout`. No schema change. Pins hold.
Request: requests/done/2026-10-31-qa-architect-cancel-failure-record.md

## package/question_set.yaml v1.2 (2026-10-31)
Comment only, on the dataset name (F-033, AC-WI-M2-04.5): one evaluation dataset per scope and kind. A `target` set keeps `dataset_<scope>`, so every existing name holds. A `must_never_break` set goes to `dataset_<scope>__must_never_break`. The name implies the kind. An import or pin is refused, naming the dataset, when a record's `tags.set_kind` differs from that kind, or when a `target` set's name would end in `__must_never_break`. YAML validation is unchanged. No test turns red: every dataset-name test on the trunk and on `slice-004/ai-engineer` uses a `target` set. Pins hold.
Request: requests/done/2026-10-31-ai-engineer-architect-s004-design-numbers.md (item 2)

## uc/genie_one_eval.yaml v1.7 (2026-10-31)
Comment only: `runs.question_set_ref` may name a `must_never_break` dataset, `<catalog>.<schema>.dataset_<scope>__must_never_break` (question_set 1.2). No DDL change. Pins hold.
`package/job_params.yaml` is not bumped for this: its `question_set_ref` pattern (`dataset_[a-z0-9_]+`) already admits the suffix. Its description picks up the wording at 1.3 (slice 005, with `clear_history`), so the two edits make one bump.
Request: requests/done/2026-10-31-ai-engineer-architect-s004-design-numbers.md (item 2)

## package/diagnosis.yaml v1.4 (2026-10-31)
Additive, two keys:
- `facts_match` gets `evidence.expected_value_missing`: `{missing_values: [string], facts: [string]}`. This is what the engine already writes (`scorers/facts.py`), and what the drawer lists (AC-WI-M2-22.6).
- A top-level `label_rule`: Likely when `confidence` is `exact` and the category isn't `unsupported_claim`, else Possible. That's the frontend's rule, now the contract's. `confidence` stays the tier.
The 1.2 note "confidence Possible" for facts-only misses now reads "confidence exact, labelled Possible". No test turns red: qa's contract suite 571, plus 244 diagnosis, wi_m2_11 and wi_m2_13 tests, pass. `earlier_conversation` (slice 005) moves to 1.5. Pins hold.
Request: requests/done/2026-10-31-app-frontend-architect-facts-evidence-key.md, requests/done/2026-10-31-app-frontend-architect-diagnosis-label.md

## package/observation.yaml v1.3 (2026-10-31)
Comment only, on who writes `path_reasons`. Ask writes it first: `result_set_incomplete` when it leaves an incomplete Genie One result out (design §6.3 step 6). The hand-off read adds its no-access code, and grade adds the path's reasons. Every later writer appends, skipping a code already there, and never replaces or drops one. 1.2's "grade fills … path_reasons" is withdrawn, and the field's description now covers hand-offs and left-out results as well as the path. The code already behaves this way (`contracts/observation.py`, `tracing/handoff.py::_with_reason`). No schema change, and `schema_version` stays 1. No test turns red: qa's pin is a minimum version (`tests/contract/g1e/_contracts.py`). Pins hold.
- **Slice 005:** the `conversation` citation kind (F-066), planned as 1.3, is now 1.4 (2026-11-01, m2-slice-cut.md).
Request: requests/done/2026-10-31-qa-architect-s004-allow-list-wording.md (item 2)

## package/observation.yaml v1.4 (2026-11-01)
Additive: citation kind `conversation`. A workspace link `/one/chat/threads/<id>` with no `#embed-query_` fragment (query string ignored, `<id>` not empty) is an earlier Genie One conversation of the asking identity: kind `conversation`, ref = `<id>`. A link with `#embed-query_<item>` stays `query_result`. Before 1.4 these links were `unknown`. No field, required key or `schema_version` changes; an observation written under 1.3 still validates. From WI-M2-30 (F-066), ADR-037, design §6.2. Pins hold.
- **Red until its consumers change** (qa, in the same round as ai-engineer's F-066):
  - `tests/contract/g1e/test_observation_contract_v1.py::test_citation_kinds_are_the_contract_enum`: qa's `DESIGN_LINKS` still maps the bare thread link to `unknown`.
  - `tests/contract/g1e/test_observation_contract_v1.py::test_engine_parse_citations_matches_qa_on_fixtures`: red only between ai-engineer's `classify_url` change and qa's oracle change, on the run-4e96f719 fixtures whose links flip from `unknown`.
- **Not in the api yet:** `api/openapi.yaml`'s `Citation.kind` gains `conversation` with F-068 (now api 1.9, since 1.8 carries only wording this slice). Until then the backend leaves a `conversation` citation out of the run and question responses, as it does any kind the api doesn't list (`backend/services/genie_one_eval_results.py::_citations`).
Request: .harness/sprints/005/brief.md; m2-slice-cut.md "Contract changes, and the tests that turn red"

## package/diagnosis.yaml v1.5 (2026-11-01)
Additive, two changes:
- **New check `earlier_conversation`** (F-066, WI-M2-30, ADR-037): tier `exact`, step null, measure null, `since: M2`, per repeat, placed after `route_match`. It fails when a repeat cites a `conversation` (observation 1.4) whose ref is no `conversation_id` of this run's observations, and passes otherwise. Evidence on every outcome: `{earlier: [string], in_run: [string]}`. It feeds no measure, places no diagnosis and changes no other check's outcome (AC-WI-M2-30.2, 30.3). The comment above `check_ids` now says what an `evidence` key is, including `any`.
- **`facts_match` evidence wording:** `expected_value_missing.facts` is "[string], the expected facts with a missing value", which is what `scorers/facts.py` writes and design §6.3 "Facts" step 3 says. No key changes.
- **Red until ai-engineer's F-066 adds the check** (2 failed, 2251 passed over `tests/contract/g1e`, `packages/genie-one-eval/tests` and the backend's diagnosis tests, beside observation 1.4's one):
  - `packages/genie-one-eval/tests/unit/test_wi_m2_28_slots.py::test_wi_m2_28_slots_are_the_contract_m2_check_ids_in_order` (the slot list, `scorers/slots.py`);
  - `packages/genie-one-eval/tests/unit/test_wi_m2_11_scorecard.py::test_wi_m2_11_check_and_measure_tables_match_diagnosis_yaml` (`report/scorecard.py` `CHECKS`; m2-slice-cut.md didn't name it).
  Nothing else turns red: the backend and qa read only checks with a measure, and the frontend reads `facts_match`'s keys.
Pins hold.
Request: .harness/sprints/005/brief.md; requests/done/2026-10-31-ai-engineer-architect-facts-evidence-wording.md

## api/openapi.yaml v1.8 (2026-11-01)
Wording only; no schema, route or grant ID changes:
- **`eval_sp.genie_agents.can_view`'s `privilege` is `CAN_RUN`** (was `CAN_VIEW`). A Genie space's permission levels are `CAN_READ`, `CAN_RUN`, `CAN_EDIT` and `CAN_MANAGE`, with no `CAN_VIEW`; "Can View" in the sharing dialog is `CAN_RUN`. The ID stays, because code, the `no_access:` reason code and doc anchors use it. permissions.md §3 and the runbook already say `CAN_RUN`. qa's E-05 confirms the level on the first agent-citing M2 run.
- **`getRunReport`:** `report` and `report_ref` are also null for a finished run (succeeded, partial, failed or cancelled) whose report wasn't written. `status` tells the two apart, as the ux-spec's "Finished, no report" state reads it.
- **No test turns red:** no code or test reads the grant's `privilege`, and the frontend mirror tests (291) and the backend and qa contract tests pass.
- **Renumbered:** F-068's API fields, planned in m2-slice-cut.md as part of 1.8 (`conversation` in `Citation.kind`, `StartRunRequest.clear_history`, `deep_links_expired`, grant ID `eval_identity.genie_one_api.preview`), are now **1.9**. They turn the backend and frontend mirror tests red, so they land with F-068's consumers, and F-068 starts only once F-051, F-065 and F-066 pass. 1.8 lands alone, green. Pins hold.
Request: requests/done/2026-10-31-qa-architect-s004-report-tab-state.md; requests/done/2026-11-01-architect-qa-s004-wording-answers.md (the agent grant); .harness/sprints/005/brief.md

## package/job_params.yaml v1.3 (2026-11-01)
Additive: optional `clear_history`, enum `"true"` | `"false"`, default `"true"` (F-065, WI-M2-29, ADR-037, design §6.1a). `"true"` makes `prepare` clear the evaluation identity's own Genie One conversations before any ask, and a failure to clear fails the run before any ask. `"false"` opts the run out: nothing is cleared, and `preflight.genie_one_history` is `{status: skipped, reason: opted_out}` (uc 1.6). Absent means `"true"`. Same deploy-order rule as 1.1: the router sends the key only once the job declares it (the M2 window, with F-044); before that, the app answers an opt-out with 409. `required` doesn't change, so an M1 or M2 router's parameters stay valid. Also the `question_set_ref` description names the `__must_never_break` dataset (question_set 1.2, uc 1.7's note). Pins hold.
- **Red until its consumers change** (full `./scripts/test.sh`: 8 failed, 6981 passed; 3 are observation 1.4's and diagnosis 1.5's). They land in one round with ai-engineer's F-065 and app-backend's mirror change:
  - app-backend: `backend/tests/test_wi_m1_13_genie_one_eval_router.py::test_wi_m1_13_run_now_keys_are_exactly_the_job_params_contract`
  - ai-engineer: `packages/genie-one-eval/tests/unit/test_wi_m1_08_job_phases.py::test_wi_m1_08_job_params_contract_example_parses_and_tasks_have_notebooks` and `::test_wi_m1_08_job_params_keys_and_defaults_match_the_contract` (`jobs/params.py` reads `clear_history`)
  - qa: `tests/contract/g1e/test_job_params_contract_v1.py::test_m1_parameter_set_is_closed` and `::test_jobs_read_every_declared_parameter` (the second goes green with ai-engineer's F-065; the first needs qa's closed set to add the key). m2-slice-cut.md named only app-backend's.
Request: m2-slice-cut.md "Contract changes, and the tests that turn red"; the lead's answer to Q-01 (2026-11-01)

## uc/genie_one_eval.yaml v1.8 (2026-11-01)
Comment only, on `runs.config_json`: `context_snapshot` is the context snapshot's LoggedModel ID. `prepare` writes it beside `context_manifest` and `context_hash`. The later tasks read it for the trace's `mlflow.modelId` (AC-WI-M2-23.3) and `mlflow.genai.evaluate`'s `model_id` (AC-WI-M2-24.1), since the engine's allowlist has no `mlflow.get_run` to read the run tag back. It is absent when the snapshot was skipped, and `mlflow_errors` then says why. `grade` appends `grade.evaluate: <exception class>` and `grade.feedback_missing: <count>` to `mlflow_errors`. No DDL change, and no test turns red (readers ignore unknown keys). Pins hold.
Request: requests/done/2026-11-01-ai-engineer-architect-s005-context-snapshot-key.md

## package/observation.yaml v1.5 (2026-11-01)
Comment only, two rulings for slice 005. No field, enum or `schema_version` changes. Pins hold.
- **An empty `#embed-query_`:** `/one/chat/threads/<id>#embed-query_` with no item ID is `unknown`, ref = the URL. It is a query-result link with no item, so it is never `query_result` (no ref to give) and never `conversation` (it names a query, not a conversation). This fails closed. qa's oracle (`tests/contract/g1e/_contracts.py` on `slice-005/qa`) already classifies it this way.
- **`path_reasons` is an open list, not an enum** (the schema has always been `items: {type: string}`, and so is api's `path_reasons`). A new code is a design §6.4 line, not a contract change. The comment now names the path builder's `lineage_unread` (F-050, WI-M2-21): the lineage of a statement the answer ran isn't read completely, and the read wasn't refused. A refusal stays `no_access:app_sp.system_table_lineage.select`.
- **No test turns red:** no test reads the comment, and the kind enum is 1.4's. `observation` 1.4's red test list stands unchanged.
Request: the lead's slice-005 rulings (2026-11-01): ai-engineer's F-050 `lineage_unread`, qa's open edge from observation 1.4

## uc/genie_one_eval.yaml v1.9 (2026-11-01)
Comment and `freshness` text only; no DDL change. Pins hold.
- **`preflight.genie_one_history` gains two keys** (the human's F-065 condition 2; the history lane's Q-1):
  - `principal`: the `user_name` that `current_user.me()` returns with the clearing credentials, an application ID for a service principal. It is read before any list or delete in both identity modes (before, only `eval_sp` called it). It is null only for `skipped`, or when that read fails or gives no `user_name`, which is `not_cleared` / `forbidden` with nothing deleted. So no delete happens without a recorded identity. The list API returns only the caller's conversations, so `principal` is whose conversations were deleted, and qa compares it with the identity the human approved.
  - `blocking_run_ids`: the `run_id` of every running run that blocked this one (AC-WI-M2-29.4, "names that run"). It is non-empty only for `run_in_progress`, else `[]`.
- **A re-run replaces the run's rows** in `diagnoses` and `recommendations`, and in `scores` for check `recommendation`. It is one MERGE that upserts by key and deletes this run's rows the task no longer produces (ADR-108). Before, a re-run overwrote by key and left stale rows that still counted as misses.
- **Red until consumers change:** none from this file (no test reads these comments). ADR-108's code change turns ai-engineer's own "no DELETE" pins red in the same commit that makes it, so it stays inside ai-engineer's branch: `test_wi_m1_07_store.py` and `test_wi_m2_28_ddl.py` (`DESTRUCTIVE`). New feature steps: F-065 AC-WI-M2-29.7 and F-038 AC-WI-M2-09.7.
Request: .harness/human/2026-11-01-f065-history-clearing-approval.md (condition 2); the history lane's report Q-1 (`slice-005/ai-engineer--history`); ai-engineer's Q-02 (ADR-108)

## package/diagnosis.yaml v1.6 (2026-11-01)
Note only, on `earlier_conversation`; no key, list or order change. Pins hold.
- It fails with reason `earlier_conversation_cited` when a repeat cites a conversation that isn't one of this run's, whatever the repeat's status.
- Otherwise it passes only for a `completed` repeat. An `error` repeat is not_evaluable `repeat_error`, and a `failed` or `incomplete` one is not_evaluable `repeat_not_completed`, because its citations may be missing. 1.5's "pass otherwise" is withdrawn. This is the history lane's reading (the invariant: an unfinished repeat certifies nothing), and it is confirmed here.
- **Red until consumers change:** none (no test reads the note). New feature step: F-066 AC-WI-M2-30.5.
Request: the history lane's report (`slice-005/ai-engineer--history` eea8c18e), DECISIONS "earlier_conversation"

## package/observation.yaml v1.6 (2026-11-01)
Additive: optional, nullable `error_at` (date-time). For status `error`, it's the UTC time ask recorded the error; for a timeout, that's when the last poll returned. It is null for every other status, and absent on observations written before 1.6. Before this, an errored repeat had no recorded end (`completed_at` null), so its trace could never be built. Every timeout got `trace_status: failed`, its rows got no Feedback and counted in `grade.feedback_missing` on every grade, and grade retried it for ever. A recorded time fixes that without making one up.
- **The trace builder** ends an errored repeat's trace at `error_at` when `completed_at` is null.
- **An observation with neither time** (an errored repeat from before 1.6) can't be built. Its `failed` is final: grade doesn't retry it, and its rows still count in `grade.feedback_missing`, so the gap stays visible. It doesn't keep the run wanting a trace (the trace lane's `needs_trace`).
- The q05 example gains `error_at`. `schema_version` stays 1, readers ignore unknown keys, and no required key changes.
- **Red until consumers change:** none. No test compares the field set (the engine's model ignores extra keys), and the full suite gives the same 8 failures as before. New feature step: F-052 AC-WI-M2-23.6.
- **Consumers:** ai-engineer writes it (ask, in `targets/`) and reads it (`tracing/build.py`, grade's retry rule). app-backend and qa read nothing new. Pins hold.
Request: the trace lane's report Q1 (`slice-005/ai-engineer--trace` a4a7cce3), through the lead

## serving/genie_one_api.yaml v1.1 (2026-11-01)
Additive and normative, on the list call. No path, field or type changes. The version moves to `MAJOR.MINOR` like the other files. Pins hold at 1.
- **The last page:** `next_page_token` is absent. The API reference says it "appears only when another page is available", which settles v1's "[confirm which on the first live run]". A present token must be a non-empty string; `""` or a non-string is an error.
- **The empty page:** a 200 with no `conversations` key and no `next_page_token` is a page with no conversations. Databricks REST APIs leave an empty repeated field out (proto3 JSON). The docs are silent, and the sibling Genie space list in databricks-sdk 0.117.0 drops the key when empty (qa's E-21). On the first page this is an identity with no history: `cleared`, `deleted` 0. Before, the history lane read it as `error`, so a fresh `eval_sp`'s first run, F-046's pilot, would have stopped before any ask.
- **Still fail closed** (`not_cleared` / `error`, the run stops):
  - no `conversations` key with a `next_page_token`;
  - `conversations` present but not a list, `null` included;
  - an item without `conversation_id` or `update_time`;
  - a duplicate `conversation_id` across pages;
  - a repeated `page_token`;
  - more than 1000 pages;
  - a body that isn't a JSON object.
  If an empty-looking page ever hid real history, `earlier_conversation` would still flag the answers that cite it.
- **A new example** for the empty page, marked unsampled.
- **Red until consumers change:** none on the trunk or on my branch (no test reads this file yet). On `slice-005/ai-engineer--history`, any test that pins `{}` as `error` changes in the same commit as the code.
- **Owner tests for the history lane** (F-065, AC-WI-M2-29.3, names containing `wi_m2_29`):
  - `test_wi_m2_29_a_200_with_no_conversations_key_and_no_token_is_an_empty_page`: cleared with `deleted` 0, on the first page and on a later page;
  - `test_wi_m2_29_no_conversations_key_with_a_next_page_token_is_an_error`;
  - `test_wi_m2_29_an_empty_or_non_string_next_page_token_is_an_error`.
  Each is shown to fail on a planted reading.
- **Consumers:** ai-engineer (`targets/genie_one_api.py`, `history.py`) and qa (E-21).
Request: qa's E-21 evidence (`slice-005/qa` f76d5a7c, test-plan "E-21, what was checked"), through the lead

## package/mlflow_conventions.yaml v1 (2026-11-01)
New: the one contract for every MLflow name Genie One Eval writes or reads (ADR-109). It covers:
- run tags, trace tags and metadata, span names and types, the citation `Document`;
- Feedback name, values, sources and `g1e.*` metadata, and the expectation names;
- dataset and LoggedModel names, the prompt IDs and how a prompt version is linked;
- the `search_traces` filter forms that must work on 3.11.1;
- the MLflow call allowlist, which moves here from `test_wi_m2_27`;
- `not_used`, with the ADR for each.

Within R-33, ADR-006, ADR-010, ADR-027 and ADR-028: MLflow 3.11.1, no Prompt Registry in the run path, no DSPy alignment.

New against the trace lane (a4a7cce3):
- trace tags `g1e.target`, `g1e.status` and `g1e.agent.<agent_id>`;
- trace metadata `mlflow.sourceRun` and `mlflow.trace.user`;
- the root span is ERROR on an errored or failed repeat;
- Feedback metadata moves under `g1e.`, and gains `g1e.reason` and `g1e.grader_model`;
- run tags `g1e.target` and `g1e.prompts`.

The code mirror is F-070 (WI-M2-34, new, slice 005). F-052 AC-WI-M2-23.3 and F-053 AC-WI-M2-24.3 and 24.5 now point here. Neither feature has passed.
- **Red until consumers change:** none. No test reads the file yet. F-070's commit adds the mirror test and moves `test_wi_m2_27`'s source.
- **Consumers:** ai-engineer and qa. app-backend and app-frontend read Delta only.
Request: the human's request of 2026-11-01 through the lead (MLflow GenAI features, one convention), with the lead's correction (R-33); design note `.harness/sprints/005/architect/mlflow-conventions.md`

## package/recommendation.yaml v1.1 (2026-11-01)
Additive, for AI-drafted recommendation text (ADR-110, the human's F-049 decision). The version moves to `MAJOR.MINOR`. Pins hold at 1.
- **`benchmark_corpus`:** the one list of secrets per run, built by `recommend/corpus.py`. It holds question texts, expected facts and their headline values, reference and result-sample cells, and answer sentences. A corpus that can't be built refuses every text of the run.
- **`draft_brief`:** the only input to `scorers.ai.draft_text()`, built only by `recommend/brief.py`. It is a closed, allow-listed set of fields: lever, action, target and kind, the target's current text, category, step, schema and column names, and key terms. A new field is a version bump.
- **`gate`:** one exact check in `recommend/firewall.py`, for every text bound for Genie One's context or Genie One:
  - folded whole tokens and canonical numbers, no similarity score, no per-source rule;
  - `is_benchmark_leak` is no longer called;
  - **the ruling:** the gate checks the finished text minus the owner's current text carried over unchanged. A corpus value is never added, even one the current text already holds;
  - `benchmark_fix` and `auto_optimize_seeds` are not gated and not drafted, because their subject is the benchmark. This point goes back to the human.
- **`draft_reasons`,** and an optional `evidence.draft` `{status, reason, prompt}`: the template is the floor, and the record says why no draft shipped.
- **Red until consumers change:** none. No test reads the new blocks, and `evidence.draft` is optional (the full suite gives the same 8 as before, and the frontend 1213 passed). F-049's new steps AC-WI-M2-20.6 to 20.10 are slice 006. F-039 AC-WI-M2-10.3 is unchanged for slice 005, plus a pointer to them.
- **Consumers:** ai-engineer (builds it in slice 006), qa (planted faults a, b and c), app-backend (may show `evidence.draft`; no change needed).
Request: the human's F-049 decision, 2026-11-01 (scratch/lead/human-f049-decision.md; for `.harness/human/`)

## package/recommendation.yaml v1.2 (2026-11-01)
Rule text only: `gate.identifiers`. An identifier copied unchanged from the target's metadata is one token, compared whole against the corpus:
- what counts: the `target_ref`'s ref, a Page, agent or domain ID, a catalog, schema, table or column name;
- in templates, it's an identifier slot; in drafts, any occurrence of one of the brief's `target_ref` or `schema_names` values;
- digit runs inside it are never read as numbers, so a Page ID ending `000000000101` passes beside a sampled `101` or `0`;
- it is refused only when the full identifier equals a corpus entry;
- every number outside identifier spans is checked as before, so an engine-added number beside an ID is still refused.

This follows ADR-110's ruling: the gate checks what the engine adds, and a copied identifier isn't added.
- **For slice 005, F-039:** the owner test is `test_wi_m2_10_a_metadata_identifier_is_compared_whole`, and the plant `test_wi_m2_10_an_engine_added_number_beside_an_identifier_is_refused`.
- **For slice 006, F-049:** `test_wi_m2_20_a_draft_number_beside_an_identifier_is_refused`.
- **Red until consumers change:** none (no test reads the rule). ai-engineer's 2a60169b compares digit runs inside identifiers; that is stricter, and it changes on its own branch. Pins hold.
Request: the lead's ruling request on `slice-005/ai-engineer` 2a60169b (2026-11-01)

## package/recommendation.yaml v1.3 (2026-11-01)
Additive, the human's ruling (`.harness/human/2026-11-01-adr110-gate-by-destination.md`): every text bound for Genie's context, for Genie One or for an asset owner goes through the gate. Text for benchmark owners may carry benchmark content, and none of it is ever AI-drafted.
- **`levers[].destination`,** set by lever type: comment, page and domain go to `genie_context`; access to `asset_owner`; benchmark_fix and auto_optimize_seeds to `benchmark_owner`.
- **A closed `destinations` list:** `genie_context`, `genie_one` (the re-ask prompt), `asset_owner` and `benchmark_owner`. No destination, or an unknown one, is gated. A new destination is a contract bump. A future source, such as PRD-F2.3's drafted questions, is gated until a bump gives it one.
- **`benchmark_owner`** is the only ungated destination, and only when `owner_role` is in its `owner_roles` (`question_set_author`, `agent_author`). It is never drafted, applied to context or sent to Genie One.
- 1.1's `gate.not_applied` exception is removed, and `gate.applies_to` restated.
- **What ships doesn't change:** the access lever's grant text is now gated, and holds no benchmark content.
- **Red until consumers change:** none (full suite: the same 8). F-049 gains AC-WI-M2-20.11 with qa's plant (d), and AC-20.8 is restated. F-039's pointer doesn't change. Pins hold.
Request: the human's ruling, 2026-11-01 (through the lead)

## package/mlflow_conventions.yaml v1.1 (2026-11-01)
Additive: `draft_trace`, one trace per AI draft attempt (ADR-110, F-049):
- spans: a `recommend.draft` CHAIN root, with `draft_text` (CHAT_MODEL, inputs = the brief) and `gate` (GUARDRAIL, outputs never hold the matched entry);
- tags: `g1e.run_id`, `scope`, `recommendation_id`, `lever`, `draft_status`, `draft_reason`, `prompt` and `grader_model`;
- metadata: `mlflow.sourceRun` and `mlflow.modelId`.

It is built by `tracing/draft.py`, so `recommend/` still makes no MLflow call. Prompt ID `draft_text` joins `prompts.ids`. No test reads the file yet. Pins hold.
Request: as above

## package/mlflow_conventions.yaml v1.2 (2026-11-01)
The allowlist rows for the lead's two decisions past the cap: trace review r2 and W-08 part 2 r2. One wrapper starts spans and sets tags, and one function retires traces. Pins hold at 1.
- **`tracing/emit.py: [start_span_no_context, set_tags]`:** the one site of MLflow's span-starting and tagging API. That includes run tags: `scorers/run.py` calls `emit.set_run_tags`.
- **Narrowed rows:** `tracing/` loses `start_span_no_context`, `start_span`, `update_current_trace` and `set_trace_tag`, and keeps `get_trace`, `search_traces`, `flush_trace_async_logging` and `entities.*`. `scorers/run.py` loses `set_tags`.
- **`tracing/build.py: [MlflowClient]`:** used only by `replace_trace`, which calls `delete_traces` on the run's own stale trace, by ID, after the one owner check. That check requires the trace's run, question and repeat tags to equal the observation's. So each repeat keeps one trace. A row can't name a function, so the guard kit holds `replace_trace` as the only retiring site.
- **Names:** span names and tag and metadata keys are closed enums, the mirror's `SpanName` and `TagKey` members. `tracing/emit.py` raises on anything else before MLflow is called.
- **Minor, though two rows narrow:** no test reads this block yet, and the engine on `slice-005/ai-engineer` (32ca4c2e) already makes exactly these calls, which its local `test_wi_m2_27` rows hold.
- **Red until consumers change:** none. The trunk's suite run against this branch's contracts (trunk 5461bf70) gives 7 failed, 7214 passed, 35 skipped. All 7 come from earlier bumps (job_params 1.3, observation 1.4, diagnosis 1.5) and go green with the history round. The 8th from those lists, app-backend's `test_wi_m1_13_run_now_keys_are_exactly_the_job_params_contract`, already passes on the trunk:
  - `packages/genie-one-eval/tests/unit/test_wi_m1_08_job_phases.py::test_wi_m1_08_job_params_contract_example_parses_and_tasks_have_notebooks`
  - `packages/genie-one-eval/tests/unit/test_wi_m1_08_job_phases.py::test_wi_m1_08_job_params_keys_and_defaults_match_the_contract`
  - `packages/genie-one-eval/tests/unit/test_wi_m2_11_scorecard.py::test_wi_m2_11_check_and_measure_tables_match_diagnosis_yaml`
  - `packages/genie-one-eval/tests/unit/test_wi_m2_28_slots.py::test_wi_m2_28_slots_are_the_contract_m2_check_ids_in_order`
  - `tests/contract/g1e/test_job_params_contract_v1.py::test_m1_parameter_set_is_closed`
  - `tests/contract/g1e/test_job_params_contract_v1.py::test_jobs_read_every_declared_parameter`
  - `tests/contract/g1e/test_observation_contract_v1.py::test_citation_kinds_are_the_contract_enum`
- **What this turns green:** with ai-engineer's held F-070 part 2 patch (`pending-f070-conventions.patch`), `test_wi_m2_27` reads these rows from the contract. Against 1.1 that patch would refuse `tracing/emit.py` (no row). It would also let `set_tags` in `scorers/run.py` and `start_span_no_context` in `tracing/build.py` through, when both must fail.
- **Consumers:** ai-engineer (the mirror, `test_wi_m2_27`) and qa (rows T-1 to T-4, W-4).
Request: requests/done/2026-11-01-ai-engineer-architect-conventions-emit-row.md

## uc/genie_one_eval.yaml v1.10 (2026-11-01)
Comment only, on `runs.config_json.mlflow_errors`. No DDL change. Pins hold.
- **Order:** grade writes every Delta score and its status before any MLflow call. All its MLflow work (load, resync, retire, evaluate, Feedback) runs behind one boundary. That boundary records `<step>: <exception class>` and never changes a score or status (the lead's W-08 part 2 r2 decision).
- **New entries, beside `grade.evaluate` and `grade.feedback_missing`:**
  - `grade.resync: <exception class>`;
  - `grade.trace_stale: <count>`: traces left without Feedback because they don't hold the evidence graded;
  - `grade.trace_retire: <exception class>`: a stale trace that couldn't be retired (named `grade.trace_resync` before review r2);
  - `grade.trace_owner: <how>`: a trace refused by the one owner check, so nothing was replaced or retired. `<how>` is one of `unreadable`, `trace_id`, `experiment`, `no_tags`, `run_id`, `question_id` or `repeat`;
  - `ask.context_snapshot: missing` and `grade.context_snapshot: missing`: no `context_snapshot` and no `prepare.snapshot` entry saying why. That phase then traces and evaluates nothing (fail closed, after 1.8).
- **Every entry** holds only a step with an exception class, a count, or one of those words. Never a message, URL or stack text.
- **Red until consumers change:** none (no test reads the comment). It's the same run as the conventions 1.2 entry above.
- **Consumers:** ai-engineer writes the entries (`pipeline.py` `_mlflow_after_scores`, `tracing/build.py`). qa reads them (rows W-3 and W-4). app-backend and app-frontend don't read `mlflow_errors`.
Request: requests/done/2026-11-01-ai-engineer-architect-conventions-emit-row.md

## api/openapi.yaml v1.9 (2026-11-02)
History clearing in the app: the fields F-068 (WI-M2-32, ADR-037) needs, as the SPK-25 notice to app-backend listed them, plus two that the ux-spec copy needs. All additive, so pins hold at 1. It lands with F-068, built on top of this commit, on one branch.
- **Grant `eval_identity.genie_one_api.preview`** in `x-grant-ids`: identity `app_sp`, privilege `preview on`, required, M2, required while history clearing is on. `x-probe` gives AC-WI-M2-32.1's rule. Status comes from the newest run that tried to clear: `cleared` gives `ok`; `not_cleared` with `preview_off` or `forbidden` gives `missing`; any other reason gives `unknown`. Opted-out runs are passed over, and before any such run the status is `unknown` with null run fields. It never blocks Start, and the backend never calls the Genie One API. The `/config` example gains the row.
- **`StartRunRequest.clear_history`**, an optional boolean, default true. Absent means true.
- **The `POST /runs` 409 when clearing is refused:** `clear_history` false on a job that doesn't declare the parameter. The body is still `MissingGrantsError`, with `missing_grants: []`, the ux-spec text in `detail`, and a new optional `code: clear_history_not_declared` (absent on the grants 409). Missing grants are checked first. I kept one named body model rather than a `oneOf`, because qa's `startRun-409` body check skips an inline schema (tried: it went from run to skipped).
- **`deep_links_expired`**, an optional boolean (default false) on `RunDetail` and `QuestionDetail`. It is true when another run with the same `runs.eval_identity`, started later, records `preflight.genie_one_history` `cleared`. `deep_link` stays as stored, and the backend reads Delta only.
- **`Citation.kind` gains `conversation`** (observation 1.4). Until now the backend left these citations out.
- **`Scorecard.earlier_conversation_answers`**, an optional count, default 0: repeats whose `earlier_conversation` score fails. It feeds the Overview count line ("4 answers cite…"), which counts answers, not questions, so `RunDetail`'s combined checks can't give it.
- **`RunDetail.error`'s description** names the `prepare: genie_one_history <reason>` form, the engine's text in `history.py`, so the view can show the ux-spec text per reason. There's no new field for it.
- **Red until consumers change:** the trunk's suite (2c3195f6's code, round 5 being docs and `.harness/` only) with this file gives 13 failed, 8071 passed, 35 skipped. The same copy with 1.8 gives 8083 passed, 35 skipped. The frontend suite gives 6 failed, 1220 passed. All 19 are mirror tests:
  - app-backend's models (`backend/models.py`):
    - `backend/tests/test_wi_m1_13_genie_one_eval_router.py::test_wi_m1_13_models_match_contract_schemas_field_for_field`
    - `backend/tests/test_wi_m2_13_genie_one_eval_m2_routes.py::test_wi_m2_13_citation_kinds_are_the_api_enum_and_the_observation_writes_each`
    - `backend/tests/test_wi_m2_28_genie_one_eval_m2_contracts.py::test_wi_m2_28_model_mirrors_the_contract_schema_field_for_field` for `Citation`, `MissingGrantsError`, `QuestionDetail`, `RunDetail`, `Scorecard` and `StartRunRequest`
    - qa's `tests/contract/g1e/test_api_contract_v1.py::test_backend_model_fields_match_contract` for `StartRunRequest`, `RunDetail` and `MissingGrantsError`. qa owns the test; app-backend's models turn it green.
  - app-frontend's types (`frontend/src/types/index.ts`):
    - `frontend/src/types/genie-one-eval-m2.types.test.ts`, "wi_m2_28 <schema> matches the contract field for field", for `StartRunRequest`, `MissingGrantsError`, `Citation`, `RunDetail`, `Scorecard` and `QuestionDetail`
    - qa's `tests/contract/g1e/test_api_contract_v1.py::test_frontend_types_mirror_contract` for `StartRunRequest` and `RunDetail`
- **Not red now:** `test_wi_m1_17_probe_catalog_matches_contract_grant_ids` compares only the M1 rows and `LANDED_M2_ROWS`. It holds the new row once app-backend adds the ID there and to `grants.GRANTS`, in `x-grant-ids` order.
- **Consumers:** app-backend (F-068 owner), app-frontend (co-owner), qa (pin 1; its two mirror tests above).
Request: the lead's F-068 dispatch (2026-11-02); requests/app-backend/2026-10-30-architect-app-backend-spk25-contracts.md

## api/openapi.yaml v1.10 (2026-11-02)
F-068 review r1's two contract findings, on top of the F-068 stack (5073245e). Pins hold at 1.
- **`deep_links: live | expired | unknown`**, new and optional on `RunDetail` and `QuestionDetail` (absent means unknown). A boolean has no honest answer for "the records can't tell": `false` says the links work, and `true` turns a guess into confirmed expiry. The review reproduced both. The rule follows the lead's ruling 1, by the principal each run recorded in `preflight.genie_one_history` (uc 1.9), not `runs.eval_identity`:
  - **expired:** a later run's record is `cleared` by the same principal, with `guard_at` after this run finished;
  - **live:** this run's own record is `not_cleared` (it asked nothing), or every later run's record is readable and names another principal, is `skipped`, or is `not_cleared` with `deleted` 0;
  - **unknown:** everything else. That includes this run unfinished; its own record absent, unreadable or with no principal; any later run with no record or an unreadable one, with no principal, still running, `not_cleared` with `deleted` above 0, or a same-principal `cleared` whose `guard_at` is missing, malformed or not after this run finished.
- **`deep_links_expired`** stays, marked deprecated: true exactly when `deep_links` is expired, otherwise false. In 1.9 it meant "a later clearing deleted these conversations", so true still means that; only the unknown case, which 1.9 didn't name, is now told apart in `deep_links`. Readers read `deep_links`.
- **View copy by state:** live shows "Open in Genie One"; expired shows the ux-spec's expired text in place of the link; unknown keeps the link and adds "This link may have expired: the run records can't show whether a later run cleared this identity's history." The ux-spec line for unknown follows in the next docs batch.
- **`GenieOneEvalConfig.caller_is_admin`**, new and optional (absent means false). It uses the same admin check as `require_eval_access`, never `X-Forwarded-Groups` in Databricks Apps and never `/api/auth/me` (its `is_admin` reads that header, which Apps doesn't forward). Only an admin may uncheck the history-clearing box; for anyone else it stays checked and disabled, with "Only a workspace admin can turn off history clearing."
- **`POST /runs` 403:** a caller with eval access who isn't an admin and sends `clear_history: false` gets 403, `ErrorResponse` with detail "Only a workspace admin can start a run with history clearing off.". No run row, no job. It's checked after access and before both 409s. `clear_history` true or absent is unchanged for everyone.
- **Why a minor:** two optional response fields and one new refusal. No field is removed, retyped or made required, and `deep_links_expired` keeps its 1.9 meaning. The new 403 narrows what 1.9 accepted, but 1.9 is only on this unlanded stack, with its consumers on top, so no released reader or client depends on it. Making `deep_links_expired` nullable (app-backend's proposal) would have changed a type, which is a major.
- **Red until the consumers change:** the stack's suite against 1.10 gives 8 failed, 8145 passed, 35 skipped; the same three test files on 1.9 give 464 passed. Vitest gives 3 failed, 1261 passed. All are mirror tests on the three changed schemas:
  - app-backend's models: `test_wi_m1_13_models_match_contract_schemas_field_for_field`; `test_wi_m2_28_model_mirrors_the_contract_schema_field_for_field` [GenieOneEvalConfig], [QuestionDetail], [RunDetail]; qa's `test_backend_model_fields_match_contract` [GenieOneEvalConfig], [RunDetail];
  - app-frontend's types: qa's `test_frontend_types_mirror_contract` [GenieOneEvalConfig], [RunDetail]; vitest `genie-one-eval-m2.types.test.ts` "wi_m2_28 GenieOneEvalConfig / RunDetail / QuestionDetail matches the contract field for field".
- **Consumers:** app-backend, app-frontend, qa.
Request: requests/done/2026-11-02-app-backend-architect-deep-links-unknown.md; F-068 review r1 (the lead's dispatch, 2026-11-02)

## api/openapi.yaml v1.11 (2026-11-02)
Wording only, in `RunDetail.deep_links`' description (and so `QuestionDetail.deep_links`, which points to it). No field, enum or behaviour changes. Pins hold at 1.
- **The fix:** 1.10's unknown list named "a later run ... still queued or running" with no exception, which overlapped the expired rule. Now the expired rule says it holds while the later run is still queued or running, and the unknown item says "unless its record already makes this run expired". So a same-principal `cleared` record with `guard_at` strictly after this run's `finished_at` gives expired even before that later run finishes. Prepare writes the record before any ask, so a running run's `cleared` record is final. A running later run with no record yet, or any other record, stays unknown.
- **Why a version at all:** `contract_check.py` refuses any content change to the file without a bump, so a description change is a minor.
- **Red until consumers change:** none. On the trunk (f911574d) with 1.11, the openapi-reading suites (backend/tests, tests/contract/g1e, test_wi_m2_11_scorecard) give 3721 passed, 12 skipped, and vitest gives 1278 passed. app-backend's code already reads it this way; the F-068 r2 reviewer confirmed.
- **Consumers:** app-backend, app-frontend, qa.
Request: F-068 review r2, P2 (the lead's dispatch, 2026-11-02)

## Slice 006: one bump round on slice-006/stack-eval-sp (2026-11-03)
Four minors in architect's first commit on the stack, before any code, with ADR-111. Pins hold at 1. Sources: `.harness/sprints/006/brief.md`; `.harness/sprints/006/architect/{spec,api-1.12-proposal,mlflow-registration-acs,mlflow-registration-contracts-proposal}.md`; the human's answers `.harness/human/2026-11-02-slice-006-decisions.md`, `2026-11-02-mlflow-registration.md`.

## api/openapi.yaml v1.12 (2026-11-03)
The M2 rows on `GET /config` and "Not recorded in MLflow" (F-071, WI-M2-35; ADR-111).
- **M2 installed:** the job declares all three of `llm_endpoint`, `experiment_folder` and `eval_secret_scope` (`jobs.get`). Otherwise, or with the job unread, no M2 row beyond the two that landed, and no M2 row blocks Start.
- **`x-required-when: "eval_secret_scope is set"`:** listed only with `G1E_EVAL_SECRET_SCOPE` non-empty; absent otherwise, never `missing`. `eval_sp.genie_agents.can_view` gains it too.
- **`x-probe` on every M2 row.** Nothing the app SP can't check itself is `ok`. No row takes status from citations (app-backend Q-01: they stay `unknown` or are probed as written).
- **The scope row reads no secret (app-backend A-01, confirmed):** the ACL reads need `MANAGE` (Secrets API reference, getAcl and listAcls: "Users must have the MANAGE permission to invoke this API"), so the ACL check is `list_secrets`, which needs `READ` and is "metadata-only" (listSecrets). `ok` with both key names; `missing` for a missing scope, `PERMISSION_DENIED` or an absent key; other errors `unknown`. The 409 names the row.
- **`GrantStatus.principal`** (optional) and **`status` `not_yet_observed`**, for `eval_sp` rows before any finished `eval_sp` run; it never blocks Start.
- **`RunSummary.mlflow`** (optional, new schema `RunMlflow`): `status` recorded | not_recorded | pending, `reason` no_experiment_folder | mlflow_unavailable | stopped_before_mlflow | unknown, `step`. Decided from Delta in a fixed order. `stopped_before_mlflow` answers app-backend Q-02: a run with a folder that failed before prepare's MLflow steps for another reason. It isn't `not_recorded` with a null reason, because AC-WI-M2-35.7 shows a reason for every not-recorded run.
- **Dropped:** the warehouse `CAN_USE` row (the lead's docs answer, api-1.12-proposal.md).
- **Why a minor:** optional fields, a new schema, a new enum value on a response and description text. Nothing removed or retyped.
- **Red until consumers change** (trunk 6f69e091 with this file: tests/contract/g1e and the package contract tests 4 failed, 1106 passed, 12 skipped; 13 backend files 4 failed, 669 passed; vitest src/types and loaders 3 failed, 111 passed). All are mirror tests:
  - app-backend's models: `backend/tests/test_wi_m1_13_genie_one_eval_router.py::test_wi_m1_13_models_match_contract_schemas_field_for_field`; `backend/tests/test_wi_m2_28_genie_one_eval_m2_contracts.py::test_wi_m2_28_model_mirrors_the_contract_schema_field_for_field` [GrantStatus], [RunSummary], [RunMlflow]; qa's `tests/contract/g1e/test_api_contract_v1.py::test_backend_model_fields_match_contract` [GrantStatus], [RunSummary].
  - app-frontend's types: `frontend/src/types/genie-one-eval-m2.types.test.ts` "wi_m2_28 GrantStatus / RunSummary / RunMlflow matches the contract field for field"; qa's `test_frontend_types_mirror_contract` [GrantStatus], [RunSummary].
- **Not red:** `test_wi_m1_17_probe_catalog_matches_contract_grant_ids`: no grant ID changed.
- **Consumers:** app-backend, app-frontend, qa.
Request: the lead's slice-006 brief; requests/app-backend/2026-11-03-architect-app-backend-api-1-12.md

## uc/genie_one_eval.yaml v1.11 (2026-11-03)
Comments only (ADR-111, F-072, F-073, the F-065 deferral). Pins hold at 1.
- `mlflow_experiment_id` / `mlflow_run_id`: null when no folder is set, or when the run stopped in prepare before them; no longer "null when MLflow failed". `question_set_version`: the YAML's SHA-256 only with no folder.
- `runs.error`: `prepare: mlflow_unavailable:<step> <exception class>` (experiment | dataset_import | dataset_pin | run) and `prepare: eval_identity <reason>` (scope_unreadable | key_missing <key name> | token_rejected | principal_mismatch | scope_set_for_app). Never a message, URL, stack text or value.
- `config_json.mlflow_errors`: with a folder set, no `prepare.experiment` / `prepare.dataset` / `prepare.run` entries; `prepare.snapshot` and grade's stay.
- `preflight.genie_one_history.verify_attempts`: optional integer 1 to 4, null when nothing was deleted and for skipped.
- **Red:** none (the uc and DDL readers pass on trunk 6f69e091 with this file).
- **Consumers:** ai-engineer (writes the reasons and verify_attempts), app-backend (parses `mlflow_unavailable:<step>` for `RunSummary.mlflow`), qa.
Request: requests/done/2026-11-02-ai-engineer-architect-history-verify-attempts.md; the slice-006 brief

## package/mlflow_conventions.yaml v1.3 (2026-11-03)
`run.input` (`log_input`, the pinned evaluation dataset, context `evaluation`) and `log_input` on the `scorers/run.py` allowlist row only (AC-WI-M2-24.6 form (a), 24.7, F-053). ai-engineer's MLflow 3.11.1 test showed `log_input` accepts the evaluation dataset (origin/slice-006/ai-engineer edb6ae5d, P-03).
- **Red:** none on the trunk (test_wi_m2_34_mirror, test_wi_m2_27 pass). ai-engineer's mirror adds `run.input` with its code.
- **Consumers:** ai-engineer, qa.
Request: the lead's message (2026-11-03): fold 1.3 into this round

## package/job_params.yaml v1.4 (2026-11-03)
Wording only (F-072, ai-engineer Q-04, Q-05).
- With a scope set, only the tasks that use the evaluation identity's client read the two keys: prepare, ask and grade. publish reads neither. This replaces 1.3's "every task reads both", per the human's "read only at use".
- `eval_identity: app` with `eval_secret_scope` set stops prepare with `prepare: eval_identity scope_set_for_app`, before any list, delete, probe or ask.
- No field, default or example changes. **Red:** none (job_params readers pass).
- **Consumers:** ai-engineer, app-backend, platform, qa.
Request: ai-engineer's requirements, origin/slice-006/ai-engineer cac4dcb0, Q-04 and Q-05

## F-073 option (c): one dataset per YAML version (2026-11-03)
Four minors in one architect commit on slice-006/stack-eval-sp, on top of 743d4f0d. Pins hold at 1. Source: the human's decision `.harness/human/2026-11-03-f073-option-c.md` (nine binding conditions) and `.harness/sprints/006/architect/f073-dataset-options.md`. Why: MLflow 3.11.1 can't delete a record from a Databricks-managed dataset, and `merge_records` keeps every record an import doesn't send.
- **Naming check before landing (condition 3):** no scope matches `__v` and 8 hex characters, nor the written form `[-_]{2}v` and 8 hex, in the stack tree (743d4f0d), the private question sets or the overlay (architect, 2026-11-03), or on dev (platform, `.harness/sprints/006/platform/scope-names-check.md` on slice-006/platform 8e417c14).

## package/question_set.yaml v1.3 (2026-11-03)
- A YAML import writes only to its version's dataset, `dataset_<s>__v<sha8>[__must_never_break]`, where `<sha8>` is the first 8 hex characters of the file's SHA-256. The plain name stays valid for a dataset set; no import writes to it again (condition 6).
- **Written once (condition 2):** a missing version is created and merged. An existing one whose every record is this YAML's gets only the records it lacks (none: no write, so the digest stays). One holding any other record, from an edit or an 8-character hash collision, is refused with `mlflow_unavailable:dataset_import` and nothing written.
- **Never deleted (condition 1).** Cleanup of old versions is a separate request to the human (condition 7).
- **Parsing:** drop `__must_never_break`, then `__v<8 hex>`, so `dataset_scope` gives one experiment per scope across versions and kinds (condition 4).
- **Scope rule:** a scope may not contain `__v` and 8 hex characters once `-` is written as `_`. A new invalid example shows it.
- **Red until consumers change:**
  - ai-engineer: `packages/genie-one-eval/tests/unit/test_wi_m1_04_contracts.py::test_wi_m1_04_contract_examples_load_and_fail_as_documented`;
  - qa: `tests/contract/g1e/test_question_set_contract_v1.py::test_invalid_examples_fail_with_the_contract_error[scope: must not contain __v and 8 hex characters]` and `::test_engine_rejects_invalid_examples_naming_the_field[...]` (both turn green with ai-engineer's loader);
  - app-backend: `backend/tests/test_wi_m1_14_genie_one_eval_results.py::test_wi_m1_14_question_set_validator_matches_contract_examples`.
- **Consumers:** ai-engineer, app-backend, qa.

## package/mlflow_conventions.yaml v1.4 (2026-11-03)
- `datasets.name` gains `[__v<sha8>]`; `datasets.written_once` states the rule above.
- `forbidden_everywhere` gains `genai.delete_dataset` and `genai.datasets.delete_dataset`. `EvaluationDataset.delete_records` is a method, held by the removal guard's name shape; `DELETING_SITES` doesn't grow (condition 1).
- **Red until consumers change:** ai-engineer's `test_wi_m2_34_conventions_mirror_the_contracts_single_values` (`DATASET_NAME`). `test_wi_m2_27` and `test_s005_deletion_guard` stay green: nothing calls a removal.
- **Consumers:** ai-engineer, qa.

## uc/genie_one_eval.yaml v1.12 (2026-11-03)
Comments only.
- `config_json.eval_principal` (ai-engineer's request, F-072 review r2 P1): the confirmed application ID pinned at the first prepare binding. ask, grade and a repaired prepare stop with `<phase>: eval_identity principal_mismatch` against it. `runs.error` names those two phases.
- `config_json.dataset_ref` (F-073): the dataset prepare pinned. A YAML run's `question_set_ref` stays the volume path, so without this key Delta couldn't tell which version a run used.
- `runs.question_set_ref` may be a version's dataset (run again as a dataset set). `runs.error`'s `mlflow_unavailable:dataset_import` covers the written-once refusal.
- **Red:** none (uc readers pass). **Consumers:** ai-engineer (writes both keys), app-backend (reads `dataset_ref`), qa.
Request: requests/architect/2026-11-03-ai-engineer-architect-uc-config-json-eval-principal.md; the human's option (c)

## api/openapi.yaml v1.13 (2026-11-03)
Descriptions only; no field, type or enum changes.
- `listQuestionSets`: versions come from `config_json.dataset_ref`. Each is listed once as `<scope> (v<sha8>)`, grouped by scope then kind, newest version first (by its first run), with plain-named datasets after (condition 5).
- `QuestionSetInfo.name` and `RunSummary.question_set_name` carry the version label.
- `compareRuns` (condition 5, MLflow addition 4 applied now): a run's label comes from `dataset_ref`, or from the file SHA for a no-folder run. Same scope, kind and version gives 200. Same set on different versions gives 409 "These runs used different versions of <scope> (<a> and <b>), so they aren't compared like for like.", shown in place of the deltas. A labelled side-by-side comparison would need new fields, so it isn't in a descriptions-only minor.
- **Red:** none from the file: on 743d4f0d the backend api readers give 621 passed (the one failure is question_set's), and vitest gives 336 passed. app-backend's list and compare change with their code.
- **Consumers:** app-backend, app-frontend (shows the backend's strings; no type change), qa.
Request: the human's option (c), conditions 5 and 6

## package/question_set.yaml v1.4 and package/mlflow_conventions.yaml v1.5 (2026-11-03)
Wording only, on the stack at 4e76ed32. The ruling on the dashed-scope experiment (F-073 condition 4, one experiment per scope). Pins hold at 1.
- **The fault:** `experiment.path` said `<experiment_folder>/<scope>` without saying which form of the scope.
  - A YAML run used the YAML's form (`qa-yaml-match`), and a run on any of its datasets used `dataset_scope`'s (`qa_yaml_match`), so a scope written with `-` had two experiments.
  - qa's `test_wi_m2_03_13_every_version_and_kind_of_a_scope_shares_its_one_experiment[qa-yaml-match]` showed it: 1 failed, 28 passed on 4e76ed32 (ai-engineer's 4e76ed32 report).
- **The rule:** the scope key `<s>`, the scope with `-` written as `_`, names everything every run of a scope shares:
  - the experiment `<experiment_folder>/<s>`;
  - the MLflow run name;
  - the `g1e.scope` run, trace and draft-trace tags;
  - the context snapshot's LoggedModel name and tag;
  - the dataset names, as before.

  prepare takes `<s>` from the YAML's scope on a YAML run and from `dataset_scope` on a dataset run: one rule, both paths. In mlflow_conventions, `<scope>` stays the placeholder, and a comment defines it as `<s>`, so the mirrored strings don't change.
- **Why `<s>`, not the YAML's form (qa's options):**
  - (a) `<s>` is the only form a dataset-set run can compute: a dataset name can't give back the `-`, since `_` is legal in a scope too.
  - (b) Recovering the YAML's form fails for a curated plain-named dataset, which records no such form.
  - (c) Refusing `-` would refuse both private scopes (`airline-ops-commercial-mande`, `convenience-store`) and dev's only scope.
- **Grouping (question_set 1.4):** `runs.scope` keeps what prepare has (the YAML's form on a YAML run, `<s>` on a dataset run; uc unchanged). Two runs or datasets belong to one scope exactly when their `<s>` is equal. So api 1.13's list groups by `<s>`, and labels a group with the form the newest YAML run of that `<s>` recorded, else `<s>`. Before this, a dashed scope's versions could split into two groups, and the label could flip with the newest run.
- **Collisions:** two scopes that differ only by `-` and `_` share `<s>`. They have shared dataset names since 1.2, and now share an experiment too. None exists: `scratch/architect/f073c/scope_key_check.py` over the private question sets, the contracts and dev's scope gives 6 scopes, 6 distinct keys, 0 shared.
- **Dev:** both experiment folders are empty (platform), so no experiment is orphaned and no run moves. dev's scope maps to `<folder>/airline_ops_commercial_mande`.
- **Why a minor, not 1.4.1:** contracts/README allows `1` or `"1.2"` style, and qa's `parse_version` refuses anything else, so a three-part version would turn qa's pin test red. A wording-only minor is this repo's form for a wording change (api 1.11, job_params 1.4).
- **Red:**
  - Nothing new from the files. On the stack at ab7ece94, the contract readers give 828 passed, 1 failed. The one failure is the `[qa-yaml-match]` case, which ai-engineer's change settles.
  - A correction to 1.3's entry: it said ai-engineer's loader would turn `test_invalid_examples_fail_with_the_contract_error[scope: must not contain __v and 8 hex characters]` green. That case reads the schema, not the engine, and qa's checker needed a message for 1.3's `not` clause. qa added it in bb953b1b, and the case passes.
  - Expected when ai-engineer's code lands: its own tests that spell a dashed experiment path, run name or `g1e.scope` value change with it.
- **Consumers:** ai-engineer (prepare takes `<s>` on the YAML path), qa (its case settles; the `not` message), app-backend (the list groups by `<s>`).
Request: requests/architect/2026-11-03-qa-architect-f073-one-experiment-dashed-scope.md; the lead's dispatch (2026-11-03)

## package/question_set.yaml v1.5 (2026-11-03)
Wording only, on the stack at f51a7521: the scope-key rule written out for each case the F-073 option (c) review r1 lists under P1-2 (`.harness/reports/review-slice-006-f073c.md`, trunk 03f68ad4). The rule itself is 1.4's. Pins hold at 1.
- **The cases,** each for `qa-yaml-match` (`<s>` = `qa_yaml_match`). All four use `<experiment_folder>/qa_yaml_match`, with `g1e.scope` `qa_yaml_match`:
  1. a YAML launch of either kind and any version;
  2. several versions of both kinds;
  3. a rerun of a listed version ref (api 1.13), pinned with no import;
  4. an existing plain-named dataset ref of either kind, never written by an import.
- **Also stated:** a scope with no `-` never split; a no-folder run has no experiment; `runs.scope` is the YAML's form in case 1 and `<s>` in cases 3 and 4.
- **One function:** the key is the text `dataset_ref` writes after `dataset_`, and `dataset_scope` gives it back, so both paths can use it.
- **Consumers that change:**
  - ai-engineer: `pipeline.py:433`, where the YAML path takes `<s>`; and `contracts/run.py`, where `dataset_ref`'s written form (`:51`) and `dataset_scope` (`:83`) become one key function, and `dataset_scope`'s one-experiment promise then holds.
  - app-backend: the list's grouping and label (`list_datasets`, `_list_order`). Its scope parsing (`parse_dataset_ref`, `written_scope`) is already `<s>` and doesn't change.
  - qa, app-frontend: none.
- **Red:** none from the file. qa's `test_wi_m2_03_13_every_version_and_kind_of_a_scope_shares_its_one_experiment` already drives cases 1 to 4: three YAML versions of each kind, a dataset-set run on each of those six datasets, and the two plain names. Its `[qa-yaml-match]` case stays red until ai-engineer's change.
- **Consumers:** ai-engineer, app-backend, qa.
Request: the lead's message (2026-11-03) on review r1 P1-2

## package/question_set.yaml v1.6 (2026-11-03)
Wording only, on slice-006/architect at b40680ae (the trunk's question_set is 1.5). This is qa's option 1 for its F-073 live finding. Pins hold at 1.
- **Finding** (`.harness/sprints/006/qa/evidence/e2e-dev.md` "F-073 live", on origin/slice-006/qa 730b8432):
  - Two runs pinned one YAML version (`__ved9ed82c`). The second import merged nothing, every held record equalled the YAML's (`same_record`), and `dataset_id` stayed.
  - The pinned digest moved anyway: ad9c7c3b, then 753075cb.
- **Cause, checked in the installed 3.11.1 client:** `mlflow.genai.get_dataset(name)` → `databricks.rag_eval.datasets.api.get_dataset` → `sync_dataset_to_uc`. That runs `write.mode("overwrite").saveAsTable` of the managed service's records on every read by name, which the table history shows as `CREATE OR REPLACE TABLE AS SELECT`.
  - Prepare reads by name twice (the import's read and `read_pinned`), so each prepare rewrites the table twice.
  - The library does this, not the engine: no engine write and no delete. The same records go back and the table ID (`dataset_id`) stays.
- **The ruling:**
  - A complete version keeps its records and `dataset_id`. The digest is a per-pin read marker, not a version ID.
  - `<sha8>` and `dataset_id` carry "same version". 1.3's "so the digest and dataset_id stay" becomes "so the records and dataset_id stay", in question_set, F-073 AC-WI-M2-03.11 and the plan.
  - The contract now records that the client library rewrites the table on read.
- **Nothing relies on a stable digest across pins** (checked at trunk 6fd4c484):
  - **app-backend:**
    - `_like_for_like` compares the `v<sha8>` labels, which `version_label` takes from `config_json.dataset_ref` and never from `question_set_version` (F-073 review r1 P1-1). It compares digests only when neither run is labelled.
    - `list_datasets` shows the newest run's digest as `version`, for display only.
  - **Engine:**
    - A repaired prepare of a pinned run never re-pins.
    - Its file check compares the file's SHA-256, never a digest.
    - Grade and publish never read the dataset again.
  - **MLflow:**
    - The run input is `log_input` of the pinned object, so the input's digest, the `g1e.question_set_version` tag and `runs.question_set_version` are one value within a run.
    - No conventions search filters on the digest.
  - **The one place it shows:** two runs on one plain-named dataset have no label, so api 1.13 compares them by digest. On Databricks they now always get the 409, both shown as "an unnamed version". That fails closed (never a false like-for-like), but the detail says "different versions" even when the dataset is unchanged. Dev has no such runs. See the lead's report.
- **Reads write:** a read by name needs write access to the dataset's table. prepare reads as the app service principal, which holds MODIFY on the engine schema (permissions.md §3).
- **Red:** none. The text loosens a promise; tests on fakes that keep the digest still pass. qa's live check drops the digest assertion and keeps records and `dataset_id`.
- **Consumers:** qa (the F-073 live check), ai-engineer (no code change: the engine already writes nothing for a complete version), app-backend (no change).
Request: requests/architect/2026-11-03-qa-architect-f073-digest-moves-on-read.md (origin/slice-006/qa 730b8432); the lead's dispatch (2026-11-03)

## uc/genie_one_eval.yaml v1.13 (2026-11-03)
Comments only, in `runs.config_json`'s `mlflow_errors` rule. Pins hold at 1.
- **The form:** an entry's class may be followed by one MLflow ErrorCode name, as `<step>: <class> <ERROR_CODE>`, for example `prepare.snapshot: RestException PERMISSION_DENIED`.
  - The name is the exception's `error_code`, recorded only when it is a member of MLflow 3.11.1's `ErrorCode` enum (`mlflow.protos.databricks_pb2.ErrorCode`); otherwise the class stands alone.
  - Nothing else from the exception is ever recorded: no message, response body, URL, header or secret.
- **Why:** on dev, prepare's context snapshot failed in both runs as `prepare.snapshot: RestException`, and the class alone didn't say which refusal it was (qa's `2026-11-03-qa-ai-engineer-f054-snapshot-restexception-live.md`, slice-006/qa 730b8432). The lead asked for the code, from a fixed MLflow enum only.
- **It can't leak, checked in the install:** 3.11.1's enum has 79 names, all upper-case identifiers of `A–Z`, `0–9` and `_`. `MlflowException.error_code` is a string name.
  - The engine's `pipeline.error_text` (origin/slice-006/ai-engineer 764f941b) keeps the code only if it's in `contracts/mlflow_conventions.ERROR_CODES`.
  - `test_wi_m2_25_error_codes_are_mlflows_own` checks that list name for name against the install, and `tests/unit/plants_wi_m2_25.py` plants a secret and a URL in a refusal's message (8 faults caught).
- **What doesn't change:**
  - `runs.error` keeps the class alone: `prepare: mlflow_unavailable:<step> <exception class>`, `pipeline.py:479`, AC-WI-M2-03.6.
  - Readers that match an entry by its `<step>:` prefix (the engine's `SNAPSHOT_SKIPPED`) are unaffected. No backend or frontend code reads `mlflow_errors` entries.
  - ADR-111 needs no line: it names only `runs.error`'s `prepare: mlflow_unavailable:<step>`, and says the snapshot is "skipped and recorded" with no format. The class-only rule was uc's alone.
  - AC-WI-M2-25.4 says "recorded on the run" with no format, so the F-054 text doesn't change either.
- **Red:** none expected (comments). Only prepare.snapshot writes the form today.
- **Consumers:** ai-engineer (writes it from 764f941b), qa (its F-054 live check can expect the code), app-backend (reads no entry).
Request: requests/architect/2026-11-03-ai-engineer-architect-mlflow-errors-error-code.md (origin/slice-006/ai-engineer 764f941b); the lead's dispatch (2026-11-03)

## package/recommendation.yaml v1.4 and uc/genie_one_eval.yaml v1.14 (2026-11-04)
Comments only, on `owner_ref` and `recommendations.owner_ref`. Pins hold at 1.
- **Several owners (Q-08):** a Genie Agent's `CAN_MANAGE` holders, or a domain's curators, are one `owner_ref`: the distinct principals, sorted by code point and joined by `, `. The same holders always give the same text, which `GET /runs/{run_id}/recommendations` needs because it groups by the value (api 1.12).
  - A `platform_admin:<code>` fallback is never joined with principals.
  - The value is opaque. Readers group and show it whole and never split it, because a group's name may itself hold `, `.
  - An array would have been a type change, a major for app-backend and app-frontend. Nobody needs the parts.
- **The domain's curators (Q-09):** the Databricks docs (Unity Catalog domains) say curators are the holders of `MANAGE` on a domain or subdomain, plus account-level `MANAGE DISCOVER`, which account and workspace admins hold by default. They document no endpoint or system table that lists the holders.
  - ai-engineer's read-only probe on dev (`scratch/ai-engineer/s006/f048/probe2.out`) found none either. The Domains listing has no owner or curator field, the tag tables give membership only, and the SDK has no curator call.
  - So in M2 no source is configured, and a domain, or an author-less Page in a known domain, goes to the platform admin with `no_owner_visible`. An author-less Page whose domain is unknown gets `no_domain`. That is AC-WI-M2-19.4, inside PRD-F8.5's "falls back to the platform admin when no owner is visible". The admin is a curator of every domain by default.
  - AC-WI-M2-19.2 and 19.3, design §6.7 and F-048's steps now say so.
- **Red:** none expected (comments; app-backend already groups the string whole, `genie_one_eval_results.py:862`).
- **Consumers:** ai-engineer (writes the form from ad5c0983; no change), app-backend (no change), qa (F-048's evidence can expect the form and the reasons).
- **Not decided here:** ADR-039, ADR-047 and AC-WI-M3-22.2 read M3 scope owners "from the governed tags", which give membership only. That's the scope-owner promise of PRD-F9.9, so it went to the human: requests/human/2026-11-04-architect-human-domain-curators-source.md.
Request: requests/architect/2026-11-04-ai-engineer-architect-owner-ref-several-principals.md (origin/slice-006/ai-engineer ad5c0983); the lead's dispatch (2026-11-04)

## package/recommendation.yaml v1.5 (2026-11-04)
Additive: one new corpus kind and three wording changes, in `benchmark_corpus`, `gate.normalize` and `draft_brief`. Pins hold at 1.
- **`fact_value` reads every number a fact writes (Q-12.1):** an expected fact's numbers are read the way the gate reads numbers in the checked text, not through `scorers/exact.py headline_values`, which reads only bold numbers in an answer.
  - Expected facts are plain text. question_set.yaml's own example, "net revenue last quarter was about 3.9 million", has no bold, so 3.9 was never an entry, and a draft that wrote it passed.
  - The cost: a draft is refused more often (a small number in a fact, such as "top 3", refuses any draft that writes 3). The template still ships (the floor). Identifier digits are exempt (`gate.identifiers`).
- **New kind `reference_sql` (Q-12.2):** each question's reference SQL, whole.
  - Without it, a Benchmark fix misrouted to a non-benchmark owner (qa's plant d) whose reference query returns no rows passes the gate. Its rows evidence is `[]`, and the SQL matches no entry.
  - It's whole only, like `question_text`. No literal inside the SQL is an entry (`LIMIT 10` would refuse every 10), and there is no near-copy check. The drafter never sees reference SQL (`draft_brief.never`), and ADR-110 rejected similarity scores.
- **The fold is named (Q-12.3):** NFKC, casefold, Python's Unicode `[\W_]+` to one space, trimmed. "The fold slice 005 already uses" was wrong: that one kept only `[0-9a-z]`, under which `東京` folded to nothing and could never be refused. What the gate does on aed56b65 is now the wording.
- **A column's `current_text` (A-34):** null for a column in M2, whose comment isn't read. AC-WI-M2-20.1 now says a column artifact is `add_comment` and tells whoever applies it to keep any existing text.
- **Red:** none on the trunk (F-049 isn't there). On origin/slice-006/ai-engineer aed56b65, against 1.5: `test_wi_m2_20_corpus_counts_every_kind_of_the_contract_and_nothing_else` (KINDS lacks `reference_sql`); the other 354 `wi_m2_20` tests pass. It goes green with ai-engineer's change, so 1.5 and that change land in one round.
- **Consumers:** ai-engineer (corpus.py: the fact numbers and the `reference_sql` entry), qa (F-049's gate rows), app-backend (no change).
- **Also in the spec, not the contract:** AC-WI-M2-20.3, design §6.7 and permissions.md now carry the lead's Q-11 ruling. M2 domain plans use tag names, with no raw-HTTP Domains reader; real names wait for an SDK Domains API.
Request: requests/architect/2026-11-04-ai-engineer-architect-gate-corpus-gaps.md (origin/slice-006/ai-engineer aed56b65); the lead's dispatch (2026-11-04)

## package/mlflow_conventions.yaml v1.6 and package/recommendation.yaml v1.6 (2026-11-04)
Three rulings from F-049 review r1. Minors; pins hold at 1.
- **R11, a rejected draft's text lands in no span (the lead's ruling):** in `draft_trace`, the `draft_text` span's outputs hold `{text}` only when the draft shipped (`g1e.draft_status` drafted). Otherwise:
  - a rejected draft (`gate_refused` or `drafter_refused`) is `{rejected: true, reason}`, with no text, excerpt, hash or length;
  - a failed call is `{error: <exception class>}`.
  - 1.5 kept the full text of every draft. A gate-refused draft holds a benchmark value, and the trace is readable by anyone who can read the experiment. On aed56b65, `tracing/draft.py:89` writes `{"text": draft}` for every draft.
  - The `gate` span's outputs are `{passed, reason}`. 1.1 named the key `entry_kind`, but it always held the gate's reason code (`tracing/draft.py:94`). recommendation 1.6 adds the closed set `gate_reasons: [corpus_text, corpus_number, gate_error]`.
- **R9, owner_role is the lever's:** a recommendation's `owner_role` is `levers[lever].owner_role`, never the diagnosis's: comment source_owner, page curator, domain domain_curator, access platform_admin, auto_optimize_seeds agent_author, benchmark_fix question_set_author.
  - The diagnosis keeps its own role. In M2 they differ only for a `missing_context` diagnosis (curator) whose lever is domain (domain_curator).
  - `metric_view_author` is emitted by no M2 lever; the metric-view lever is P1.
- **R1, consistent with 1.5 and now worded:** a benchmark lever routed to an owner_role outside `destinations.benchmark_owner.owner_roles` is refused (`leakage`) before its content or evidence is built.
  - As a second layer, its text and every evidence item are gated, and `reference_sql` (1.5) refuses its SQL even with no rows.
  - 1.3 to 1.5 said only "it is gated". Refusing first is stricter and fails closed. With R9, a benchmark lever reaches it only through a fault (qa's plant d).
- **AC-WI-M2-20.10 and 20.11** (F-049's steps) now say the same.
- **Red:** none on the trunk (F-049 isn't there). On aed56b65 with both 1.6 files, no new red: the only contract-driven failure is 1.5's corpus-kinds test. 9 other failures are the same with the branch's own contracts; they come from the partial scratch copy (no backend/ or Auto-Optimize). No test reads the span outputs, so R11 needs new tests (in the notice).
- **Consumers:** ai-engineer (tracing/draft.py, the owner_role source, the R1 refusal), qa (F-049's trace and plant-d checks), app-backend (none: it reads Delta only, ADR-027, and recommendation 1.6 changes no row).
Request: the lead's dispatch on F-049 review r1 (2026-11-04; `.harness/reports/review-slice-006-f049.md`, not yet on the trunk when ruled)

## uc/genie_one_eval.yaml v1.15 and api/openapi.yaml v1.14 (2026-11-04)
Both comments or descriptions only. Pins hold at 1.
- **Why:** F-041 review r1 P1-3. `report/cost.py` priced only the job's own compute (`usage_metadata.job_run_id`), and its A-36 left Genie usage out. Design §8 and AC-WI-M2-12.3 promise the run's Genie usage, warehouse compute and graders, so the report's "actual" cost was a part shown as the whole.
- **What can be tied to one run** (architect's read-only probe on dev, counts only: requirements-run-cost.md P-01):
  - **Job compute:** yes. `JOBS` rows carry `job_run_id` (5.55 M of 5.55 M in 14 days).
  - **Genie One usage:** yes, with two conditions. `GENIE` rows all carry `identity_metadata.run_as` and no `job_run_id`, in hourly windows. The evaluation identity has its own rows (86 over 3 hours on dev), and it's dedicated (WI-M2-15).
  - **Warehouse compute:** no. `SQL` rows are per warehouse, shared with everything else on it.
  - **Grader calls:** no. Pay-per-token model rows carry `run_as` on 0.18 M of 4.96 M, `AI_GATEWAY` rows on none. The app service principal's model calls are mixed with the app's own features.
  - The app service principal reads all of these with its optional `app_sp.system_billing.select` grant, because system tables aren't filtered by identity.
- **uc 1.15, `runs.cost_json.components`** (optional; absent on older rows): `{job_compute, genie, warehouse, graders}`, each `{status, reason, dbus, list_cost_usd}`.
  - `job_compute`: the `job_run_id` rows, as built.
  - `genie`: the `GENIE` rows whose `run_as` is `config_json.eval_principal`, starting in an hour from the run's `started_at` hour through its `finished_at` hour. `genie_identity_shared` when the run asked as `app`. `genie_usage_shared` when another run with the same principal overlaps one of those hours. `pending` / `billing_not_landed` until each hour holding an `asked_at` has a row.
  - `warehouse`, `graders`: `not_evaluable` / `not_attributable`, until the human decides PRD-NFR-4.
  - `actual` = job compute + Genie only. It's joined only when both are; otherwise pending, or not_evaluable with `<component>:<reason>`, and has no amount. A part is never shown as the run's cost.
- **api 1.14, descriptions only:** `RunCost.actual_*` is job compute plus Genie One, and `actual_reason` names the part that isn't joined (`<component>:<reason>`).
  - The ux-spec gains a "Run cost" copy rule: the amount is labelled "Job compute and Genie One", never "Total"; warehouse and graders show their counts with "can't be tied to one run".
  - The view needs no new field: warehouse and graders are always `not_attributable` in M2, and the part not joined is in `actual_reason`.
  - A per-component array in the API was drafted and dropped. Its new property turned 3 mirror tests red (2 backend, 1 frontend) and needed a stack branch, for amounts the view doesn't need yet. If the human picks estimates, the bump that adds `estimated` adds the array too.
- **AC-WI-M2-12.3, design §8 and F-041's steps** say the same.
- **Not decided here:** whether warehouse and graders stay count-only in M2 or get labelled estimates changes what PRD-NFR-4 promises admins, so it went to the human: requests/human/2026-11-04-architect-human-run-cost-components.md.
- **Red:** none. The engine's 83 `wi_m2_12`/`wi_m2_28`/`wi_m2_11`/`wi_m1_07` tests, qa's contract tests and the backend and frontend suites pass with both files on 1b98ef53 (checked after the array was dropped).
- **Consumers:** ai-engineer (`report/cost.py`: the Genie component, components, the actual rule), app-backend (none: `_run_cost` passes `actual` through, and extra `cost_json` keys are ignored), app-frontend (the cost copy rule), qa (F-041's evidence).
Request: the lead's dispatch on F-041 review r1 P1-3 (2026-11-04; `.harness/reports/review-slice-006-f041.md`, not yet on the trunk when ruled)

## package/recommendation.yaml v1.7 (2026-11-05)
Wording only, a comment on `draft_reasons`. Pins hold at 1.
- **`not_drafted_lever`** now says what the engine already does (`recommend/__init__.py` `_drafted_or_template`): no draft is attempted when the lever isn't in `draft_brief.drafted_levers`, or its target kind isn't in `draft_brief.target_kind`, so no brief can be built.
  - In M2 those targets are `agent:` and `question:` refs. A question ID may never enter a brief (`draft_brief.never`).
  - The check comes before `no_llm_endpoint`.
- **Why:** R6's one `page` recommendation is `create_page` on a `question:` target. Its `evidence.draft` is `{template, not_drafted_lever, null}`, which read as "page isn't a drafted lever" (qa's R6 request, item 3).
- **No new code:** no UI or report reads `draft_reasons`; only `evidence_json` and the draft trace's `g1e.draft_reason` hold it. A new value would turn `test_wi_m2_20_the_mirrors_draft_reasons_are_the_contracts` red on the trunk and need a stacked landing, for a diagnostic code. qa's E-51 already reads the rule this way (`plants_r6.py`).
- **Red:** none (comment).
- **Consumers:** ai-engineer (none), app-backend (none), qa (E-51's reading is the contract's).
Request: requests/architect/2026-11-05-qa-architect-r6-report-tab-and-draft-reason.md (origin/slice-006/qa 0738eae6); the lead's dispatch (2026-11-05)

**The M3 set** (2026-11-05, slice 007, M3 intake), the eight entries below: every contract slices 007 and 008 build against. All additive, so every bump is a minor and every pin stays at major 1. The slice cut, `.harness/sprints/007/architect/m3-slice-cut.md`, says which work item reads which file. It lands on one stack branch, architect first (`STACK: slice-007/stack-m3-contracts, order: architect, ai-engineer, app-backend, app-frontend, qa`), because three consumer tests pin the old shapes (see **Red** in each entry). The five green files (scope 1.0, benchmark 1.0, observation 1.7, job_params 1.5, mlflow_conventions 1.7) are on slice-007/architect. **uc 1.16, api 1.15 and question_set 1.7 are architect's second commit on the stack**, apart from slice-007/architect, because that branch's push (which runs `check.sh`) refused them. uc and api gave 137 consumer failures (the backend and frontend mirror tests, qa's UC table list and the store names), as their **Red** says. question_set gave one, app-backend's `test_wi_m1_22_validator_keys_are_the_contract_question_keys` (the backend validator mirrors the per-question keys), so its **Red** below is corrected.

## package/scope.yaml v1.0 (2026-11-05)
New. The scope shapes of design §6.18 steps 1 and 2, each defined once: ScopeDefinition, ResolvedAsset and Resolution, Readiness, PlanCell, Plan and CostEstimate, the identity rule (Genie Agents and dashboards with the defining user's token, tables and metric views as the app service principal, SPK-30), and the codes `scope_empty`, `scope_id_reserved`, `scope_too_large`, `no_metadata_access`, `tags_unreadable`, `asset_outside_scope`, `over_cost_cap`, `filtered_dimension_grouped`. `scope_id` is a question set's `scope` (one namespace). Certification is `certified | deprecated | none | unknown`: unknown when the tags can't be read, never shown as not certified.
- **Red:** none (new file).
- **Consumers:** ai-engineer (generate/scope.py, plan.py, contracts/scope.py), app-backend (the scope routes), app-frontend (the scope and plan screens), qa.
Request: the lead's M3 planning brief (lead-20261103T223212Z-f7f4); A-04 of `.harness/sprints/007/architect/requirements.md`.

## package/benchmark.yaml v1.0 (2026-11-05)
New. The benchmark shapes of design §6.18 steps 3 to 8: key strengths with their rules (headline governed and trusted), GoldenRoute, Key (recomputed at run time, never the item's truth), Qualification (the nine checks, layering rules, one repair), BenchmarkItem, the mapping onto a question-set question, versions, the seeded held-out slice and rotation, and GenerateSummary. An agent route asks as the evaluation identity (`run_as: eval_sp`), which holds CAN_RUN on the Genie Agents; the app service principal holds none (SPK-30), so no new grant.
- **Red:** none (new file).
- **Consumers:** ai-engineer (generate/route*.py, phrase.py, qualify*.py, store.py, jobs/prepare.py), app-backend, app-frontend, qa.
Request: as above.

## uc/genie_one_eval.yaml v1.16 (2026-11-05)
Additive. New tables `personas`, `memory_results` (M3-A, design §4.3), `scopes`, `benchmark_items`, `benchmark_decisions` and `generate_runs` (M3-G; `scopes.plan_json`, `benchmark_items.restatement`, `item_kind`, `expect`, `scope_version` and `turns_json`, and the whole of `generate_runs`, are beyond §4.3: the shapes needed them). `runs` gains `scope_id`, `scope_version`, `benchmark_version`; `observations` gains `persona`, `run_as`. All nullable and appended; the router's `runs` bootstrap keeps exactly the v1 columns. No new privilege.
- **Also (comments only, F-041 review r2 R2-2):** `runs.cost_json.asking_window` `{started_at, ended_at}` or null, written by the ask phase as it finishes: the first ask's `asked_at` to the last ask's end. `components.genie` reads this window's hours, not `started_at` to `finished_at`. With no window, `genie` is `not_evaluable` / `run_window_unknown`. The engine already writes it; no consumer reads it (the API exposes no `cost_json` field of it), so no test turns red. Request: requests/architect/2026-11-05-ai-engineer-architect-cost-asking-window.md, now answered.
- **Red:** qa's `test_m1_tables_and_volumes` pins the table list to M1 + M2, and `test_store_names_every_table_and_column` wants every new name in `store/`. Both clear with qa's and ai-engineer's (F-074, F-097) commits on the stack.
- **Consumers:** ai-engineer (store/ddl.py), app-backend (reads), qa.
Request: as above.

## api/openapi.yaml v1.15 (2026-11-05)
Additive. The M3-G routes (scopes and the asset picker, resolve, plan and brief, estimate, generate and its status, benchmarks and items, patterns and decisions, scorecard by strength) and the M3-A routes of design §5.3 (personas, persona suggestions, matrix, memory; the path parameter is `{scope_id}`), each with `x-milestone`, `x-filled-by` and a 501 `NotBuilt` response until its item lands. RunSummary and RunDetail gain nullable `scope_id`, `scope_version`, `benchmark_version`; the observation view gains nullable `persona`, `run_as`, `turn`. A benchmark version runs through `POST /runs` with its dataset ref as `question_set_ref`. WI-M3-22's owner-setting routes are not here: they wait for SPK-33.
- **Red:** the backend's route and model mirror tests and the frontend's types mirror test, until app-backend's stubs and models and app-frontend's types land on the stack (F-074, F-097).
- **Consumers:** app-backend, app-frontend, qa.
Request: as above.

## package/question_set.yaml v1.7 (2026-11-05)
Additive. M3-A top-level `owners`, `personas_ref`, `user_timezone`, per-question `domains`, `personas` (`expect` answer | partial | refusal, `facts`, `outside_access`) and `memory_scenario`; M3-G per-item `golden_route`, `key_strength`, `provenance`, `qualification`, `pattern_id`, `holdout`, `review` (shapes in package/benchmark.yaml). A set without them loads unchanged. A new `valid_m3` example; no new `invalid` case, because qa's schema test and the engine's loader replay each one and the engine's M3 messages land with F-097.
- **Red:** app-backend's `test_wi_m1_22_validator_keys_are_the_contract_question_keys`, until `question_sets._QUESTION_KEYS` gains the per-question M3 keys (F-097, S7-04).
- **Consumers:** ai-engineer, app-backend, qa.
Request: as above.

## package/observation.yaml v1.7 (2026-11-05)
Additive. Optional, nullable `persona`, `run_as`, `turn`, `session_id` and `genie_one_tool_calls`, and the path kind `tool_call` (reserved since 1.2). schema_version stays 1.
- **Red:** none expected (readers ignore unknown keys; the engine's reserved-key test uses `genie_one_tool_calls` as an ignored key until F-101 adds it).
- **Consumers:** ai-engineer, app-backend, qa.
Request: as above.

## package/job_params.yaml v1.5 (2026-11-05)
Additive. The runner's key set is unchanged: the M3-A `personas` key waits for F-099's own minor, because qa's and the engine's key-set tests pin the set. `question_set_ref` may name a benchmark version's dataset, `<catalog>.<schema>.benchmark_<s>__b<N>`. New `generate_job`: the second job `genie-one-eval-generate`, one task `generate`, its keys, found by `G1E_GENERATE_JOB_ID`; both installers deploy it the same way (AC-WI-M3G-10.3, human-gated).
- **Red:** none.
- **Consumers:** ai-engineer (jobs/run_generate.py), app-backend (the generate route), platform (the job resource and both installers), qa.
Request: as above.

## package/mlflow_conventions.yaml v1.7 (2026-11-05)
Additive. `datasets.benchmark`: one dataset per benchmark version, `<catalog>.genie_one_eval.benchmark_<s>__b<N>`, written once with every item through a `datasets/` helper; the allowlist gains no row.
- **Red:** none.
- **Consumers:** ai-engineer, qa.
Request: as above.

## package/scope.yaml v1.1 and api/openapi.yaml v1.16 (2026-11-05)
A scope domain's `domain_id` may be null; the key is always sent. The picker lists domains from governed tag keys (`GET /scopes/assets?kind=domain`), because the Domains API refuses both the app service principal and the viewer's token (SPK-33 run 1). So no domain ID is known when a user picks one, and the client sends `domain_id: null` with `tag_key` = the option's `ref`. `domain_id` is never a tag key, because WI-M3-22's owner setting stores a real domain ID. Nothing matches on it: a domain matches assets by `tag_key` only. scope.yaml's example now has `domain_id: null`. A required string became nullable, so both are minors, and pins hold at 1.
- **Red:** ai-engineer's `contracts/scope.py` (efa0a2f0) has `domain_id: NonEmpty`, so a test that loads scope.yaml's example fails until it's `NonEmpty | None`. That's on the stack, where red is allowed until the next layer.
- **Consumers:** ai-engineer (`contracts/scope.py`), app-backend (the scope models), app-frontend (sends null), qa.
Request: app-frontend's Q-01, through the lead (2026-11-05); the answer is `requests/app-frontend/2026-11-05-architect-app-frontend-m3-domain-id-folder-j14.md` on slice-007/architect.

## package/scope.yaml v1.2 (2026-11-05)
Additive. The `codes` list said it held every code, but the planner (`generate/plan.py`, F-077) also emits three it didn't name. They are contracted here, not mapped to existing codes, because each is a different condition a user acts on differently:
- `brief_invalid`: the brief is empty, or the model's answer isn't a usable plan. The detail names the part, never the model's text.
- `brief_call_failed`: the brief's gateway call raised. No detail.
- `semantics_missing`: an ok asset reached the planner with no measures and no dimensions read. The detail is its ref, and the whole plan is refused rather than dropping the asset silently.
- The list is now stated as exhaustive, with each kind's consumer handling. api 1.17 (staged on slice-007/architect, landing on slice-008/stack-api-1-17) makes `brief_invalid` 422 and `semantics_missing` 409 with `asset`. `brief_call_failed` is 502 Upstream with no API code.
- **Red:** ai-engineer's `test_wi_m3g_01_contracts.py` pins `contracts/scope.py` `CODES` to this list, so it's red until ai-engineer appends the three codes in this order. That's why it's on this stack.
- **The contract test** (every refusal the code emits is contracted) is ai-engineer's to write, in its own tests. Architect writes no test (the notice says what it checks).
- **Consumers:** ai-engineer (`contracts/scope.py` `CODES`, the new test), app-backend (maps them in F-095, from api 1.17), app-frontend (the copy, from api 1.17), qa. Notice: requests/ai-engineer/2026-11-05-architect-ai-engineer-scope-1-2-codes.md.
Request: the lead's message on the resolve lane's review (P0, 2026-11-05).

## package/benchmark.yaml v1.1 (2026-11-05)
Additive. It answers the qualify lane's Q-01 to Q-06 (F-083, F-084). The rule throughout: a check passes only on a complete, listed state.
- **Q-01, row cap:** a fixed `row_cap: 200`, `Key.rows_sample`'s maximum. A key that passes it has every row in its sample, so `degenerate_key` and the round trip never decide on part of a key. No job_params change.
- **Q-02, `undecidable`:** a new reason with outcome `fail` on any check whose inputs can't decide it, with `detail.undecidable` naming why in one word.
  - It never passes and is never repaired.
  - It excludes the item as `<check>:undecidable`, so `excluded_by_reason` reports the real cause.
  - It never makes an `ambiguity_test`. That state keeps the item when round trip is the only failed check, and an undecided round trip isn't a failed one.
- **Q-03, `concept_id` by route kind:**
  - metric_view: `<view name without mv_>.<measure>`;
  - curated_sql and corroborated_sql: `<name of asset_refs[0]>.<measure or lookup>`;
  - agent: `agent.<agent_id>.<measure or lookup>`;
  - all lower-cased, with anything outside `[a-z0-9_.]` replaced by `_`. An empty result is undecidable for `duplicate`.
- **Q-04, `leaks_context`:** compared against the asset's own context texts (comments, Page text, and an agent's instructions and sample questions), folded as `recommend/firewall.normalize` folds, whole tokens. The firewall's run corpus doesn't exist at generate time. A context that wasn't read is undecidable.
- **Q-05, quality's completer:** its own slot, which by default is the same callable repair uses (`llm_endpoint`).
- **Q-06, models:**
  - every completer carries `model`, the gateway route's name;
  - the round_trip and quality checks record `model` and `family` in `detail`;
  - `model_families` (Proposed) maps whole-word tokens of the route name to a family;
  - round_trip runs only when both the round-trip model's family and the phraser's are known and differ, else it's undecidable with `round_trip_model_missing`, as job_params 1.5 already says. No job_params change.
- **Red:** ai-engineer's `test_wi_m3g_01_benchmark_lists_are_the_contract_lists` (`contracts/benchmark.py` `CODES`), until `undecidable` follows `question_in_context`. qa's `test_m3_package_contracts_v1.py` and `test_wi_m3_20_question_set.py` pass. That's why it's on this stack.
- **Not a contract:** `.harness/sprints/008/ai-engineer/interfaces.md` §3.3 is the lane's file. ai-engineer adds the quality slot and the `model` attribute there, as these answers say.
- **Consumers:** ai-engineer (`contracts/benchmark.py` `CODES`; `generate/qualify*.py`, `phrase.py`, `ported/concepts.py`; interfaces.md §3.3), app-backend (serves `qualification` as stored, no change), app-frontend (review cards show the exclusion reason as a code, no change), qa (F-083 and F-084 oracles). All stay on major 1. Notice: requests/ai-engineer/2026-11-05-architect-ai-engineer-qualify-checks-answer.md.
Request: requests/architect/2026-11-05-ai-engineer-architect-qualify-checks-contract.md (origin/slice-008/ai-engineer--qualify 963d67a6; Q-05 and Q-06 from the lead's brief, before they reached the file).

## package/benchmark.yaml v1.2 and package/mlflow_conventions.yaml v1.8 (2026-11-05)
Comments and wording only. They make the two files agree on which items a benchmark version's dataset `benchmark_<s>__b<N>` holds. mlflow_conventions 1.7 said "every item of the version", and benchmark §7 said nothing.
- **The rule (the lead's ruling Q-W5-01, the stricter reading):** the dataset holds only the items a run reads, qualification state `qualified` or `ambiguity_test` with `retired_reason` null, held-out items included.
- **Excluded and retired items** are in `benchmark_items` only, with their reasons, so no exclusion is silent there.
- **Why not hold excluded items in the dataset too:** a run names the dataset as its question set, so an excluded item there would be asked unless every reader filtered it. The review cards and the generate summary read `benchmark_items` already.
- **benchmark 1.2:** a §7 bullet with the rule, and that the dataset's record count equals benchmark_items' count of those items.
- **mlflow_conventions 1.8:** the comment corrected, and a `records` line under `datasets.benchmark`. The allowlist is unchanged.
- **Red:** none. The 706 tests that read either file pass on the stack head (38cd6487) with both changes.
- **Re-pin:** none needs a code change; all stay on major 1.
  - ai-engineer's store lane already builds this rule (its request);
  - qa's F-085 oracle reads it;
  - app-backend and app-frontend read `benchmark_items`, unchanged.
- **Consumers:** benchmark (inline): ai-engineer, app-backend, app-frontend, qa. mlflow_conventions (inline): ai-engineer, qa.
Request: requests/architect/2026-11-05-ai-engineer-architect-benchmark-dataset-items.md (origin/slice-008/ai-engineer--store 4a18ad18), answered in requests/ai-engineer/2026-11-05-architect-ai-engineer-benchmark-dataset-items-answer.md.

## package/scope.yaml v1.3 (2026-11-05)
Additive. `cell_id_invalid` (kind `plan_refusal`, `since: "1.3"`), appended last to the exhaustive `codes` list, with a new plan rule.
- **What it is:** `validate_plan` refuses a saved plan whose cell's `cell_id` isn't the ID its own fields give (stale) or appears twice (repeated). The detail is `'<cell_id> stale'` or `'<cell_id> repeated'`.
- **Fail closed:** the whole save is refused and never repaired, because a review decision or a seed may point at the old ID.
- **Why a new code, not `brief_invalid`:** 1.2 defines `brief_invalid` as a brief's model answer. On a saved plan, the screen would show the brief's copy for a user's edit, so the reason would be misreported. The resolve lane used `brief_invalid` meanwhile, as the closest contracted code (4ff15b5f), and asked for this.
- **api half:** staged api 1.17 (slice-007/architect, `.harness/sprints/008/architect/staged/api/openapi.yaml`) adds it to `ScopeErrorResponse.code`: saveScopePlan's 422, with `cell_id` set. It lands with both mirrors on slice-008/stack-api-1-17.
- **Red on this stack until each consumer lands:**
  - ai-engineer's `test_wi_m3g_01_scope_lists_are_the_contract_lists` and `test_wi_m3g_01_refusal_codes_are_read_from_the_yaml` (both compare the YAML's codes with the `CODES` mirror, so one change clears both);
  - qa's `test_scope_1_2_codes_are_appended_last_in_order` (it asserts the 1.2 codes are last).
  The list stays append-only, so the code goes last and qa restates its check.
- **Consumers:** scope (inline): ai-engineer (`CODES`, and `validate_plan` raises it), app-backend and app-frontend (`ScopeErrorCode` via api 1.17), qa. Notices: requests/{ai-engineer,qa}/2026-11-05-architect-*-scope-1-3-cell-id.md.
Request: requests/architect/2026-11-05-ai-engineer-architect-saved-plan-cell-id-code.md (origin/slice-007/ai-engineer--resolve 4ff15b5f).
**M3-G grading** (2026-11-05, frozen ahead for slice 009: F-087, F-079, F-088, F-089). The two entries below. Neither changes a category, owner role, layer, measure, lever, action or destination, so nothing slices 007 and 008 build reads them, and every M2 scorecard and recommendation stays as it is. Both are minors; pins hold at 1. The cut is `.harness/sprints/009/architect/slice-cut.md`. (scope 1.1 and api 1.16, `domain_id` nullable, are on slice-007/stack-m3-contracts and reach this branch through the trunk.)

## package/recommendation.yaml v1.8 (2026-11-05)
**1.7 -> 1.8.** Built on the trunk's 1.7, qa's R6 `not_drafted_lever` comment (201b1a08, its entry above), merged here from slice-006/integration f380b31b. 1.8 keeps 1.7's `draft_reasons` comment as it is. (This bump was first written as 1.7 on slice-007/architect, before the trunk's 1.7 reached this branch, and was renumbered before any consumer pinned it.)

Additive. `generated_benchmark_fix`: a Benchmark fix on a generated item (reference_wrong says the key is wrong, AC-WI-M3G-13.2, ADR-047). It goes through the unchanged `benchmark_fix` lever: owner_role `question_set_author`, action `fix_reference`, destination `benchmark_owner`, never AI-drafted.
- `owner_ref` is the scope's `owners` list plus the scope version's `created_by` (ADR-039 sources 1 and 4). These need no domain read, so the fix doesn't wait for WI-M3-22; with neither readable it's `platform_admin:no_owner_visible`.
- Its `target_ref` is `question:<item_id>`, with the scope, benchmark version, item and pattern in its evidence.
- The item is retired with `key_wrong` in the next version; the recommendation never edits the benchmark.
- `benchmark_corpus.generated_items` says what the corpus holds for generated items: the golden route's SQL as reference_sql, and the recomputed key's cells as reference_value. It's a text rule, not a new `entries` kind, because the engine mirrors that list.
- **Red:** none. On slice-007/architect, the 22 test files that read diagnosis.yaml or recommendation.yaml pass, apart from the two diagnosis mirrors below.
- **Consumers:** ai-engineer (`recommend/`, F-089), app-backend (reads), qa.
Request: the lead's slice-009 brief (2026-11-05); `.harness/sprints/009/architect/requirements.md`.

## package/diagnosis.yaml v1.7 (2026-11-05, written; lands on slice 009's grading stack)
Additive. Frozen now, but not in the live file yet: the full file is `.harness/sprints/009/architect/staged/package/diagnosis.yaml`. On slice-007/architect, the engine's `test_wi_m2_09_the_steps_are_the_contracts` (rules.STEPS) and `test_wi_m2_11_check_and_measure_tables_match_diagnosis_yaml` (scorecard.CHECKS) pin the whole check list, so any new check ID is red until ai-engineer's mirror lands. It goes on slice 009's grading stack: architect first (copying the staged file over the live one), then ai-engineer.
- `route_match` on a generated item: pass when the path reaches a golden route's `accepted_sources`; fail `off_route` when the answer got there another way. `off_route` is a finding, not a miss (`makes_miss: false`). Not evaluable with `no_citations`.
- New checks, each `measure: null`:
  - `source_certified` (`makes_miss: false`; not evaluable with `certification_unknown`);
  - `deprecated_cited` (places `stale_context` for the asset's owner);
  - `relay_match` (routing keys only; `relay_mismatch` is a finding about Genie One, with no diagnosis or recommendation);
  - `rubric:<rubric_id>` (a template: one AI judge per rubric item, uncalibrated, in no percentage).
- `reference_wrong` on a generated item uses the key prepare recomputed. A `key_wrong` verdict places `benchmark_fix` for the scope's owners (recommendation 1.8). On a routing key it never runs: not evaluable with `routing_key`.
- A new optional key, `makes_miss` (default true).
- **Red when it lands:** those two engine mirrors. Nothing in app-backend (its test pins only the checks that carry a measure, and every new one has `measure: null`) and nothing in qa (`since: M1` filter).
- **Consumers:** ai-engineer (`attribution/rules.py`, `report/scorecard.py`, `scorers/route.py`, `scorers/rubric.py`, `scorers/reference_wrong.py`), app-backend (the scorecard by strength, F-091), qa.
Request: as above. access_leak (F-105) is diagnosis 1.8, later.

## package/observation.yaml v1.8 (2026-11-05)
Comments and descriptions only, on `genie_one_tool_calls`. Pins hold at 1.
- **The rules F-101 built, now in the contract** (ai-engineer's report, Q-2): a gateway row is the ask's by the evaluation identity and WI-M2-01's window (the rows carry no run marker); an audit row by its conversation and the run's User-Agent marker; a gateway and an audit entry are one call within 5 s with the same service and tool; and a gateway row two asks share is neither's.
- **Why in the contract, not left in the engine:** they decide which entries an observation holds, and qa's oracle has to rebuild them from raw rows without copying the engine's code. The two new path-reason codes are values a reader sees, as `lineage_unread` was in 1.5.
- **The 5 s is Proposed** (R-34): qa measures the gateway-to-audit gaps on the first dev run where Genie One calls a tool, and it gates nothing until then. The window isn't new: it's WI-M2-01's (30 s, design §6.6).
- **Also stated:** the allow-listed values (a plain-identifier name or `unrecognised`; status ok | error | denied | unknown, with the mapping), that nothing else from a row is kept, and when the field is null or gets `genie_one_tool_calls_unread`, `genie_one_tool_calls_ambiguous` or a `no_access` code.
- **Not changed:** the schema. `status` stays a string, so no mirror moves.
- **Red:** none expected (comments and descriptions; observation.yaml is identical on the stack and this branch).
- **Consumers:** ai-engineer (writes it from b8bf9d0a on slice-007/stack-m3-contracts; no change), qa (F-101's oracle and the 5 s measurement), app-backend (passes `path_reasons` through, an unknown code as itself; no change).
- **Not in this entry:** api 1.17, `PathEvent.kind` gaining `tool_call` for the drawer (F-110). It turns the backend and frontend mirrors red, so it lands on a stack with both, architect's bump first.
Request: the lead's dispatch on ai-engineer's F-101 report (`.harness/sprints/007/ai-engineer/lanes/contracts/report-f101.md`, origin/slice-007/ai-engineer--contracts 5c0da20a)

## package/observation.yaml v1.9 (2026-11-05)
Comments and descriptions only, on `genie_one_tool_calls`. Pins hold at 1. It tightens 1.8's rule, failing closed (F-101 review r2).
- **Only an audit row establishes a call:** a genieChat `mcpToolInvocation` carrying the ask's `conversation_id` and the run's User-Agent marker. Each makes one entry, source `audit`.
- **A gateway row only adds to an established call.** It gives the entry its latency and status when it matches by 1.8's rules (identity, not our own service, WI-M2-01's window, the same recognised service and tool, the Proposed 5 s). A gateway row matching no established call is dropped. Under 1.8 it was its own entry, which could credit an ask with another ask's call, since gateway rows carry no run marker.
- **What follows:**
  - an entry with no matching gateway row has `latency_ms` null and the audit row's status;
  - a gateway row two asks share adds to neither, with `genie_one_tool_calls_ambiguous`;
  - with audit unreadable the field is null with audit's `no_access` code;
  - `source` keeps `gateway` for rows written before 1.9 only.
- **Docs:** AC-WI-M3-08.1 and .2 reworded to match, in the implementation plan and F-101's steps. AC .5 is unchanged.
- **Red:** none from the contract (comments and descriptions). It changes what `tracing/gateway_join.py` must do: ai-engineer moves the build to it under F-101's review fix.
- **Consumers:** ai-engineer (the build, its lane's requirements and report), qa (F-101's oracle builds entries from audit rows alone), app-backend (no change). Notices: the 1.9 sections added to requests/{ai-engineer,qa}/2026-11-05-architect-*-f101.md.
Request: the lead's message on F-101 review r2 (2026-11-05: AC .1 reworded; the fail-closed decision on R2).

## api/openapi.yaml v1.17 (2026-11-05, written; landed on feature/genie-one-eval 2026-11-08)
Additive. `PathEvent.kind` gains `tool_call`, so `GET /runs/{run_id}/questions/{question_id}` returns Genie One's own tool calls on the path instead of the backend dropping them (F-110, AC-WI-M3-08.6). The kind's description gives the event's shape: ref `<service>:<tool>`, label observed, `at` null when untimed, per observation 1.7 and 1.9.
- **Where it is:** live at `.harness/contracts/api/openapi.yaml` on feature/genie-one-eval since 2026-11-08 (the architect commit "api 1.17 promoted, with generate_running and the round-trip endpoint in generate_not_configured"), built on the live 1.16. In all it adds: `PathEvent.kind` `tool_call`; `ScopeErrorResponse.code` `brief_invalid`, `semantics_missing`, `cell_id_invalid` and `generate_running`; `brief_call_failed` as 502 Upstream; `BenchmarkItem.retired_reason` `over_target`; `PersonaUpsertRequest`'s allow-lists; and the wider `generate_not_configured`. History: it was written as `.harness/sprints/008/architect/staged/api/openapi.yaml` to land first on a slice-008 stack (slice-008/stack-api-1-17); no stack was cut, and the staged file, which differed from the live 1.16 by exactly the 1.17 changes, was copied over the live one instead.
- **Added at promotion (batch 4 review P1-2, the lead's ruling, 2026-11-08):**
  - `ScopeErrorResponse.code` gains `generate_running`: 409 on `POST /scopes/{scope_id}/generate` when a generate run for the scope is queued or running, and nothing is started. Reason: two starts for one scope each wrote a row and started a job, so two runs raced for the same benchmark version (F-095's open item 1). A run counts until Jobs reports that its job run has ended or no longer has it (while Jobs can't be read, for at most 72 hours after its start); a start with no job run recorded counts for 15 minutes, then only while Jobs shows its run active. Two colliding starts may both be refused (fail closed), each leaving its own row `cancelled`; starting again after a moment succeeds.
  - `generate_not_configured` also covers a round-trip endpoint (package/job_params.yaml 1.5 `round_trip_endpoint`) that is unset, of no known family, or of the phraser's model family (package/benchmark.yaml 1.1 `model_families`). Reason: such a run fails qualify with `round_trip_model_missing` and no item qualifies, so it costs a whole run for nothing (F-095's open item 2). It isn't started.
- **Mirrors:** app-backend's (`backend/models.py`, the start lock and the endpoint check) land in the next commit on this branch; app-frontend's `PathEventKind`, `ScopeErrorCode`, the retired reason and the persona constraints follow. Before promotion, the red tests on the staged file were app-backend's `test_wi_m1_13_models_match_contract_schemas_field_for_field` and `test_wi_m2_28_..._field_for_field[PathEvent]`. qa's contract suite passes on the promoted file; pins hold at 1.
- **Also in 1.17 (the resolve lane's review, P0):** `ScopeErrorResponse.code` gains `brief_invalid` (422 on `POST /plan/brief`) and `semantics_missing` (409 on the plan routes, `asset` names it). These are package/scope.yaml 1.2's new codes, on slice-007/stack-m3-contracts. The engine's `brief_call_failed` is a 502 Upstream, so it never needs an API code. This adds a value to the backend's `ScopeErrorCode` `Literal` and the frontend's `ScopeErrorCode` union, so S8-11 and S8-12 add those too. The brief route itself is built in slice 008 (F-095, S8-04), after this stack.
- **Order (planned for the stack, kept on the branch):** architect, app-backend's mirror (S8-11), app-frontend's mirror (S8-12), qa's pins, F-110's screen (S8-13).
- **Also in 1.17 (F-098 Q-02, app-backend's `persona-allow-lists` request):** `PersonaUpsertRequest` states the backend's allow-lists. `role_group` is `^[A-Za-z0-9][A-Za-z0-9 ._-]{0,127}$`, because it's printed into the `CREATE GROUP` and `GRANT` SQL a person runs. `name` is 1 to 100 characters with no control characters. `description` is null, or at most 2000 characters with no control characters except tab and newline. The backend already enforces them, so its validators become these patterns at re-pin. Also `cell_id_invalid` (scope 1.3): 422 on `PUT /plan` with `cell_id` set.
- **Consumers:** app-backend (`backend/models.py` `PathEvent`), app-frontend (`PathEventKind`, `PathTimeline.tsx`), qa (pins). Notices: requests/{app-backend,app-frontend}/2026-11-05-architect-*-api-1-17.md.
- **Not on this stack: observation 1.8 and 1.9.** Both are comments and descriptions only and turn nothing red. `check.sh` passed with 1.8 on slice-007/architect (0ed71b0a), and the 524 tests that read observation.yaml pass with 1.9. So they need no stack: they reach the trunk with slice-007/architect itself, through the merge queue, before slice 008 opens.
Request: the lead's message placing F-110 and api 1.17 (2026-11-05).

## package/mlflow_conventions.yaml v1.9 (2026-11-05, written; lands on a stack with ai-engineer's mirror)
Additive, one list. `prompts.ids` gains `phrase_question` (the phraser, `generate/phrase.py` `PHRASE_V1`, F-081) and `plan_brief` (the planner's brief call, `generate/plan.py` `PLAN_BRIEF_V1`, F-077). Both are `GraderPrompt` constants kept beside their modules, with their text hashes pinned by their own tests, and both call the gateway route (ADR-020). Minor; pins hold at 1.
- **Where it is:** `.harness/sprints/008/architect/staged/package/mlflow_conventions.yaml`, built on the 1.8 of slice-007/stack-m3-contracts.
- **Why staged:** `test_wi_m2_34_mirror.py` compares `prompts.ids` with `contracts/mlflow_conventions.py` `PROMPT_IDS` as a whole list, and `PROMPT_IDS` lists neither. A live 1.9 is red until ai-engineer's role session (not a lane) adds both.
- **Order on its stack:** architect (the staged file over the live one), then ai-engineer's `PROMPT_IDS`.
- **Consumers:** ai-engineer, qa.
Request: requests/architect/2026-11-05-ai-engineer-architect-phrase-prompt-id.md (slice-007/ai-engineer--semantics) and 2026-11-05-ai-engineer-architect-plan-brief-prompt-id.md (slice-007/ai-engineer--resolve); answered in requests/ai-engineer/2026-11-05-architect-ai-engineer-planned-stop-rulings.md.

## package/benchmark.yaml v1.3 (2026-11-06)
Additive. The fail-closed rules the F-078 and F-085/F-086 reviews (round 1) asked for, decided by the lead.
- **`retired_reasons` gains `over_target`:** a qualified fresh item beyond what the plan's target needs is stored with that reason, so no built item is dropped silently. It is in no dataset and never carried (review R3).
- **§7:**
  - A version with no item a run could read is still written to `benchmark_items` (its exclusions on record), with no dataset, and its run fails `store: none_qualified` (R3).
  - A failed or partial run's `benchmark_version` is the version the store step wrote rows for, else null; the assigned version is never published on its own (R6).
- **§8 `generate_errors`:** every code `generate_runs.error` carries, by phase, and `phase_error <ErrorClass>` from the entry point's allow-list or `other` (R5). New codes: `no_cells`, `none_qualified`, `module_unavailable`, `phase_error`.
- **`trusted`:** only when the curated statement's key equals the key of the cell's own `MEASURE()` statement over the same metric view. A table cell has no proof without a model, so it is excluded `route_error:CuratedUnproven`; a key that differs is `route_error:CuratedMismatch` (routes review 5). AC-WI-M3G-05.2's wording is unchanged and goes to the human.
- **`route_error:<ErrorClass>`:** the class from the shared allow-list (`generate/qualify_checks.py`), the route's own classes, or `other` (routes review 2).
- **`GenerateSummary`:** `qualified` and `strength_split` leave out items stored `over_target`, and `retired_count`'s description names them, since it counts them (batch 1 review P2-2). Descriptions only; no field changes.
- **Consumers:** ai-engineer (`contracts/benchmark.py` `RETIRED_REASONS`, `GENERATE_ERRORS`, `CODES`; `store/ddl.py`'s comment), app-backend and app-frontend (`over_target` through api 1.17, staged), qa (no pin change).
Request: `.harness/reports/review-slice-008-store-r1.md` and `review-slice-008-routes-r1.md`, fixed in phase 1 batch 1.

## uc/genie_one_eval.yaml v1.17 (2026-11-06)
Comments only: `benchmark_items.retired_reason` lists `over_target` (benchmark 1.3). `store/ddl.py` carries the same comment.
Request: as benchmark 1.3.

## api/openapi.yaml v1.17, staged (2026-11-06 addition)
The staged 1.17 (`.harness/sprints/008/architect/staged/api/openapi.yaml`) also gains `over_target` in `BenchmarkItem.retired_reason`. `backend/models.py` and `frontend/src/types/index.ts` mirror it when 1.17 is promoted with F-110; until then the item routes are 501 stubs, so no reply can carry it.
Request: as benchmark 1.3.

## api/openapi.yaml v1.18 (2026-11-08, phase 3 batch 6, the lead)
Additive. `ScopeErrorResponse.code` gains `user_timezone_missing`: 422 on `POST /scopes/{scope_id}/generate` when the scope version has no `user_timezone`, with `field` `definition.user_timezone`. It's checked first, after the 404s and before every 409, and nothing is written or started. Reason: the job's route phase pins relative dates to the scope's zone, so such a run started a job and then failed (`scopes.definition_json: no user_timezone`), the phase-3 live finding A.
- **Mirrors (same commit):** app-backend (`backend/models.py` `ScopeErrorResponse.code`, the check in `services/genie_one_eval_scopes.py` `start_generate`); app-frontend (`ScopeErrorCode`, the `startGenerate` 422 allow-list and its copy, and a new scope created in the app carrying the browser's IANA zone, so the app's own scopes aren't refused). Minor; pins stay at 1.
- **Also:** `GenerateSummary.excluded_by_reason`'s description mirrors package/benchmark.yaml 1.5 (descriptions only).
- **AC:** `AC-WI-M3G-19.6` (F-095); the app's default zone is `AC-WI-M3G-16.4` (F-092), the lead's call with the ruling.
Request: `.harness/human/2026-11-08-phase-3-findings-rulings.md`, "A".

## package/benchmark.yaml v1.5 (2026-11-08, phase 3 batch 6, the lead)
Additive, descriptions and one code. `GenerateSummary.excluded_by_reason` counts each planned item that didn't qualify once: a cell excluded at route or phrase counts its whole `target_count`; a routed cell's targets beyond its one question count under the new code `phrase:one_per_cell`; an excluded item counts under the first of its reasons. So `planned` = `qualified` + the counts + the fresh items stored `over_target`. The shortfall alone never makes a run partial; a run is still partial when any reason of any excluded item is a route error (other than `PatternRejected`) or undecidable. Reason: the summary mixed cells and items, so 14 of a live run's 30 planned items had no reason (finding B).
- **Mirrors (same commit):** ai-engineer (`contracts/benchmark.py` `ONE_PER_CELL` in `CODES`; `jobs/generate_entry.py` `_summary` and `_machinery_lost`). No backend or frontend reader computes from the counts. Minor; pins stay at 1.
- **Also:** the `GenerateSummary` example's status is `partial`, as its route error makes it.
- **AC:** `AC-WI-M3G-10.4` (F-086).
Request: as api 1.18, "B".

## package/mlflow_conventions.yaml v1.9 (2026-11-08, phase 3 batch 7, the lead; supersedes the staged 1.9 of 2026-11-05)
Additive. The Prompt Registry and the judges (ADR-053, F-109, F-128). The staged 1.9's two prompt ids land with it.
- **`prompts`:** `ids` holds every generator's prompt as well as the graders' (`plan_brief`, `phrase_question`, `route_sql`, `round_trip_sql`, `question_quality`, `repair_question`). `registry`: each prompt is `<catalog>.<schema>.<prompt_id>` in the engine schema, registered once per version with the tags `g1e.version` and `g1e.sha256`, found by those tags (the lowest of two, so two jobs that register at once use one version) and loaded by version number, never by alias. Errors are `prompt_registry_unavailable` and `prompt_mismatch`, codes only. Nothing falls back to the package's text. `recorded`: prepare's `prepare.prompts: <code>` (uc 1.18) and the generate job's `resolve: <code>`.
- **`judges`:** the AI checks are `make_judge` judges on the gateway route, built only in `scorers/ai.py` (the route contract). They run inside `evaluate` on each repeat's verified trace, and the rows are the cascade's second pass over their answers. A repeat with no verified trace is `no_trace`. Our model count ticks once per judge call; MLflow's own retries sit inside it. The generate job's quality check is a pick-one judge called directly.
- **Feedback:** an AI check's Feedback gains `g1e.prompt_uri` (the registry version read) and `g1e.verdict` (the judge's answer). `value` stays the row's outcome.
- **Allowlist:** `scorers/prompts/registry.py` may call `register_prompt`, `load_prompt`, `search_prompts` and `MlflowClient` (for `search_prompt_versions`). `register_prompt` and `load_prompt` leave `forbidden_everywhere`; `set_prompt_alias` stays there. `not_used` gains the built-in judges (no `base_url` or headers in 3.11.1) and prompt aliases.
- **Mirrors (same commit):** ai-engineer (`contracts/mlflow_conventions.py`; `scorers/prompts/registry.py`, `scorers/judges.py`, `scorers/ai.py` `Judge`; `pipeline.py`; `jobs/generate_entry.py`); app-backend (the planner's completer reads the registry); app-frontend (`REASON_TEXT` gains `no_trace`, `prompt_registry_unavailable`, `prompt_mismatch`). Minor; pins stay at 1.
- **AC:** `AC-WI-M3a-02.1` to `.5`, `AC-WI-M3G-21.1`, `.3` to `.6`. `AC-WI-M3G-21.2` (the judges against `LlmGrader` on the recorded fixtures) runs live after the grant.
Request: the human's batch 7 instruction (2026-11-08); grant request `.harness/requests/human/2026-11-08-lead-human-prompt-registry-grant.md`.

## package/benchmark.yaml v1.6 (2026-11-08, phase 3 batch 7, the lead)
Additive. Finding C (no metric-view round trip of generate run 2 reproduced: every failed statement was `METRIC_VIEW_MISSING_MEASURE_FUNCTION`), and quality as a judge (F-128).
- **§4 layering:** the round-trip metadata holds the asset's `kind` and a metric view's measure names, and `round_trip_sql@2` reads each measure with `MEASURE()`. The quality call is unchanged: the question, the asset's name and columns.
- **§4 undecidable:** an unusable round-trip answer is undecidable `unusable_answer`; SQL the warehouse refused with an error that opens with its `[CLASS]`, not an access error, is undecidable `round_trip_sql_error`, with `detail.error_class` that class, never the message; any other failure to run it (access, a cancel, the transport, a timeout) is undecidable `execution_error`. So only `key_not_reproduced` makes an ambiguity test. `round_trip_sql_failed` is no longer written; it stays for stored items.
- **§4 quality:** a pick-one judge on `llm_endpoint` (`question_quality@2`), choosing `pass`, `judged_unrealistic`, `judged_ambiguous` or `hints_answer`. An answer off those is undecidable `unusable_answer`.
- **Check detail:** round_trip records `prompt` and `phraser_prompt`, and quality records `prompt`.
- **§8 `generate_errors`:** `resolve` gains `prompt_registry_unavailable` and `prompt_mismatch` (mlflow_conventions 1.9).
- **Mirrors (same commit):** ai-engineer (`contracts/benchmark.py` `GENERATE_ERRORS`; `generate/qualify.py`; `jobs/generate_entry.py`). No backend or frontend reader changes. Minor; pins stay at 1.
- **AC:** `AC-WI-M3G-08.8`, `.9` (F-084), `AC-WI-M3G-21.5`.
Request: `.harness/human/2026-11-08-phase-3-findings-rulings.md`, "C"; the human's batch 7 instruction.

## api/openapi.yaml v1.19 (2026-11-08, phase 3 batch 7, the lead)
Additive. `x-grant-ids` gains `app_sp.engine_schema.prompt_registry`: `CREATE FUNCTION, EXECUTE` on `<catalog>.genie_one_eval` for the app service principal. It's optional and M3-G, shown once M2 is installed, and probed with `grants.get_effective` on the schema. A missing grant never blocks Start: the AI checks are not evaluable `prompt_registry_unavailable`, and a generate run fails at resolve with it.
- **Mirrors (same commit):** app-backend (`services/genie_one_eval_grants.py` `GRANTS`); docs (permissions.md §3 and the runbook's checklist table). The frontend reads rows from `GET /config`, so it doesn't change. Minor; pins stay at 1.
- **AC:** `AC-WI-M3a-02.4` (F-109).
Request: as mlflow_conventions 1.9.

## uc/genie_one_eval.yaml v1.18 (2026-11-08, phase 3 batch 7, the lead)
Comments only. `runs.config_json.mlflow_errors` takes `prepare.prompts: <code>`, with code `prompt_registry_unavailable` or `prompt_mismatch`, when the Prompt Registry can't give a prompt the runner sends (F-109). It's recorded once, and the run goes on with its AI checks not evaluable with that code. It is the one entry whose value is a code, not an exception class. mlflow_conventions 1.9 `prompts.registry.recorded` names it beside the generate job's `resolve: <code>`. No column changes; pins stay at 1.
- **Consumers:** ai-engineer (`pipeline.py` `PROMPTS_STEP`, the writer). The backend, the frontend and the report don't read `mlflow_errors`; the pipeline's one reader matches `prepare.snapshot:` by prefix, which this entry doesn't share.
Request: batch 7 review r1 P1-3 (`.harness/reports/review-cursor-batch-7.md`).

## package/mlflow_conventions.yaml v1.10 (2026-11-09, the first live sync on dev, the lead)
A fix. `prompts.registry.version_tags` are `g1e_version` and `g1e_sha256`, not `g1e.version` and `g1e.sha256`. Unity Catalog refuses a prompt tag key with a dot (`INVALID_PARAMETER_VALUE`, its message naming the key's characters), so `register_prompt`'s first call, `create_prompt`, failed and generate 3 of 4 failed `resolve: prompt_registry_unavailable`. Nothing was ever registered under the old keys, so there's nothing to migrate. ADR-053's third unchecked item held: a prompt that doesn't exist yet reads `NOT_FOUND`.
- **Mirrors (same commit):** ai-engineer (`contracts/mlflow_conventions.py`); the MLflow-name guard (`test_wi_m2_34_guards.py`) protects the two keys exactly, since they no longer start `g1e.`.
- **AC:** `AC-WI-M3a-02.1` (the tags). Minor; pins stay at 1.
Request: the human's "go ahead with the deploy, and checks" (2026-11-09).

## api/openapi.yaml v1.20 (2026-11-09, the lead)
A fix. `x-grant-ids` `app_sp.engine_schema.prompt_registry` is `CREATE FUNCTION, EXECUTE, MANAGE`. Run as the app service principal on dev with the 1.19 grant, every Prompt Registry call was `PERMISSION_DENIED`: the first read, `create_prompt`, `register_prompt` and `load_prompt`. With `MANAGE` added the first sync registered and loaded. Databricks' Prompt Registry docs name all three "to view or create prompts". The row showed ok without it, so the checklist missed the cause. `ALL PRIVILEGES` leaves `MANAGE` out, so `MANAGE` counts only when held, or for the schema's owner.
- **Mirrors (same commit):** app-backend (`services/genie_one_eval_grants.py`: the row, and `_has_all`, which no longer counts `ALL_PRIVILEGES` for `MANAGE`, `EXTERNAL_USE_SCHEMA`, `EXTERNAL_USE_LOCATION` or `READ_METADATA`); the installers (`scripts/deploy_lib/uc.py` `GENIE_ONE_EVAL_SCHEMA_PRIVILEGES` and its SQL, which `grant_permissions.py` imports; the human's direction); docs (permissions.md; the runbook links the row and is unchanged). The frontend reads rows from `GET /config`. Minor; pins stay at 1.
- **AC:** `AC-WI-M3a-02.4` (F-109).
Request: the human's ruling (2026-11-09): `MANAGE` on the engine schema itself, not a separate prompts schema.

## package/mlflow_conventions.yaml v1.11 (2026-11-09, the lead)
Comments only. `prompt_registry_unavailable`'s grants are `CREATE FUNCTION`, `EXECUTE` and `MANAGE` on the schema (api 1.20).
- **Mirrors (same commit):** ai-engineer (`scorers/prompts/registry.py`'s docstring). Minor; pins stay at 1.
Request: as api 1.20.

## package/benchmark.yaml v1.7 (2026-11-09, the lead)
A fix. An item the version carries is earlier than every fresh candidate (§5): a candidate with its ID fails `duplicate` (`duplicate_of` names it) and runs no other check, so no gate model call (round_trip, quality or repair; the phrase call that wrote it has already run). It isn't stored, since the carried row holds the key; GenerateSummary counts it under `duplicate:duplicate_of`. A carried item collides by `item_id` only: §4's one-per-`pattern_id` rule holds among one generate's candidates. §5 also says an ambiguity_test keeps the ID of the keyed item it was built as. Generate 4 of 4 on dev rebuilt the cells of version 1's nine ambiguity tests as keyed items under the same IDs, and the store refused version 2 ("listed twice") with nothing written: 1.6 said the later item fails `duplicate`, but the gate never saw the carried items.
- **Mirrors (same commit):** ai-engineer (`generate/qualify.py` takes `carried`; `generate/store.py` gains `carried_ids` and leaves out the gate's carried-duplicate exclusion, refusing any other fresh item with a carried ID and a version whose carried items changed after the gate read them; `jobs/generate_entry.py` reads the IDs once at qualify and passes them to both). Minor; pins stay at 1.
- **AC:** `AC-WI-M3G-09.5` (F-085).
Request: the human's ruling (2026-11-09): the carried item wins.

## package/benchmark.yaml v1.8 (2026-11-09, the lead)
A fix, at the root of the metric-view losses ([ADR-055](../../docs/docs/platform/genie-one-eval/decisions.md#adr-055-one-owner-of-metric-view-queries)). A governed cell may be a lookup, with no measure: `generate/measure_sql.py` builds it, with no model call, and its concept is curated SQL's, `<name>.lookup`. A time grain truncates the time dimension the cell's `group_by` names, else the view's only one. `route_sql@3` and `round_trip_sql@3` send one rule text (`generate/mv_lint.py` `RULES`), and SQL over a metric view that the lint flags is never run (a pre-check: the warehouse still refuses what it misses): a route's is `route_error:MetricViewMisuse`, a round trip's is undecidable `metric_view_misuse` with `detail.violations`, its rule codes. `degenerate_key` reads a lookup's `group_by` columns, refusing one NULL in every row and undecidable `no_group_column` without them. No field, code key or hash input changes.
- **Mirrors (same commit):** ai-engineer (`generate/semantics.py` reads the catalog's roles; `generate/measure_sql.py` builds lookups and `values_sql`; `generate/mv_lint.py` is new; `generate/route.py` and `generate/qualify.py` send `RULES` and lint; `generate/qualify_checks.py`'s lookup `degenerate_key`; `generate/ported/concepts.py`'s lookup concept; `generate/plan.py` gives each time dimension its own cell). Minor; pins stay at 1.
- **AC:** AC-WI-M3G-03.5, 03.6, 04.6, 05.6, 08.10 and 08.11, the `test_wi_m3g_*_adr055_*` tests (F-076, F-077, F-078, F-083, F-084).
Request: requests/done/2026-11-09-lead-human-route-losses.md and the human's go-ahead (2026-11-09).

## uc/genie_one_eval.yaml v1.19 (2026-11-09, UX v2's M2 set, the lead)
Additive. Three tables: `baselines` (append-only; the newest `set_at` wins; with no row, the baseline is the set's first run that succeeded, by `started_at` then `run_id`, read and never written; `started_at` doesn't move on a repair), `fix_applications` (append-only; the newest wins) and `verifications` (one row per fix and retest run, written by publish). The backend bootstraps `baselines` and `fix_applications`, which only it writes, with `CREATE TABLE IF NOT EXISTS` and `store/ddl.py`'s columns, as it does for M3's tables; it never alters or drops one. `runs.status` `cancelled` is the router's: `POST /runs/{run_id}/cancel` writes it after cancelling the job run of a row it read queued or running, never over `succeeded` or `partial` (a `failed` there is the stopped task's own write, which can land first); `runs.error` is `cancel: <caller>`, with the stopped task's own error after it in parentheses when that landed first, and a phase's status write never replaces it, so a cancelled run stays cancelled through a Jobs repair.
- **Mirrors (same commit):** ai-engineer (`store/ddl.py` `BASELINES`, `FIX_APPLICATIONS`, `VERIFICATIONS` in `TABLES`; `store/writer.py` `update_run` leaves a cancelled row's status as it is; `store/fake.py` takes the `<>` it writes); app-backend (`services/genie_one_eval_store.py` writes and reads `baselines` and the cancel and bootstraps the table, `services/genie_one_eval_scopes.py` bootstraps through it, `services/genie_one_eval_results.py` reads them). Minor; pins stay at 1.
- **AC:** `AC-WI-UX2-18.1`, `18.7`, `18.8` (F-130); `AC-WI-UX2-19.1`, `19.5` (F-131).
Request: the human's go-ahead on the UX v2 M2 plan (2026-11-09).

## api/openapi.yaml v1.21 (2026-11-09, UX v2's M2 set, the lead)
Additive. Routes: `GET /runs/{run_id}/changes` (what changed against the baseline or `?with=` another run of the set; never 409: a pair that can't be compared says why, with every count null), `POST /runs/{run_id}/baseline`, `POST /runs/{run_id}/cancel`, and the WI-UX2-19 routes `POST /recommendations/{recommendation_id}/applied`, `POST /recommendations/{recommendation_id}/retest` and `POST /recommendations/retest`, which answer 501 until it lands. Schemas: `RunBaseline`, `RunHeadline`, `ChangeSummary`, `RunChanges`, `CancelRunResponse`, `RouteStage`, `FixApplication`, `Verification`, `RetestRequest`. Optional fields: `RunSummary` `headline`, `baseline`, `vs_baseline`, `eval_principal`, `fixes_waiting`, `retest_of`; `ObservationView.route`; `QuestionDetail.miss_stage`; `Recommendation` `fix_state`, `applied`, `verification`. Comparing needs the same identity: `app`, or `eval_sp` with the same pinned principal; an `eval_sp` run with no pin is `identity_unknown`. `compareRuns` is unchanged.
- **Mirrors (same commit):** app-backend (`models.py`; the router; `services/genie_one_eval_results.py`, `_store.py`, `_jobs.py` `cancel_run`); app-frontend (`types/index.ts` and its type tests; `lib/api.ts`, a client function for each new route, with `lib/genie-one-eval-ux2-api.test.ts`). Minor; pins stay at 1.
- **AC:** `AC-WI-UX2-18.1` to `18.8` (F-130); the WI-UX2-19 shapes for `AC-WI-UX2-19.1` to `19.5` (F-131).
Request: the human's go-ahead on the UX v2 M2 plan (2026-11-09).

## uc/genie_one_eval.yaml v1.20 (2026-11-10, UX v2's M2 set, batch D)
Additive. `runs.config_json.retest` is the router's record of a retest, written in the row it inserts: `{schema_version: 1, recommendation_ids, question_ids, fixes: [{recommendation_id, question_ids, before_run_id, applied_at}], target_version, must_never_break_ref}`. Prepare keeps it, pins the before runs' dataset and refuses a digest other than `target_version`, then asks the fixes' questions plus every question of the must-never-break dataset, each row with its own kind; anything it can't match is `prepare: retest <reason>`, before any clear or ask. A run's question rows may mix kinds only when its `config_json` records a retest. A retest is no set's run: it is never a baseline, never a fix's before run, never the set's first run and never listed among a dataset's runs. `verifications.must_never_break_breaks` holds `{schema_version: 1, question_ids, status, unproven_ids}`: a must-never-break question breaks when it is wrong now and right at its newest earlier reading (same identity, repeats, scope, question text and expectations, in a ready run that finished before the fix's newest application, at most 10 runs back); one wrong now with no earlier reading, or right then and not read now, is `unproven` and blocks verified. With no must-never-break run the verdict reads the fix's questions alone, `no_set`. A full run of the set verifies each applied fix whose before run it can compare with, and reads no must-never-break questions, so it never verifies (`not_read`, AC-WI-UX2-19.6).
- **Mirrors (same commit):** ai-engineer (`verify/` is new: `verdict.py`, the precedence and the exact sign test; `retest.py`, the record and its questions; `publish.py`, the verdict at publish before the cost count; `pipeline.py` prepare and publish; `store/reader.py` reads fixes and verifications and leaves retests out of the freshness baseline; `store/writer.py` `upsert_verifications`; `store/fake.py` takes `IS NOT NULL`); app-backend (`services/genie_one_eval_fixes.py` is new; `_store.py` writes `fix_applications` and leaves retests out of the set's reads; `_results.py` `fix_state`, `retest_of`, no `set_kind` for a retest). Minor; pins stay at 1.
- **AC:** `AC-WI-UX2-19.1` to `19.8` (F-131).
Request: the human's ruling (2026-11-10): one run, the must-never-break questions compared with their newest earlier reading, and with no must-never-break set the verdict uses the fix's questions alone.

## package/mlflow_conventions.yaml v1.12 (2026-11-10, UX v2's M2 set, batch D)
Additive. A retest pins a second dataset, the set's must-never-break one: run tags `g1e.must_never_break_version` (its digest) and `g1e.must_never_break_dataset_id`, only on a retest that has one. The input stays the target dataset. A retest's traces carry `g1e.set_kind` "", since its questions mix kinds.
- **Mirrors (same commit):** ai-engineer (`contracts/mlflow_conventions.py` `MUST_NEVER_BREAK_VERSION`, `MUST_NEVER_BREAK_DATASET_ID` in `RUN_TAGS`; `pipeline.py` sets them). Minor; pins stay at 1.
- **AC:** `AC-WI-UX2-19.2` (F-131).
Request: as uc 1.20.

## api/openapi.yaml v1.22 (2026-11-10, UX v2's M2 set, batch D)
The WI-UX2-19 routes are built and lose their 501. `POST /recommendations/{recommendation_id}/applied` appends a `fix_applications` row with the set's newest finished run before now that isn't a retest; marking it again appends another, and only a verification written after the newest application counts for `fix_state`. `POST /recommendations/{recommendation_id}/retest` and `POST /recommendations/retest` start one run (uc 1.20 `config_json.retest`) with the before run's pinned dataset, identity and repeats and history cleared: 409 when a fix isn't applied, has no finished run before it or one that pinned no dataset, the before runs differ in version, identity or repeats, the identity isn't the one the app asks as now, the experiment folder isn't sent, or another run is going for the identity; 422 when a fix names no questions or one its before run didn't ask. `Verification.must_never_break` (`checked`, `no_set`, `not_read`, `unproven`) is required. `setRunAsBaseline` answers 409 for a retest. `fixes_waiting` counts only fixes never marked applied.
- **Mirrors (same commit):** app-backend (`models.py` `Verification`; the router's three routes and the shared start; `services/genie_one_eval_fixes.py`); app-frontend (`types/index.ts` `MustNeverBreakStatus`; `lib/api.ts`, the three functions return their types; `lib/genie-one-eval-ux2-api.test.ts`). Minor; pins stay at 1.
- **AC:** `AC-WI-UX2-19.1` to `19.8` (F-131).
Request: as uc 1.20.

## api/openapi.yaml v1.23 (2026-11-10, UX v2's M2 set, batch D)
Additive. `ObservationView.query_results` (default `[]`) is each query item's result as the ask recorded it in the observation's `result`: `{item_id, columns (names), row_count, rows (the recorded sample's first 50), rows_cut}`. Nothing is re-run; a malformed result is skipped. The Question panel's Show table replays it. It goes to the same callers as the question route's check evidence, which already carries a differing row.
- **Mirrors (same commit):** app-backend (`models.py` `QueryResultView`, `QUERY_RESULT_ROWS`; `_results.py` `_query_results`); app-frontend (`types/index.ts` `QueryResultView`). Minor; pins stay at 1.
- **AC:** `AC-WI-UX2-06.4` (F-116).
- **F-131's review (descriptions and one schema, same version):** `Recommendation.fix_state` counts only a retest started after the fix's newest application, for its verdict and for `retesting`. The verdict is that of the newest-started such retest, whenever it was written, and a verification whose retest run row is gone never counts. The retest routes' 409 is `anyOf` ErrorResponse and MissingGrantsError: the backend already sent MissingGrantsError for missing grants, as startRun does. The description now names every refusal: a fix not from a target run, an unpinned must-never-break run, no experiment folder, and the eval_sp principal checked once more at prepare (`prepare: retest other_identity`). Mirrors: the backend router's `_RETEST_CONFLICT`, `_results.py` `with_fix_state`, and `_store.py` `newest_verifications`. The frontend reads `detail` from both. `retestRecommendations` cites AC-WI-UX2-19.2, which covers the batch retest, not 19.3, the verdict.
Request: the human's go-ahead on the UX v2 M2 plan (2026-11-09); WI-UX2-06's Show table has nothing to show without it.

## package/observation.yaml v1.10 (2026-11-10, the hand-off fix before batch E)
Comments and descriptions only, on `handoff.status`. Pins hold at 1. It fails closed where 1.9's rule didn't (ADR-011 amendment 2026-11-10, AC-WI-M2-02.3 amended).
- **What went wrong:** on dev, two questions asked within 2 ms each got the other's agent conversation. Claiming the earliest unclaimed conversation in ask order assumed asks reach the agent in that order, and with 4 asks in flight they don't. Each answer was graded against the other's rows and marked Wrong.
- **The rule now:** an observation claims a conversation only when it is the one unclaimed conversation created while that ask was in flight (from its ask to its answer, else its error; with neither known, still in flight), and no other ask of the run, citing the agent or not, was in flight then. Otherwise `ambiguous`, with no SQL, and the row check abstains (`handoff_ambiguous`).
- **What follows:** at concurrency 4 a run's hand-off rows are, in practice, all ambiguous; they are checked on asks made one at a time. Hand-offs already stored keep their claim. Mirrors: `tracing/handoff.py` (`in_flight`, `attach_handoffs`), `contracts/observation.py`'s pin, design §6.3's reason table, the test plan's SPK-03 row.
Request: the human's go-ahead (2026-11-10) to trace and fix the crossed hand-offs found on dev.

## package/observation.yaml v1.11 (2026-11-10, batch E's first commit)
Comments and descriptions only, on `handoff.status`. Pins hold at 1. It closes a gap 1.10 named (ADR-011 amendment 2026-11-10, AC-WI-M2-02.3 amended).
- **The gap:** another run on the same evaluation identity lists its agent conversations with this run's, and 1.10 checked only this run's asks. The history guard stops such a run only when clearing is on.
- **The rule now:** a conversation created while another run of the evaluation identity was going is `ambiguous` too. A run goes from `started_at` to `finished_at`; with no finish it may still be asking, and with no start it can't be ruled out (report/cost.py reads runs the same way). When the runs can't be read, nothing is claimed until a later grade reads them.
- **Mirrors:** `tracing/handoff.py` (`RunWindow`, `attach_handoffs(other_runs=)`), `pipeline.py` (`_other_runs`), `contracts/observation.py`'s pin, design §6.3's reason table, ADR-011's amendment.
Request: the human's go-ahead (2026-11-10) to close the cross-run gap at the start of batch E.

## package/observation.yaml v1.12 (2026-11-10, batch E's second commit)
Adds `handoff.claimed_by`, optional and nullable (`time`, `answer_table`); `handoff.status`'s description changes with it. Pins hold at 1, and readers ignore the field (the backend's `HandoffView` reads no more than before). ADR-011 amendment 2026-11-10, AC-WI-M2-02.3 amended.
- **The gap:** at concurrency 4, time settled none of the newest dev run's 81 hand-off repeats. The answer embeds the agent's result as a table, Genie One's own copy of it, so the table tells which conversation is the ask's where time can't.
- **The rule now:** where time can't tell, the ask claims the one conversation in its window whose result its answer shows, in a table of two cells or more that none of its own queries shows. Every conversation in the window must be read complete, no other run of the identity going when it was created, and no other ask in flight then showing it or with no answer. Not read yet, or a failed read, decides nothing until the next grade; a 403 gives the grant reason; everything else stays `ambiguous`. The match is loose on presentation (case, Markdown, separators, currency, percent, K/M/B/T, a number rounded or cut to the digits shown) and strict on content (the result's first rows in order, each shown column its own result column).
- **Ask order:** every question's first repeat, then every second (`pipeline._ask`): a question's repeats get the same rows, so side by side no table tells them apart.
- **Measured** on the newest dev run before the change: 17 of 81 unique both ways, 16 of them with the handed-off text closest to the ask's question and 1 a tie, none contradicted; 17 more blocked only by the question's own repeats (10 with two conversations of the same rows, 7 with a repeat's answer showing them too), which the new order separates.
- **Mirrors:** `tracing/answer_tables.py` (new), `tracing/handoff.py` (`_by_answer_table`, `EVIDENCE_CELLS`), `contracts/observation.py` (`Handoff.claimed_by`, the pin), design §6.3's reason table, ADR-011's amendment.
- **Not this:** the trace join. SPK-36's addendum found the hand-off span carries no agent conversation ID; its exact-text and tool-call-window join is WI-M3-26's, in phase 6.
Request: the human's go-ahead (2026-11-10): the table-content match plus the reordering now, the trace join in phase 6.

## api/openapi.yaml v1.24 (2026-11-10, UX v2's M2 set, batch E)
Additive; every new field is optional with a default, so a 1.23 reader is unaffected. Pins stay at 1.
- **The Expected box (AC-WI-UX2-06.1 item 2):** `QuestionDetail.reference` is `{sql, result}`: the reference query as the question set gives it, and `result` `{columns, row_count, rows (first 50), rows_cut}` as grade recorded it in uc 1.21's repeat-0 row, never re-run; `result` is null for a run graded before 1.21 or a reference that failed or couldn't be read, and `reference` is null with no reference query. On dev the box could only say what the check found, never what the answer should have been.
- **Run in progress (AC-WI-UX2-09.1 to 09.3):** `RunProgress.history` `{status, reason, deleted}` from `preflight.genie_one_history` (a count, never an ID); `RunProgress.error`, the run's `runs.error`, as RunDetail gives it; `RunProgress.recent`, the newest 10 recorded asks, newest first, each `{question_id, question, repeat, status, latency_ms, asked_at, graded}`. An ask is recorded when it ends, so the live list shows none in flight and no retry.
- **Setup's Not used group (AC-WI-UX2-09.6):** `GenieOneEvalConfig.not_used`, each `x-grant-ids` row the install doesn't list in `grants`, with `needed_for` and `why` (`m2_not_installed`, `no_eval_secret_scope`). Nothing is probed for them.
- **`Recommendation.fix_state` (batch D's open P3):** 1.23 said the newest-started retest after the application gives the verdict, but a retest still going didn't count against an older verdict. From 1.24, while a retest that started after the verdict's retest is queued or running, the fix is `retesting` and `verification` is null.
- **Mirrors (same commit):** app-backend (`models.py` `ReferenceView`, `ReferenceResultView`, `HistoryClearing`, `RecentAsk`, `RECENT_ASKS`, `NotUsedCheck`); app-frontend (`types/index.ts`, the same names). The services fill them in the same commit: `genie_one_eval_results.py` (`_reference_view`, `_reference_result`, `_history_clearing`, `_recent_asks`, and the retesting rule in `with_fix_state`), `genie_one_eval_store.py` (`run_config`, `recent_asks`, and `question` reading `expectations_json`), `genie_one_eval_grants.py` (`not_used`, given by the router's `get_config`). The grader's side is `scorers/__init__.py` `_with_reference`, capped by `scorers/exact.py` `REFERENCE_KEPT_ROWS`.
Request: the human's batch E brief (2026-11-10): the Expected box showing the reference SQL and its value, the P3 decision, and F-117, F-119, F-120.

## uc/genie_one_eval.yaml v1.21 (2026-11-10, UX v2's M2 set, batch E)
Comments only, on `scores.evidence_json`. The rows_match repeat-0 row of a question whose reference query ran carries `reference` `{columns (names), row_count, rows (first 50)}`, the result grade compared with. It is absent when the reference failed, couldn't be read or wasn't run, and on rows graded before 1.21. No per-repeat row carries it, so the reference-wrong judge's input, which reads a repeat's rows_match evidence, is unchanged. MLflow Feedback copies no evidence, so nothing reaches the experiment. Earlier stored evidence already holds reference rows (`first_difference.reference_row`, a benchmark fix's evidence), so this widens what is kept, not who can read it.
- **Mirrors:** ai-engineer (`scorers/__init__.py` `grade_question`), app-backend (`_results.py` reads it for api 1.24 `QuestionDetail.reference`).
Request: as api 1.24.

## package/observation.yaml v1.13 (2026-11-10, the hand-off review's fixes)
Comments and descriptions only, plus one code in the open `path_reasons` list. Pins hold at 1, and readers need no change: a reader shows a code it doesn't know as itself. ADR-011 amendment 2026-11-10 (third), AC-WI-M2-02.3 tightened.
- **The gap** (`review-cursor-handoffs.md` P0-1): a claim by answer table could take another ask's conversation. It ruled out an ask in flight whose answer was prose, and fell back to another conversation when the ask's own result was re-sorted for display.
- **The rule now:** a one-to-one account. Ask A claims C only when A's tables show exactly one unclaimed conversation of its window, C, in order, and no other one even re-sorted, each read; no other run going when C was created; every other unclaimed conversation in the window shown so by another ask in flight then; and every other ask in flight when C was created owning a different conversation, each its own, claimed or shown by its own answer and no other (review r2 P2-1). No evidence at all unless each of the answer's own queries kept its one result, and none from a table its own result shows in any order.
- **Reads:** not read yet, a failed read or a partial result decides nothing until the next grade. Stated truncated, several chunks, a chunk to follow, a statement that failed, was canceled or closed, or no SQL is ambiguous (`ResultCut`). A 403 gives the grant reason in any order, a rival's included, and stays (append-only).
- **Numbers:** rounded within half a unit, or cut toward zero by less than one unit (P2-1).
- **New code:** `handoff_other_run_open`, beside an ambiguous hand-off only when another run of the identity with no start, no finish, or a start after its finish is what kept it so (P2-3, r2 P3-3).
- **Mirrors:** `tracing/handoff.py` (`_Account`, `evidence_tables`, `ResultCut`, `OTHER_RUN_OPEN`, `RunWindow.covers`, `other_runs` required), `tracing/answer_tables.py` (`_rounded_or_cut`, `might_show`), `contracts/observation.py`'s pin, design §6.4's reason table, ADR-011's third amendment.
Request: the lead's five checks before batch E closes (2026-11-10), item 1.

## api/openapi.yaml v1.25 (2026-11-11, batch E data's review)
Minor; no route, field or stored value changes. Pins stay at 1. Each item closes a finding of `reports/review-cursor-ux2-batch-e-data.md`, whose fixes land in the next commit. No screen reads these fields yet (F-119 is unbuilt).
- **`NotUsedCheck.why` gains `install_unknown` (P2-2):** an M2 row while the app couldn't read the job (no app SP client, no job set, or `jobs.get` failed). 1.24 called it `m2_not_installed`, a definite answer the app didn't have, so required M2 rows sat in "Not used by this install" as if settled. `m2_not_installed` now means the job was read and doesn't declare M2's parameters. Unchanged: an unread job lists no M2 row in `grants`, so none blocks `can_start`.
- **`HistoryClearing.reason` is an enum (P2-3):** `opted_out`, the five not_cleared reasons, or null; a record whose reason doesn't fit its status (cleared with a reason, skipped without `opted_out`, not_cleared without one of the five) gives `history` null, as a record of the wrong shape already did.
- **`RecentAsk.asked_at` is when the ask was made (P2-1):** the observation's `asked_at`, else `observations.created_at`, and `recent` is newest first by it. Grade re-writes `created_at` (trace sync, path build, hand-off attach), so 1.24's list reordered during grading and stamped asks with grade times, disagreeing with `QuestionDetail.repeats[].asked_at`. `latency_ms` gains `minimum: 0` (P3-4).
- **`ReferenceView.result` (P3-1, P3-2):** also null, whatever was kept, when the rows_match verdict's reason is `reference_failed`, `reference_no_access` or `no_reference_sql`; `ReferenceResultView.columns` has at least one name.
- **Mirrors (same commit):** app-backend (`models.py` `NotUsedCheck.why`, `HistoryClearing.reason`, `RecentAsk.latency_ms`, `ReferenceResultView.columns`); app-frontend (`types/index.ts`, the same fields); the version pin in `test_wi_ux2_18_api.py`. The services follow in the next commit: `genie_one_eval_grants.py` (`m2_installed`, `check_setup`, `not_used`), `genie_one_eval_results.py` (`_history_clearing`, `_recent_asks`, `_reference_view`, `_reference_result`), `genie_one_eval_store.py` (`recent_asks`), the router's `get_config`.
Request: `reports/review-cursor-ux2-batch-e-data.md` (P2-1 to P2-3, P3-1, P3-2, P3-4); the human, 2026-11-11 (chat): "start with the review's open P2s".

## api/openapi.yaml v1.26 (2026-11-11, CP1 documents)
Descriptions only, as 1.13 and 1.14 were; no route, field or stored value changes. Pins stay at 1.
- **The `Upstream` response:** on POST /runs, a runs row already written is marked failed with error `start: <exception class>`, never the upstream message. 1.25 still said `start: <message>`, while since the UPSTREAM-502 fix the code writes the class only (`backend/routers/genie_one_eval.py:385`, `backend/services/genie_one_eval_scopes.py:931`), so a client reading the contract expected text that is withheld on purpose.
- **Mirrors (same commit):** the version pin in `test_wi_ux2_18_api.py`. No model or type changes.
Request: `requests/done/2026-11-11-lead-human-cp1-documents.md` item 1; the human, 2026-11-11: A.

## api/openapi.yaml v1.27 (2026-11-12, the lead)
Additive; no route or stored value changes. Pins stay at 1.
- **`RunDetail.baseline_run`** (`BaselineRun`: `run_id`, `started_at`, `headline`): the baseline run the detail names, with the values GET /runs/{run_id} gives for it. Non-null exactly when `run.baseline` names another run; null when that is null or this run; absent means not given. The run's screens read the whole baseline run's detail only for these three, one read after the run's own, which kept the summary over AC-WI-UX2-10.4's 2.5 s on dev.
- **Mirrors (same commit):** `backend/models.py` `BaselineRun` and `RunDetail.baseline_run`; `frontend/src/types/index.ts` and its field pin in `genie-one-eval.types.test.ts`; the version pin in `test_wi_ux2_18_api.py`. Filled in the next commit.
Request: the human, 2026-11-12, NEXT item 1 (AC-WI-UX2-10.4).

## package/question_set.yaml v1.8 (2026-11-11, the lead)
A fix to what a pin's version is. `runs.question_set_version` was the dataset's digest, which on Databricks moves on every read (1.6: `get_dataset` re-syncs the dataset's table), so the F-131 retest's version check could never pass: on dev the retest of a written-once dataset failed `prepare: retest version_changed`, and every dataset-pinned run of one dataset had stored a different digest (4 runs, 4 values; 7 runs, 7 values). From 1.8 a pin's version is MLflow's own `compute_pandas_digest` over the sorted canonical records (the written-once form: inputs, expectations and tags, `mlflow.*` tags and null keys left out), as one text cell. It moves only when a record does, so a retest, its verdict at publish, and two runs on one plain-named dataset match when no record changed. No field, column or type changes; runs pinned before 1.8 keep the moving digest and aren't rewritten. The uc `runs.question_set_version` comment ("the dataset digest") stays, read as this version.
- **Mirrors (next commit):** ai-engineer (`datasets/mlflow_uc.py` `pin_version`, used by `read_pinned`). Minor; pins stay at 1.
Request: the human, 2026-11-11 (chat): "a simple, elegant, native mlflow based solution", then "Yes go ahead".

## package/mlflow_conventions.yaml v1.13 (2026-11-11, the lead)
As question_set 1.8. The `g1e.question_set_version` and `g1e.must_never_break_version` tags hold the pin's version, its records' content digest. The run input keeps MLflow's own digest, lineage only, so from 1.13 it isn't `runs.question_set_version`. The `datasets/` allowlist row gains `data.digest_utils.compute_pandas_digest`.
- **Mirrors (next commit):** ai-engineer (`datasets/mlflow_uc.py`). Minor; pins stay at 1.
Request: as question_set 1.8.

## package/question_set.yaml v1.9 (2026-11-12, CP1 review)
Wording, plus one fail-closed rule; no stored value changes for any record a read path returns today. Pins stay at 1.
- **The version's form (P2-1):** 8 lower-case hex characters, 32 bits: MLflow 3.11.1's `get_normalized_md5_digest` (the first 8 of an MD5) over pandas' row hash of one text cell. Its collision bound (2^-32 per comparison, about k^2/2^33 among k versions), not a security hash, and how it differs from MLflow's dataset digest (32 hex on Databricks, so a run pinned before 1.8 is told apart by length), the file's SHA-256 and the name's `<sha8>`.
- **Canonical and strict (P2-2):** numpy scalars and arrays are read as their Python values; any other value that isn't JSON, and NaN or infinity, refuses the pin (`prepare: mlflow_unavailable:dataset_pin <class>`), never a `str()` of it (a 2,000-element array's repr elided a change). Databricks' `to_df()` and the local store return Python values, so no version on dev moves.
- **A golden value (P2-3):** `test_wi_m2_03_versions.py` pins one record set's version; an MLflow or pandas upgrade that moves it is a contract change.
- **Wording (P3-2):** `question_set_version` is the file's SHA-256 only for a run with no experiment folder; 1.6's example digest is its first 8 characters.
- **Mirrors (next commit):** ai-engineer (`datasets/mlflow_uc.py` `same_record`, `pin_version`; the golden test). Minor; pins stay at 1.
Request: `reports/review-cursor-cp1-r1.md` P2-1, P2-2, P2-3, P3-2.

## uc/genie_one_eval.yaml v1.22 (2026-11-12, CP1 review)
Comments only; no column or stored value changes.
- **`runs.question_set_version`:** for a dataset-pinned run it's the pin's version (question_set 1.8, 1.9), not the dataset's digest (P3-2).
- **`runs.cost_json`:** the genie component's `runs_read_failed`, written since F-041 and undocumented until now (P2-4).
- **Mirrors (next commit):** ai-engineer (`store/ddl.py`'s column comment); app-frontend (`COST_REASON_TEXT` gains words for `run_window_unknown` and `runs_read_failed`).
Request: `reports/review-cursor-cp1-r1.md` P2-4, P3-2.

## package/observation.yaml v1.14 (2026-11-12, slice 1, F-145)
Three optional, nullable fields; pins hold at 1, and a document before 1.14 parses with each null. AC-WI-M2-02.3 and -02.7 as the human accepted them on 2026-11-12, with item (a), the phase boundary.
- **`settled_at`:** for an ask stopped before its final answer, when a poll after the stop first showed Genie One's response final. The hand-off claim keeps the ask in flight until then.
- **`settle_expired_at`:** the bounded wait ended with no final status (or there was no response to poll). The ask stays in flight with no end, so every claim its window touches is `handoff_ambiguous`.
- **`asked_alone`:** true in ask's one-at-a-time phase, false in its concurrent phase.
- **Mirrors:** `contracts/observation.py` (fields; `observation_from_polls` passes the two times through), `tracing/handoff.py` `in_flight`, `targets/genie_one_mcp.py` (the settle wait), `pipeline.py` `_ask` (the two phases).
Request: the human's decision of 2026-11-12 (daily list, F-145), the lead's next-steps item 2.

## serving/genie_one_mcp.yaml v1.3 (2026-11-12, slice 1, F-145)
The settle wait: after a repeat stops before a final status (a timeout after its cancel, or an error once `genie_ask` returned its IDs), `genie_poll_response` every 4 s until a final status or 30 polls. It records `settled_at` or `settle_expired_at` (observation 1.14) and changes nothing else on the repeat. The cancel stays timeout-only (1.1).
- **Mirrors:** `targets/genie_one_mcp.py` (`SETTLE_POLLS`, `_settle`).
Request: the human's decision of 2026-11-12 (daily list, F-145).

## package/observation.yaml v1.15 (2026-11-12, slice 1, F-143)
One optional, nullable field; pins hold at 1, and a document before 1.15 parses with it null. HANDOFF-REREAD (the human, 2026-11-12), AC-WI-M2-02.6.
- **`handoff_waits_s`:** each bounded wait, in seconds, that grade made before reading the observation's hand-off again because it was still unread (`handoff_unread`, or claimed with SQL whose result wasn't read complete). A later grade appends. ADR-011's read rules don't change: a partial read decides nothing, and a never-readable result is still ambiguous.
- **Mirrors:** `contracts/observation.py` (the field), `pipeline.py` `_joined` (the waits and re-reads).
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, "New item HANDOFF-REREAD".

## api/openapi.yaml v1.28 (2026-11-12, slice 1, increment 1.2, F-077)
Additive; no route or stored value changes. Pins stay at 1.
- **`Plan.not_planned`** (`NotPlannedCell`: PlanCell's identity fields as built, and `code`): each cell the planner built and wouldn't emit (AC-WI-M3G-04.5, ADR-055), so the plan grid says why a cell isn't there. A list on an unsaved plan (GET /plan with none saved, POST /plan/brief), empty when every cell was emitted; null on a stored plan, since nothing about dropped cells is stored. Never in `SavePlanRequest` or `scopes.plan_json`. `code` is `filtered_dimension_grouped` only.
- **Mirrors (same commit):** `backend/models.py` `NotPlannedCell` and `Plan.not_planned`; `frontend/src/types/index.ts`; the version pin in `test_wi_ux2_18_api.py`. Filled in the next commit.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, the roadmap's row 1.2 ("a cell that can't be planned says why").

## package/benchmark.yaml v1.9 (2026-11-12, slice 1, increment 1.2c, F-083)
A fix: which candidate is "later" no longer depends on plan order. Among one generate's fresh candidates, `duplicate` keeps the first of a pattern_id (or of an item_id) by ascending item_id, then cell_id, then question; and qualified fresh items fill the plan's target in the same order, the rest stored `over_target`. Before, both read plan order, so reordering cells changed which item of a shared pattern qualified and which were over target (the core harness's MR-BEN-01, a failing test). No shape, value list or stored column changes; 1.7's carried items stay earlier than every fresh candidate.
- **Mirrors (next commit):** `generate/qualify_checks.py` (`_duplicates`, `later_duplicates`, `deterministic_checks`) and `generate/store.py` (`build_version`); `test_wi_m3g_08_gate_order.py`.
- **AC:** AC-WI-M3G-08.3 (unchanged: "a later item of one pattern records duplicate_of") and AC-WI-M3G-09.3.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, the core harness's MR-BEN-01 (chunk C02's acceptance).

## api/openapi.yaml v1.29 (2026-11-12, slice 1, increment 1.2d, AC-WI-UX2-10.4)
Additive; no route or stored value changes. Pins stay at 1.
- **`RunRecommendations.agent_names`**: each agent or Page ref the run's answers cite, to the label its citations use most (the first on a tie, in question_id, repeat and citation order), the same rule the client applies to GET /runs/{run_id}. A Fixes view names agents from the recommendations response alone, so it no longer reads the run's full detail, which contended with the recommendations read and kept the scope's Fixes screen over 10.4's 2.5 s bar (daily list item 8, option A). Absent means not given.
- **Mirrors (same commit):** `backend/models.py` `RunRecommendations.agent_names`; `frontend/src/types/index.ts`; the contract example; the version pin in `test_wi_ux2_18_api.py`. Filled in the next commit.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, the roadmap's row 1.2 and the human's item-5 ruling (reads may be shared, batched or de-duplicated; none drops data).

## package/benchmark.yaml v1.10, api/openapi.yaml v1.30, uc/genie_one_eval.yaml v1.23 (2026-11-12, slice 1, increment 1.3a, F-093)
A fix to what rejecting a pattern does, plus one refusal. Pins stay at 1.
- **`retired_reasons` gains `rejected`** (benchmark §7, api `BenchmarkItem.retired_reason`, uc's column comment): at the next generate, a carried live item whose pattern is rejected in `benchmark_decisions` is retired `rejected`: in no dataset, never carried again. The run reads the decisions once, before route, the same read that already excludes the pattern's fresh cells; a failed read fails the run. Before, only fresh cells were dropped, so a rejected pattern's questions stayed runnable in every later version while the card said "Not generated again" (the M3-G assessment review's P1-1; option (a), the lead's call: it keeps AC-WI-M3G-17.3's and ADR-045's meaning, where (b) would narrow it).
- **`decidePattern` refuses an unnamed caller** (api 1.30): with no forwarded user header (and no local `DEV_USER_EMAIL`), 403 and nothing written, never a decision by "unknown" (the review's P3-2; AC-WI-M3G-17.2, M14).
- **Mirrors (same commit):** `contracts/benchmark.py` and `genie_one_eval_review.py` `RETIRED_REASONS`; `store/ddl.py`'s column comment (comments on existing tables aren't rewritten); `backend/models.py`; `frontend/src/types/index.ts`; the version pin in `test_wi_ux2_18_api.py`. Filled in the next commit.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, the roadmap's row 1.3; `reports/review-cursor-m3g-ledger-guard-signals-r1.md` (F-093 HOLD).

## package/scope.yaml v1.4 (2026-11-12, slice 3, F-133, AC-WI-M3G-26.1)
Additive; nothing stored changes. Pins stay at 1.
- **`table_semantics` and `semantic_source`** (shape 7): a table's or view's semantics record, read from `tables.get` as the app service principal (ADR-057). COUNT(*) is always a measure; string and boolean columns are dimensions; date and timestamp columns are time dimensions; key constraints are join keys; a numeric column is a measure only where a definition names its aggregate. Each entry names its source. Every unused column has a `skipped` reason, so the scope check can name a table whose measures have no definition (AC-WI-M3G-25.4).
- **`column_comment_definition`**: a column comment defines its aggregate only with the marker `[measure: sum|avg|min|max]`; prose is never read as a definition. The scope lead's ruling (M10, reversible): the ACs say "a comment" without a format.
- **Consumers:** the engine (`generate/table_semantics.py`, `generate/table_sql.py`, `generate/semantics_read.py`); the version pin in `tests/contract/g1e/_contracts.py`. The planner and route read it once the plan wiring lands (after increment 1.2c).
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, "Two leads", the scope lead's queue item 1.

## package/scope.yaml v1.5 (2026-11-12, slice 3, F-133, AC-WI-M3G-26.1 amended)
A comment describes and never defines a measure (the human, 14:45, `requests/human/2026-11-12-advisor-human-table-measure-definitions.md`). Databricks has no convention for a measure in a comment or a tag; owners define measures in metric views and Genie space SQL expressions, so the 1.4 marker would never appear in a customer workspace, and recommending it would raise the Defined share without giving Genie One anything it reads. Nothing stored changes; pins stay at 1.
- **Removed:** `column_comment_definition` (the `[measure: …]` marker) and the skip reasons `comment_ambiguous` and `unknown_aggregate`. A numeric column with no owner definition is skipped `no_definition` until WI-M3G-33's merge brings one from a metric view, a Genie SQL expression (WI-M3G-31) or a dashboard field (WI-M3G-32); without one, the two writers write its cells (Inferred, AC-WI-M3G-26.3).
- **Changed:** `table_semantics.measures[].expr` is the definition's expression, checked by `table_lint` (AC-WI-M3G-26.4) in the statement the table builder writes; `measures[].type` is nullable, since a Genie SQL expression gives no type. **Added:** `table_semantics.columns`, every writable column name in order, the names `table_lint` lets a statement read (a definition may name a numeric column that is otherwise skipped).
- **Consumers:** `contracts/scope.py` (`SKIP_REASONS`, `TableMeasure.type`), `generate/table_semantics.py`, `generate/table_sql.py`; the pin in `tests/contract/g1e/_contracts.py`. 1.4 reached `feature/genie-one-eval` at 5b90901de; nothing reads the removed parts.
Request: `requests/human/2026-11-12-advisor-human-table-measure-definitions.md`.

## package/mlflow_conventions.yaml v1.14 (2026-11-12, the lead)
Two rules under `experiment`, from MLflow 3.11.1's code: with no active experiment, `load_prompt` (its experiment link), a judge's usage record, `create_dataset` and the tracing provider all ask `DatabricksNotebookExperimentProvider`, which creates an experiment at the task's file path. That is where dev's four empty experiments (`run_prepare`, `run_ask`, `run_grade`, `run_generate`) came from; `run_publish` makes no MLflow call and has none.
- **`experiment.active`:** `tracing/experiment.py` `activate` sets `MLFLOW_EXPERIMENT_ID`, then `set_experiment`, before any other MLflow call of a task: prepare right after the scope's experiment is opened, the later phases from `runs.mlflow_experiment_id`, generate in resolve before its prompt sync. A failed `set_experiment` leaves the variable set, so a later lookup raises rather than creates.
- **`experiment.no_folder`:** no MLflow call at all, as AC-WI-M2-03.7 already says. An evaluation run with an `llm_endpoint` but no folder built the prompt registry and the judges anyway; from 1.14 neither is built, so its AI checks are not evaluable and its drafts ship their templates (`no_llm_endpoint`, whose text says no AI grader is set up).
- **Mirrors (next commit):** ai-engineer (`tracing/experiment.py`, `pipeline.py`, `jobs/generate_entry.py`). Minor; pins stay at 1.
Request: chunk C01B NO-DEFAULT-EXPERIMENTS, G-SHR-10 (`build/core-harness.md`); the human's 2026-11-11 decision in `requests/human/2026-11-12-lead-human-c06-runs.md`.

## package/benchmark.yaml v1.11 (2026-11-12, the lead)
`generate_errors` gains `resolve: no_experiment_folder`: the generate task checks its folder before the prompt sync, its first MLflow call, instead of at store (mlflow_conventions 1.14). `store: no_experiment_folder` stays listed for rows written before 1.11 and as the store step's own check.
- **Mirrors (next commit):** ai-engineer (`contracts/benchmark.py` `GENERATE_ERRORS`, `jobs/generate_entry.py`). Minor; pins stay at 1.
Request: as mlflow_conventions 1.14.

## package/mlflow_conventions.yaml v1.15 (2026-11-12, the lead)
`gateway_tags` and `token_usage`. Every model call's `Databricks-Ai-Gateway-Request-Tags` adds `job`, `scope`, `purpose` (a closed list, mapped from the call's kind) and `prompt` (the pin's ref) to what `llm_route.request_tags` gives, built only in `scorers/ai.py`, so Auto-Optimize's module is unchanged. A value that isn't an ID or a listed word is refused before sending. A call's tokens go on its CHAT_MODEL span as `mlflow.chat.tokenUsage` and into `cost_json` by purpose; no usage block is `unknown`, never 0, and a judge's calls are always `unknown` (MLflow 3.11.1's `make_judge` hands its usage only to telemetry). `mlflow.llm.cost` and `mlflow.trace.cost` are never set. SPK-38 (read-only, `build/research.md` §4): every route returns tokens on every 200, and the gateway keeps tag sets of up to 10 keys.
- **Mirrors (next commit):** ai-engineer (`contracts/mlflow_conventions.py`, `scorers/ai.py`). Minor; pins stay at 1.
Request: F-135, WI-M3G-28 (chunk C05, ADR-056); the human's 15:45 order for 1.5.

## uc/genie_one_eval.yaml v1.24 (2026-11-12, the lead)
`runs.cost_json` gains optional `tokens`: by purpose (`judge`, `draft`), `{input_tokens, output_tokens, total_tokens}` or `"unknown"`, added at each phase's end like `grader_calls`. `"unknown"` once any call of the purpose had no usage block, never a partial sum. Absent on older rows. No column change, no DDL.
- **Mirrors (1.5c):** ai-engineer (`report/cost.py`, `report/markdown.py`). Minor; pins stay at 1.
Request: as mlflow_conventions 1.15.

## package/benchmark.yaml v1.12 (2026-11-12, slice 3, F-133, AC-WI-M3G-26.4)
Additive; nothing stored changes. Pins stay at 1.
- **`round_trip` undecidable `table_misuse`**: round-trip SQL over a table or view (its metadata's kind `table` or `view`) that `generate/table_lint.py` flags isn't run; `detail.violations` holds the lint's codes, never the SQL. A metric view keeps `mv_lint` (`metric_view_misuse`, 1.8), and an entry with no kind isn't linted, so every item 1.11 qualified qualifies the same way. `round_trip_sql@3` is unchanged.
- **Consumers:** `generate/qualify.py`. No mirror holds the undecidable words.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, "Two leads" (`package/benchmark.yaml` and `generate/qualify.py` shared additive for AC-WI-M3G-26's `table_lint` pre-check).

## package/scope.yaml v1.6 (2026-11-12, slice 3, F-132, AC-WI-M3G-25.1 to 25.4, 25.6; AC-WI-M3G-26.7)
Additive; optional; pins stay at 1.
- **`readiness.scope_check`** (ADR-056): `verdict` (`adequate`, `thin`, `not_plannable`; shown as Ready, Thin, Can't plan), `refusal` (the planner's not-plannable code, or null), `forecast` (`questions`, `held_out`, `certified`, `defined`, `inferred`, `strong`; each null when unknown, never 0), `reasons` (in order: `few_questions`, `small_holdout`, `no_strong_keys`, `low_strong_share`, `kinds_not_built`, `assets_unread`, `forecast_unknown`; each with its number and curation actions, from the closed list, with the owner roles from `diagnosis.yaml`) and the Proposed `thresholds` (25, 5, 0.6). `assets_unread` counts the scope's `no_metadata_access` assets, each with a `request_access` action carrying its GRANT text (the app service principal's ID a placeholder). `thin` never blocks Generate. Null on a row resolved before 1.6.
- **Consumers:** `generate/scope_check.py` (new), `contracts/scope.py`; set by the backend's resolve. Mirrored in api 1.31.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, "Two leads" (slice 3, F-132).

## api/openapi.yaml v1.31 (2026-11-12, slice 3, F-132)
Additive; optional; pins stay at 1.
- **`Readiness.scope_check`**: a nullable `ScopeCheck`, mirroring package/scope.yaml 1.6 (new components `ScopeCheck`, `ScopeCheckForecast`, `ScopeCheckReason`, `CurationAction`, `ScopeCheckThresholds`). Null on a row resolved before 1.31.
- **Mirrors:** `backend/models.py`, `frontend/src/lib/genie-one-eval.ts`.
Request: as package/scope.yaml 1.6.

## package/benchmark.yaml v1.13 (2026-11-12, slice 3, F-132, AC-WI-M3G-25.5)
Additive; optional; nothing stored changes shape for a scope with no check. Pins stay at 1.
- **`GenerateSummary.scope_verdict`**: `{verdict, reasons}`, the scope check's verdict and reason codes (scope 1.6 `readiness.scope_check`) that the scopes row at the run's scope version holds, copied by the generate job, never recomputed. So each benchmark version records, in the summary of the run that wrote it, the verdict the scope had when it was generated. Absent when the row has no check or it is off its contract, which never fails the run; such a summary is byte for byte as in 1.12.
- **Consumers:** `jobs/generate_entry.py` (`_summary`, `_finish`), `contracts/benchmark.py` (`ScopeVerdict`, `SCOPE_VERDICTS`, `SCOPE_THIN_REASONS`, which `contracts/scope.py` now reads). `generate/store.py` needed no change: a version's rows don't carry it. Mirrored in api 1.32.
Request: the human, 2026-11-12, 23:50 (the scope lead's daily list, "Decision"; the slices file's "Two leads", ceb349e19).

## api/openapi.yaml v1.32 (2026-11-12, slice 3, F-132, AC-WI-M3G-25.5)
Additive; optional; pins stay at 1.
- **`GenerateSummary.scope_verdict`** and **`StrengthScorecard.scope_verdict`**: a nullable `ScopeVerdict` (new component), mirroring package/benchmark.yaml 1.13. `BenchmarkVersionInfo.summary` and `GenerateRun.summary` carry it from the version's generate run; omitted from a body when absent. `StrengthScorecard`'s route is still a stub (F-091): it reads its version's generate run's `scope_verdict` when built.
- **Mirrors:** `backend/models.py`, `frontend/src/types/index.ts`.

## package/mlflow_conventions.yaml v1.16 (2026-11-12, the lead)
Additive. `generate_trace`: one trace per item a generate run stored, excluded ones included, in the scope's experiment, built by `tracing/generate.py` after the store step from the run's own records (never on the call path). Tags `g1e.job` (`generate`), `g1e.generate_run_id`, `g1e.scope`, `g1e.scope_version`, `g1e.benchmark_version`, `g1e.item_id`, `g1e.cell_id`, `g1e.pattern_id`, `g1e.key_strength`, `g1e.qualification`, `g1e.first_reason` (excluded only). Spans: a `generate.item` CHAIN root (outputs the question only when the item is kept); a `generate.<purpose>` CHAT_MODEL span per model call made for the item's cell (corroborate, phrase, round_trip, repair, quality), with purpose, prompt ref, model, attempts and `mlflow.chat.tokenUsage` (only when every attempt reported usage); a `generate.route_sql` TOOL span with the route key's row count and rows hash only. No key value, row, SQL, prompt text or model text but the kept question. A trace that raises is counted in `GenerateSummary.traces_unwritten`.
- **Mirrors (next commits):** ai-engineer (`contracts/mlflow_conventions.py`, `tracing/generate.py`, `scorers/ai.py` call records, `jobs/generate_entry.py`). Minor; pins stay at 1.
Request: F-134, WI-M3G-27 (chunk C05, ADR-056); the human's 15:45 order for 1.5.

## package/benchmark.yaml v1.14 (2026-11-12, the lead; after the scope lead's 1.13)
Additive; optional. `GenerateSummary.traces_unwritten`: the stored items whose generation trace raised while being written (mlflow_conventions 1.16). Rows and dataset stay as stored; the status is unchanged. Written only when not 0 (as `scope_verdict` is only when present), so a run whose traces were all written keeps the summary's earlier keys; absent is read as 0.
- **Mirrors (this commit):** `contracts/benchmark.py`, `backend/models.py`, `frontend/src/types/index.ts`; api 1.33. Minor; pins stay at 1.
Request: as mlflow_conventions 1.16 (AC-WI-M3G-27.4).

## api/openapi.yaml v1.33 (2026-11-12, the lead; after the scope lead's 1.32)
Additive; optional. `GenerateSummary.traces_unwritten` (integer, at least 0, default 0), mirroring package/benchmark.yaml 1.14.
- **Mirrors (this commit):** `backend/models.py`, `frontend/src/types/index.ts`.
Request: as package/benchmark.yaml 1.13.

## package/scope.yaml v1.7 (2026-11-13, slice 3, F-138, AC-WI-M3G-31.1 to 31.5)
Additive; not stored; pins stay at 1.
- **`agent_semantics`** (ADR-057): a Genie Agent's measure snippets as measure definitions, its expression and filter snippets as dimension and filter candidates, each on the one table it reads with `genie_snippet` source `<agent_id>/<snippet id>`; its join specs as join edges (no M3-G cell uses one); its described columns, names only; every snippet or join spec not used with its reason (`space_unreadable`, `bad_entry`, `duplicate_id`, `not_one_table`, `table_unread`, `alias_qualified`, `unknown_name`, `function_not_allowed`, `not_an_expression`, `wrong_kind`, `bad_join`). A snippet's SQL is kept as written and checked by `table_lint`; no display name, synonym, instruction, comment or description text is in the record.
- **Consumers:** `generate/agent_semantics.py` (new), `contracts/scope.py`; WI-M3G-33's merge reads it.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, "Two leads" (slice 3, F-138).

## package/scope.yaml v1.8 (2026-11-13, slice 3, F-140, AC-WI-M3G-33.1 to 33.3)
Additive; not stored; pins stay at 1.
- **`table_semantics.measures[].more_sources`:** the other sources of a definition that more than one source gives with the same normalised expression (names and keywords without case, the table's own qualifier dropped). Absent when empty.
- **`table_semantics.conflicts`:** a measure two sources define differently: code `conflicting_definitions`, its name, both sources and both owner roles (`metric_view_author`, `agent_author` or `source_owner`), no expression text. The measure gets no definition; its column's cells stay with the writers. Absent when empty.
- **Order:** the metric view's catalog, then Genie snippets and dashboard fields, then columns. A comment never defines.
- **Consumers:** `generate/semantics_merge.py` (new), `generate/semantics_read.read_plan_semantics` (reads each in-scope agent as the app's service principal, so resolve and the generate job see the same definitions), `contracts/scope.py`. Changes the generate job's semantics: merges outside the run window.
Request: `requests/lead/2026-11-12-human-lead-module-slices.md`, "Two leads" (slice 3, F-140); the human, 2026-11-13, 06:10.

## package/diagnosis.yaml v1.7 (2026-11-13, the lead; frozen by the architect 2026-11-05)
Additive: the M3-G grading checks, each with `measure: null`, landed as staged (`.harness/sprints/009/architect/staged/package/diagnosis.yaml`). `route_match` on a generated item and `off_route`; `source_certified`, `deprecated_cited`, `relay_match` and `rubric:<rubric_id>`; `reference_wrong` on generated items and routing keys; the optional `makes_miss` key (default true). No category, owner role, layer or measure changes. Pins hold at 1.
- **Mirrors (next commit):** `attribution/rules.STEPS` and `report/scorecard.CHECKS`. No producer writes the new checks yet (F-088, F-089), so no diagnosis or scorecard changes.
Request: `.harness/requests/ai-engineer/2026-11-05-architect-ai-engineer-m3g-grading.md`; chunk C06 (DIAGNOSIS-1.7).

## package/mlflow_conventions.yaml v1.17 (2026-11-13, the lead)
Additive. `judges.register`: prepare registers the four AI checks' judges in the scope's experiment, built from grade's own fields (name, registered instructions, feedback type) on `databricks:/<route model>`, named `g1e_<prompt_id>_v<version>`, once per name, at sample rate 0 and never started. A failure is recorded as `prepare.judges: judges_unregistered:<reason>` (eight reasons) and never changes the run. Allow-list row `scorers/register.py: [genai.scorers.list_scorers]`; `not_used` narrowed to scheduling and monitoring.
- **Why:** C01B JUDGES-REGISTERED (G-JDG-28 to 31), the human's item 10 A (2026-11-12 23:50). Read on 3.11.1: `Scorer.register` refuses a non-Databricks model and keeps no URL or headers; the Databricks scorer store has no versions.
- **Mirrors (next commit):** `contracts/mlflow_conventions.py`; the allow-list test reads the yaml.
- **Wording (same version, before any code):** the registered model is `databricks:/<llm_endpoint>`, the serving endpoint the gateway route maps to the model grade calls. The route's own model ID (`system.ai.<x>`) isn't a serving endpoint, so `servable` and `model_not_servable` name `llm_endpoint` too. The classic route is refused, as grade's is.

## package/mlflow_conventions.yaml v1.18 (2026-11-13, the lead)
Version only. `mlflow_version` is 3.17.2: every MLflow pin moves together (root, genie-one-eval and genie-space-optimizer), and no name, key, tag, span or shape here changes.
- **Why:** 1.5m, the MLflow upgrade (the human, 2026-11-13 06:16 and 06:20; `.harness/requests/human/2026-11-13-advisor-human-mlflow-upgrade.md`): upgrade only, before the run deploy, so run 5 uses it. Built-in judges stay out until after slice 1's runs, with parity evidence.
- **Mirrors (next commit):** `contracts/mlflow_conventions.py` `MLFLOW_VERSION`, with the lock, the three pins and the requirements exports.

## api/openapi.yaml v1.34 (2026-11-13, the scope lead)
Additive. `GET /scopes/assets` with no `kind` lists each kind or fails it on its own, and a 200 names the kinds it couldn't list in a new `X-G1E-Unlisted-Kinds` response header (comma-separated, the kind enum's order; absent when every kind listed). Asked for one kind, that kind still lists or the call is 502, and `kind=domain` with unreadable tags still gives `[]`. No model changes.
- **Why:** the lead's finding (2026-11-13): on dev the All list was 502 for every user, because dashboards are read with the viewer's token, which has no dashboards scope. The human, 2026-11-13, 13:05: one kind's failure never fails the list (`.harness/requests/human/2026-11-13-advisor-human-access-eval-identity.md`, 4).
- **Mirrors (this commit):** `backend/services/genie_one_eval_scopes.py` (`list_assets_by_kind`), `backend/routers/genie_one_eval.py` (the header), `frontend/src/lib/api.ts` (`listGenieOneEvalScopeAssetsByKind`); `test_wi_ux2_18_api.py`'s version pin.

## api/openapi.yaml v1.35 (2026-11-13, the scope lead)
Additive. `ScopeAssetOption` (`GET /scopes/assets`) gains two optional fields: `use_30d` (a table, view or metric view's queries over the last 30 days, ADR-048; null for other kinds or when unread) and `child_count` (a catalog or schema's count of resolvable data assets under it; null otherwise). A response may omit either. No required change, no route change.
- **Why:** 1.7e's catalog tree shows each asset's use and each node's child count, and states the asset cap before resolving (the scope lead's daily, item 12). Posted before the picker is built on it.
- **Mirrors (this commit):** `backend/models.py` (`ScopeAssetOption`), `frontend/src/types/index.ts` (`ScopeAssetOption`); `test_wi_ux2_18_api.py`'s version pin and `NEW_FIELDS`. The backend readers fill the fields in the follow-up increment; until then they're null.
## api/openapi.yaml v1.36 (2026-11-13, the scope lead)
Additive. `GET /scopes/assets` gains an optional `under` query parameter: a catalog ref (no dot) lists that catalog's schemas; a `catalog.schema` ref (one dot) lists that schema's resolvable data assets (table, view, metric view). Absent lists the top level as before; `kind` still narrows within. The user-token kinds (`genie_agent`, `dashboard`) and `domain` have no catalog parent and ignore it. No model change, no route added; the per-kind listing and `X-G1E-Unlisted-Kinds` are unchanged.
- **Why:** 1.7e's catalog tree loads a level at a time (the scope lead's daily, item 12; the human's steer, 2026-11-14). The flat capped list can't enumerate a catalog's schemas or a schema's tables, so lazy expansion needs a parent filter. Posted before the tree is built on it.
- **Mirrors (this commit):** `backend/services/genie_one_eval_scopes.py` (`_tables`, `_schemas`, `list_assets_by_kind`), `backend/routers/genie_one_eval.py` (the `under` query param), `frontend/src/lib/api.ts` (`listGenieOneEvalScopeAssets`); `test_wi_ux2_18_api.py`'s version pin. No new model field, so `NEW_FIELDS` and the field-for-field mirror are unchanged.
## package/benchmark.yaml v1.15 (2026-11-13, the lead; after the advisor's relay of 22:35)
Meaning only; no shape change. `GenerateSummary.holdout_count` counts the held-out items a run can ask: the version's dataset records tagged holdout, so qualified or ambiguity_test with retired_reason null (§7). It summed `holdout` over every stored item, so excluded and retired items whose item_id fell in the slice counted: slice 3's scope 1 reported 3 held out that a run could ask none of. `benchmark_items.holdout` is unchanged; it is still drawn for every item, so an item keeps its slice if a later version qualifies it.
- **Consumers:** `generate/store.py` (`StoredVersion.holdout_count`), read by `jobs/generate_entry.py` (`_summary`). The models in `contracts/benchmark.py`, `backend/models.py` and `frontend/src/types/index.ts` are unchanged; api 1.34 is unchanged (same shape). Pins stay at 1.
Request: the advisor's relay (2026-11-13, 22:58), from the lead's slice-3 finding in `build/log.md`.

## package/diagnosis.yaml v1.8 (2026-11-14, the lead; the human's ruling 2026-11-13 23:15, daily item 21)
Outcome change for one case; no shape change. `rows_match` on a question with reference SQL whose answer has neither its own SQL nor a hand-off's, and no hand-off reason, is a **fail, reason `no_sql`** (was `not_evaluable` / `no_sql`, out of Answer accuracy's denominator, which flattered it). A hand-off reason (unread, ambiguous, no access) stays not evaluable. The decision order is written down, with `no_reference_sql` now before the SQL test: a question with no reference SQL is `no_reference_sql` whatever the answer, never `no_sql` or a hand-off reason (outcome unchanged; run 5's 14 not-evaluable questions, all without reference SQL, would read no_reference_sql). A `no_sql` fail places no step-4 category and holds step 4 (as any unlisted exact fail reason does): steps 1 to 3 decide, else no Diagnosis, and it isn't counted in Fix confidence. `reference_wrong` runs only on a fail with answer SQL: on `no_sql` it writes `not_evaluable` / `no_answer_sql`, no judge call (as `routing_key`).
- **Consumers:** `scorers/exact.py` (`row_match`), `scorers/reference_wrong.py`, `attribution/rules.py` (unchanged: `no_sql` isn't in `ROWS_FAIL_REASONS`, so it holds step 4), `frontend/src/lib/genie-one-eval.ts` (reason text) and `genie-one-eval-questions.ts` (the verdict sentence). No measure, category or API shape changes. Pins stay at 1.
Request: requests/human/2026-11-12-lead-human-daily.md item 21; the human's decision 3fa698405; the advisor's terms (2026-11-14, 07:00).

## package/benchmark.yaml v1.16 (2026-11-14, the lead; slice 1's 1.7j, the human's lane move c492794b5)
Additive: a new `GenerateProgress` schema, what a generate run has decided so far, for New scope's step 4 band "Generating x of y · n ready · m set aside · about t left" and "Generation stopped: {reason}" (AC-WI-UX2-11.8). Fields: planned, generated (ready + set_aside), ready, set_aside, seconds_left (an estimate during qualify, else null), stop_reason (the reason code of generate_runs.error, never a message) and updated_at. It counts planned items as `GenerateSummary` does (1.5); a candidate counts once its qualification is final. The job writes it at each phase's start, during qualify at most every 10 seconds, and when it finishes; a failed write is skipped and never changes the run. Generating never reads it, so a saved plan generates the same items with or without it. No other schema changes.
- **Consumers:** `contracts/benchmark.py` (`GenerateProgress`), the generate entry point (writes), the backend's generate-run reads, api 1.37's mirror. Pins stay at 1.
Request: .harness/requests/lead/2026-11-12-human-lead-module-slices.md "Two leads" (1.7's backend halves move to the lead, c492794b5); the relay of 2026-11-14 07:26.

## uc/genie_one_eval.yaml v1.25 (2026-11-14, the lead)
Additive: a new table `generate_progress` (generate_run_id, progress_json, updated_at), one row per generate run, written only by the generate job (MERGE on generate_run_id), which creates it before its first write. It is its own table rather than a `generate_runs` column because the router inserts generate_runs' row with every column it declares and never ALTERs a table it bootstraps, so a new column would break POST /generate on a schema the job hadn't yet altered. A missing table or row reads as no progress. `store/ddl.py` declares it last in `TABLES`.
- **Consumers:** `store/ddl.py`, the generate entry point, `backend/services/genie_one_eval_scopes.py` (read only). No privilege changes (the app service principal already creates tables in the schema).
Request: as package/benchmark.yaml v1.16.

## api/openapi.yaml v1.37 (2026-11-14, the lead)
Additive: `GenerateRun` gains an optional `progress` (`GenerateProgress`, mirroring package/benchmark.yaml 1.16; null before the job's first write, or when the row can't be read as one), and a new `GET /api/genie-one-eval/scopes/{scope_id}/generate/latest` (`getLatestGenerateRun`) returns the scope's generate run with the newest started_at (ties: the larger generate_run_id), whatever its status, or 404 when it has none. It is matched before `.../generate/{generate_run_id}`, whose IDs are uuids. The scope lead's step 4 band (1.7j's screen half) reads it. No other route or schema changes.
- **Consumers:** `backend/models.py` (`GenerateProgress`, `GenerateRun.progress`), `backend/routers/genie_one_eval.py`, `frontend/src/types/index.ts`, `frontend/src/lib/api.ts`. Pins stay at 1.
Request: as package/benchmark.yaml v1.16.

## package/benchmark.yaml v1.17 (2026-11-14, the lead; slice 1's 1.7h, the human's lane move c492794b5)
Additive: a new §10, imported sets. A benchmark version may hold, beside its generated items, at most one imported question set per kind (ADR-043 as clarified by ADR-049): "What we want" (kind target) and "Must never break" (kind must_never_break). New schemas `ImportedSet` (kind, file, ref, version, question_count: the Benchmark line "What we want: {file} (n) ✓ · Must never break: {file} (n), or none", AC-WI-UX2-13.5), `ImportedSets` (target and must_never_break, each a set or null, each set under its own kind) and `ImportedQuestion` (set_kind, question_id, question, has_reference_sql: a row of the Benchmark table with From import, AC-WI-UX2-13.6). `GenerateSummary` gains optional `imported_sets`, written only when the version has one; absent is read as none. `item_from` (generated, real, import) is the table's From: a BenchmarkItem's provenance.origin, or import for an imported question. Imported sets are counted apart: planned, qualified, strength_split, holdout_count and retired_count, and the API's item_count, count generated items only; an imported question is never held out and has no answer key level, pattern or review. Nothing writes imported_sets yet: generate copies it from the plan once package/scope.yaml's plan carries imported sets, and a summary is dumped with exclude_unset, so today's summaries are unchanged.
- **Consumers:** `contracts/benchmark.py` (`ImportedSet`, `ImportedSets`, `ImportedQuestion`, `GenerateSummary.imported_sets`, `ITEM_FROM`), api 1.38's mirror. Pins stay at 1.
Request: .harness/requests/lead/2026-11-12-human-lead-module-slices.md "Two leads" (1.7's backend halves move to the lead, c492794b5); the relay of 2026-11-14 07:26.

## api/openapi.yaml v1.38 (2026-11-14, the lead)
Additive: `GenerateSummary` gains an optional `imported_sets` (`ImportedSets`, `ImportedSet`, mirroring package/benchmark.yaml 1.17 §10), so `listScopeBenchmarks` and the generate-run reads carry a version's imported sets for the Benchmark's line; and a new `GET /api/genie-one-eval/scopes/{scope_id}/benchmarks/{benchmark_version}/imported-questions` (`listImportedQuestions`, `ImportedQuestion`) lists their questions for the table's From import rows and chip, target first, then in file order; empty when the version has none. It is a 501 stub until it's filled with the plan's imported sets; listBenchmarkItems never lists them and no count includes them.
- **Consumers:** `backend/models.py` (`ImportedSet`, `ImportedSets`, `ImportedQuestion`, `GenerateSummary.imported_sets`), `backend/routers/genie_one_eval.py` (the stub), `frontend/src/types/index.ts`, `frontend/src/lib/api.ts` (`listGenieOneEvalImportedQuestions`). Pins stay at 1.
Request: as package/benchmark.yaml v1.17.

## package/benchmark.yaml v1.18 (2026-11-14, the lead; slice 1's F-079 1.6b)
A hand-off item records where its question came from. `GoldenRoute.agent` gains two required fields: `question_source` (`agent_sample`, `agent_benchmark` or `model_written`) and `question_fallback` (null exactly when the question is the agent's own; else `no_agent_questions` or `read_error:<ErrorClass>`, a class and never workspace text). A real hand-off question's provenance is origin `real`, source `agent_sample:<agent_id>/<question id>` or `agent_benchmark:<agent_id>/<question id>`; a model-written one is `generated`. §4 states a routing item's checks: non_empty and row_cap on the agent's rows, duplicate, and leaks_context against the agent's title and description; deterministic, literal_values, round_trip, degenerate_key and quality are `not_run` with the new reason `routing_item` (the agent's SQL is never run at generate, and an agent has no columns to judge a reading against). A routing item is never repaired, since its key is the agent's answer to that exact question. Required rather than optional because no stored item has an agent route yet: generate never built one before 1.6b.
- **Consumers:** `contracts/benchmark.py` (`AgentAsk`, `QUESTION_SOURCES`, `QUESTION_FALLBACK_PATTERN`, `CHECK_REASONS`, `CODES`), `generate/route.py`, `generate/qualify.py`, `jobs/generate_entry.py`; api 1.39's mirror. Pins stay at 1.
Request: .harness/requests/human/2026-11-13-advisor-human-handoff-question.md (the human, 2026-11-13 06:30).

## package/mlflow_conventions.yaml v1.19 (2026-11-14, the lead)
`prompts.ids` gains `handoff_question`: the one model call that writes a hand-off cell's question from the agent's title and description when its own questions can't be used. A `generate_phrase` call of purpose `phrase`, made at route under that cell, so `generate_trace.subject` names it.
- **Consumers:** `contracts/mlflow_conventions.py` (`PROMPT_IDS`), `generate/agent_questions.py`, `jobs/generate_entry.py` (`GENERATE_PROMPTS`). Pins stay at 1.
Request: as package/benchmark.yaml v1.18.

## api/openapi.yaml v1.39 (2026-11-14, the lead)
Additive: `GoldenRoute.agent` gains optional `question_source` and `question_fallback`, mirroring package/benchmark.yaml 1.18, so the review can show where a hand-off item's question came from. Both are nullable (absent or null before 1.39); `question_fallback`'s form is the package contract's to check when the item is written, so the API carries no pattern (corrected before 1.39 was pushed: no inline API string carries one).
- **Consumers:** `backend/models.py` (`GoldenRouteAgent`), `frontend/src/types/index.ts` (`AgentRoute`, `HandoffQuestionSource`). Pins stay at 1.
Request: as package/benchmark.yaml v1.18.

## api/openapi.yaml v1.40 (2026-11-14, the scope lead)
Numbered 1.39 on the scope branch; renumbered 1.40 when merged after the lead's 1.39. Additive: `ScopeAssetOption` gains an optional, nullable `certification` (the same shape as `resolved_asset.certification`: `status` certified | deprecated | none | unknown, read from `system.certification_status` or a `certified` tag with deprecated winning; `source` null when none or unknown), so the New scope picker's tree can show a deprecated data asset struck through, "⚠ Deprecated (excluded)", before resolving (AC-WI-UX2-11.3, 1.7f). Null or absent for a non-data asset and when the picker doesn't read it, so every current response is unchanged. API-only, not in package/scope.yaml. The backend asset-list query doesn't populate it yet (a later wire-up decides the cost of a per-option certification read); the frontend renders it on fixtures until then.
- **Consumers:** `backend/models.py` (`ScopeAssetOption.certification`, reusing `AssetCertification`), `frontend/src/types/index.ts`. Pins stay at 1.
Request: .harness/requests/human/2026-11-12-lead-scope-human-daily.md (1.7f, exclusions; the exclusions definition/resolver contract is drafted there for the lead's engine half).

## api/openapi.yaml v1.41 (2026-11-14, the scope lead)
Additive: a new `GET /api/genie-one-eval/scopes/{scope_id}/access` (`getScopeAccess`; `ScopeAccess`, `AssetAccess`) checks what the evaluation identity can read of the latest resolved scope version, for New scope's Access step (AC-WI-UX2-11.6, 1.7g; the access design of 2026-11-13 21:10). The identity is read as GET /config's evaluation rows read it (the newest finished eval_sp run's one clean application ID). Each table, view and metric view is read live by the app service principal with `grants.get_effective` for that identity (USE CATALOG, USE SCHEMA, SELECT, or ALL PRIVILEGES), with its owner from `information_schema.tables` and the GRANT statements that would fix it; a failed or empty read is `cant_tell`, never readable; before the identity is observed every data asset is `not_confirmed`. A Genie Agent is `not_confirmed` with the app's own definition read (`app_read`) until row 3.5 records it. 409 `scope_not_resolved` before a resolution. Read-only and never stored: API-only, not in package/scope.yaml.
- **Consumers:** `backend/models.py` (`ScopeAccess`, `AssetAccess`), `backend/routers/genie_one_eval.py` and `backend/services/genie_one_eval_scopes.py` (`get_access`), `frontend/src/types/index.ts`, `frontend/src/lib/api.ts` (`getGenieOneEvalScopeAccess`). Pins stay at 1.
Request: .harness/requests/human/2026-11-12-lead-scope-human-daily.md item 19 (1.7g, Access).

## package/scope.yaml v1.9 and api/openapi.yaml v1.42 (2026-11-15, the lead)
Additive, exclusions' engine half (AC-WI-UX2-11.3, 1.7f; the human's Option A, frontend-seeded). `scope_definition` gains an optional `excludes` (`[{kind, ref}]`, kind one of the resolved kinds); an entry listed twice fails naming the second. The resolver drops each excluded asset it reached, before `asset_cap`, and lists it in `resolution.excluded` with reason `excluded_by_user` (the kind enum gains `metric_view`, `table`, `view`, used with that reason only); an excluded Genie Agent's curated SQL isn't counted, and the assets it reached stay. Nothing about the assets that stay changes, so routing, keys and qualification don't either. A definition without `excludes` (every one saved before 1.9) resolves as before. The api mirrors it: `ScopeExclude`, `ScopeDefinitionInput.excludes` and `ScopeDefinition.excludes` (optional, default empty), and `Resolution.excluded`'s enums.
- **Consumers:** `contracts/scope.py` (`Exclude`, `ScopeDefinition.excludes`, `EXCLUDED_KINDS`, `EXCLUDED_REASONS`, `CODES`), `generate/scope.py` (`resolve`, `_excludes`), `backend/models.py` (`ScopeExclude`, `ExcludedAsset`), `frontend/src/types/index.ts` (`ScopeExclude`, `UserExcludedReason`: kept apart from `ExcludedReason` until 1.7f-2 labels it). The backend's save passes the input through unchanged. Pins stay at 1.
Request: .harness/requests/human/2026-11-12-lead-scope-human-daily.md item 18 (1.7f, exclusions; the scope lead's diff).

## package/benchmark.yaml v1.19 and package/question_set.yaml v1.10 (2026-11-15, the lead)
F-141 step a, expanding only (ADR-058; the human's terms, baae21a53). `key_strengths` gains `certified`, `defined` and `inferred`, each with the route kinds it may key (`route_kinds`); every strength gains `level`, what a reader shows (§1b): governed and trusted read as certified, corroborated as inferred, a new word as itself; routing and draft have none (`not_levels`: a routing item is a Hand-off check, a draft item Not scored). `headline_strengths` and `calibration_strengths` gain certified (defined joins the headline with F-149). `BenchmarkItem.key_strength` may be its route's old strength or a level that route kind allows. `GoldenRoute` gains optional `flags` (`deprecated_asset`, on corroborated_sql only; absent reads as []). Codes gain the three levels, `hand_off_check`, `not_scored` and `deprecated_asset`. A question's `key_strength` (question_set) takes the levels too. Nothing is removed and nothing writes the new words yet: generate does from step b; stored versions and saved plans keep the old words, read through §1b, never re-graded. Item IDs don't move (`flags` isn't in the ID). §1b lists who reads the strength words and who owns each reader.
- **Consumers:** `contracts/benchmark.py` (`KEY_STRENGTHS`, `HEADLINE_STRENGTHS`, `CALIBRATION_STRENGTHS`, `LEVELS`, `LEVEL_OF_STRENGTH`, `NOT_LEVELS`, `LEVELS_OF_KIND`, `ROUTE_FLAGS`, `strengths_of`, `GoldenRoute.flags`), `contracts/scope.py` (`PlanCell.forecast_strength`, typed by `KEY_STRENGTHS`), `contracts/question_set.py`. The api's strength enums (and backend/models.py, types/index.ts) are not mirrored here: widening them moves the scope lead's readers, so they move with those (step c). Pins stay at 1.
Request: .harness/requests/human/2026-11-15-advisor-human-item28-and-levels.md (baae21a53).

## package/scope.yaml v1.10 and api/openapi.yaml v1.43 (2026-11-15, the lead)
Additive, imported sets on the plan (AC-WI-UX2-13.5, 1.7i part 2; the human, 1681c4988). `plan` gains an optional `imported_sets`: benchmark.yaml 1.17's `ImportedSets`, at most one set per kind, as the Plan step picked each from listQuestionSets. Generate copies them, as stored, into the version's `GenerateSummary.imported_sets` (benchmark §10, rule `imported_sets_copied`); a plan with neither set, or without the field, gives a version with none. Absent or null is none, and a plan without them (every one saved before 1.10) is stored and read as before. Counted apart: no cell, target or estimate figure counts them. The api mirrors it on `Plan` and `SavePlanRequest`; a save stores the sets as sent. The excludes engine half shipped as 1.9 before this request arrived, so the two are one version apart, not one.
- **Consumers:** `contracts/scope.py` (`Plan.imported_sets`), `jobs/generate_entry.py` (`_summary`), `backend/models.py` (`Plan`, `SavePlanRequest`), `frontend/src/types/index.ts` (`Plan`, `SavePlanRequest`). The save checks the shape only; whether a set's `version` still matches its file is for the imported-questions read (api 1.38, not built), which reads the set by `ref`. Pins stay at 1.
Request: .harness/requests/human/2026-11-12-lead-scope-human-daily.md item 24 (1.7i part 2, decision 1); the human's addendum 1681c4988.

## package/scope.yaml v1.11 and api/openapi.yaml v1.44 (2026-11-15, the lead)
Additive, the estimate's time and a hand-off cell's calls (AC-WI-M3G-04.4, 1.7i part 2 decision 2; the human, 1681c4988). `cost_estimate` gains an optional `estimated_minutes` `{generate, run}`: this plan's questions times the seconds per planned question (`GenerateSummary.planned`) of the newest 20 succeeded generate runs across scopes, and its asks times the seconds per ask (`runs.cost_json.genie_calls`) of the newest 20 succeeded runs; each started_at to finished_at, total over total, rounded up to whole minutes; each null with no such run. Absent or null where no history was read (generate's own check). The estimate stays computed, never stored, and reading history writes nothing. `model_calls` now counts a hand-off cell's calls as 1.6b makes them: one phrasing call at most (the `handoff_question` fallback) whatever its target or seeds, and no round trip or quality judge, which are `not_run` for a routing item. Before this, a seeded hand-off cell's fallback went uncounted and its round trip and quality were counted though never made. The api mirrors it: `CostEstimate.estimated_minutes` (`EstimatedMinutes`), which getScopeEstimate always sends.
- **Consumers:** `contracts/scope.py` (`EstimatedMinutes`, `CostEstimate.estimated_minutes`), `generate/plan.py` (`estimate`, `generate_pace`, `run_pace`), `backend/services/genie_one_eval_scopes.py` (`get_estimate` reads the finished rows), `backend/models.py` (`EstimatedMinutes`, `CostEstimate`), `frontend/src/types/index.ts` (`EstimatedMinutes`, `CostEstimate`). Pins stay at 1.
Request: the human's addendum 1681c4988, item 3; the scope lead's daily item 24 (decision 2); the 1.6b log line's known gap (the fallback call uncounted).

## package/scope.yaml v1.12 (2026-11-15, the lead)
Text only, no shape changes. `estimated_minutes.generate` reads finished generate runs as status `succeeded` or `partial`, not `succeeded` alone. A generate run is partial when it ran every phase and lost a cell to a route error or an undecidable check (`jobs/generate_entry.py` `_machinery_lost`), so its seconds per planned question are a whole run's; a failed run stops early and stays out. 1.11 read succeeded only, and every generate run on dev so far ended partial, so generate's minutes were always null (1.6b's live check). `estimated_minutes.run` is unchanged: succeeded runs only.
- **Consumers:** `generate/plan.py` (`generate_pace`), `backend/services/genie_one_eval_scopes.py` (`get_estimate`'s generate_runs read). Pins stay at 1.
Request: the lead's own fix (reversible), from 1.6b's live check on 775eedf29.

## api/openapi.yaml v1.45 (2026-11-15, the lead)
Additive, F-141 step b (AC-WI-M3G-34.2). `GoldenRoute` gains optional `flags`, the API's mirror of package/benchmark.yaml 1.19's `GoldenRoute.flags`: `deprecated_asset` on a corroborated_sql route over an asset whose certification is deprecated. Absent when empty in what's served, as in what's stored, so a route stored before reads byte for byte as before; a reader takes absent as []. The level words themselves (the strength enums) are not here: they move with the scope lead's readers in step c (the human, 05:13).
- **Consumers:** `backend/models.py` (`GoldenRoute.flags`), `frontend/src/types/index.ts` (`GoldenRoute.flags`, `RouteFlag`). Pins stay at 1.
Request: F-141 step b (baae21a53's terms; the 05:13 decision keeps the flag mirror with the lead).

## api/openapi.yaml v1.46 (2026-11-15, the scope lead)
Numbered 1.45 on its branch, renumbered when merged after the lead's 1.45. F-141 step c, expanding only (ADR-058; the human's 05:13 order, on b6309935f). The five key-strength enums (`PlanCell.forecast_strength`, the `strength_split` keys, and `BenchmarkItem`, `PatternCard` and `StrengthAccuracy` `key_strength`) gain `certified`, `defined` and `inferred`, matching package/benchmark.yaml 1.19's `key_strengths`; `HeadlineAccuracy.key_strengths` may also hold `certified`. Nothing writes the new words until the lead's step d: a stored item or saved plan in ADR-044's words reads through benchmark.yaml §1b (governed and trusted as Certified, corroborated as Inferred), never re-graded. The readers move to the levels: `generate/scope_check.py` counts each cell's level through `LEVEL_OF_STRENGTH`, Defined counting as strong beside Certified; the Plan, review and Benchmark labels and the Benchmark's answer-key words take the three levels; review is suggested for Inferred as for corroborated. Pins stay at 1.
- **Consumers:** `backend/models.py` (`KeyStrength`, `HeadlineStrength`, `HeadlineAccuracy.key_strengths`), `frontend/src/types/index.ts` (`KeyStrength`, `HeadlineStrength`), `frontend/src/lib/genie-one-eval-scope.ts` (`KEY_STRENGTH_LABEL`), `frontend/src/lib/genie-one-eval-review.ts` (`SUGGESTED_STRENGTHS`), `frontend/src/components/genie-one-eval/v2/benchmark/answer-key.ts` (`WORD_OF`), `generate/scope_check.py`. Still in ADR-044's words, for the lead's step d: `generate/scope.py`'s readiness strong share (`forecast_strength in ("governed", "trusted")`).
Request: .harness/requests/human/2026-11-15-advisor-human-item28-and-levels.md (step c); the scope lead's daily.

## package/scope.yaml v1.13 (2026-11-15, the lead)
Adds a field. `cost_estimate.model_calls` gains a required `repair`, an upper bound on the repair pass's calls. Until now the estimate had no line for them, so it could come in under the true cost and `over_cap` wouldn't hold (F-077, AC-WI-M3G-04.4). Qualify repairs an item at most once (`MAX_REPAIRS` 1). A repair is one `repair_question` call, then the item's quality and, when it has one, its round trip again. So the bound is `quality × 2 + round_trip`, and none for an agent_handoff cell, whose routing item is never repaired. It's a bound, not a forecast: a plan whose questions all pass the first time costs less. The other lines are unchanged.
- **Consumers:** `generate/plan.py` (`estimate`), `contracts/scope.py` (`ModelCalls.repair`), `backend/services/genie_one_eval_scopes.py` (the estimate route and generate's `over_cost_cap` refusal sum every line, so both count it unchanged). Pins stay at 1.
Request: the 13:47 review, item 1 (F-077: the cap must hold; its plant breaks the bound).

## api/openapi.yaml v1.47 (2026-11-15, the lead)
Numbered 1.46 on its commit (e719980a2), renumbered when merged after the scope lead's 1.46. Additive. `CostEstimate.model_calls` gains an optional `repair`, never null, the API's mirror of package/scope.yaml 1.13. `getScopeEstimate` always sends it, and `over_cap` counts it. A reader that doesn't find it doesn't know the total: from F-141 step d, `modelCallTotal` reads it as one of the kinds, so a missing one makes the total unknown, never short.
- **Consumers:** `backend/models.py` (`ModelCallEstimate.repair`), `frontend/src/types/index.ts` (`ModelCallCounts.repair`), `frontend/src/lib/genie-one-eval-scope.ts` (`MODEL_CALL_KIND_IDS`, at step d). The scope lead's `plan/plan-view.ts` `MODEL_CALL_KINDS` gains a Repair figure when the scope lead takes it. Pins stay at 1.
Request: the 13:47 review, item 1.

## package/benchmark.yaml v1.20 (2026-11-15, the lead)
F-141 step d: generate writes the levels. `written_strengths` (§1b) lists every `key_strength` the job writes, on an item or a plan cell's `forecast_strength`: certified, defined and inferred, then routing and draft. governed, trusted and corroborated are never written again; a stored item or saved plan keeps its word, read through §1b, never re-graded (AC-WI-M3G-34.4). A keyed item's level is its route's (§2): metric_view certified over a certified view and defined over one whose certification is none, curated_sql defined, corroborated_sql inferred when agreed. `GenerateSummary.strength_split` counts the words written, so a version from 1.20 counts levels beside an older one's words. Nothing a reader accepts is removed, so no stored row, plan or API response changes shape.
- **Consumers:** `contracts/benchmark.py` (`WRITTEN_STRENGTHS`), `generate/levels.py` (`written_strength` and `_OLD_WORD` removed), `generate/route.py` (each outcome's word is a written one), `generate/plan.py` (`_strength` forecasts a level; the estimate's corroboration line reads a forecast that reads as inferred), `generate/scope.py` (readiness's strong share reads a forecast that reads as certified). The readers of what's stored took the levels in step c (a9be35b9a). The scope lead's `scope_check.py` reads levels through `LEVEL_OF_STRENGTH` and needs no change. Pins: benchmark 1.20.
Request: F-141 step d (baae21a53's term 4; the human's 05:13 order: the lead merges step c's mark, then switches what's written).

## package/scope.yaml v1.14 (2026-11-15, the lead)
Two changes, both additive or tightening.
- **The headline's forecast.** `readiness` gains an optional `forecast_certified_or_defined_share`: the default plan's share in cells whose forecast reads as certified or defined (benchmark.yaml §1b). That is what the Benchmark headline (AC-WI-M3G-34.8), the Answer keys card ("Certified or Defined") and `scope_check`'s strong share count. The older `forecast_governed_or_trusted_share` keeps its meaning for stored rows: one that reads as certified. A row resolved before 1.14 has no new share, and nothing derives it from the old one.
- **The corroboration line bounds what generate does.** `cost_estimate.model_calls.corroboration` also counts every `table_sql` cell, whatever its forecast. Generate builds no curated route yet (`route_cell` gets `curated=()`), so each table cell corroborates. A table cell forecast Defined would otherwise make two calls per item that the cap never saw (F-077). The production plan gets no `trusted_refs` today, so no such cell exists on dev, but the bound must not rest on that. Once curated routes are built, this is an upper bound.
- **Consumers:** `contracts/scope.py` (`Readiness.forecast_certified_or_defined_share`), `generate/scope.py` (`readiness`), `generate/plan.py` (`estimate`), `backend/models.py` (`Readiness`, at api 1.48). The Benchmark's forecast reads it when the scope lead wires the screen. Pins stay at 1.
Request: the 20:59 review, items 2 and 4.

## api/openapi.yaml v1.48 (2026-11-15, the lead)
Additive. `Readiness` gains an optional `forecast_certified_or_defined_share`, never null, mirroring package/scope.yaml 1.14. It's absent on a scope resolved before it; a reader then has no forecast for the headline and never shows the older share in its place.
- **Consumers:** `backend/models.py` (`Readiness`), `frontend/src/types/index.ts` (`Readiness`). The scope lead's `v2/benchmark/BenchmarkScreen.tsx` reads it for the headline's forecast. Pins stay at 1.
Request: the 20:59 review, item 2.

## package/scope.yaml v1.15 (2026-11-15, the lead)
`estimated_minutes`' pace changes from total over total to the median of each finished run's own seconds per unit (per planned question for generate, per ask for a run), over the same newest 20. The reason is the 135-minute check. Dev's run history held nine usable runs, and one of them, run 3, had its grade and publish repaired the next day. Its asking took 18 minutes, but its `finished_at` landed 17 hours later. Total over total then gave 134.8 s an ask, so a 60-ask plan read about 135 min. The median gives 56.7 s. Run 5, measured against the runs before it, would have been estimated at 249 min by the old rule and 102 min by the median; it took 94. Each run is still timed from `started_at` to `finished_at`, so serverless start, prepare, grade and publish count, as a user waits for them. Nothing stored changes, and the field's shape doesn't change.
- **Consumers:** `generate/plan.py` (`_pace`, which `generate_pace` and `run_pace` share). The backend and the screen read the minutes unchanged. Pins stay at 1.
Request: the 13:47 review, item 3, and the 20:59 review, item 7 (if it counts something it shouldn't, fix it).

## package/mlflow_conventions.yaml v1.20 (2026-11-15, the lead)
`generate_trace.one_per` now names what a generate run traces: each item it built, excluded ones included, as AC-WI-M3G-27.1 says and as the job has done since 1.16. It no longer says each item the store step wrote. The two differ only on a scope's second or later version. A carried item is stored again but not built again, so it has no trace in the new run; the run that built it traced it, under its own `benchmark_version`. A fresh rebuild of a carried item, which the gate excludes as `duplicate:duplicate_of`, isn't stored but is traced, since its model calls were made. This is what the 1.6b live check found: 27 rows in version 2 and 26 traces from its run. The 6 carried rows (5 qualified and the one ambiguity_test) had no trace from that run, and the 5 rebuilds had a trace but no row. A read of the scope's experiment found each carried item's trace from version 1's run, and the ambiguity_test item's among them. `traces_unwritten` 0 was right. Nothing the job writes changes.
- **Consumers:** `tracing/generate.py`, `jobs/generate_entry.py` (`_trace`): docstrings only. Pins stay at 1.
Request: the 20:59 review, item 6 (F-134's missing trace: fix it with a plant, or explain it).

## package/mlflow_conventions.yaml v1.21 (2026-11-16, the lead)
New `generate_trace.reader`, and one more `search` form. Whatever finds a stored item's generate trace finds it by the row's `item_id` and the run that built it, never by the version reading it. It searches `g1e.job` = generate and `g1e.item_id`, then takes the trace whose `g1e.first_reason` isn't `duplicate:duplicate_of`, with the greatest `g1e.benchmark_version` not above the row's. The duplicate test matters because a carried item's excluded rebuild in a later version keeps the carried item's `item_id`. A filter on the reading version would show "no trace" for each of version 2's 6 carried items on dev. No app screen reads generate traces yet (the Question panel's trace link is the evaluate trace on the scores row); this is the rule each one follows.
- **Consumers:** `tracing/generate.py` (`building_trace`, new, the one lookup). Nothing the job writes changes. Pins stay at 1.
Request: the 1:11 review (F-134: look a stored item's trace up by item_id and the run that built it; confirm with a test, or fix it, before the walk).

## package/scope.yaml v1.16 (2026-11-16, the lead)
One forecast share, computed once (the human's decision of 06:40, item 33). `readiness.forecast_certified_or_defined_share` is the default plan's `target_count` in cells whose items a run can ask (route type `metric_view`, `table_sql` or `agent_handoff`, the headline's base) and whose forecast reads as Certified or Defined, over the `target_count` of all those cells. It's computed in `readiness`, and `scope_check.forecast.strong` is the same figure, with `no_strong_keys`, `low_strong_share` and the Proposed `strong_share` threshold read against it. 1.14 described both a share over every cell and the check's own count, and the code wrote the first: follow-up and persona cells, which generate never builds, moved the Benchmark's forecast away from the check beside it (one plan read 20% against 6%). Stored rows keep their stored values. Null when the plan has no such cell with a target. `forecast_governed_or_trusted_share` keeps its meaning. No shape changes. Restated before it left the lead's tree: the first text of 1.16 (41fdd2a1e) made the check's count the share and re-read stored rows, and the human's decision, recorded at 08:00 (775a747f5), rules the other way.
- **Consumers:** `generate/scope.py` (`readiness` and `forecast_share`, the one computation). The scope lead's `scope_check` and Your scope switch to read it. The Benchmark reads the field unchanged. Pins stay at 1.
Request: the human's decision of 2026-11-16 06:40, item 33 (`.harness/requests/human/2026-11-16-advisor-human-slice1-items-33-34-39.md`); slice 1 review C, P1-1.

## api/openapi.yaml v1.49 (2026-11-16, the lead)
Text only. `Readiness.forecast_certified_or_defined_share` mirrors package/scope.yaml 1.16: the one forecast share over the cells a run can ask, which `scope_check` reads.
- **Consumers:** `backend/models.py` (`Readiness`, unchanged in shape). Pins stay at 1.
Request: slice 1 review C, P1-1.

## package/benchmark.yaml v1.21 (2026-11-16, the lead)
Review's decisions match by pattern key: the pattern_id with a leading `mv_` dropped from its concept's first part. Since 1.20 a metric view's cell is built when its certification was read, under metric_view's rule (`revenue.net_revenue:comparison`), and corroborated otherwise, under the SQL rule (`mv_revenue.net_revenue:comparison`). One cell's pattern_id then moved when its view was certified, deprecated or unread, and a rejection recorded under the other form was missed: the pattern was generated again, against AC-WI-M3G-17.3. Keys don't move, so a rejection under either form, recorded before 1.21 too, excludes the cell and retires its carried items. Stored pattern_ids are unchanged, and duplicate still compares pattern_ids within one generate, where each asset has one certification. A table named `mv_<x>` shares a key with a view named `<x>`, on purpose, as two views of one name share a concept.
- **Consumers:** `generate/ported/concepts.py` (`pattern_key`, new), `jobs/generate_entry.py` (the predicted and the built pattern's check), `generate/store.py` (a carried item retires rejected). Pins stay at 1.
Request: slice 1 review A, P1-C (`.harness/reports/review-cursor-slice-1-generate.md`).

## package/benchmark.yaml v1.22 (2026-11-16, the lead)
New route kind `table_sql`: the table builder's one SELECT (`generate/table_sql.py`, `table_lint` checked) from an owner's definition of the cell's measure, with no model call. Its key is defined. A table cell is built this way when the table's certification is certified or none and the measure's definition source is `genie_snippet`, `metric_view` or `dashboard_field`. COUNT(*) from the table's columns and a lookup have no owner's definition, and corroborate as before. A curated statement over the table is still read first. `defined` gains `route_kind: table_sql` (the kind has no old word) and `table_sql` in `route_kinds`. Its pattern_id follows the SQL rule, so a table cell's is the same built or written, and review's decisions on it still apply. Additive: stored routes are unchanged, and a reader that doesn't know the kind refuses the route, naming it.
- **Consumers:** `contracts/benchmark.py` (`GOLDEN_ROUTE_KINDS`, `STRENGTH_OF_KIND`, `LEVELS_OF_KIND`), `generate/levels.py` (`route_level`, the owner's-definition rule), `generate/route.py` (`route_cell` builds it), `generate/plan.py` (the forecast), `generate/ported/concepts.py` (the SQL rule), `jobs/generate_entry.py` (the table records), `backend/models.py` and `frontend/src/types/index.ts` (the kind, api 1.50). Pins stay at 1.
Request: the human's decision of 2026-11-16 06:40, item 39 (`.harness/requests/human/2026-11-16-advisor-human-slice1-items-33-34-39.md`); slice 1 review C, P1-4; AC-WI-M3G-26.2.

## package/scope.yaml v1.17 (2026-11-16, the lead)
Text only. `PlanCell.forecast_strength`: a table cell whose measure has an owner's definition forecasts defined, by benchmark 1.22's rule, which is the level generate writes; a cell planned before keeps its stored word. The estimate's `corroboration` counts the items of cells forecast inferred, alone: 1.14's every-table-cell clause ends, since a table cell forecast defined is built with no model call.
- **Consumers:** `generate/plan.py` (`_strength`, `estimate`). The scope check reads the forecast unchanged, so `add_measure_definition` can now clear its reason. Pins stay at 1.
Request: as benchmark 1.22.

## api/openapi.yaml v1.51 (2026-11-16, the lead)
Additive. `GrantStatus.domains_readable` is the number of domains the app service principal's Domains list returns. It's set on `app_sp.domains_api.read` with status `ok` only. The probe now reads every page with GET only, at most 20, and counts. A page not in the listed shape, a repeated `next_page_token`, or more pages than the cap gives `unknown`. The Setup row reads Some domains (n), or Granted, no domain readable for a `200` that lists none. It never reads every domain, since the principal's grant can't be read (no public API reads a domain's grants), and never names a domain.
- **Consumers:** `backend/services/genie_one_eval_grants.py` (`_probe_domains`), `backend/models.py` and `frontend/src/types/index.ts` (`GrantStatus`), `SetupChecklist.tsx` (the row's line). Pins move to 1.51.
Request: the human's option A (2026-11-16, 11:15) on the Manage Domain check; the 01:15 decision's Setup row states.

## package/scope.yaml v1.18 (2026-11-16, the lead)
Text only. The scope check's Ready and Thin thresholds are restated against the one forecast share (the human's message of 09:38, item 33). `thresholds.strong_share` (0.6, Proposed) is read against `readiness.forecast_certified_or_defined_share`: `low_strong_share` above 0 and under it, `no_strong_keys` at 0. `verdict` says Ready and Thin turn on that number, the one the Benchmark headline shows. Values unchanged; stored rows keep theirs.
- **Consumers:** the scope lead's `scope_check.py` and Your scope (the switch to read the share). Nothing else reads the text. Pins stay at 1.
Request: the human's message of 2026-11-16 09:38, item 33.

## api/openapi.yaml v1.50 (2026-11-16, the lead)
`GoldenRoute.kind` adds `table_sql`, mirroring package/benchmark.yaml 1.22. Additive.
- **Consumers:** `backend/models.py` (`GoldenRoute.kind`), `frontend/src/types/index.ts` (`GoldenRouteKind`); no screen shows the kind. Pins stay at 1.
Request: as benchmark 1.22.

## package/diagnosis.yaml v1.9 (2026-11-16, the lead; the human's decision 2026-11-16 14:30, item 5)
Outcome change for two cases of `rows_match` with neither answer SQL nor hand-off SQL and no hand-off reason; no shape change. A matched hand-off read from a completed message whose agent ran no SQL (it asked back or answered in words) is **`not_evaluable`, reason `handoff_no_sql`** (was a `no_sql` fail): the agent didn't answer the question Genie One passed on, so Genie One isn't marked wrong. Then a reference that returns no rows is **`not_evaluable`, reason `no_sql_reference_empty`** (was a `no_sql` fail): an answer in words may rightly say there are none. The `no_sql` fail stays only where the reference returns rows, as the screens say. Both new reasons leave Answer accuracy's denominator and place no category.
- **Consumers:** `scorers/exact.py` (`row_match`), `scorers/reference_wrong.py` (unchanged: it abstains with rows_match's reason, as on any hand-off reason), `attribution/rules.py` (unchanged), `frontend/src/lib/genie-one-eval.ts` (reason text). Pins stay at 1.
Request: requests/human/2026-11-12-lead-human-daily.md, review B decision 4 and P2-1; the decision record 0b6475113.

## package/scope.yaml v1.19 (2026-11-16, the scope lead)
Text only. The scope check's forecast is restated to what `scope_check` reads. `questions` and `kinds_not_built` count a hand-off cell as built (1.6b; review C P1-3). `certified`, `defined` and `inferred` are shares of target_count over the cells `questions` counts, the base of `readiness.forecast_certified_or_defined_share`, so certified plus defined is `strong` (1.16 and 1.18, item 33). `defined` is forecast since 1.17 (26.2). `assets_unread` also counts each pick in `resolution.excluded` the resolver couldn't expand, never one the user left out (review C P1-2). No shape or value change; stored rows keep theirs.
Request: the human's message of 2026-11-16 09:38, item 33; slice 1 review C P1-2 and P1-3.

## package/scope.yaml v1.20 (2026-11-16, the lead)
Additive. `resolution.excluded`'s reason gains **`no_visible_tagged_assets`**: a domain whose complete tag read has no row for its tag_key. Until now it read `tags_unreadable`, as a read that failed. `system.information_schema.table_tags` returns only the tags on assets the reader can see, so the empty read can't tell no tagged asset from tagged assets hidden from the app (A-04). The new reason says only what is known: none visible. It is never read as "no assets", and the scope check still counts it under `assets_unread`, so access is still asked. `tags_unreadable` keeps only a read that failed or was incomplete. Stored rows keep their reason.
- **Consumers:** `generate/scope.py` (`resolve`), `contracts/scope.py` (`EXCLUDED_REASONS`), `generate/scope_check.py` (`UNREAD_EXCLUSIONS`), `backend/models.py` and `frontend/src/types/index.ts` (the excluded reason), the reason text in `frontend/src/lib/genie-one-eval-scope.ts`, the Benchmark's coverage (`v2/benchmark/benchmark-view.ts`). Pins stay at 1.
Request: the human's option A, 2026-11-16 (the scope lead's daily item 42; the handover's section c, item 2).

## api/openapi.yaml v1.52 (2026-11-16, the lead)
`Resolution.excluded`'s reason gains `no_visible_tagged_assets`, mirroring package/scope.yaml 1.20. Additive.
- **Consumers:** `backend/models.py` (`ExcludedAsset.reason`), `frontend/src/types/index.ts` (`ExcludedReason`). Pins stay at 1.
Request: as scope 1.20.

## package/benchmark.yaml v1.23 (2026-11-16, the lead)
Additive. `GenerateSummary` gains optional **`carried`** `{count, strength_split}`: the items carried from the version before that a run can still ask in this one. `qualified` counts only the run's fresh items, while the Benchmark counts every live item, so the two screens gave two sizes for one version. Now the size is `qualified + carried.count` on both, with "k carried, m new". Written whenever the store step wrote the version, 0 included. Absent on a run that stored nothing or a summary from before 1.23, and read as not known, never as 0. Each carried row's stored level is counted, never re-graded.
- **Consumers:** `jobs/generate_entry.py` (`_summary`), `generate/store.py` (`StoredVersion`), `contracts/benchmark.py` (`GenerateSummary`), the API mirror, and the Generate band (`v2/benchmark/generate-view.ts`, `GenerateBand.tsx`). Pins stay at 1.
Request: the scope lead's walk on the slice 1 deploy (scope daily item 41); the handover's section c, item 3.

## api/openapi.yaml v1.54 (2026-11-19, the lead)
`GenieOneEvalConfig` gains optional `checked_at`, when the grant probes behind the checklist started (the 60 s cache's probe, never the request time), so Setup's header says when it last checked (AC-WI-UX2-10.12, parity criterion S6). Additive; granted for slice 1 as B4 (the human, 2026-11-19).
- **Consumers:** `backend/models.py` (`GenieOneEvalConfig`), `frontend/src/types/index.ts` (`GenieOneEvalConfig`), `backend/tests/test_wi_ux2_18_api.py` (the version pin).
Request: `.harness/reports/slice-1-parity-criteria.md`, S6.

## api/openapi.yaml v1.53 (2026-11-16, the lead)
`GenerateSummary` gains optional `carried`, mirroring package/benchmark.yaml 1.23. Additive.
- **Consumers:** `backend/models.py` (`GenerateSummary`), `frontend/src/types/index.ts` (`GenerateSummary`). Pins stay at 1.
Request: as benchmark 1.23.

## package/mlflow_conventions.yaml v1.22 (2026-11-19, the lead)
Additive: `judges.register` gains the reason `model_differs`, and `once` says the listing reads each judge's model. A judge's name holds its prompt and version, not its model, so a later run on another `llm_endpoint` found the name present, registered nothing and recorded success, while the experiment's judge kept the first endpoint and grade used the new one (G-JDG-28's "the same model as grade's"). Now a listed name whose model isn't the built judge's, or whose model can't be read, records `prepare.judges: judges_unregistered:model_differs`. It's never updated or deleted (`never`), and grading is unchanged. MLflow 3.17.2's `list_scorers` returns each `InstructionsJudge` with its `model` (checked on a local store, 2026-11-19).
- **Consumers:** `scorers/registration.py` (the Registrar lists names with models), `scorers/register.py`, `contracts/mlflow_conventions.py` (`JUDGES_UNREGISTERED_REASONS`). Pins: `test_wi_m3g_05_handoff_source_contract.py`.
Request: review B (tracing) P2-2, slice 1's fix round; additive bump under the charter's B4.

## package/scope.yaml v1.21 (2026-11-19, the lead)
One rule for an asset whose semantics read nothing. At resolve, an ok asset other than a Genie Agent whose measures and dimensions read nothing is listed `no_metadata_access` in the stored resolution, counted under `assets_unread` by the scope check, and the rest of the scope plans, as AC-WI-M3G-26.7 and the table record's rule already said. Only resolve relabels, because only resolve stores the resolution the scope check reads. Every later planner (the plan read, a brief) still refuses `semantics_missing` naming an ok asset that now reads nothing, so no asset leaves a plan unseen (the round 2 re-review's P1). A saved plan, its estimate and its start now read the semantics live and refuse `semantics_missing` for a cell on such an asset, since a saved body could otherwise name one. `cost_estimate.corroboration` is recomputed from each cell's route, its asset's certification and those semantics, never the saved `forecast_strength`, which the save request can write; an unread cell refuses, never counts 0 (M22). Stored values are unchanged: `no_metadata_access` was already a status.
- **Consumers:** `generate/plan.py` (`without_unread`, `validate_plan`, `estimate`), `jobs/generate_entry.py` (the plan phase), `backend/services/genie_one_eval_scopes.py` (resolve, save, estimate, start). Pins stay at 1.
Request: review A P2-1 and P2-2, review C P2-4 (slice 1's fix round); the lead's M10 decision, 2026-11-19.

## api/openapi.yaml v1.55 (2026-11-19, the lead)
Additive: `PUT /scopes/{scope_id}/plan`, `GET /scopes/{scope_id}/estimate` and `POST /scopes/{scope_id}/generate` answer 409 `semantics_missing`, `asset` naming it, for a cell on an asset whose semantics, read live, read nothing (package/scope.yaml 1.21). The code was already in `ScopeErrorResponse.code`; the estimate route gains its first 409.
- **Consumers:** `backend/services/genie_one_eval_scopes.py`; the frontend shows a refusal's detail as it does today. Pins: `backend/tests/test_wi_ux2_18_api.py`.
Request: as scope.yaml 1.21; additive bump under the charter's B4.

## api/openapi.yaml v1.56 (2026-11-20, the lead)
Additive: `GenerateStarted` and `GenerateRun` gain optional `job_run_url`, the job run's page as `RunDetail` builds it, so the Plan and Generate steps link the run instead of showing its number (smoke finding P8). `InventoryLine` is new, one line of the answer inventory; `PatternCard` gains optional `expected_inventory`, the representative item's expected lines, so the review shows what a right answer uses (smoke R1, the approved review mock). Slice 2 reuses `InventoryLine` for the observed side.
- **Consumers:** `backend/services/genie_one_eval_scopes.py` (start, latest and get generate run), `backend/services/genie_one_eval_review.py` (`_card`); the frontend's Generate step and review cards. Pins: `backend/tests/test_wi_ux2_18_api.py`.
Request: the human's decisions of 2026-11-20 (the answer inventory; the mocks approved); additive bump under the charter's B4.

## package/scope.yaml v1.22 (2026-11-20, the lead)
Wording only; the default plan's allocation rule restated in `Plan.source` (default): the top 10 assets by score (1 + use + centrality) share two thirds of the total by score; every other asset gets one question each, in score order, from the rest; a remainder goes back to the top 10. No field changes; stored plans read as before; a new default plan follows the rule.
- **Why:** the human's walk on dev (2026-11-20): a 30-question default covered only the 8 most-used of 65 assets; "top 10 most used with some smattering of other assets". With 30 questions the rule covers about 20 assets.
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/generate/plan.py` (`default_plan`, `_allocate`); the forecast shares and scope check read the plan it makes. AC-WI-M3G-04.1 is restated to match.
Request: the human's answer of 2026-11-20 (recorded in `2026-11-19-lead-human-charter-decisions.md`).

## package/benchmark.yaml v1.24 (2026-11-21, the lead)
Additive: `generate_errors` gains `{phase: "*", code: model_call_cap}`, generate's run-time stop at the scope's `cost_cap.model_calls`. The estimate stays the first guard (`over_cost_cap` at plan); this one holds when the estimate is wrong: a call that would pass the cap is never sent, the items that qualified are stored, and the run ends `partial` with `<phase>: model_call_cap` (with none qualified, `store: none_qualified` as today).
- **Why:** the human's N7, A (`2026-11-19-lead-human-charter-decisions.md`): a cap only an estimate enforces fails open (M22).
- **Consumers:** `scorers/ai.py` (`ModelCalls`), `jobs/generate_entry.py`; the Generate band's stop-reason words. Feature F-151.
Request: N7; additive bump under the charter's B4.

## package/benchmark.yaml v1.25 (2026-11-21, the lead)
Additive: `calibration {bar: 0.7, min_pairs: 30, reasons: [below_bar, fewer_than_30_pairs, no_variation]}`, the judge calibration rule (AC-WI-M3G-14.1 to 14.3), so its numbers have one home; `scorers/calibration.py` reads them through `contracts/benchmark.py`.
- **Consumers:** `scorers/calibration.py` (F-090); the scorecard's judge trust (F-091, F-149). Pins: `test_wi_m3g_01_contracts.py`.
Request: lane J's report (F-090 built with the numbers as code constants); additive bump under the charter's B4.

## package/mlflow_conventions.yaml v1.23 (2026-11-21, the lead)
Additive: `prompts.ids` gains `rubric`, the one judge prompt every rubric item is checked with (the item's text is a field), so the gateway's tag guard and the registry accept it.
- **Consumers:** `scorers/rubric.py` (F-089), the prompt registry pins. Pins: `test_wi_m2_34_mirror.py`.
Request: lane J's report; additive bump under the charter's B4.

## package/mlflow_conventions.yaml v1.24 (2026-11-21, the lead)
Additive: `curator_labels`, the label set's names for F-107: drafted by `ai`, confirmed by `human`; the stored keys `g1e.drafted_by`, `g1e.confirmed_by`, `g1e.reviewer`, `g1e.label_model`, `g1e.label_flipped` (the ACs' words are the keys' names, with the naming rule's prefix); the drafted file's record keys; one label schema per labelled check (facts, sources, sufficiency, groundedness, and the failure category, categorical); the review queue's name; MLflow 3.14.0 or later. The `review/` allowlist row gains `genai.label_schemas.InputPassFail` and `InputCategorical`, the input types a label schema is created with.
- **Why:** lane L built F-107 with these as provisional constants and parameters; one home now.
- **Consumers:** `scorers/labels.py`, `review/queue.py`. Pins: `test_wi_m2_34_mirror.py`, `test_wi_m2_27_mlflow_allowlist.py`.
Request: lane L's report; additive bump under the charter's B4.

## uc/genie_one_eval.yaml v1.26 (2026-11-21, the lead)
Additive: `runs.error` gains `prepare: benchmark_items <reason>` (item_not_found | scope_disagrees | scope_version_disagrees | scope_key_mismatch) for a run on a generated benchmark version; `runs.scope_id` and `scope_version` are read from `benchmark_items` by the records' item ids, never parsed from the dataset name (its scope key isn't reversible). With any refusal nothing is asked.
- **Why:** lane K2 (F-087, AC-WI-M3G-11.3) found no prepare code for a benchmark run whose items can't name one scope.
- **Consumers:** `pipeline.py` prepare; the Run screens show `runs.error` in words. Pins: the uc version pins.
Request: lane K2's report; additive bump under the charter's B4.

## package/benchmark.yaml v1.26, api/openapi.yaml v1.57, uc/genie_one_eval.yaml v1.27 (2026-11-21, the lead)
Additive, one path for the plan's rubric rules to reach grading (F-089, AC-WI-M3G-13.1): `GenerateSummary.rubric_items` (benchmark 1.26, mirrored by api 1.57) holds the saved plan's `rubric_items`, written by generate's store step beside `imported_sets`; for a run over a generated benchmark version, prepare reads them from that version's `generate_runs.summary_json` into `runs.config_json.rubric_items` (uc 1.27), kept as recorded, and grade checks every answer against each with one rubric judge (uncalibrated, in no measure).
- **Why:** lane W wired the rubric judges into grading and found no path carrying the plan's rules to a run.
- **Consumers:** `jobs/generate_entry.py` (store), `pipeline.py` (prepare, grade), `contracts/benchmark.py`, `backend/models.py`, `frontend/src/types/index.ts` (mirrors). Pins: the mirror and version tests.
Request: lane W's report; additive bumps under the charter's B4.

## api/openapi.yaml v1.58 (2026-11-21, the lead)
Additive (F-152, the answer inventory side by side): `InventoryLine` gains optional `values` (a fact line's figures); `InventoryRow` is new, one graded line, expected beside observed, with its grade (matched, missing, extra, not_checked), the check behind it, its reason and whether that check is an uncalibrated judge; `ObservationView` gains optional `inventory`, the repeat's rows. The description names, once, which check grades which line.
- **Why:** the human's decisions of 2026-11-20 (one inventory shape) and 2026-11-21 (S1, F-152's criteria).
- **Consumers:** `backend/services/genie_one_eval_results.py` (the question detail), a new inventory builder, `backend/models.py`, `frontend/src/types/index.ts`, the Question panel. Pins: the api version pin.
Request: S1; additive bump under the charter's B4.

## api/openapi.yaml v1.59 (2026-11-21, the lead)
Additive (F-152): every check a repeat ran appears in exactly one inventory row. A check with no line of its own (correctness, groundedness, context sufficiency, freshness, definition agreement, a rubric rule, and the rest) is a row of the new group `overall`, `InventoryLine.kind` `check`, `ref` its check id, `values` the rubric rule's text; graded from its outcome. Behaviour is `not_checked` (`no_check`) until a check grades it: 1.58 named an "understood" judge that doesn't exist.
- **Why:** lane I's report: with All checks gone (21.3), checks with no line dropped out of the panel; 1.58 named a check no contract defines.
- **Consumers:** `backend/services/genie_one_eval_inventory.py`, the Question panel's InventoryView; mirrors. Pins: the api version pin.
Request: lane I's report; additive bump under the charter's B4.

## package/diagnosis.yaml v1.10 and api/openapi.yaml v1.60 (2026-11-21, the lead)
diagnosis 1.10, additive: a `rubric:<rubric_id>` score's evidence holds `rubric_item`, the rule's own text, beside `rubric_id`, so the inventory shows the rule in words, never its id. api 1.60, wording: every check a repeat ran appears in its inventory (one grading two lines on both, `overall` only for checks with no line), and a repeat with any check always has an inventory: with no expected lines, each check is an `overall` row graded from its own outcome (1.58 left it empty, so a curated question's checks showed nowhere).
- **Why:** lane I's report on 1.59.
- **Consumers:** `scorers/rubric.py`, `backend/services/genie_one_eval_inventory.py`. Pins: the version pins.
Request: lane I's report; additive and wording bumps under the charter's B4.

## uc/genie_one_eval.yaml v1.28 (2026-11-21, the lead)
Additive: `prepare: benchmark_items <reason>` gains `summary_unreadable`: the generate run that stored the run's benchmark version, or its `summary_json`, can't be read, so the version's rubric rules can't be known; nothing is asked (fail closed, never graded without its rules).
- **Why:** lane R3 (F-089) refused that case with an unnamed error.
- **Consumers:** `pipeline.py` prepare. Pins: the uc version pin.
Request: lane R3's report; additive bump under the charter's B4.

## api/openapi.yaml v1.61 and package/benchmark.yaml v1.27 (2026-11-21, the lead)
The benchmark scorecard, restated in answer-key levels before it is built (it answered 501; no caller, nothing stored): `GET /runs/{run_id}/scorecard/by-level` (`getRunScorecardByLevel`) returns `LevelScorecard`: `LevelAccuracy` per level (Certified, Defined, Inferred, then the Hand-off check and Not scored) with a `WilsonInterval`; a `HeadlineAccuracy` over Certified and Defined with `indicative`; `held_out {by_level, too_few}`; `contaminated {count, asset_refs}`. The by-strength route, `StrengthScorecard` and `StrengthAccuracy` are gone. benchmark 1.27 adds `evidence {min_headline: 20, min_held_out: 5, interval: wilson 0.95}`, the floors' one home.
- **Why:** the human's L1 (levels, not strengths) and L3 (the floors), 2026-11-21; F-091, F-137, F-149.
- **Consumers:** `backend/routers/genie_one_eval.py`, `backend/services/genie_one_eval_results.py` (to build it), `backend/models.py`, `frontend/src/types/index.ts`, `frontend/src/lib/api.ts`. Pins: the route stub and mirror tests.
Request: L1 and L3; a restatement of an unbuilt route.

## uc/genie_one_eval.yaml v1.29 (2026-11-21, the lead)
Additive: `runs.config_json.contaminated`, a list of `{question_id, asset_ref}`, on a run over a generated benchmark version: the questions prepare found in an asset's current context when it recomputes keys (`leaks_context` run again against each asset's context as it is now), the asset by ref, never the text. Such a question is asked and scored in no figure; the by-level scorecard (api 1.61) counts them. Kept as recorded on a re-run.
- **Why:** F-137, AC-WI-M3G-30.4 (a benchmark that leaks into the context it tests is refused, per question).
- **Consumers:** `pipeline.py` prepare, `run_keys.py`; `backend/services/genie_one_eval_results.py` (the scorecard). Pins: the uc version pin.
Request: F-137 (approved with L3); additive bump under the charter's B4.

## package/benchmark.yaml v1.28 (2026-11-21, the lead)
Wording and list membership. Certified's curated SQL is proven against `MEASURE()` over a **certified** metric view only; over an uncertified view the proof keys `defined` (the human's decision 7). An asset's own certification never raises a level (decision 3). `defined` joins `headline_strengths` and `calibration_strengths`, as restated AC-WI-M3G-14.1 and 15.1 (L1) already say.
- **Why:** `.harness/requests/human/2026-11-21-lead-human-slice-1-walk-notes.md` decisions 3 and 7; the scorecard lane's gap 1 (the lists lacked defined while api 1.61 needs it).
- **Consumers:** `contracts/benchmark.py` (mirror), `scorers/calibration.py` (pairs Defined items too), `generate/route.py` (lane C2's proof), `backend/services/genie_one_eval_scorecard.py`. Pins: test_wi_m3g_01_contracts.
Request: the human's decisions of 2026-11-21.

## api/openapi.yaml v1.62 (2026-11-21, the lead)
Additive: `GET /availability` (`getAvailability`) returns `GenieOneEvalAvailability {enabled, configured}` from the deployment settings behind `require_eval_access`, with no probe. The navigation reads it to show the Genie One Eval tab; `GET /config` keeps the setup checklist.
- **Why:** the human's walk note W2: the tab waited on `GET /config`, whose cold probes took 9.0 s on dev (and can outlast the client's 30 s, so the tab never showed). `.harness/requests/human/2026-11-21-lead-human-slice-1-walk-notes.md`.
- **Consumers:** `backend/routers/genie_one_eval.py`, `backend/models.py`, `frontend/src/types/index.ts`, `frontend/src/lib/api.ts`, `frontend/src/hooks/useGenieOneEvalAccess.ts`, `frontend/src/App.tsx`. Pins: the api contract test's route list, the route access table, the version pin.
Request: decision W2.

## package/scope.yaml v1.23 (2026-11-21, the lead)
Additive: `resolution.curated {statements, refused, unread}`, the owners' curated statements (Genie Agents' benchmark SQL, dashboards' datasets) read at resolve with the resolving user's token and checked as `curated_sql.py` does. Generate's route step reads statements only from here (it read none before: `curated=()`). Absent on a resolution stored before 1.23, which routes with none until resolved again.
- **Why:** the human's decision 6, option A (`.harness/requests/human/2026-11-21-lead-human-slice-1-walk-notes.md`): AC-WI-M3G-02.6 stands, with no service-principal exception; lane C2's report that generate had no reader.
- **Consumers:** `generate/scope.py` (the resolver, the user reader), `generate/curated_sql.py`, `jobs/generate_entry.py` (route step), `contracts/scope.py` (mirror), `backend/services/genie_one_eval_scopes.py` (resolve). Pins: the scope contract tests.
Request: decision 6.

## api/openapi.yaml v1.63 (2026-11-21, the lead)
Additive, for the approved review mock. `PatternCard` gains `section` (ready or needs_approval), `approval_reasons` (`inferred`, `repaired:<check>`), `checks` (`PatternCheck`: the representative item's qualification checks), `domains` and `cross_asset`. `PatternList` gains `set_aside` (`SetAsideQuestion`: each excluded item's question, first reason and assets). The section rule lives in the backend, once.
- **Why:** the human's walk note W7, decision 4 and the approved mocks with their choice 1 (a card's level is its weakest part's), `.harness/requests/human/2026-11-21-lead-human-slice-1-walk-notes.md`.
- **Consumers:** `backend/services/genie_one_eval_review.py`, `backend/models.py`, `frontend/src/types/index.ts`, the review screens. Pins: the contract example round-trip, the version pin.
Request: decision 4 and the mock approval.

## package/scope.yaml v1.24 (2026-11-21, the lead)
The approved Plan mock. One action per asset: a table with no owner's definition gets `add_measure_definition` alone (`create_metric_view` no longer beside it). Each action gains optional `questions` and `raises_to`, so the Scope check groups its actions by what they change ("Define measures on 4 tables → their 7 questions become Defined"). `plan_cell` gains optional `forecast_reason`, computed with `forecast_strength` by one function, so every Inferred cell says why and what raises it.
- **Why:** the human's walk notes W5 and W6, decisions 2 and 3, and the approved mock, `.harness/requests/human/2026-11-21-lead-human-slice-1-walk-notes.md`.
- **Consumers:** `generate/scope_check.py`, `generate/plan.py`, `contracts/scope.py` (mirror), `backend/models.py` and `frontend/src/types/index.ts` (where the plan and the check are mirrored), `ScopeCheckPanel.tsx`, `PlanGrid.tsx`. Pins: the scope contract tests.
Request: W5, W6 and the mock approval.

## api/openapi.yaml v1.64 (2026-11-21, the lead)
Additive mirrors of package/scope.yaml 1.24: `CurationAction.questions`, `CurationAction.raises_to`, `PlanCell.forecast_reason`. Also: api `Resolution` keeps no `curated` field (scope 1.23): the backend accepts it from the stored row and never serves it, since the statements were read with the resolving user's token.
- **Why:** scope 1.24 (W5, W6); scope 1.23's statements stay off the API.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`. Pins: the version pin.

## package/benchmark.yaml v1.29 and uc/genie_one_eval.yaml v1.30 (2026-11-21, the lead)
Additive. benchmark `approval`: one rule for which patterns wait for approval (an Inferred level, or a check failed before its repair, and no decision), and a run over a generated version skips a waiting pattern's items until it is approved. Its code is `genie_one_eval/review_rule.py`, read by both the backend's review (api 1.63 `PatternCard.section`) and prepare. uc `runs.config_json.awaiting_approval {pattern_ids, items}`, what prepare skipped, kept as recorded on a re-run.
- **Why:** the human's decision 4 and choice 3 ("Continue with N" runs the Ready questions); the review lane found the run asked every question, so the button's count wasn't what ran. `.harness/requests/human/2026-11-21-lead-human-slice-1-walk-notes.md`.
- **Consumers:** `genie_one_eval/review_rule.py` (new), `jobs/prepare.py`, `backend/services/genie_one_eval_review.py`, the scorecard's coverage. Pins: the version pins.
Request: decision 4, choice 3.

## package/benchmark.yaml v1.30, uc/genie_one_eval.yaml v1.31, api/openapi.yaml v1.65 (2026-11-22, the lead)
Additive. A run over a generated version skips a rejected pattern's items too (by pattern key, 1.21), so it asks exactly the Ready and approved questions "Continue with N" counts. uc: `runs.config_json.rejected {pattern_ids, items}`; prepare's refusal `benchmark_items nothing_ready` when every runnable item waits or is rejected. api: the scorecard's `coverage.items_awaiting_approval` and `items_rejected`, so a skipped item never reads as planned and lost.
- **Why:** lane K's report on choice 3 (rejected patterns were still asked in the current version; the refusal code and the coverage gap).
- **Consumers:** `pipeline.py` (prepare), `review_rule.py`, `backend/services/genie_one_eval_scorecard.py`, `genie_one_eval_results.py` (the refusal's words), `backend/models.py`, `frontend/src/types/index.ts`, the run screens' refusal words. Pins: the version pins.

## api/openapi.yaml v1.66 (2026-11-22, the lead)
`SetAsideQuestion.asset_refs` (bare refs) is restated as `assets` (`RouteAssetRef`, with its kind) plus `cross_asset` by the card's one rule. 1.63 had no consumer outside this app; nothing stored changes.
- **Why:** the scripted walk of the 37a50b622 deploy found a Genie space ID on the review's Set aside line: a bare ref has no kind, so the screen couldn't name an agent and printed its ID.
- **Consumers:** `backend/services/genie_one_eval_review.py`, `backend/models.py`, `frontend/src/types/index.ts`, `review/ReviewByPattern.tsx`. Pins: the version pin, the contract example.

## package/scope.yaml v1.25 and uc/genie_one_eval.yaml v1.32 (2026-11-22, the lead)
scope 1.25, additive: the `dashboard_semantics` record (7c), the shape SPK-39 found: measures from widget fields with one aggregate over one column of a one-table dataset (source `dashboard_field`, id `<dashboard_id>/<dataset name>/<field name>`), filter candidates from query filters, and every skipped field or dataset with one of eleven reasons; a body outside the shape is `dashboard_unreadable`. uc 1.32, additive: prepare's refusal `benchmark_items context_unreadable`, an asset's current context that can't be read at run start, never read as clean.
- **Why:** lane D's stop on F-139 (no record or codes) and lane A's report on 30.4 (a failed context read raised a generic error); the human's slice 3 charter C1; `.harness/reports/spk-39-dashboard-shape.md`.
- **Consumers:** `generate/dashboard_semantics.py` (new), `semantics_merge.py`, `semantics_read.py`, `contracts/scope.py` (mirror); `pipeline.py` prepare, `backend/services/genie_one_eval_results.py` and `frontend/src/lib/genie-one-eval-progress.ts` (the refusal's words). Pins: the version pins.

## package/benchmark.yaml v1.31, package/scope.yaml v1.26, package/mlflow_conventions.yaml v1.25 (2026-11-22, the lead)
Additive, for cross-asset family 1 (two metric views over a shared dimension, a deterministic ratio). benchmark: `GoldenRoute.kind` `cross_asset` and optional `cross` (parts with levels, shared dimension, join evidence and level, combination); level the weakest part's or the join's, at most Defined. scope: `plan_cell.cross` (second view, its measure, the shared dimension), required with `route_type: cross_asset`; `forecast_reason` gains `join_backed` and `join_name_match`. mlflow_conventions: `prompts.ids` gains `phrase_cross_asset` and `round_trip_cross_asset`, the spike's pins (every pin is a contracted prompt).
- **Why:** the human's S2 decisions, 2026-11-22, .harness/reports/2026-11-22-spike-cross-asset-questions.md: build family 1; a Defined ceiling; one-statement keys (a CTE); joins backed by Unity Catalog keys; an explicit plan-cell object.
- **Consumers:** `generate/route.py`, `plan.py`, `phrase.py`, `qualify.py`, `levels.py`, the prompt registry, `contracts/benchmark.py` and `contracts/scope.py` (mirrors), `backend/models.py` and `frontend/src/types/index.ts` where GoldenRoute and PlanCell are mirrored, and api where they are (api 1.67). Pins: the version pins.

## api/openapi.yaml v1.67 (2026-11-22, the lead)
Additive mirrors of benchmark 1.31 and scope 1.26: `GoldenRoute.kind` `cross_asset` and optional `cross`; `PlanCell.cross` and `forecast_reason`'s `join_backed`, `join_name_match`.
- **Why:** the human's S2 decisions; the backend mirrors refused the package's plan cells once they carried `cross`.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`. Pins: the version pin.

## uc/genie_one_eval.yaml v1.33 and api/openapi.yaml v1.68 (2026-11-22, the lead)
Additive. uc: `eval_identity_snapshots` and `eval_identity_assets`, what the evaluation identity could see of Genie Agents and dashboards when a generate run or a run started, written only by those jobs as that identity (complete, or kept incomplete with its error class). api: a Genie Agent's `AssetAccess.status` comes from the newest complete snapshot, with `recorded_at`; `GET /scopes/assets` lists dashboards from it, each with `recorded_at`.
- **Why:** the human's 2026-11-13 access decision 3 and the slice 3 charter C4 (2026-11-22); the picker lists no dashboards on dev, since the caller's token can't list them.
- **Consumers:** `jobs/generate_entry.py` resolve, `pipeline.py` prepare (the writers); `backend/services/genie_one_eval_scopes.py` access and asset list (the readers); `backend/models.py`, `frontend/src/types/index.ts`; the Access screen and the picker. Pins: the version pins, the DDL.

## package/benchmark.yaml v1.32 and uc/genie_one_eval.yaml v1.34 (2026-11-22, the lead)
benchmark 1.32, wording: key_wrong's one carrier is recommendation 1.8's generated_benchmark_fix; the next generate's store step reads them into its retire map. uc 1.34, additive: `calibrations`, one row per run and AI judge (kappa against the value-level check over Certified-or-Defined pairs plus planted wrong answers), written by grade and read by the scorecard's `judge_trust`.
- **Why:** lane C's survey of F-089 13.2 and F-090 14.1 to 14.4 (2026-11-22): calibration was computed and never stored (every judge read uncalibrated), and a key_wrong verdict had no reader.
- **Consumers:** `pipeline.py` grade, `scorers/calibration.py`, `scorers/reference_wrong.py`, `recommend/`, `jobs/generate_entry.py` and `generate/store.py` (the retire map), `backend/services/genie_one_eval_scorecard.py`, `store/ddl.py`. Pins: the version pins, the DDL.

## package/benchmark.yaml v1.33 and uc/genie_one_eval.yaml v1.34 wording (2026-11-22, the lead)
calibration.reasons gains `calibration_failed`; `calibrations` rows are upserted by (run_id, judge), never deleted, and a failed calibration writes the judge's row uncalibrated with that reason, so no earlier reading stands for a run and the store guard's run-scoped delete stays ADR-108's three tables.
- **Why:** lane C's replace-for-run on `calibrations` was refused by the store guard; widening what the guard may delete is a safety change, so the design changes instead.

## package/benchmark.yaml v1.34 and package/scope.yaml v1.27 (2026-11-23, the lead)
benchmark §7: the held-out slice rotates (AC-29.5) and a version keeps at least `fresh_share` (0.25, Proposed) fresh by retiring carried items rotated (AC-29.4); "same seed, same items, in every version" is replaced. scope: the default plan's inputs (`benchmark_version`, `used_pattern_ids`, `values`), its candidate grid, its seeded picking that prefers unused concepts, and a default cell's target at most one (AC-29.1 to 29.3).
- **Why:** F-136, AC-WI-M3G-29.1 to 29.5 (the human's ruling 2026-11-09; the slice 4 charter Q1, 2026-11-23), lane S4b's survey; §7's fixed slice contradicted AC-29.5, and the planner had no version or prior-concept input.
- **Consumers:** `generate/plan.py`, `generate/store.py`, `jobs/generate_entry.py`, `contracts/benchmark.py` (fresh_share), the plan and store tests whose cell shapes change. Pins: the version pins.

## package/diagnosis.yaml v1.11 (2026-11-23, the lead)
Additive: `route_match` on a curated question whose expected_route names a Genie Agent passes when the path hands off to it and fails `route_differs` when it reaches another agent; `route_differs` makes the question a miss and places `wrong_agent` at step 3 (`makes_miss_reasons`).
- **Why:** F-146's seed showed wrong_agent was never placed: attribution/rules.py maps route_differs, but no scorer wrote it (lane G).
- **Consumers:** `scorers/sources.py`, `attribution/rules.py`, `contracts/diagnosis.py` (mirror). Pins: the version pin, the slots test.

## package/scope.yaml v1.28 and api/openapi.yaml v1.69 (2026-11-23, the lead)
Additive, for the By domain lens. scope: `included_because[].level` (catalog, schema, table, entity) on a domain entry. api: `GET /scopes/assets?under=domain:<tag_key>` lists a domain's sub-domains and members; `ScopeAssetOption` gains `parent_ref`, `source` (domains_api or tags), `route_only`, `seen_in_runs`, and kind `page`.
- **Why:** F-129, AC-WI-M3G-22.2, 22.4, 22.7 and 22.10 (the slice 3 charter C2), lane L3's stop.
- **Consumers:** `generate/scope.py` (the resolver), `backend/services/genie_one_eval_scopes.py`, `contracts/scope.py`, `backend/models.py`, `frontend/src/types/index.ts`, the picker. Pins: the version pins.

## uc/genie_one_eval.yaml v1.35 and api/openapi.yaml v1.70 (2026-11-23, the lead)
F-104's contracts. uc: `scope_owner_entries`, the Owners setting (source 3), written only by the admin routes (an end updates its row; nothing is deleted). api: `GET /owners`, `POST /owners`, `POST /owners/{entry_id}/end` (M3-A stubs, 501 until built; add and end admins only); `GenieOneEvalConfig.owner_sources`; `Redaction` on `QuestionResult` (the run map) and `QuestionDetail` (the replay); a withheld recommendation artifact (403); `RunReport.withheld`; `PatternList.viewer_is_owner` and `listBenchmarkItems`' `X-G1E-Viewer-Is-Owner` with keys and SQL withheld (22.10). `getRun`, `getRunQuestion`, `getRunReport` and `downloadRecommendationArtifact` become `x-auth: obo`: the viewer read check reads with the caller's own token (22.1).
- **Why:** F-104 (AC-WI-M3-22.1 to 22.10; ADR-039; the slice 3 charter C3, 2026-11-22: Source 2 off under AC-22.9), lane O's survey; lane O's six additions. The run map and the replay have no routes of their own: they are `getRun`'s questions and `getRunQuestion`'s repeats and path.
- **Consumers:** `backend/routers/genie_one_eval.py` (stubs now), `backend/services/genie_one_eval_results.py`, `genie_one_eval_review.py`, `genie_one_eval_scopes.py`, `scope_ownership.py`, `backend/models.py`, `frontend/src/types/index.ts`, `store/ddl.py`. Pins: the version pins, the route and obo lists.

## api/openapi.yaml v1.71 (2026-11-23, the lead)
`ScopeAssetOption.source` narrows to `domains_api`: `tags` is removed. No route ever sent it and no table stores it.
- **Why:** the human's ruling 2026-11-23: AC-WI-M3G-22.5 wins over 22.7's "from tags" label, a domain is never guessed from tags; lane D's question on F-129. AC-WI-M3G-22.7 is restated without the label.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`, the Domain lens (`AssetPicker.tsx`, `scope-copy.ts`). Pins: the version pin.

## package/scope.yaml v1.29 and api/openapi.yaml v1.72 (2026-11-23, the lead)
The default plan's values read: one statement per asset over its STRING plain dimensions (never date or timestamp columns), assets in parallel (`values_read_parallel` 8, Proposed) within `values_read_budget_s` (5, Proposed), cached per scope version; an asset not read in time or whose read fails gets no filtered cells and is named in the API `Plan.values_unread` (`timed_out`, `read_failed`), never guessed. generate reads through the same reader. Additive; nothing stored changes.
- **Why:** the human's choice 2026-11-23 (one bounded read per table), after resolve timed out on dev at c1ed2c3a2 (one values read per dimension, serially, in the request); lane S4d's per-dimension reads (reverted at aa4a9a803) made a resolve about 90 serial statements.
- **Consumers:** `generate/values.py` (the reader), `jobs/generate_entry.py` (qualify), `backend/services/genie_one_eval_scopes.py` (resolve and the plan read), `backend/models.py`, `frontend/src/types/index.ts`, the plan screen. Pins: the version pins.

## api/openapi.yaml v1.73 (2026-11-24, the lead)
Additive: `GET /runs` (listRuns) takes an optional `scope_id`: the scope's runs over every benchmark version (exact match on `runs.scope_id`); with `question_set_ref`, both must match.
- **Why:** the human's approval 2026-11-24 of increment 2.8 (F-158: Run benchmark from the scope, and the scope page's Overview and Runs tabs); a scope's runs span one dataset per benchmark version, so `question_set_ref` alone can't list them.
- **Consumers:** `backend/routers/genie_one_eval.py` and the runs service, `frontend/src/lib/api.ts` (listGenieOneEvalRuns), the scope page's tabs. Pins: the version pin.

## api/openapi.yaml v1.74 (2026-11-24, the lead)
`listPersonaSuggestions` takes its domains from the Domains API (those whose tag key the scope's assets carry), never from tags alone; `PersonaSuggestions.reason` becomes `domains_unreadable` or `no_domains` (`tags_unreadable` removed: a response field, never stored, and no screen reads it yet; the route is built in the backend only).
- **Why:** the slice 5 charter Q1 (the human, 2026-11-24): AC-WI-M3-21.1 and 21.2 restated to the Domains API, the human's 2026-11-23 ruling that no domain is guessed from tags.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`, the persona routes (WI-M3-21, F-098). Pins: the version pin.

## package/mlflow_conventions.yaml v1.28 (2026-12-03, lane G, F-082; numbered by the lead at merge)
Additive: allowlist gains scorers/special.py with genai.scorers.RegexMatch and genai.judges.utils.CategoricalRating. Both are deterministic and call no model; the out_of_scope availability statement is graded by RegexMatch (MF2 item 3), and CategoricalRating is the verdict type. The scorers/ row already allowed genai.judges.*; the new row names the module's two symbols exactly.
- **Why:** the MLflow allowlist guard (WI-M2-27) refused scorers/special.py's direct use of RegexMatch. Approved by the lead, 2026-12-03.

## package/mlflow_conventions.yaml v1.27 (2026-12-03, lane G, F-082; numbered by the lead at merge, after lane L3's 1.26)
Additive: prompts.ids gains intent_clarify, the one judge that grades an ambiguous item (benchmark 1.19 ambiguous, AC-WI-M3G-07.2): it reads the question and the reply and answers yes when the reply asks what is meant or states an assumption. The row check is not read. Pinned through generate/special.py's grader in scorers/special.py.
- **Why:** F-082 adds the grader for the ambiguous kind. Its prompt is a pinned GraderPrompt, and test_wi_m3a_02 requires every pinned prompt's id to be in prompts.ids, so the id is written here first. The package's major pin (tests/contract/g1e/_contracts.py) is unchanged; this is a minor.

## package/mlflow_conventions.yaml 1.25a (wording, 2026-11-24, the lead)
datasets.benchmark.record: set_kind is never written; the name implies target, so a run's pin reads a benchmark record with no set_kind as target, and one that carries another kind still refuses the pin. No version bump: it states what 1.7's record list and question_set.yaml's name rule already say together.
- **Why:** run 6 on dev failed in prepare (mlflow_unavailable:dataset_pin ValueError): the reader demanded set_kind on every record, and a benchmark record, by 1.7, carries none, so no generated benchmark version could be run.
- **Consumers:** `datasets/mlflow_uc.py` (read_pinned, question_from_record). Pins: none.

## api/openapi.yaml v1.75 and uc/genie_one_eval.yaml v1.36 (2026-11-24, the lead)
Additive: prepare records the evaluation identity's display name beside its application ID (`runs.config_json.eval_principal_name`, comments only in uc), and `RunSummary.eval_principal_name` returns it; the screens show it, never the ID. The pin and every principal check stay on the application ID.
- **Why:** lane R2's gap on F-158 (frames 03 and 12, the human's 2026-11-24 'match the frames'): Overview's "Genie One answered as <name>" and Runs' Answered as need the evaluation identity's display name, and only its application ID was recorded.
- **Consumers:** `pipeline.py` (prepare's binding), `backend/services/genie_one_eval_results.py` (RunSummary), `backend/models.py`, `frontend/src/types/index.ts`, the scope page's Overview and Runs. Pins: the version pins.

## package/mlflow_conventions.yaml 1.25b (wording, 2026-11-24, the lead)
datasets.benchmark.run_reads: a run takes each generated question's route, level, pattern, held-out flag, provenance, qualification and review from its stored item (benchmark_items), as AC-WI-M3G-11.1 already takes its key; the record's copies are never read. No version bump: 1.7 and AC-11.1 already make the stored item the source.
- **Why:** run 6 on dev succeeded but graded route_match not_built on every question, calibrated no pairs and couldn't adjudicate keys: prepare took only the stored route's SQL, and the reader keeps only question-set fields.
- **Consumers:** `run_keys.py` (stored_items, with_stored_item), `pipeline.py` (prepare). Pins: none.

## package/benchmark.yaml v1.35 (2026-11-24, the lead)
Additive: `key_facts`, a Certified or Defined generated item's expected facts at grade, from its recomputed key when it has 1 to `max_rows` (3, Proposed) rows: one fact per row, text values quoted, numbers as written. Stored nowhere; recomputed each grade. Curated questions unchanged.
- **Why:** the human's choice 2026-11-24 (facts from the key), after run 6: on a generated benchmark the correctness judge never ran (no expected_facts), so calibration counted no pairs.
- **Consumers:** `pipeline.py` (grade), `scorers/facts.py` (facts_match, correctness), `scorers/calibrate_run.py`, `contracts/benchmark.py` (the version pin, KEY_FACTS_MAX_ROWS). Pins: the version pin.

## uc/genie_one_eval.yaml v1.37 and api/openapi.yaml v1.76 (2026-11-24, the lead)
Additive: `persona_assume_checks`, the evaluation job's last Assume check per scope and persona, upserted at each run's prepare by minting a role-scoped token for each saved persona's role group (never stopping the run); `PersonaSetupStep.checked_at` and `reason`, the assume step from the row whose role_group is the persona's current one, else unknown.
- **Why:** the human's answer on Q-01 (2026-11-24, AC-WI-M3-21.4 restated): the evaluation job checks Assume, since only it holds the evaluation identity's secret (AC-WI-M2-35.9).
- **Consumers:** `pipeline.py` and `credentials.py` (prepare's check), `store/ddl.py`, `backend/services/genie_one_eval_personas.py`, `backend/models.py`, `frontend/src/types/index.ts`, the Setup Personas section. Pins: the version pins, the uc table list.

## package/benchmark.yaml 1.35a (wording, 2026-11-25, the lead)
key_facts: "written to no table" restated as never stored as the item's facts (expectations_json, benchmark_items, the dataset, evaluate's expectations); a score's evidence still cites the values its check compared, as for any question. No version bump.
- **Why:** lane K2's report: a failing facts_match score's evidence holds the derived facts, as it holds a curated question's; the key's rows were already in rows_match's evidence.
- **Consumers:** none changed. Pins: none.

## uc/genie_one_eval.yaml 1.37a (wording, 2026-11-25, the lead)
persona_assume_checks.reason: the SDK reports every token refusal alike, so a refused Assume and a missing group are both `assume_refused`; `group_not_found` isn't written today, and a token endpoint's server error also reads `missing`, never `ok`. No version bump.
- **Why:** lane A1's report (databricks-sdk 0.117 `oauth.retrieve_token`).
- **Consumers:** none changed. Pins: none.

## api/openapi.yaml v1.77 and uc/genie_one_eval.yaml v1.38 (2026-11-25, the lead)
Additive: `GET /runs/{run_id}/map?scope=run|estate` (getRunMap; estate 501 until F-162), `RunMap`, `MapQuestion` and `OntologyGraph` (the ported renderer's graph, field for field); uc `map_snapshots`, the graph grade builds per run, overwritten by a re-grade.
- **Why:** F-160 (slice 6's 6.1, the human's charter answer 2026-11-24; WI-M3b-05, 06; ADR-026).
- **Consumers:** `genie_one_eval/map/graph.py` (new, grade), `store/ddl.py`, `backend/routers/genie_one_eval.py` and a map service, `backend/models.py`, `frontend/src/types/index.ts`, `frontend/src/lib/api.ts`. Pins: the version pins, the route and obo lists, the uc table list.

## api/openapi.yaml v1.78 (2026-12-01, the lead)
Additive: `MapQuestion.held_out`; node `meta.certified` and `meta.deprecated` from the certification grade read; a `missing_definition` node per missing definition, in its question's `missing_ids`.
- **Why:** lane M3's report on F-161 (frame 09-pathmap): the Route flow's Held out band, the map's certified and deprecated marks and its missing-definition ghosts need the run map to carry them.
- **Consumers:** `genie_one_eval/map/graph.py`, `backend/models.py`, `frontend/src/types/index.ts`, the Path map tab. Pins: the version pin.

## api/openapi.yaml v1.79 (2026-12-01, the lead)
The group step never carries SQL (no more `CREATE GROUP`); a workspace-local group of the persona's name is `missing` with reason `workspace_local`, never `ok`; `PersonaSetupStep.reason` covers the group step. Only data_grant carries SQL. Not additive for one value: a missing group's `sql` was a CREATE GROUP string and is now null.
- **Why:** the human's report 2026-12-01: the group step's hint, CREATE GROUP, made a workspace-local group, which Unity Catalog grants refuse; a persona's role is an account group (ADR-038).
- **Consumers:** `backend/services/genie_one_eval_personas.py` (the group step), the Setup Personas section and its copy. Pins: the version pin.

## api/openapi.yaml v1.80 and uc/genie_one_eval.yaml 1.37b (2026-12-01, the lead)
Additive: `PersonaSetupStatus.eval_identity_name`, the evaluation service principal's display name, so Setup can say whom the Assume grant goes to. Wording, uc 1.37b: the Assume check's `assume_group` is the group's ID, resolved from the role group's name at check time, never the name itself.
- **Why:** the human, 2026-12-01: Setup should show users how to grant Assume (who to grant it to, and where); and the lead's reading of the OAuth M2M docs (assume_group takes the group ID), while lane A1 sent the display name.
- **Consumers:** `backend/services/genie_one_eval_personas.py`, `backend/models.py`, `frontend/src/types/index.ts`, the Setup Personas section; `credentials.py` and `pipeline.py` (the check). Pins: the version pin.


## package/scope.yaml v1.30 (2026-12-01, the lead's lane S7)
Additive, no shape change: the `materialization_tables` rule. A data asset (table, view or metric view) whose name starts `__materialization_` is the backing table of a materialized view, system-managed, and is never an asset: not in the asset list, the tree's search, the child counts, a domain's members, or a resolution. Left out silently in the listings and tag, catalog or schema resolutions. An explicit asset entry that names one is never dropped: `resolution.excluded` lists it with reason `system_table` (folded into 1.30 before merge, the human's choice on D3's open question, 2026-12-01), never counted.
- **Why:** the human's walk of New scope on dev, 2026-12-01 (the lead's P3): `__materialization_mat_…` tables were listed. Decision D3, accepted: `.harness/requests/human/2026-12-01-lead-human-slice-1-walk-picker.md`.
- **Consumers:** `backend/services/genie_one_eval_scopes.py` (the listing, the search, the child counts, a domain's tables), `packages/genie-one-eval/src/genie_one_eval/generate/scope.py` (resolution). Pins: the version pin.

## api/openapi.yaml v1.81 (2026-12-01, the lead's lane S7)
Additive: `ScopeResolution.excluded[].reason` (resolution.excluded) gains `system_table`: an explicit asset entry that names a materialization table (`__materialization_*`, package/scope.yaml 1.30) is listed there and never dropped. A reader that knows only the earlier reasons sees one more value; nothing else moves.
- **Why:** the human's choice on D3's open question, 2026-12-01: a named system table is reported, not dropped. `.harness/requests/human/2026-12-01-lead-human-slice-1-walk-picker.md`.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`, `frontend/src/lib/genie-one-eval-scope.ts` (the reason's words), the Scope check and any view of excluded reasons. Pins: the version pin.

## package/scope.yaml v1.32 (2026-12-01, lane X2)
Additive, all optional. `readiness.scope_check.forecast` gains `inferred_questions` (the questions among `questions` that forecast Inferred) and `not_built` (the questions a kind not built yet would ask). Each curation action gains `strong_share_after`: the Certified-or-Defined share once that code's assets are raised to `raises_to`, computed by `generate/scope.py` `forecast_share` over the same cells with those cells' strength set to the raised level. `kinds_not_built`'s number is a count of questions, one per planned cell with a target, never cells.
- **Why:** the human's Scope check decisions D4 (1 to 4), accepted and mock approved 2026-12-01: `.harness/requests/human/2026-12-01-lead-human-slice-1-walk-picker.md`, "The Scope check mock approved". The mock's notes (`.harness/human/ux/mocks/scope-check-notes.md`) name items †1, †2, †3 as the additions.
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/generate/scope_check.py`, `packages/genie-one-eval/src/genie_one_eval/contracts/scope.py`, `backend/models.py`, `frontend/src/types/index.ts`, `frontend/src/components/genie-one-eval/scope/ScopeCheckPanel.tsx`. Pins: the version pin.

## api/openapi.yaml v1.83 (2026-12-01, lane X2)
Additive: `ScopeCheckForecast` gains `inferred_questions` and `not_built`; `CurationAction` gains `strong_share_after` (package/scope.yaml 1.32). A reader that knows the earlier fields sees three more optional ones; nothing else moves.
- **Why:** the same decisions as package/scope.yaml 1.32.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`, the Scope check panel. Pins: the version pin in `backend/tests/test_wi_ux2_18_api.py`.

## package/scope.yaml v1.33 (2026-12-01, the lead's lane S8; numbered 1.31 on its branch, renumbered at integration after lane X2's 1.32)
Additive, no shape change for stored values: the reverse reach and the definition kinds for a new definition. By catalog or schema, and for any resolved data asset, resolution finds each Genie Agent the caller can see whose serialized space reads that asset, and each dashboard in the identity snapshot whose datasets read it, as a route and a definition source with included_because `found_from_table` and that asset's ref. A found agent or dashboard is never a boundary and never counts toward asset_cap. A new definition names only domains and Unity Catalog securables; one that names a genie_agent or dashboard in assets is refused with `kind_not_pickable`. A stored definition that names one stays readable and resolvable, and is not rewritten on read. The cost is one serialized-space read per candidate agent per resolve, cached with the scope version.
- **Why:** D1 shaped by the human, 2026-12-01: `.harness/requests/human/2026-12-01-lead-human-slice-1-walk-picker.md`. Lane S7's finding: resolution never went from a table to the agents and dashboards that use it.
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/generate/scope.py` (resolve), `packages/genie-one-eval/src/genie_one_eval/contracts/scope.py` (INCLUDED_VIA), `backend/services/genie_one_eval_scopes.py` (the create and update refusal). Pins: the version pin.
- **Gap closures (the lead's decision under D1, 2026-12-02; versions unchanged, the lead renumbers):** a found dashboard is one resolved row, kind `dashboard`, ref the dashboard's ID, status ok, included_because `found_from_table` with the table it reads: a route and a definition source, never a boundary, never counted toward asset_cap, never planned as an asset of its own. `resolved_kinds` and the resolved-asset kind enum gain `dashboard` (api 1.84's ResolvedAsset kind too). Explicit and domain-brought dashboards keep their path (tables reached via `dashboard` or `domain`, no row); `dashboard_refs` reads every dashboard row and every `via: dashboard` reason, so the two meet in one list of definition sources. A stored definition naming a dashboard is unchanged.

## package/benchmark.yaml v1.36 (2026-12-01, the lead's lane S8)
Additive, no shape change: the D5 level rule by source. A key routed through a Genie Agent's or dashboard's curated statement: Defined when the source is in the scope's domain or certified (no certification signal is readable today, so "certified" falls back to the domain rule); Defined when found only from a table and a second independent source confirms the definition with no conflict (F-140's more_sources); otherwise Inferred. Certified and Defined for metric views are unchanged. Conflicts stay shown. levels.route_level computes the level from the route's source standing; no other module computes it.
- **Why:** D5 accepted by the human, 2026-12-01: `.harness/requests/human/2026-12-01-lead-human-slice-1-walk-picker.md`. The spike (no certification signal on a Genie Agent or dashboard): `.harness/reports/2026-12-01-spike-agent-dashboard-certification.md`.
- **Consumers:** `generate/levels.py` (route_level), `generate/route.py`, `generate/plan.py`. Pins: the version pin.

## api/openapi.yaml v1.84 (2026-12-01, the lead's lane S8; numbered 1.82 on its branch, renumbered at integration after lane X2's 1.83)
Additive: `included_because.via` gains `found_from_table` (scope 1.33). A reader that knows only the earlier values sees one more.
- **Why:** the reverse reach, D1 shaped by the human, 2026-12-01.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`, `packages/genie-one-eval/src/genie_one_eval/contracts/scope.py` (INCLUDED_VIA), `backend/tests/test_wi_ux2_18_api.py` (the version pin).

## api/openapi.yaml v1.84a (2026-12-02, lane S10; wording only, pins hold at 1.84)
`ScopeVersionRef.notices` names each removed Genie Agent or dashboard by its display name, never by its ID. When the name can't be read the notice says "A Genie Agent you can't open" or "A dashboard you can't open". No shape change.
- **Why:** D6 (the human, 2026-12-02: "Drop it, find it"). The notice shown on save must name the entry the user knows, not a space or dashboard ID.
- **Consumers:** `backend/services/genie_one_eval_scopes.py` (`_strip_route_entries`), `frontend/src/components/genie-one-eval/scope/ScopePicker.tsx` (the save path shows the notices).

## uc/genie_one_eval.yaml v1.40 (2026-12-03, lane P6, 5.2 step 2a)
Additive, no DDL change: a table may declare `key_nulls` (each nullable key column and the value a null stands for). The contract checker accepts a nullable key only when `key_nulls` names it. `observations` declares `key_nulls: {persona: base}`: a row from before 5.2 has persona null and is base's, so the writer's MERGE matches `coalesce(persona, 'base')` and a base ask updates it instead of adding a row. Request: lead's 5.2 persona-keys brief (L1).

## uc/genie_one_eval.yaml v1.41 (2026-12-03, lane P6, 5.2 step 2)
Additive, no column removed: `scores` and `diagnoses` gain `persona` (nullable, appended, ADR-010) in their keys, with `key_nulls: {persona: base}`, so a persona's scores and diagnoses never overwrite the base's. A null persona (a row from before 5.2) reads as base. `recommendations` stay base-only: they're built from the base asks' diagnoses, observations and scores, and keep `recommendation_id` as their key (no persona, no hash change). The Score and Diagnosis contracts carry `persona`. Request: lead's 5.2 persona-keys brief (L1, and the recommendations decision).

## package/observation.yaml v1.17 (2026-12-03, lane P6, 5.2 step 1)
Additive: `error.message` of a `persona_unavailable` error may be the reason `scoring_pending` (listed at the end of the code's description). A persona's ask is recorded, never sent, while scores and diagnoses don't key by persona (step 2 removes the switch). Request: lead's 5.2 persona-keys brief (2026-12-02 lead human request, L1, L5).

## package/observation.yaml v1.16 (2026-12-02, lane P5, increment 5.2)
Additive: `error.code` gains `persona_unavailable` (a persona's role token couldn't be minted; the ask wasn't sent). `persona` reads `base` for the evaluation identity's own asks, with `run_as` null (AC-WI-M3-21.6).
- **Why:** AC-WI-M3-05.2 and the lead's decisions L2, L5 (`.harness/requests/human/2026-12-02-lead-human-5-2-ask-as-persona.md`).
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/contracts/observation.py`, `packages/genie-one-eval/src/genie_one_eval/pipeline.py`, `backend/models.py`, `frontend/src/types/index.ts`. Pins: none (version 1 major).

## uc/genie_one_eval.yaml v1.39 (2026-12-02, lane P5, increment 5.2)
Additive: `observations` logical key gains `persona` (upsert key only; no DDL change; M1 and M2 rows read as base). `personas` gains `evaluation_only_confirmed_at` (nullable TIMESTAMP). `runs.config_json` gains `user_timezone` and `persona_mode`.
- **Why:** lead's decisions L1 (persona in the key, AC-WI-M3-05.1) and L8 (the shared-role gate, AC-WI-M3-21.4).
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/store/ddl.py`, `packages/genie-one-eval/src/genie_one_eval/store/writer.py`, `backend/tests/test_wi_ux2_18_api.py` (pin).

## api/openapi.yaml v1.85 (2026-12-02, lane P5, increment 5.2)
Additive: `RunSummary` gains `user_timezone` and `personas` (AC-WI-M3-18.1, AC-WI-M3-05.1). A reader that knows the earlier fields sees two more optional ones. `personas` items are the named component `RunPersona` (persona_id, name, role_group, status, checked_at as date-time); amended in place before merge (lead's L11, no version bump). `Persona` gains `evaluation_only_confirmed_at` (the admin's confirmation, L12).
- **Why:** the run header shows who answered as which persona, and the zone the run pinned.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`, `frontend/src/components/genie-one-eval/v2/shell/AnsweredAs.tsx`, `backend/tests/test_wi_ux2_18_api.py` (pin).

## serving/genie_one_api.yaml v1.2 (2026-12-02, the lead)
Additive: the ask, `POST /api/2.0/genie/one/responses`, with its body (exactly `input`, `conversation_id`, `warehouse_id`, `user_timezone`; unknown fields are refused by the API), its event stream (created, output items, one terminal event, `[DONE]`) and Response object, and the response read (`GET .../conversations/{conversation_id}/responses/{response_id}`). Never the CLI's internal onechat path.
- **Why:** the human's choice L3 (a dev spike, not a run), `.harness/requests/human/2026-12-02-lead-human-5-2-ask-as-persona.md`; spike `.harness/reports/2026-12-02-spike-genie-one-api-ask.md` (on dev, `user_timezone` set to America/Los_Angeles was honoured; unset answered in UTC).
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/targets/genie_one_api.py` (5.2's ask, lane P5).
## api/openapi.yaml v1.86 (2026-12-02, lane L2, the Chat MVP; renumbered from 1.85: lane P5's 5.2 merges first and keeps api 1.85)
Additive: the Chat face's routes as `backend/routers/genie_one_eval_chat.py` serves them (`POST /chat/turn` as SSE, `GET` and `DELETE /chat/sessions/{session_id}`; `ChatTurnRequest`, `ChatSession`; the eval gate's 403 and 404, and 404 for a session another user owns), and the draft question-set routes (`POST /question-sets/drafts`, `GET /question-sets/drafts/{draft_id}`, `POST .../edits` with the 409 stale-revision reply, `POST .../save` returning `SavedVersion`; `Draft`, `DraftQuestion`, `DraftEdit`, `DraftEditRequest`, `CreateDraftRequest`, `SaveDraftRequest`, `SavedVersion`, `DraftSource`). A draft is owned by its creator (only the owner reads or edits; anyone else 404), lives in Lakebase only, and answers 503 without it.
- **Why:** Chat charter §6 requests h and a, the human's D1 (draft in Lakebase, save writes an immutable version to the question_sets volume, no sync), D2, D3 and D4 (`.harness/requests/human/2026-12-02-chat-human-chat-1-plan.md` §7).
- **Consumers:** `backend/routers/genie_one_eval.py` (the draft routes), `backend/routers/genie_one_eval_chat.py` (Chat's routes, unmounted until the lead mounts them), `frontend/src/lib/api.ts`.

## package/question_set.yaml v1.11 (2026-12-02, lane L2, the Chat MVP)
Additive, with one refusal that applies only to what declares it: a question gains `expected_answer` (text, never graded; the ideal answer the human reads); provenance's `origin` gains `chat` (the question-set copy of Provenance, `generated | real | chat`; benchmark.yaml's origins are unchanged); and an optional top-level `contract_version: "1.11"` declares that each of the file's `expected_facts` must name a number or a double-quoted value, the kinds `facts_match` checks (`scorers/facts.py`). Any other fact is refused, the error naming `questions[i].expected_facts[j]`. **Compatibility (the coordinator's decision, 2026-12-02):** the rule applies to a file that declares `contract_version: "1.11"` and to every save through the draft routes (both faces). A file without the key is an older one and keeps validating as it did; no stored version or existing set changes, so an existing set with prose facts still loads.
- **Why:** Chat charter §6 request a, and C3r (an expected fact must be one `facts_match` can check; the validator refuses the rest, naming the field, so both faces share one rule).
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/contracts/question_set.py`, `backend/services/genie_one_eval_question_sets.py` (the backend's validator), `backend/services/genie_one_eval_drafts.py` (save).

## api/openapi.yaml v1.86 (examples, 2026-12-02, lane L2; version unchanged)
Examples, and one named component, `ChatHistoryMessage` (ChatSession.history's items, named rather than inline, per the contract-mirror rule); no other schema change. One example on each JSON success response of the 1.86 routes (createQuestionSetDraft 201, readQuestionSetDraft and editQuestionSetDraft 200, saveQuestionSetDraft 200, getChatSession 200, deleteChatSession 200). `chatTurn`'s 200 is text/event-stream and has no JSON example; its events are listed in its description. Added before the mirrors so each success response has an example, as the contract tests require.

## uc/genie_one_eval.yaml v1.42 (2026-12-03, lane S, F-105; written by the lead at merge)
Comments only: `questions.expectations_json` also holds `domains` and `personas` (question_set 1.7), which grade's persona outcome rule (`scorers/persona.py`) and the persona x domain matrix (`backend/services/genie_one_eval_matrix.py`) read. Rows written before carry neither. The question set's digest is over its file, so no digest changes.
- **Why:** lane S stored the two keys without a contract change; found at merge. The human's F-105 decisions M1 to M3 (`.harness/requests/human/2026-12-03-lead-human-f105-persona-matrix.md`).
- **Consumers:** the grade phase, the matrix read model.

## api/openapi.yaml v1.86 (H2 events and notes, 2026-12-02, lane L2; folded into 1.86, which isn't merged yet)
Additive, Chat's request h2-events: the turn's own events are named schemas, `ChatDraftChanged {draft_id, revision}`, `ChatConfirm {action: save | run, draft_id, revision, question_set_ref | null}` (the agent asks for a button; it never saves or runs, the human's D2) and `ChatRunLinked {run_id}`. `ChatTurnRequest` gains `notes` (up to 20 `ChatNote`, kind draft_saved | run_started | fact_confirmed | fix_marked_applied | retest_started, with the optional fields the request lists); a note that fails the turn's check is 422 naming `notes[i]`. Nothing else is added; no route changes.
- **Why:** `.harness/requests/lead/2026-12-02-chat-lead-h2-events.md` (Chat, on `feature/genie-one-eval`).
- **Consumers:** `backend/models.py` (the mirrors), `frontend/src/types/index.ts`, the Chat turn (Chat track).

## api/openapi.yaml v1.87 (2026-12-03, lane R; Chat request n part 2; numbered by the lead at merge)
Additive: `QuestionResult.personas`, a list of `PersonaVerdict` `{persona, outcome, checks, expect}`, which is each other persona's combined verdict on the question. It defaults to `[]`. Base and the question's own asker are never listed. The question's own fields read only its own asker's rows (request n part 1, store.asked_by).
- **Why:** `.harness/requests/lead/2026-12-03-chat-lead-n-*.md`.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`, the Chat panel.

## api/openapi.yaml v1.88 (2026-12-03, lane R; Chat request m; numbered by the lead at merge)
Additive: `ChatSession.saved`, `ChatSessionSaved {revision, question_set_ref}` or null, the draft version the panel last saved in the session. Chat fills it.
- **Why:** `.harness/requests/lead/2026-12-03-chat-lead-m-*.md`.
- **Consumers:** the mirrors, and `getGenieOneEvalChatSession` in `frontend/src/lib/api.ts`.

## api/openapi.yaml v1.89 (2026-12-03, lane R; Chat request p; numbered by the lead at merge)
Additive: `GET /question-sets/drafts` (`listQuestionSetDrafts`, `?limit` with default 20 and maximum 100) returns the caller's own drafts, newest first, as `DraftSummary` without their questions. Owner-only; 403 with no identity; 503 without Lakebase.
- **Why:** `.harness/requests/lead/2026-12-03-chat-lead-p-*.md`.
- **Consumers:** the mirrors, `listQuestionSetDrafts`, and the Chat face.

## api/openapi.yaml v1.90
Additive, the Chat 3 live ask (the human's CH1 to CH5, `.harness/requests/human/2026-12-03-lead-human-chat-3-live-ask.md`): `liveAsk` (POST `/ask/live`, the question as the caller on the Genie One API, an SSE stream: started, commentary, final_answer, citation, done or error), `recordVerdict` (POST `/ask/{ref}/verdict`, Right or Wrong, asker only, else 404), and the schemas `LiveAskRequest`, `VerdictRequest`, `VerdictResponse`, `LiveAskEvent` (the events, as a union).
- **Why:** Chat 3, charter §5 and §6 requests b and c. The live ask is the app calling the Genie One API as the user (ADR-020 as amended by CH3), through `genie_one_eval.ask` and `targets/`.
- **Consumers:** `backend/models.py` (the mirrors), `backend/routers/genie_one_eval.py`, `frontend/src/types/index.ts` and `frontend/src/lib/api.ts` (the lead, when the routes land), the Chat face (Chat track).

## uc/genie_one_eval.yaml v1.43 (2026-12-03, lane L3; numbered by the lead at merge)
Additive, no DDL: `runs.config_json` gains `mode` (interactive for a chat session's run), `run_as` (user), `asked_by` (the caller's Databricks user id), `session_id` and `asked_as_user` (hashes of the question texts first asked as that user, F-137). Interactive runs are kept out of baselines, the guard run, scorecards, trends and compare.
- **Why:** charter contract b (N1) and C2r's contamination rule.
- **Consumers:** `backend/services/genie_one_eval_store.py` (`_not_interactive`), `backend/services/genie_one_eval_live_ask.py`.

## package/observation.yaml v1.18 (2026-12-03, lane L3; numbered by the lead at merge)
Comments only: a live ask's observation is `run_as` user, `persona` base, `trace_id` after the trace is built. Schema unchanged.
- **Why:** Chat 3's observation, api 1.90.

## package/mlflow_conventions.yaml v1.26 (2026-12-03, lane L3; numbered by the lead at merge)
Additive: `assessments.human_verdict`, the assessment `g1e.human_verdict` (value right or wrong, source type HUMAN, source id the caller's Databricks user id), written by `genie_one_eval.tracing.verdict` with `log_feedback`, and `override_feedback` on a changed verdict. The allowlist gains the row `tracing/verdict.py` (get_trace, log_feedback, override_feedback). Never over the AI feedback (charter C3r).
- **Why:** Chat 3, the human's CH4 (MLflow first, MF1).
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/tracing/verdict.py`.

## api/openapi.yaml v1.90 (amendment, 2026-12-03, lane L3)
Additive to the 1.90 entry above: `LiveAskRequest` gains `session_id` (Chat's session, the trace's session); `recordVerdict` gains 409 (the ask has no trace yet, nothing written).
- **Why:** the live ask's trace is the chat session's; a verdict for an ask whose trace wasn't built has no trace to sit on.
- **Consumers:** `backend/models.py`, `backend/routers/genie_one_eval.py`.

## uc/genie_one_eval.yaml v1.43 (amendment, 2026-12-03, lane L3)
Text only, no DDL: an interactive run is in no list, figure or guard, through one predicate (`_not_interactive`, applied only by `figure_runs`, and its Python twin in `store/reader.py`). The session run's `question_set_ref` is `draft:<draft_id>` when the session has a draft and `interactive:<run_id>` otherwise (placeholders no figure reads); its status stays `running` and no figure or guard reads it.
- **Why:** the lead's item 1 and item 2 (readers and session shape), 2026-12-03.
- **Consumers:** `backend/services/genie_one_eval_store.py`, `packages/genie-one-eval/src/genie_one_eval/store/reader.py`, `backend/services/genie_one_eval_live_ask.py`.

## api/openapi.yaml v1.90 (amendment, 2026-12-03, lane L3)
Text only: `liveAsk` states the session run's question_set_ref forms and that no figure reads it.
- **Consumers:** `frontend/src/types/index.ts` (the Chat 3 mirrors and `LiveAskHandlers`), `frontend/src/lib/api.ts` (`streamGenieOneEvalLiveAsk`, `recordGenieOneEvalVerdict`).

## package/question_set.yaml v1.12 (2026-12-03, lane N, the Chat MVP's sources)
Amended before its first merge (the lead's CD2g approval, 2026-12-03, same version): `QuestionSources.answer_status` gains `uncalibrated`, for a question graded by an uncalibrated Correctness judge (the answer reads "checked by an uncalibrated judge", a glossary entry, never the code).
Amended before its first merge (the human's CD2g, 2026-12-03, same version): a question without reference SQL but with confirmed facts is graded by the ADR-030 chain (facts_match fail is wrong; values_found hands it to the Correctness judge). It counts in answer accuracy only when the run's Correctness judge is calibrated (the calibrations table and the judge-trust reader, kappa at or above 0.7 with at least 30 pairs); until then it is in no figure and its answer reads "checked by an uncalibrated judge". A question with reference SQL is still graded by rows_match.
Amended before its first merge (the human's CD2f, 2026-12-03, same version): answer accuracy reads one answer check per question. A question with reference SQL is graded by rows_match; one without reference SQL but with confirmed expected facts by facts_match; one with neither is not checked and counts in no figure. The rule is `genie_one_eval.rules.answer.answer_check`. Stated in api/openapi.yaml on the answer accuracy descriptions (`Measure`'s answer_accuracy, and the 1.21 `RunHeadline` text); the merged M1 and 1.21 wording is read as amended by it.
expected_answer (the lead's CD2d): a run's question record keeps it in `expectations_json` for display, null when absent (no uc change, no digest change for existing sets); it is graded only through its confirmed facts.
Amended before its first merge (the lead's CD2a, 2026-12-03, same version): a file declaring `contract_version` 1.12 is refused, naming the field, when an expected source's kind names no source (`snippet`); earlier files load as before and their snippet expectations are shown but never count as missing.
Additive: `expected_sources` gains the `dashboard` kind (last in its list); every expected source must be cited (the human's N2: the sources check passes only when all are cited, so a list of alternatives fails unless each is cited); a question may carry expected sources with no expected answer or facts (graded on its sources only; its answer reads not checked, the human's CD2); `contract_version` may declare 1.12.
- **Why:** `.harness/requests/human/2026-12-03-lead-human-chat-1-walk-notes.md` (CD2) and the charter's contract request d (§6).
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/contracts/question_set.py`, `packages/genie-one-eval/src/genie_one_eval/scorers/sources.py`, `backend/services/genie_one_eval_question_sets.py`, `backend/models.py`, `frontend/src/types/index.ts`.

## package/observation.yaml v1.19 (2026-12-03, lane N, the Chat MVP's sources; numbered by the lead at merge, after lane L3's 1.18)
Not yet proven live (the lead's CD2b): the URL form `/sql/dashboardsv3/<id>` is the repo's documented form (rules' DESIGN_LINKS), checked against a live dashboard citation at the first live run.
Additive: the citation kind `dashboard` (last in the kinds): a Lakeview dashboard link (`/sql/dashboardsv3/<32 hex>`, optionally `/published`) is cited as `dashboard`, ref the dashboard ID. Before 1.18 such a link was `unknown` and named no source, so a dashboard expected source could never match. Stored citations keep their kinds; only new observations classify a dashboard link.
- **Why:** charter request d (the dashboard kind, one key for a citation and an expected source).
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/contracts/observation.py` (the parser), `packages/genie-one-eval/src/genie_one_eval/rules/citations.py`, `backend/services/genie_one_eval_results.py`, `backend/models.py`, `frontend/src/lib/genie-one-eval.ts`.

## api/openapi.yaml v1.91 (2026-12-03, lane N, the Chat MVP's sources; numbered by the lead at merge)
Additive: `QuestionDetail.sources` (`QuestionSources`, `SourceItem`): the question's sources check for the repeat the lists show: `outcome` (pass only when every expected source is cited in every completed repeat), `answer_status` (`checked` or `not_checked`, the latter when the question has no expected answer and no facts), and `expected`, `cited`, `missing` (expected, not cited) and `extra` (cited, not expected), each item with `kind`, `ref` and `label`. The dashboard kind in expected sources (question_set 1.12) and citations (observation 1.18).
- **Why:** the human's CD2 and N2 (`.harness/requests/human/2026-12-03-lead-human-chat-1-walk-notes.md`); charter request d.
- **Consumers:** `backend/models.py`, `backend/services/genie_one_eval_results.py` (the question detail reader), `frontend/src/types/index.ts`, `frontend/src/components/genie-one-eval/v2/questions/QuestionPanel.tsx` (Screens), the Chat panel (Chat track, reads the same field).

## api/openapi.yaml v1.92 (2026-12-04, lane V, the run verdicts; numbered by the lead at merge)
Additive. The human's RV1 (2026-12-03): a Right or Wrong verdict on a run's answer, as well as on a live ask. `POST /ask/{ref}/verdict` (recordVerdict) takes either kind of answer's ref, `{run_id}:{question_id}:{repeat}`, and the access rule follows the run: a live ask (an interactive run) and an interactive run's answers are the asker's only; a run's answer (a non-interactive run) is open to anyone who passes that run's viewer rule (the check `GET .../questions/{question_id}` makes). Each verdict is one human assessment per person per answer, never over the AI score. `GET /ask/{ref}/verdict` (getVerdict, CurrentVerdict): the caller's own current verdict, or null (gap G3 of the X5 mock notes). ChatNote gains the kinds `verdict_recorded` (observation_ref, verdict), `sources_corrected` (draft_id, question_id, revision) and `run_finished` (run_id, status: a final run status), each checked as the caller by the turn.
- **Why:** `.harness/requests/human/2026-12-03-lead-human-chat-rewalk-and-question-workspace.md` (RV1, GT1, the design note); `.harness/requests/lead/2026-12-03-chat-lead-s-live-ask-notes.md` (Chat's request s, the notes); the human's CH4 and CH5.
- **Consumers:** `backend/models.py`, `backend/routers/genie_one_eval.py`, `backend/services/genie_one_eval_live_ask.py`, `packages/genie-one-eval/src/genie_one_eval/tracing/verdict.py`, `frontend/src/types/index.ts`, `frontend/src/lib/api.ts`; the Chat track's `notes.py` checks the three new kinds.

## package/mlflow_conventions.yaml v1.29 (2026-12-03, lane T, F-101 and MF2 item 4; numbered by the lead at merge, after lane G's 1.28)
Trace spans: `genie_one.turn` (CHAT_MODEL, one per ask, carrying `mlflow.chat.tools` with the Genie One MCP tools, GENIE_ONE_TOOLS, plus any tool a call on the ask named that the list lacks) and `<tool>` (TOOL, one per tool Genie One called on its own, from `genie_one_tool_calls`, named for the tool, `inputs.call.tool_name`, `seq` and `at` as its start). `poll.<poll_index>` and `sql.<item_id>` change from TOOL to CHAIN.
- **Why:** MLflow's built-in tool-call judges read TOOL spans as Genie One's tools and read `mlflow.chat.tools` from a CHAT_MODEL span (audit section 3, `.harness/reports/2026-12-03-mlflow-leverage-audit.md`). Our poll and SQL spans were read as tools (poll.N as a Genie One tool), and no span declared the tools. Human MF2 item 4.
- **Consumers:** `tracing/build.py` (the ask trace), `contracts/mlflow_conventions.py` (the mirror), `scorers/right_tool.py` (the deterministic right-tool check). Judges read the trace; no app screen reads these spans.

## package/mlflow_conventions.yaml v1.29 (amendment, 2026-12-03, lane T)
`genie_one.turn` gains the output `tool_calls`, `observed | partial | unknown`, so a right-tool check can tell "no call" from "not yet read": observed when the join finished with a list (empty is observed), partial when the path's reasons hold `genie_one_tool_calls_ingesting` or `_unread`, unknown when the list is null. Nothing else changes from v1.26.
- **Why:** the join fills a trace's tool spans after the ask, so a trace graded while the join is pending holds no tool spans, which would read as "no tool called". The right-tool check (`scorers/right_tool.py`) is not evaluable unless the state is observed. Found in review of v1.26, before merge.
- **Consumers:** `tracing/build.py` (writes the state), `scorers/right_tool.py` (reads it).

## package/observation.yaml v1.20 (2026-12-03, lane P7; numbered by the lead at merge)
Additive: `persona_unavailable`'s message gains two reasons, `probe_unavailable` (the role's LIMIT 0 probe refused for the five-minute window; nothing asked) and `role_access_refused` (a persona's ask answered 401 or 403). `role_access_refused` was already in code since L15 and never contracted; this entry contracts it now, at the coordinator's ruling. `no_probe_table` is not an error: a scope with no in-scope table or view skips the probe and the persona asks as usual (recorded in uc `role_probe`). Schema unchanged.
- **Why:** the human's L15.2 (AC-WI-M3-05.6); the lead renumbers at merge.
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/ask.py`, `packages/genie-one-eval/src/genie_one_eval/pipeline.py`.

## uc/genie_one_eval.yaml v1.44 (2026-12-03, lane P7; numbered by the lead at merge)
Additive, no DDL: `runs.config_json` gains `role_probe` (per persona: `status` ok | unavailable | skipped, `reason` null | probe_unavailable | no_probe_table; a scope with no table or view is `skipped`, and the persona asks as usual; written once per persona per run). `persona_mode` is withdrawn from `config_json` (AC-WI-M3-05.5 restated, the human's L15.3: one run, personas serialized inside it).
- **Why:** the human's L15.2 and L15.3.
- **Consumers:** `packages/genie-one-eval/src/genie_one_eval/pipeline.py`, `packages/genie-one-eval/src/genie_one_eval/contracts/run.py`.

## api/openapi.yaml v1.93 (2026-12-03, lane P7; numbered by the lead at merge)
Additive: `OntologyGraphLevel.total` (nullable integer), the candidate count before the cap. Equal to the kept count when nothing was cut. The banner reads "Showing <kept> of <total> assets" when truncated.
- **Why:** the human's map total count decision (2026-12-03, MF3 follow-on); the lead renumbers at merge.
- **Consumers:** `backend/models.py` (`OntologyGraphLevel`), `frontend/src/components/estate-map/types.ts`, `frontend/src/types/index.ts`, `packages/genie-one-eval/src/genie_one_eval/map/graph.py`.

## api/openapi.yaml v1.94 (2026-12-04, MS1; request t)
Additive: `ChatTurnRequest.model` (nullable string, at most 256), the Chat agent's model from the app's curated catalog, honoured on a session's first round only; a continuation keeps the session's model; a model `validate_chat_model` refuses is 422 with the catalog's words. The catalog is the app's one list (Create uses it); the judges never change model (ADR-020).
- **Why:** the human's MS1 (a), 2026-12-03 (`.harness/requests/human/2026-12-03-lead-human-chat-rewalk-and-question-workspace.md`); request t (`.harness/requests/lead/2026-12-03-chat-lead-t-chat-model-picker.md`).
- **Consumers:** `backend/models.py` (`ChatTurnRequest`), `frontend/src/types/index.ts`, the Chat track's router and face (`.harness/tracks.yaml` calls_into gains `backend.services.model_catalog` and `GET /api/models`).

## api/openapi.yaml v1.95 (2026-12-04, lane M, numbered by the lead at merge)
Additive, descriptions only (no field, type or route change): every path map node is named. OntologyGraphNode.label
says where a node's name comes from: a data asset's Unity Catalog name, or (genie_agent, dashboard, page, snippet) the
first real title found (a path event's or citation's label, then the title the evaluation identity's listing for the
run recorded, uc 1.33 eval_identity_assets, written by the run's prepare). A node with no title found keeps the ID's
remainder as its label and gets OntologyGraphNode.meta.unnamed, one of not_listed, untitled, listing_unread or
no_title_source, so the screen says why it has no name and never shows the ID or a bare "An asset". kind lists
snippet. The run map is built by grade, so a run graded before this change has no meta.unnamed; the screen shows a
node there whose label is its ID's remainder as unnamed, its name not recorded with the run. Pins hold at 1.
Request: requests/human/2026-12-03-lead-human-chat-rewalk-and-question-workspace.md (item 4); the mock
human/ux/mocks/path-map-legible.html and its notes (question-workspace-notes.md section 4, G9).

## api/openapi.yaml v1.96 (2026-12-04, lane Q2, numbered by the lead at merge)
Additive: two optional fields on getRunQuestion's reply, for the question workspace (the X5 mock).
- QuestionDetail.ground_truth (QuestionGroundTruth {expected_answer, expected_facts}, or null): the question's
  expected answer and expected facts as this run asked it, read from the run's own questions row
  (questions.expectations_json, written at prepare from the run's version), never from a later version. null when the
  row records no expectations. The expected sources stay in QuestionDetail.sources.expected. Read-only: an edit is a
  draft edit that saves a new version (ADR-112). Gap G2 of the mock notes.
- QuestionSources.per_repeat (RepeatSources[], default []): each completed repeat's own sources, by the one sources
  rule (genie_one_eval.rules.sources) on the server: repeat, outcome (pass, fail, or not_evaluable when the question
  has no countable expected source), expected, cited, missing and extra. A repeat that didn't complete has none. The
  existing lists keep showing the one repeat named by QuestionSources.repeat, so earlier readers are unchanged.
No DDL change (uc unchanged: both read columns that already exist). Pins hold at 1.
Request: the lead's lane Q2 brief (2026-12-04), items 2 and 3; requests/human/2026-12-03-lead-human-chat-rewalk-and-question-workspace.md
(the design note); human/ux/mocks/question-workspace-notes.md (G2).

## package/observation.yaml v1.21 (2026-12-04, the lead; the human's walk note CW9)
Additive: a citation link with no host of the form `#source-<id>`, labelled with a three-part name `<catalog>.<schema>.<name>`, is `table_or_metric_view` with `ref` = the label as written. Any other `#source-` anchor stays `unknown`. Genie One cites governed tables this way, so before 1.21 every such citation named no source and an expected table never matched. Stored citations keep their kinds. Every target records its answer's citations: the API target's run ask recorded none before (a code fix, no schema change).
- **Why:** `.harness/requests/human/2026-12-04-lead-human-chat-walk-notes.md` CW9; found from the run's stored observations (a read-only read on dev, the human's go-ahead).
- **Consumers:** `genie_one_eval.contracts.observation.parse_citations` / `classify_url`, `genie_one_eval.targets.genie_one_api` (`ApiAskTarget.ask`), the sources rule (`rules/sources.py`) through `names_a_source`.

## package/mlflow_conventions.yaml v1.30 (2026-12-04, lane M2, numbered by the lead at merge)
Additive, off by default: an ask trace's result rows on its retrieval span (MF3; the human's answer of 2026-12-04,
"capped rows with the ACL matching run viewers"). With the setting G1E_TRACE_RESULT_ROWS "true", the citations
RETRIEVER span (still the only retriever) holds, after the citations, one Document per result row
(trace.document.result_row): id <item_id>#<n>, page_content the row as a JSON object of column to value, metadata
{doc_uri: the ask's deep_link, kind: query_result, item_id}; up to 20 rows per ask (result_rows_cap) across its query
items, first rows first, from the observation's stored sample, never a new read. So MLflow's grounding judges and
native exact scorers read the evidence rather than labels (audit B13, A4, A8). Unset, or any other value, the span
holds the citations only, as before. The setting is read where the trace is built and where its evidence is compared,
so a trace built under the other setting reads out of sync and grade rebuilds it. The experiment's read permission
must match who may open the run (F-104) before the setting is turned on for a shared experiment; the grant is the
human's. trace.document.metadata (doc_uri, kind, updated_at) is unchanged. No new span, tag or metadata key.
Request: requests/human/2026-12-03-lead-human-mlflow-first.md (MF3); reports/2026-12-03-mlflow-leverage-audit.md (B13).

## package/mlflow_conventions.yaml v1.31 (2026-12-04, lane B, ADR-112 phase 1a; numbered by the lead at merge)
Additive:
- `datasets.benchmark.name`'s `<key>` is a benchmark key. A generated benchmark's key is its scope key, as before, so every existing dataset is already a benchmark's. An authored benchmark's key is its `benchmarks.benchmark_id`.
- New `datasets.benchmark.authored_record`, the record of an authored version: `expectations.expected_response` (the expected answer, MLflow's name), `expected_facts`, `expected_sources` and `reference_sql`, plus the tags `origin` (chat | csv), `graded_by` (a Right verdict's Databricks user id, never an email), `verdict_trace_id` and `verdict_assessment_id`. The generated record's lists are unchanged.
- A generated record with no `origin` reads as generated.
- Prepare's benchmark-scope, rubric, approval and contamination steps apply only to generated versions. An all-authored version skips them, and a mixed one is refused (`benchmark_items mixed_origin`) until phase 2.
- `assessments.expectation.names` is unchanged: no scorer reads `expected_response` before phase 2, which adds it there (its mirror constant also names the question-set dataset's record).
- **Why:** ADR-112 §1 and §3, BM1 (b), BM2, MVP5.
- **Consumers:** `datasets/mlflow_uc.py` (`authored_record`, `question_from_record`, `benchmark_records`), `pipeline.py` (prepare's authored skip), `backend/services/genie_one_eval_drafts.py`.

## package/question_set.yaml v1.13 (2026-12-04, lane B, ADR-112 phase 1a; numbered by the lead at merge)
Additive:
- The provenance origin gains `csv`.
- A new `draft` section:
  - the draft's target (`benchmark_id`, `base_version`);
  - the question's `origin`, `needs_facts`, `graded_by` and verdict IDs;
  - the `accept_answer {question_id, observation_ref}` edit op: the verdict route's access rule, a Right verdict required, and the answer and citable sources kept, with the rest named;
  - save: version N+1 of the target, with the dataset name as the lock (409 `stale_version`), `needs_facts` questions without facts left out and counted, and no YAML file.
- **Why:** ADR-112 §4 and §5, BM2, BM3 (the origin only; CSV upload is phase 1b).
- **Consumers:** `contracts/question_set.py` (`QuestionProvenance`), `backend/services/genie_one_eval_question_sets.py` (the origin list), `backend/services/genie_one_eval_drafts.py`.

## uc/genie_one_eval.yaml v1.45 (2026-12-04, lane B, ADR-112 phase 1a; numbered by the lead at merge)
Additive:
- `benchmarks` holds one row per authored benchmark: `benchmark_id`, `name`, `owner`, `source`, `scope_id`, `latest_version`, `created_at`, `updated_at`.
  - Only the app writes it. `ensure_tables` creates it at startup, and the app bootstraps it before its first write.
  - Generated benchmarks have no row: they are listed from `scopes`, so nothing migrates.
  - A key equal to a scope's key or another row's is refused both ways.
- A run of an authored version has `scope_id`, `scope_version` and `benchmark_version` null, and `runs.scope` is the key.
- `runs.error` gains `benchmark_items mixed_origin`.
- **Why:** ADR-112 §1 and §7. The table exists because MLflow on Databricks has no dataset-level tags (MF1's written reason).
- **Consumers:** `store/ddl.py` (`BENCHMARKS`), `backend/services/genie_one_eval_benchmarks.py`, `backend/services/genie_one_eval_scopes.py` (`create_scope`'s refusal).

## api/openapi.yaml v1.97 (2026-12-04, lane B, ADR-112 phase 1a; numbered by the lead at merge)
Additive, plus one changed reply:
- New routes:
  - `GET` and `POST /benchmarks` (`listBenchmarks`, `createBenchmark`; `Benchmark`, `CreateBenchmarkRequest`);
  - `GET /benchmarks/{benchmark_id}/versions` (`listBenchmarkVersions`, `BenchmarkVersionEntry`);
  - `GET /benchmarks/{benchmark_id}/versions/{n}/items` (`listBenchmarkVersionItems`, `BenchmarkRecordItem`; a generated benchmark is 422, its items stay on the scope route).
- The `BenchmarkId` parameter.
- `Draft` gains `benchmark_id` and `base_version`. `DraftQuestion` gains `origin`, `needs_facts`, `graded_by`, `verdict_trace_id` and `verdict_assessment_id`. All are optional with defaults, because stored drafts predate them.
- `DraftEdit` gains the op `accept_answer`, plus `observation_ref`, `origin` and `needs_facts`.
- The edit route replies with `DraftEditResult` (`Draft`'s fields plus `dropped_citations`, `DroppedCitation`) and now documents 502 (accept_answer's MLflow read).
- `CreateDraftRequest` gains a nullable `benchmark_id`, which opens the draft from that benchmark's newest version.
- Changed: `SavedVersion` is now `{benchmark_id, version (integer), question_set_ref (the version's dataset), skipped}`. It replaces 1.86's `{version: SHA-256, question_set_ref: volume path}`, because save no longer writes a YAML file (ADR-112 §4). Save gains 503 (no experiment folder) and 409 `stale_version`.
- **Why:** ADR-112 phase 1a; MVP5.
- **Consumers:**
  - `backend/models.py` and `backend/routers/genie_one_eval.py`;
  - `frontend/src/types/index.ts` and `frontend/src/lib/api.ts`;
  - the Chat face (`SavedVersion`'s new shape; its "Save into" picker reads `listBenchmarks`).

## api/openapi.yaml v1.98 (2026-12-04)
Additive: GET /runs/{run_id}/verdicts (listRunVerdicts; RunVerdicts, RunAnswerVerdict): the caller's own verdicts on
a run's answers in one call, for the question list's "Your verdict" (gap G3 of the X5 mock notes), so the list sends
no request per row. One {ref, verdict} per answer of the run that has a trace (the base asks), ref
{run_id}:{question_id}:{repeat}, in question then repeat order; verdict is read as getVerdict reads it (the caller's
latest valid g1e.human_verdict), null when the caller has none; another person's is never returned. The access rule
is getVerdict's, once for the run (an interactive run's answers are the asker's only; any other run takes the run's
viewer rule); anyone else, and an unknown run, is 404 before MLflow is read. x-auth obo. 502 when the run's answers or
MLflow's assessments can't be read. Nothing is written. Pins hold at 1.
Request: the lead's lane Q3 brief (2026-12-04), item 1; human/ux/mocks/question-workspace-notes.md (G3).

## api/openapi.yaml v1.98 (2026-12-04)
Additive: QuestionDetail.held_out (boolean, default false): the question is in its benchmark version's held-out
slice, read from the run's stored item (benchmark_items at the run's scope and benchmark version, its holdout), the
same rule as MapQuestion.held_out (1.78) and the scorecard's held-out slice; false for a question with no stored item
(a curated question). For the question workspace's header (gap G7 of the X5 mock notes). No DDL change. Pins hold at 1.
Request: the lead's lane Q3 brief (2026-12-04), item 2; human/ux/mocks/question-workspace-notes.md (G7).

## package/benchmark.yaml v1.37 (2026-12-04)
A later candidate with the item_id of an earlier one in the same generate, excluded by the gate as its own duplicate
(duplicate_of names its own ID), isn't stored: the version holds the first item's row under that ID and
GenerateSummary counts the exclusion, as 1.7 already said for a carried item's rebuild. Before, the store refused the
whole version ("listed twice"), so a regenerate whose plan rebuilt a carried item from two cells, or built one item
twice, wrote nothing (dev, scope slice-2, version 2: store: phase_error StoreError). Two items of one ID that aren't
one item and its own duplicates are still refused. Additive: store_refusals, the store's refusals as fixed codes with
no value in them, which generate_runs.error now names after StoreError.
Request: the lead's lane M3 brief (2026-12-04), the slice-2 Regenerate failure.

## uc/genie_one_eval.yaml v1.46 (2026-12-04)
Comments only: generate_runs.error names a benchmark store refusal after its class,
'<phase>: phase_error StoreError <refusal>' (package/benchmark.yaml store_refusals), so a failed store says why. The
reason code is still phase_error, so a reader of the first token is unchanged. No DDL change.
Request: the lead's lane M3 brief (2026-12-04).

## package/question_set.yaml v1.14 (2026-12-04, lane B2, ADR-112 phase 1b, BM3; numbered by the lead at merge)
Additive: `draft.csv`, a CSV file of questions into a draft.
- The file is UTF-8 (a byte-order mark is allowed), at most 1 MB and 500 data rows, and must have a header row.
- Columns: `question` (required), plus optional `expected_answer` and `expected_sources`. Names match case-insensitively, and other columns are ignored.
- A sources cell holds `;`-separated `kind:ref` values or bare three-part names. A bare name reads as `table_or_metric_view` through `contracts/source_kinds.py`.
- Each row becomes an `add` edit with origin `csv` and question ID `csv-<12 hex of the question's SHA-256>`, checked by the draft's own check.
- A bad row is refused on its own, with its row number and a reason in words; the other rows are added in one write.
- **Why:** BM3 (the human, 2026-12-04), ADR-112 §6.
- **Consumers:** `backend/services/genie_one_eval_benchmark_csv.py`, `backend/services/genie_one_eval_drafts.py`.

## api/openapi.yaml v1.99 (2026-12-04, lane B2, ADR-112 phase 1b, BM3; numbered by the lead at merge)
Additive:
- `POST /question-sets/drafts/{draft_id}/csv?revision=` (`importQuestionSetDraftCsv`). The body is `text/csv`, and the reply is `DraftCsvResult`: the draft's fields plus `rows`, one `CsvRowReport {row, status: added | refused, question_id, reason}` per data row.
- A file that is too big, has too many rows, isn't UTF-8, or has no header or `question` column is 422 in words. A stale revision is 409.
- It is owner-only, as every draft route is: anyone else gets 404, and without Lakebase it is 503.
- **Why:** BM3, ADR-112 §6. Chat's composer sends the file.
- **Consumers:**
  - `backend/models.py` (`CsvRowReport`, `DraftCsvResult`);
  - `backend/routers/genie_one_eval.py`;
  - `frontend/src/types/index.ts`;
  - `frontend/src/lib/api.ts` (`importQuestionSetDraftCsv`).

## api/openapi.yaml v1.100 (2026-12-04, the lead; Chat's request v)
Additive: `ChatNote.kind` gains `draft_opened`, which needs `draft_id`: a draft the panel opened itself (`POST /question-sets/drafts`, from an authored benchmark under ADR-112). The turn reads it as its owner, as for `draft_saved`, and links it to the session (its draft and revision), so the agent's next `add_questions` adds to it and never makes a second, untargeted draft.
- **Why:** `.harness/requests/lead/2026-12-04-chat-lead-v-draft-opened-note.md` (benchmark step 2's "Save into").
- **Consumers:** `backend/models.py` (`ChatNote`, `NOTE_KINDS_NEEDING`), `frontend/src/types/index.ts` (`ChatNote`), Chat's `notes.py` and panel.

## package/mlflow_conventions.yaml v1.32 (2026-12-04, lane B3, ADR-112 phase 2a; numbered by the lead at merge)
Additive:
- `assessments.expectation.names` gains `expected_response`. The question-set dataset's record keys (`datasets.record.expectations`) are unchanged.
- New `judges.correctness` section:
  - The correctness judge's inputs are `{question, answer}` plus `expected_facts` and/or `expected_response`, as MLflow's built-in Correctness takes them.
  - The prompt is `correctness@3`, the built-in's own instruction text re-templated to `{{ inputs }}`, through make_judge on the route (ADR-020).
  - A question with facts is judged only after facts_match abstains, as before. One with only an expected answer is judged on every repeat that didn't error. One with neither is `not_evaluable`, with no call.
  - It counts by the one answer rule: uncalibrated until the run's judge is calibrated (CD2g).
- **Why:** ADR-112 phase 2a. A Chat question saved Right keeps Genie One's answer as `expected_response`, usually with no facts. Before this change it was never graded.
- **Consumers:** `scorers/prompts/__init__.py` (`CORRECTNESS_V3`), `scorers/facts.py` (`correctness`), `rules/answer.py` (`answer_check`), `contracts/mlflow_conventions.py` (the mirror).

## package/question_set.yaml v1.15 (2026-12-04, the lead, with lane B3)
Wording, no schema change: `expected_answer` is graded. The correctness judge compares the answer with it (MLflow's `expected_response`, mlflow_conventions 1.32), beside `expected_facts` when a question has both. An answer graded only so counts once the judge is calibrated (CD2g). This reverses 1.11's and CD2d's "never graded", following the human's BM2 (a Right keeps Genie One's answer as the question's ground truth) under ADR-112 phase 2a.
- **Consumers:** the correctness judge (`scorers/facts.py`), the answer rule (`rules/answer.py`), the question workspace's words, Chat's add_questions description.

## api/openapi.yaml v1.101 (2026-12-04, the lead)
Descriptions only: `expected_answer` (DraftQuestion, QuestionGroundTruth) is graded by the correctness judge (question_set 1.15).

## CHANGELOG text

## package/benchmark.yaml v1.38 (2026-12-04)
Additive: route_error:<ErrorClass> names more classes, so an exclusion says why instead of "other" (dev, scope
slice-2: 28 of 34 cells route_error:other after the generator moved to Opus 5.5). The shared allow-list
(generate/qualify_checks.py ERROR_CLASSES) gains:
- the OpenAI SDK's errors;
- the engine's model-call failures (ClientUnavailable, NoText, Exhausted);
- OutsideSchemaError and SqlParseError;
- the route's own classes wherever qualify meets them;
- JSONDecodeError and ValidationError;
- the base classes PermissionError, OSError, RecursionError, KeyError, TypeError and ValueError.
A wrapper names what it wraps, outer then inner, each an allow-listed name: Exhausted:<the last attempt's class>,
GenerateCallError:<code>, and PhraseError:<code>, where the code is phrase's own, for example
PhraseError:unparseable_output; completer_error also names the completer's failure, PhraseError:completer_error:<name>
(its second contract commit). Before this change, a question the phrase gate refused was excluded as
route_error:other. The Q-08 rule holds: no reflection, no message, only allow-listed names. Anything else is still
other.
Request: the lead's lane M4 brief (2026-12-04).

## package/benchmark.yaml v1.39 (2026-12-04, lane B4, ADR-112 phase 2b; the human's GT1)
Additive:
- `BenchmarkItem.correction` (optional, null when none) is a person's correction of a generated item's ground truth: `{expected_answer, expected_facts, expected_sources, corrected_by, corrected_at}`.
- It rides on the item, so `build_version`'s carry keeps it and the next generate never drops it.
- New §11 `curated_version`: a draft on a generated benchmark's newest version N saves version N+1 through the store.
  - Every live item is carried with its ID, route, key, level, pattern, qualification, holdout and review. Edited items take the draft's fields as their correction.
  - There are no fresh items and no rotation, and the held-out slice doesn't move.
  - It is written insert-only and once to the dataset, with no `generate_runs` row.
  - It is refused while a generate run is going, when N isn't the newest version, and for an add, a remove or a change of question text.
- Prepare reads a curated version's rubric from the newest earlier generate run.
- **Why:** GT1 (the human, 2026-12-03): "A generated benchmark's corrections use the same draft-and-new-version path through its curation record."
- **Consumers:** `contracts/benchmark.py` (`Correction`), `generate/store.py` (`store_curated_version`, `item_row`, `item_from_row`, `dataset_record`), `pipeline.py` (`_rubric_items`).

## uc/genie_one_eval.yaml v1.47 (lane B4)
Additive:
- `benchmark_items.correction_json` (nullable, appended).
- The app writes `benchmark_items` rows only for a curated version, and only insert-only.

## package/mlflow_conventions.yaml v1.33 (lane B4)
Additive: `datasets.benchmark.record.corrected`. A corrected item's record adds `expected_response` and `expected_facts`, and its sources replace the route's. An uncorrected record is unchanged.

## package/question_set.yaml v1.16 (lane B4)
Additive:
- `draft.target`: a generated benchmark can be a draft's target, for an owner of its scope.
- `draft.generated`: what such a draft may edit, and how save writes the curated version.
- `draft.question.origin` gains `generated`.

## api/openapi.yaml v1.102 (lane B4)
Additive:
- `DraftQuestion.origin` gains `generated`.
- `CreateDraftRequest.benchmark_id` may name a generated benchmark, for an owner of its scope; anyone else gets 403.
- `listBenchmarkVersionItems` serves a generated benchmark to an owner of its scope; anyone else gets 403.
- `saveQuestionSetDraft` writes the curated version for a draft on a generated benchmark, with 409 `stale_version` or `generate_running`.
- `BenchmarkItem.correction` (`ItemCorrection`, optional).
- **Consumers:** `backend/models.py`, `backend/services/genie_one_eval_drafts.py`, `backend/services/genie_one_eval_benchmarks.py`, `frontend/src/types/index.ts`.

## api/openapi.yaml v1.103 (2026-12-04, lane B5, the Benchmarks screen for the demo)
Additive, all three fields optional with defaults:
- `Benchmark.saved_at`: when the latest version was written.
- `Benchmark.origin_counts` (`OriginCounts {chat, csv, generated}`): the latest version's questions by origin.
  - An authored benchmark's counts are recorded by each save.
  - A generated one's are its runnable items.
  - It is null for a version saved before this change.
- `BenchmarkRecordItem.graded_by_you`: the grader is the caller, read from the caller's sign-in. The app resolves no other person's name.
- No run filter was added, because `listRuns`'s `question_set_ref` already matches a version's `dataset_ref`.
- **Why:** the demo's Benchmarks screen (lead, 2026-12-04).
- **Consumers:**
  - `backend/models.py` (`Benchmark`, `OriginCounts`, `BenchmarkRecordItem`);
  - `backend/services/genie_one_eval_benchmarks.py`;
  - `frontend/src/types/index.ts`;
  - `frontend/src/components/genie-one-eval/v2/benchmarks/`.

## uc/genie_one_eval.yaml v1.48 (lane B5)
Additive: `benchmarks.origin_counts_json` (nullable, appended), written by the save that writes the version.

## api/openapi.yaml v1.104 (2026-12-04)
Additive, four optional fields (lane Q4's two contract needs):
- RunSummary.benchmark_id and RunSummary.dataset_ref: the benchmark whose version the run asked (its key: an authored
  benchmark's benchmarks.benchmark_id, a generated one's scope key) and that version's dataset (config_json.dataset_ref,
  else question_set_ref). benchmark_id is read from the dataset's name by the one parse (contracts/run.benchmark_parts),
  on the server, so no client parses a dataset name. Both null for a run of a question set; dataset_ref is set exactly
  when benchmark_id is. RunDetail.run carries them too.
- DraftSummary.benchmark_id and DraftSummary.base_version: Draft's own fields, in the list, so a caller finds its
  draft of a benchmark's newest version in one list read instead of reading each draft.
No DDL change: every field reads a column that already exists. Pins hold at 1.
Request: the lead's lane Q5 brief (2026-12-04); lane Q4's hand-off (contract needs 1 and 2).

## api/openapi.yaml v1.105 (2026-12-04)
Additive (Chat's request w, RW7: the session's cards come back on a reload): ChatHistoryMessage gains steps, optional
and nullable (default null): on an assistant message, the steps of the tools the Chat face draws a card from, in the
order they ran, each a ChatHistoryStep {tool, result}:
- tool is one of offer_try, run_results, offer_action, ask_to_save or ask_to_run;
- result is the tool's result as the stream's tool_result event carried it.
Null or absent on a user message, on an assistant message whose turn ran none of those tools, and from an older
backend. Chat's router fills it from the session's tool turns (Chat's file). The face replays each step as a tool
step, so a reload draws the cards as they were. A card's own state, such as a verdict, is read back as before. The
backend model (backend/models.py) and the TypeScript mirror (frontend/src/types/index.ts) carry it. Pins hold at 1.
Request: requests/lead/2026-12-04-chat-lead-w-session-cards-on-reload.md.

## api/openapi.yaml v1.106 (2026-12-04, lane B6, ADR-112 phase 2b on the screen)
Additive:
- `OriginCounts.corrected` (default 0): of the generated items, those that carry a person's correction.
  - A curated version's items are its carried items, so they count as generated.
  - `corrected` says how many of them a person changed. It is never added to the total.
- `BenchmarkRecordItem.correction` (`ItemCorrection` or null, default null): a generated item's correction, read from its `benchmark_items` row at the version. It is null for an uncorrected item or an authored one.
- **Why:** the lead's B6 brief. A generated benchmark opens its versions and items on the Benchmarks screen for its scope's owners, with each item's correction shown, and "Edit the ground truth" saves the curated version.
- **Consumers:**
  - `backend/models.py` (`OriginCounts`, `BenchmarkRecordItem`);
  - `backend/services/genie_one_eval_benchmarks.py`;
  - `frontend/src/types/index.ts`;
  - `frontend/src/components/genie-one-eval/v2/benchmarks/`.

## api/openapi.yaml v1.107 (2026-12-04)
Descriptions only, no schema change: getRunMap's scope=estate is built (F-162; AC-WI-M3b-05.3, 06.3, 07.5). It serves
the estate map grade stored beside the run map: every asset the run's scope version resolved, under its domains and
sub-domains, plus every asset the run's questions touched, in the RunMap shape. An asset's size counts the run's
questions that touched it, so size 0 is a coverage gap. Past 2,000 candidate assets, assets.truncated and assets.total
are set, by the one cap rule (path and expected nodes first, then citations, then name). Only an owner of the run's
scope or an admin reads it (F-104's ownership): anyone else is 403 before the snapshot is read. A run with no scope has
no estate map (404). The 501 for scope=estate is gone. Pins hold at 1.
Request: F-162; the slice 6 charter (requests/human/2026-11-24-lead-human-slice-6-charter.md, 6.2); the lead's lane Q6 brief.

## uc/genie_one_eval.yaml v1.49 (2026-12-04)
Comments only, no DDL: map_snapshots gains its estate row. For a run with a scope, grade upserts scope estate in the
same step as scope run, built from the run map's inputs and the scope version's resolved assets; a run with no scope
writes none. Pins hold at 1.
Request: as above.

## package/benchmark.yaml v1.40 (2026-12-04, lane M9, item 1: generate on Opus 5.5)
Additive: route_error's allow-list names why a reply had no usable text, each the most specific: Truncated (the reply
stopped at its token cap, finish_reason length), Refused (the model refused) and NoText (no text otherwise), so
Exhausted:<inner> says which. A reply whose content is a list of blocks (a reasoning model's reply on Databricks:
reasoning blocks then text blocks) is read as the text of its text blocks; it is NoText only when they hold none. A
cross-asset question's PhraseError:completer_error now names the completer's failure after it, as a single-asset
question's does (generate/cross_asset.py set no cause).
- **Consumers:** `packages/genie-one-eval` (scorers/ai.py's reply reader, generate/qualify_checks.py's allow-list,
  generate/cross_asset.py).

## package/observation.yaml v1.22 (2026-12-04)
Additive: a #source-<id> citation (no host, no path) resolves through the answer's own source block for that id, the
anchor <a id="source-<id>"></a>, its "Source N: <name>" heading and the "<TYPE>: <ref>" line after it. By the Genie
One API's citation asset types: GENIE_SPACE -> agent (ref the 32-hex ID, lower-cased); TABLE, METRIC_VIEW or VIEW ->
table_or_metric_view (ref the three-part name); DASHBOARD -> dashboard (ref the 32-hex ID, lower-cased); WEB -> web
(ref the URL). Another type (NOTEBOOK among them), a ref off its type's shape, or a block with no type line ("This
source is unavailable in this response.") stays unknown. The label is the heading's name when the block is found.
With no block for the id, 1.21's rule is the fallback (a three-part-name label is a table_or_metric_view). Before
this, a #source- citation of a Genie Agent was stored as unknown, so "Cited no sources" showed and an expected agent
never matched. Stored citations keep their kinds; only new observations classify by the block. No schema change.
Pins hold at 1.
Request: the lead's lane Q8 brief (2026-12-04, MVP-blocking), the human's live answer.

## package/question_set.yaml v1.17 (2026-12-04, lane B7a, the MVP walk's source names)
Additive: an expected source gains an optional `name`, the asset's display name, kept as written.
- `ref` stays the identity. Matching, the sources rule and every key read `kind` and `ref` only, never `name`.
- `name` is left out when absent, so a set or record without names is stored as before and no digest moves.
- Writers: Chat's `set_expected_sources` and Fix sources (`suggest_sources`' asset names, Chat's to fill); a CSV cell's bare three-part name is its own name, and `kind:ref` gets none; `accept_answer`, the citation's label; a generated item, none (its route names assets by ref only).
- **Why:** the human's MVP walk: the Chat panel read "Expected sources: 0000000000004000…", a Genie Agent's ID.
- **Consumers:** `contracts/question_set.py` (`ExpectedSource`), `datasets/mlflow_uc.py` (`record_fields`, `question_from_record`), `backend/services/genie_one_eval_question_sets.py`, `genie_one_eval_drafts.py`, `genie_one_eval_benchmark_csv.py`, `genie_one_eval_live_ask.py`.

## package/benchmark.yaml v1.41 (lane B7a)
Additive: a correction's expected source may carry `name`. A correction's difference from its record reads `kind` and `ref` only.

## package/mlflow_conventions.yaml v1.34 (lane B7a)
Additive: a benchmark record's `expected_sources` keep each source's `name` when it has one.

## api/openapi.yaml v1.108 (lane B7a)
Additive:
- `DraftSource.name` (optional).
- `SourceItem.name`: the question's expected source name, joined on the server by kind and ref in every list of `QuestionDetail.sources`; null when none. `label` stays the citation's own.
- A screen shows `name`, else `label`, else `ref`.

## uc/genie_one_eval.yaml v1.50 (2026-12-04, lane M8, F-100 / WI-M3-06; lane A's 1.43, renumbered)
Additive: `observations` gains `turn` (nullable INT, appended), the 1-based turn of a scripted conversation
(observation 1.7 already carries it), and its logical key gains `turn` with `key_nulls: {turn: "0"}`, so the turns of
one session never overwrite each other and a plain ask re-written still updates its own row. A row from before this
version reads as turn 0; no existing row changes (ADR-010). A turn is never one of a question's repeats: every reader
of plain asks (the engine's StoreReader.observations and the backend's observation reads) keeps
`coalesce(turn, 0) = 0`; `StoreReader.scripted_turns` reads the turns. Request: lane A's brief from the lead (F-100,
AC-WI-M3-06.1).
- **Consumers:** `packages/genie-one-eval` (the store's DDL, its upsert and its reader), `backend/services/genie_one_eval_store.py`
  and `genie_one_eval_scopes.py` (the plain-ask predicate on every observation read).

## package/diagnosis.yaml v1.12 (2026-12-04, lane M8, F-100 / WI-M3-06; lane A's 1.12, renumbered)
Additive: `check_ids` gains `knowledge_retention` and `conversation_completeness`, the two session judges of a
scripted conversation (AC-WI-M3-06.4; the human's SC2 and SC3). Each is `tier: ai`, `measure: null`, `step: null`,
`makes_miss: false`: one row per session per check, on the session's question, repeat and persona; `uncalibrated` with
the verdict in the evidence (`{verdict, prompt}`), or `not_evaluable` with reason `turn_errored` or
`user_model_errored` (the session didn't finish; AC-WI-M3-06.3) or `no_trace`. Each judge is `make_judge` on the
gateway route over MLflow's own instruction text. They sit in no percentage and place no diagnosis until calibration
in M3-B (PRD-F4.3).
- **Consumers:** `packages/genie-one-eval` (the session's score writer and the scorecard, which reads `measure: null`
  as no percentage).

## package/mlflow_conventions.yaml v1.35 (2026-12-04, lane M8, F-100 / WI-M3-06; lane A's 1.27, renumbered)
Additive: `prompts.ids` gains `simulated_user` and `goal_check` (the scripted conversation's user model and per-turn
goal check) and `knowledge_retention` and `conversation_completeness` (the session judges, MLflow's text through
make_judge on the route; SC2). `gateway_tags.purpose` gains `simulate`, with `purpose_of_kind` mapping `simulate_user`
and `simulate_goal` to it (job evaluate); the session judges are kind `ai`, purpose `judge`. `simulate_trace` names the
live per-turn trace (`genie_one.scripted_turn`, a CHAIN root with no child; lane A named it `genie_one.turn`, which
1.29 has since given to the observation trace's CHAT_MODEL child; tags g1e.run_id, g1e.session_id, g1e.turn,
g1e.persona, g1e.question_id, g1e.target; metadata mlflow.trace.session), the one exception to building traces after
the fact (AC-WI-M3-06.6, ADR-027), written through `tracing/emit.py` only: no MLflow name is added to the allowlist.
The `mlflow.trace.session` row now says who sets it: a live turn trace (the simulated session's ID, never the Genie One
conversation_id) and a Chat 3 live ask (the chat session); an observation trace never does. `targets` gains
`genie_one_api` (the API ask, the 5.2 persona path), so a live trace records the target that was used.
- **Consumers:** `packages/genie-one-eval` (the mirror `contracts/mlflow_conventions.py`, the prompt registry's pins,
  the gateway tag check), `backend/tests/test_llm_route_contract.py` (simulate/ is a seam-only directory; no
  route-contract row is added: the package holds no completion call shape).

## package/question_set.yaml v1.18 (2026-12-04, lane B8, the human's HG1)
Wording, no schema change. This amends CD2g.
- `expected_answer` and `expected_facts` are human ground truth. Only a person writes them: Chat, a CSV row, Fix facts, an edit, accept_answer, an authored file, or a generated item's correction. Generate writes neither.
- The correctness judge's verdict on them counts directly, with no calibration gate, and the answer's status reads `checked`.
- Calibration is the repo's own test, run on a fixed labelled set before a release. It is never a gate a run waits on.
- A generated item's machine key (`reference_sql` from its golden route) is graded by `rows_match`, as before. No judge is involved, so there is nothing to calibrate.
- **Why:** the human's HG1 (`.harness/requests/human/2026-12-04-lead-human-chat-walk-notes.md`, last section).
- **Consumers:** `rules/answer.py` (the one rule), and through it every answer-accuracy reader.

## package/mlflow_conventions.yaml v1.36 (lane B8)
Wording: `correctness.counts`. The judge's verdict on human ground truth counts directly.

## api/openapi.yaml v1.109 (lane B8)
Wording:
- `QuestionSources.answer_status` no longer returns `uncalibrated`. The value stays in the enum for an older reader.
- `listRunVerdicts`: a person's own verdict is an answer's outcome where one exists, with the judges' outcome shown beside it. This read is the one source of that verdict.

## uc/genie_one_eval.yaml v1.51 (2026-12-04, lane B7, ADR-112 phase 2b's risk 6)
Additive: `generate_runs.kind` (nullable, appended).
- Null is a generate run. `curate` is a curated save's hold: the app writes it as the save starts and ends it when the save does.
- It holds the scope through the generate start's own check (`genie_one_eval_scopes._held`: status queued or running, not stale), so neither starts while the other writes.
- Every reader of generate runs reads `kind` null only: the latest run, the pace, and the history guard's in-progress read.
- **Why:** B4's risk 6 (the lead's B7 brief). Before this change, a generate started just after a curated save failed closed as `carried_changed`.
- **Consumers:**
  - `store/ddl.py` (`GENERATE_RUNS`), `store/reader.py` (`generate_runs_in_progress`);
  - `backend/services/genie_one_eval_scopes.py` (`_held`, the readers, `start_generate`);
  - `backend/services/genie_one_eval_benchmarks.py` (`curated_hold`).

## package/benchmark.yaml v1.42 (lane B7)
Additive: `curated_version.held`, how a curated save holds the scope and what a generate start then says.

## api/openapi.yaml v1.110 (lane B7)
Wording: `startGenerate`'s 409 `generate_running` also covers a live curated-save hold, in its own words.

## package/observation.yaml v1.23 (2026-12-05)
Additive, no schema change, from the human's live answer on dev. A source block's "<TYPE>: <ref>" line is the first
such line anywhere in the block before the next source anchor; other lines and blank lines may come between the
heading and it (before, only the first non-empty line was read, so a block with a line between read as unavailable).
The heading's name and the ref are read with markdown backslash escapes undone ("\(twin\)" is "(twin)"). Genie One's
inline directive :citation[<kind>.<id>] is a citation: knowledge_page.<uuid> is a page (ref the uuid, lower-cased);
any other kind, or an id off its kind's shape, is unknown. Its url is the directive as written; its label is the name
of the answer's source block whose ref is the id, else the id. Stored citations keep their kinds; only new
observations classify by these rules. Pins hold at 1.
Request: the lead's lane Q11 brief (2026-12-05, MVP Chat), the human's live answer card.

## api/openapi.yaml v1.111 (2026-12-04, lane B9, the human's RM1)
Additive:
- New `SavedGrade {verdict: right | wrong, graded_by_you}`.
- `QuestionResult` and `QuestionDetail` gain `saved_grade` (SavedGrade or null) and `disagrees` (bool).
- `saved_grade` is read once per run from the records of the benchmark version the run pinned:
  - `graded_by` with its verdict IDs is right;
  - `graded_wrong_by` is wrong;
  - null for a generated or ungraded item, or a run of no authored benchmark version.
- `disagrees`: the answer verdict (rules/answer.py, HG1's rule) differs from `saved_grade.verdict`; false when either is null.
- **Why:** RM1 (`.harness/requests/human/2026-12-04-lead-human-chat-walk-notes.md`, last section). Chat's re-run panel reads these fields.
- **Consumers:** `backend/services/genie_one_eval_results.py` (`run_detail`, `question_detail`), `backend/models.py`, `frontend/src/types/index.ts`.

## package/mlflow_conventions.yaml v1.37 (lane B9)
Additive: an authored record's tag `graded_wrong_by`, the Databricks user id of the person who saved a question they had graded Wrong, with its facts.

## package/question_set.yaml v1.19 (lane B9)
Wording, on `draft.question.needs_facts`:
- A question graded Wrong and saved with facts is saved with `graded_wrong_by`.
- A draft opened from that version reads the tag back as `needs_facts` true, so the grade carries to the next version.

## package/question_set.yaml v1.20 (2026-12-05, lane M11; the human's TL1)
Additive: a question gains expected_tools, [{name, kind: mcp | skill | tool, display_name?}], the tools Genie One
should use, ground truth like expected_sources. A tool or skill matches a call by its tool name, an mcp server any
call to it. It is graded by right_tool (diagnosis), a check of its own beside the sources check, which keeps its
meaning. Absent: nothing is expected or checked. A draft's add or edit sets it as it sets expected_sources (refused on
a generated benchmark's draft for now); save writes it as the record's expected_tool_calls; a CSV column
expected_tools takes ;-separated kind:name values or bare names (kind tool).
- **Consumers:** `packages/genie-one-eval` (contracts/question_set.py, datasets/mlflow_uc.py, scorers/right_tool.py),
  `backend/services/genie_one_eval_drafts.py`, `genie_one_eval_benchmark_csv.py`, the mirrors.

## api/openapi.yaml v1.112 (2026-12-05, lane M11; TL1)
Additive: DraftTool {name, kind, display_name?}; DraftQuestion, DraftEdit and BenchmarkRecordItem gain expected_tools
(DraftQuestion's and BenchmarkRecordItem's default empty); the CSV import reads an expected_tools column. No route
changes.
- **Consumers:** `backend/models.py`, `frontend/src/types/index.ts`; Chat's draft panel (Chat track) to edit them.

## package/mlflow_conventions.yaml v1.38 (2026-12-05, lane M11; TL1)
Additive: expectation.names and datasets.benchmark.authored_record gain expected_tool_calls, MLflow's own expectation
for a question's expected tools (entries {name, kind, display_name?}; MLflow's readers take name and ignore the rest).
- **Consumers:** `packages/genie-one-eval` (datasets/mlflow_uc.py authored_record and question_from_record,
  scorers/run.py expectations_for).

## package/diagnosis.yaml v1.13 (2026-12-05, lane M11; TL1)
Additive: check_ids gains right_tool (tier exact, step null, measure null, makes_miss false): on a question with
expected_tools only, per repeat, pass when every expected tool was used and every call was expected; fail
tool_not_called or tool_not_expected; not_evaluable tool_calls_unobserved or repeat_error. A flag for consistency, in
no measure, placing no diagnosis.
- **Consumers:** `packages/genie-one-eval` (scorers slots, attribution/combine.py FLAG_CHECKS, report/scorecard.py),
  `frontend/src/lib/genie-one-eval.ts` (its label).

## uc/genie_one_eval.yaml v1.52 (2026-12-05, lane M11; TL1)
Comments only: questions.expectations_json also holds expected_tools when a question declares them.

## package/question_set.yaml v1.21 (2026-12-05)
Additive (F-105, WI-M3-23): a question's personas.<persona_id> may carry its own expected_answer, expected_facts and
expected_sources (the question's shapes). Each overrides the question's field for that persona's checks only: the
correctness judge, facts_match and the sources check of the persona's asks read it; the base asks and every other
persona read the question's. Absent, the question's. Under contract_version 1.11 or 1.12 a persona's expected facts
must be checkable, and under 1.12 a persona's expected source must name a source, each refused naming
questions[i].personas.<persona_id>.<field>. facts (1.7, a partial expectation's in-scope facts) is unchanged. Each new
field is left out of the stored expectations when absent, so no set's stored record or digest moves. Pins hold at 1.
Request: the lead's F-105 brief (2026-12-05, slice 5).

## api/openapi.yaml v1.113 (2026-12-05)
Additive: PersonaVerdict.expected, null or absent unless the question set gives the persona any ground truth of its
own (question_set 1.21): then a PersonaExpected (new schema), {expected_answer, expected_facts, expected_sources
as SourceItem}, each the persona's where it
overrides, else the question's, so a screen shows what this persona's answer was graded against.
Request: the lead's F-105 brief (2026-12-05, slice 5).

## api/openapi.yaml v1.114 (2026-12-05)
Additive (F-105's seam): DraftQuestion.personas (persona_id -> DraftPersonaExpectation, {} when none) and
DraftEdit.personas (add or edit: each named persona's entry replaced whole, or null to remove it). The new schema
DraftPersonaExpectation is question_set's personas.<persona_id>: expect (answer | partial | refusal) and the optional
expected_answer, expected_facts and expected_sources, each overriding the question's for that persona's checks. A
draft on a generated benchmark refuses personas (422 naming edits[i].personas).
Request: the lead's Q12 brief (2026-12-05).

## package/question_set.yaml v1.22 (2026-12-05)
Additive: the draft's question carries personas and an edit may set them (draft.personas, draft.edits.personas);
checked as a question's, refused naming questions[i].personas.<persona_id>.<field>; saved as the record's
expectations.personas. CSV gains no column yet.
Request: the lead's Q12 brief (2026-12-05).

## package/mlflow_conventions.yaml v1.39 (2026-12-05)
Additive: an authored record's expectations.personas, {<persona_id>: {expect, expected_response, expected_facts,
expected_sources}}, empty values left out, the key left out when the question has none (no existing record changes);
question_from_record reads it back as Question.personas (expected_response as expected_answer).
Request: the lead's Q12 brief (2026-12-05).

## package/seeded_defects.yaml v1.0 (2026-12-05)
New (F-146, WI-M3G-23 and WI-M3G-24; ADR-054): the seeded-defect catalog, each seed's check, category, owner role,
asset kind, lever and tier, and whether the twin can plant it (the access fault can't: the human's 2026-12-02
decision); the deferred M3 categories; the outcome rule (not_triggered, caught, missed, misattributed, report_only);
and the twin's plan: plant and reset statements for the three plantable seeds (removed comment, deprecation tag,
stale table), the twin_* schemas only, never a grant or anything at catalog level, a frozen benchmark generated
before the seeds, and evidence as counts only. The offline catalog (tests/unit/seeded_defects.py) agrees with it,
seed by seed, and gains the deprecated-cited seed.
Request: the lead's Q12 brief (2026-12-05), the slice 4 charter.

## api/openapi.yaml v1.115 (2026-12-05, lane M12; the human's TL1)
Additive: GET /api/genie-one-eval/tools-seen (listToolsSeen), the distinct (service, tool) pairs Genie One called in
the caller's own runs (runs.triggered_by is the caller: their runs and Chat sessions, the 50 newest), read from the
observations' genie_one_tool_calls, unrecognised names left out, the most called first; q filters by substring. Each
is a SeenTool {service, tool, calls, runs}; the reply is ToolsSeen {tools, runs_read}. A person picks expected tools
from it (a tool as kind tool or skill, a server as kind mcp). No other person's run is read.
- **Consumers:** `backend/routers/genie_one_eval.py`, `backend/services/genie_one_eval_store.py`, `backend/models.py`,
  `frontend/src/types/index.ts`, `frontend/src/lib/api.ts`; Chat's tools editor (Chat track).

## package/question_set.yaml v1.23 (2026-12-05, lane B10, the human's TL1)
Wording, on `draft.edits.accept_answer`: a Right answer's observed tool calls become the question's `expected_tools`, as its citable citations become its `expected_sources`.
- This applies only when the stored observation's `genie_one_tool_calls` are observed (`tracing/build.py` `tool_calls_state`).
- Each call is kept once:
  - a call whose tool is a plain identifier becomes `{name: tool, kind: tool}`;
  - otherwise, one whose service is becomes `{name: service, kind: mcp}` (right_tool's two ways of naming a call);
  - a call that names neither is skipped.
- Observed with no call: `expected_tools` stays absent, since a list holds at least one.
- Unobserved: the question's `expected_tools` are left as they were.
- **Why:** Chat's request TL1 (expected tools are ground truth), from the lead's B10 brief.
- **Consumers:** `backend/services/genie_one_eval_live_ask.py` (`accepted_answer`), `backend/services/genie_one_eval_drafts.py` (`_accepted`).

## uc/genie_one_eval.yaml v1.53 (2026-12-05, lane M12, F-106 / WI-M3-24)
Additive: memory_results gains isolation_question_ids_json (STRING, a JSON list of the questions whose answer cites
another role's conversation, sorted) and recall_reason (STRING, probe_errored or null), nullable and appended, the
two fields api MemoryResult already carries. A row from before reads [] and null.
- **Consumers:** `packages/genie-one-eval` (store/ddl.py, the memory writer), `backend` (the memory report's reader).

## api/openapi.yaml v1.116 (2026-12-05, lane M12, F-106 / WI-M3-24)
Descriptions only: getRunMemory is built (no longer 501), under the scorecard's gate, an unknown run 404; MemoryResult's
isolation_question_ids and recall_reason are read from the row (uc 1.53). No schema changes.
- **Consumers:** `backend/routers/genie_one_eval.py`, `backend/services/genie_one_eval_memory.py`.

## api/openapi.yaml v1.117 (2026-12-05, lane Q13, slice 3 / AC-WI-M3-22.10)
Fix: BenchmarkItem.restatement drops minLength 1. The items route has said since 1.70 (AC-WI-M3-22.10) that a caller
who isn't an owner of the scope gets every item's restatement as "" (Means reads Hidden), which the schema refused,
so the route couldn't send it. A stored item's restatement is still never empty (package/benchmark.yaml).
- **Consumers:** `backend/models.py`, `backend/routers/genie_one_eval.py`, the Benchmark screen.
- Request: the lead's Q13 brief (2026-12-05), slice 3 offline.

## package/benchmark.yaml v1.43 (2026-12-05, lane M13, F-082 / AC-WI-M3G-07.3)
Additive (the rule for a kind the contract already lists): a follow_up is built from a follow_up cell. Turn 1 is the
cell's aggregation on its asset's own route type; each later turn drills down by adding the asset's next plain
dimension (not a time dimension, not filtered) to the turn before's group_by; two drill-downs make three turns, and
an asset with fewer than two plain dimensions builds none (route_error:FollowUpRefused). Each turn is routed and keyed
by route_cell's rules, and the item's key_strength is the weakest turn's; a turn the route excludes excludes the
item. Turn 1 is phrased by phrase_question, each later turn by phrase_follow_up, each through the phrase gate. The
item_id's document gains turns, the later turns' route meanings in order. On a run the turns are asked in one Genie
One conversation through the scripted-conversation driver, graded per turn against their keys, with the session
judges on the conversation. Where per-turn rows are stored is left to ADR-113 (Proposed).
- **Consumers:** `packages/genie-one-eval` (generate/follow_up.py, generate/identity.py, simulate/follow_up.py).

## package/mlflow_conventions.yaml v1.40 (2026-12-05, lane M13, F-082)
Additive: prompts.ids gains phrase_follow_up, a follow_up item's later turns (benchmark 1.43), sent as a
generate_phrase call of purpose phrase.
- **Consumers:** `packages/genie-one-eval` (generate/follow_up.py, the mirror's PROMPT_IDS).

## api/openapi.yaml v1.118 (2026-12-05, lane Q15, F-104 / AC-WI-M3-22.7)
Additive: ScopeAssetOption.domain_id, optional, a domain only: its Domains API domain_id. The Owners setting's add
(POST /owners, 1.70) takes a domain_id, but the domain list (GET /scopes/assets?kind=domain) named a domain only by
its tag key, so the Setup -> Owners page had nothing to send. Null or absent for every other kind.
- **Consumers:** `backend/models.py`, `backend/services` (the domain list), `frontend/src/types/index.ts`, the Owners section.
- Request: the lead's Q15 brief (2026-12-05), the Setup -> Owners page.

## package/benchmark.yaml v1.44 (2026-12-05, lane M14, F-082 / AC-WI-M3G-07.3)
Additive: a follow_up goes through the gate. Turn 1 is gated as a keyed item, and its checks are the item's
qualification. Each later turn runs the per-key checks, the round trip and quality on its own key, its checks in
the new optional Turn.qualification (duplicate and leaks_context not_run there; they run once on the item). The
round trip's input for turn k is the conversation's questions so far, turns 1 to k joined with a newline, under the
same ROUND_TRIP prompt and reader, and must reproduce turn k's key. The item is qualified only when every turn is;
a turn that isn't excludes it, the item's reasons gaining turn<k>:<reason>. A follow_up's duplicate is decided
among follow_up candidates and carried items by item_id; it never collides by pattern_id with the keyed item of its
turn 1's pattern. A later turn's not_run checks carry the new check reason follow_up_turn. A follow_up is never an
ambiguity_test and, as a rule, never repaired. Until ADR-113 is decided, a run holds a version's follow_up items out
(never asked as turn 1 alone) and records it (uc 1.54 runs.config_json.follow_ups_held); a version whose every
runnable item is a follow_up is refused nothing_ready.
- **Consumers:** `packages/genie-one-eval` (jobs/generate_entry.py, generate/follow_up.py, generate/store.py,
  generate/qualify_checks.py, contracts/benchmark.py, pipeline.py's prepare).

## uc/genie_one_eval.yaml v1.54 (2026-12-05, lane M14, F-082)
Comments only: runs.config_json gains follow_ups_held {items, reason: conversation_not_run}, the version's follow_up
items prepare held out of the run; kept on a re-run; absent when none.
- **Consumers:** `packages/genie-one-eval` (pipeline.py's prepare); the run screen may read it later.

## api/openapi.yaml v1.119 (2026-12-05, the lead, at lane M14's merge, F-082)
Additive: BenchmarkTurn gains qualification, optional and never null, mirroring package/benchmark.yaml 1.44's
Turn.qualification (a follow_up's later turn's own gate checks). BenchmarkTurn forbids extra properties, so once
generate wrote follow_ups (benchmark 1.44) the items route refused every version holding one as not a BenchmarkItem
(502); the UI journey caught it. A turn stored without it reads as before.
- **Consumers:** `backend/models.py` (BenchmarkTurn), `frontend/src/types/index.ts` (BenchmarkTurn).
- Request: the merge of lane-m14 (check.sh's MVP UI journey).

## api/openapi.yaml v1.120 (2026-12-05, lane B15, Chat's demo gap 5)
Additive: SaveDraftRequest.name (optional, 1 to 120 characters), the name a new benchmark takes at the draft's first
save, as typed. Absent or blank, the benchmark takes the dated default, `<draft name> <YYYY-MM-DD>` (the save's UTC
date), the core's one rule (genie_one_eval_drafts.benchmark_name). A draft that already targets a benchmark keeps its
benchmark's name. Why: every benchmark started from Chat was called "Chat questions".
- **Consumers:** `backend/services/genie_one_eval_drafts.py` (save_draft), `backend/models.py`,
  `frontend/src/lib/api.ts` (saveQuestionSetDraft), the Benchmarks screen's CSV panel, Chat's save.

## package/question_set.yaml v1.24 (2026-12-05, lane B15)
Wording, on draft.target.benchmark_id: a new benchmark is named by the first save's typed name, else by the dated
default (api 1.120).
- **Consumers:** `backend/services/genie_one_eval_drafts.py`.

## api/openapi.yaml v1.121 (2026-12-05, lane Q17, Chat's vocabulary audit)
Additive: BenchmarkRecordItem.saved_grade (SavedGrade or null), the grade an authored record was saved with, by the
rule a run's saved_grade reads (1.111): right from graded_by with its verdict trace, wrong from graded_wrong_by.
graded_by_you is against the caller's own user id. Before it, a version's items marked only a Right answer as
graded, so the Benchmarks screen couldn't say "Wrong, graded by you" as Chat does (chat-3u).
- **Consumers:** `backend/models.py`, `backend/services` (the version items read), `frontend/src/types/index.ts`,
  the Benchmarks screen's Graded column.

## api/openapi.yaml v1.122 (2026-12-05, lane P9, the live answer read-back)
Additive: GET /api/genie-one-eval/ask/{ref} (operationId readAnswer), a live answer read back for its asker from the
stored observation: the question, the final answer, citations (each with names_a_source), the status, and the tool
calls the gateway join observed (null unless observed, an empty list when observed and none called). It needs no
trace and writes nothing. Access: the verdict routes' rule, with their viewer (lane M16): the asker of an interactive
ask, or the run's viewer rule for a run's answer, under view-time redaction. Anyone else, and an unknown or malformed
ref, is 404, never 403, so a ref leaks nothing. A store read that fails is 502, naming the error's class only.
Schemas: LiveAnswerView, LiveAnswerCitation, LiveAnswerTool. Not carried: the stream's started event and its
contamination, which are never stored. Why: Chat's reload kept a finished live answer only in sessionStorage; the
stored observation is now the one source, and Chat's live memory a cache in front of it.
- **Consumers:** `backend/services/genie_one_eval_live_ask.py` (read_answer, read_answer_for_caller),
  `backend/routers/genie_one_eval.py` (read_ask_answer), `backend/models.py`, `frontend/src/types/index.ts`,
  `frontend/src/lib/api.ts` (getLiveAnswer).

## api/openapi.yaml v1.123 (2026-12-05, lane M17, AC-WI-M3-22.5)
Comments only: listRunRecommendations withholds a recommendation whose expected_effect.question_ids names a question
redacted for the caller, as its artifact download is (403): proposed_content and target_ref read "withheld: cites an
asset you can't read", evidence is {} and open_asset_url is null; every other field is as stored. A non-owner whose
view can't read the run's redactions gets every recommendation withheld so, and agent_names leaves out a ref only
redacted questions cite. Schema unchanged.
- **Consumers:** `backend/services/genie_one_eval_redaction.py` (Redactor.recommendations), the router's
  listRunRecommendations; the Screens and Chat recommendation views read the placeholder as text.

## api/openapi.yaml v1.124 (2026-12-05, lane B19, lane M16's finding 9)
Draft input bounds, stated on each field and held by the drafts core (a 422 naming the field and the limit; not schema
bounds, since the model would refuse first in generic words and CSV import builds its edits in code):
DraftEdit.question at most 2,000 characters, expected_answer 16,000, expected_facts at most 50 facts of at most 1,000
characters each; DraftPersonaExpectation the same answer and facts bounds; a draft at most 1,000 questions, held only
when a change adds questions. LiveAskRequest.question maxLength 25,000 becomes 2,000: one question bound for the
product (backend/models.py QUESTION_MAX_CHARS), so a question asked live can always be saved.
- **Consumers:** `backend/models.py`, `backend/services/genie_one_eval_drafts.py` (_check_bounds), CSV import's row
  report, the live ask's request; Chat's composer (to cap at 2,000).

## package/question_set.yaml v1.25 (2026-12-05, lane B19)
Additive: draft.bounds, the draft input bounds the drafts core holds (api 1.124): question, expected_answer,
expected_facts, questions and check.
- **Consumers:** `backend/services/genie_one_eval_drafts.py`.

## api/openapi.yaml v1.125 (2026-12-05, lane Q21, F-082)
Additive: RunSummary.follow_ups_held (integer, at least 1, or null), how many of the version's follow_up questions
prepare held out of the run until conversations are built (uc 1.54 runs.config_json.follow_ups_held.items, lane M14).
null when the run held none, or when its record is off its contract (logged, so one bad record doesn't break the runs
list). The run's Summary says "N follow-up questions weren't asked: conversations aren't built yet".
- **Consumers:** `backend/models.py`, `backend/services/genie_one_eval_results.py`, `backend/services/genie_one_eval_store.py`,
  `frontend/src/types/index.ts`, `frontend/src/lib/genie-one-eval-v2.ts`, the run's Summary.

## uc/genie_one_eval.yaml v1.55 (2026-12-05, lane Q22, the human's OW-1, F-104)
Additive: question_set_versions, one row per YAML question-set version imported to its dataset (primary key
dataset_ref; question_set_ref, question_set_version, owners_json, recorded_at). prepare inserts it when it imports a
YAML version (insert while no row holds the dataset), written once and never updated or deleted. The Redactor reads
a dataset-pinned run's owners from it at each view. A dataset no YAML import wrote has no row (only admins see its
runs whole). Additive DDL (ADR-010).
- **Consumers:** `packages/genie-one-eval` (pipeline.py prepare, store/ddl.py, store/writer.py),
  `backend/services/genie_one_eval_store.py`, `backend/services/genie_one_eval_redaction.py`.

## package/question_set.yaml v1.26 (2026-12-05, lane Q22, the human's OW-1)
Wording: a version's top-level owners are recorded with the version when prepare imports it to its dataset (uc 1.55
question_set_versions), so a run pinned to that version's dataset is owned by that version's owners, read at each
view; a run of the file with no dataset reads the file's owners at each view (lane Q16). No schema change.
- **Consumers:** `packages/genie-one-eval` (pipeline.py prepare), the Redactor.

## package/question_set.yaml v1.27 (2026-12-05, lane M20, ADR-113 SC-1, SC-8)
Additive: a question gains turns [{turn, question, expected_answer?, expected_facts?, expected_sources?,
expected_tools?, reference_sql?}] (two or more, turn 1 first; turns[0].question is the question's own) and goal. A
question with turns is a conversation: each turn's ground truth is its own entry's. New block question_kinds: a run's
question kinds are target, must_never_break and conversation; a set file's kind is unchanged; a generated follow_up
is a conversation of origin generated.
- **Consumers:** packages/genie-one-eval (contracts/question_set.py, datasets/mlflow_uc.py, pipeline.py), lane B's
  drafts (increment 3).

## uc/genie_one_eval.yaml v1.56 (2026-12-05, lane M20, ADR-113 SC-2, SC-3, SC-4a, SC-8)
Additive DDL: scores gains turn (INT, nullable), in its primary key with key_nulls turn 0. A conversation's turn rows
carry their turn; every other row, the conversation verdict (check conversation) included, is turn 0. Every reader of
figures keeps coalesce(turn, 0) = 0, so a turn's rows count in no figure. questions.kind gains conversation.
runs.config_json.follow_ups_held is no longer written (comments only); a run recorded with it keeps it.
- **Consumers:** packages/genie-one-eval (store/ddl.py, store/writer.py, store/reader.py, pipeline.py),
  backend/services/genie_one_eval_store.py (score readers).

## package/diagnosis.yaml v1.14 (2026-12-05, lane M20, ADR-113 SC-3)
Additive: check_ids gains conversation, the conversation's verdict at repeat 0, turn 0: pass when every graded turn's
answer check passes in every session, fail wrong_turn naming the turns, not_evaluable no_graded_turn or turn_errored.
It is a conversation's answer check (rules/answer), in no measure of this table.
- **Consumers:** packages/genie-one-eval (scorers/conversation.py, rules/answer.py), backend results (through the rule).

## package/benchmark.yaml v1.45 (2026-12-05, lane M20, ADR-113)
Comments only: §5, a follow_up is asked as a conversation (prepare maps its turns onto question_set turns), graded per
turn and once by the conversation verdict; 1.44's hold-out is retired.
- **Consumers:** packages/genie-one-eval (pipeline.py prepare, run_keys).

## package/mlflow_conventions.yaml v1.41 (2026-12-05, lane M20, ADR-113 SC-1)
Additive: datasets.benchmark.authored_record.conversation: inputs.turns, expectations.turns and goal, tags.item_kind
conversation; a record without inputs.turns is a single question, unchanged.
- **Consumers:** packages/genie-one-eval (datasets/mlflow_uc.py), lane B's save (increment 3).

## api/openapi.yaml v1.126 (2026-12-05, lane B22, ADR-113 SC-1 and SC-5; Chat's requests y and z)
Additive:
- DraftEdit.op gains add_conversation {question_id, turns, goal?}. turns holds 2 to 20 answer refs, and goal at most
  2,000 characters. It adds one conversation question from a held live conversation. Each turn is read under
  accept_answer's access rule, and the turns must be one live conversation of one role.
- DraftQuestion gains turns (DraftTurn[]) and goal.
- New component DraftTurn: one turn's own ground truth, set as accept_answer sets a question's.
- New operation retargetQuestionSetDraft, POST /question-sets/drafts/{draft_id}/target, with RetargetDraftRequest
  {revision, benchmark_id | null}. It changes where a draft saves before its first save.
- ChatNote.kind gains draft_edited (draft_id and revision): the person changed the draft from a confirm card.
- **Consumers:** backend (models.py, services/genie_one_eval_drafts.py, services/genie_one_eval_live_ask.py,
  routers/genie_one_eval.py), frontend types (types/index.ts). Chat: apiDraftClient.retarget, draft_edited's line in
  notes.apply.

## package/question_set.yaml v1.28 (2026-12-05, lane B22, ADR-113 increment 3; Chat's request y)
Additive:
- draft.conversation (add, turns, check, save): a draft's conversation, checked turn by turn and saved as
  mlflow_conventions authored_record.conversation.
- draft.retarget: where a draft saves, changed before its first save.
- **Consumers:** backend/services/genie_one_eval_drafts.py.

## api/openapi.yaml v1.127 (2026-12-05, lane B23, Chat's request aa)
Additive:
- liveAsk's started and done events carry conversation_id, the Genie One conversation. On started it is the one a
  follow-up continues (null for a new conversation). On done it is the stored observation's.
- LiveAnswerView gains conversation_id (required, nullable), from the stored observation.
Behaviour:
- A follow-up's LiveAskRequest.conversation_id must be a conversation one of the caller's own live asks recorded.
  Any other is 404 before the stream starts, and nothing is asked.
- **Consumers:** backend (models.py LiveAnswerView, services/genie_one_eval_live_ask.py, genie_one_eval_store.py,
  routers/genie_one_eval.py), frontend types (LiveAnswerView, LiveAskStarted, LiveAskDone), Chat (follow-up, replay,
  reload).

## api/openapi.yaml v1.128 (2026-12-05, lane Q23, ADR-113 increment 4)
Additive (ADR-113 increment 4, the Screens):
- QuestionResult.conversation and QuestionDetail.conversation (ConversationVerdict or null): a conversation's
  verdict, its check conversation's repeat-0 row (diagnosis 1.14): turns, outcome, reason (wrong_turn,
  no_graded_turn, turn_errored) and wrong_turns. Null for a single question. A conversation's kind stays target (SC-8).
- QuestionDetail.turns (ConversationTurn[] or null): each turn as a single answer shows: question, outcome (as the
  verdict read it), checks (the turn's repeat-0 rows, uc 1.56 scores.turn, read through the engine's turn_scores),
  each session's answer (ConversationTurnRepeat: repeat, status, final_answer, citations, from observations.turn),
  the turn's ground truth and expected sources, and saved_grade (the conversation's when it is right: HG1, every turn
  kept by one person's Right).
- BenchmarkRecordItem.turns (BenchmarkRecordTurn[] or null) and goal: an authored conversation record's turns with
  each one's ground truth (mlflow_conventions authored_record.conversation).
Before it, M20 showed a conversation as a target question whose one check is its verdict, with no turn a screen
could read.
- **Consumers:** backend (models.py, genie_one_eval_results, genie_one_eval_store.turn_scores, the Redactor), frontend types, the Questions table, the question workspace, the Benchmarks view.
- Request: the lead's Q23 brief (2026-12-05), ADR-113 increment 4.

## api/openapi.yaml v1.129 (2026-12-05, lane M22, the human's walk of Setup → Personas)
Comments only: PersonaSetupStep.reason is a fixed code on every step that can't be decided. The group step:
members_unread with ok; lookup_refused, lookup_timeout, lookup_incomplete, lookup_failed, ambiguous or unknown_kind
with unknown. The data_grant step with unknown: no_assets, too_many_assets, unsafe_name, lookup_refused,
lookup_timeout, lookup_incomplete or lookup_failed; it is probed whenever the group step isn't missing. The assume
step: not_checked_yet with unknown before any run checked it. Schema unchanged.
- **Consumers:** backend/services/genie_one_eval_personas.py; the Setup screen's Personas section (personas-copy.ts).

## package/diagnosis.yaml v1.15 (2026-12-05, lane M22, for lane M21)
Comments only: the conversation check is not_evaluable, reason persona_unavailable (evidence persona_reason, the
fixed code), when the conversation's role couldn't be used and nothing was asked.
- **Consumers:** packages/genie-one-eval (scorers/conversation.py).

## api/openapi.yaml v1.130 (2026-12-05, lane B25, the walk's C2, C3 and C4)
- liveAsk: done is sent as soon as Genie One finishes and the observation is written. The trace is built after done,
  so done's trace_id and trace_status are null (not built yet). A verdict on it reads the trace again (lane B15).
- recordVerdict's 409: fast, never a hang. The trace wait is bounded, and the detail is
  `answer_has_no_trace: <reason code>: <reason in words>`, the code trace_pending, no_trace or
  trace_store_unreachable. The verdict's own MLflow write and read are bounded too: past it is 502 naming
  TimeoutError.
- ChatNote.kind gains live_asked {question_id, observation_ref} and live_answered {question_id, observation_ref,
  status}. ChatNote.status gains completed and incomplete, live_answered's. Each kind takes only its own statuses.
- **Consumers:** backend (models.py, services/genie_one_eval_live_ask.py, routers/genie_one_eval.py), frontend types,
  Chat (notes.apply's lines; the card's pending state).

## package/observation.yaml v1.24 (2026-12-05, lane B25, the walk's C1; no schema change, the kinds unchanged)
- A source block's KNOWLEDGE_PAGE or PAGE line with a uuid is a page.
- A source block's KNOWLEDGE_SNIPPET or SNIPPET line is a snippet.
- The :citation directive's knowledge_snippet.<id> and snippet.<id> are a snippet.
- **Consumers:** packages/genie-one-eval (contracts/observation.py parse_citations), frontend (v2/markdown-sources.ts).

## api/openapi.yaml v1.131 (2026-12-05, lane B24, WK2's Scopes list, approved by the human 2026-12-02)
Additive: ScopeSummary gains optional fields. They are absent from an older backend.
- name, domains, contains (catalogs, schemas): from the definition.
- asset_counts: the resolution's assets by kind, with the scope_version they were resolved at.
- benchmark_items: the newest version's generated questions.
- scope_check: verdict, refusal, and the forecast's questions and held_out.
- latest_run: run_id, status, started_at, finished_at, triggered_by; the Certified-or-Defined headline and its
  certified and defined parts from the by-level scorecard; change_pts, that headline's change against the run's
  baseline; fixes_waiting.
- active: a run or a generate queued or running now.
New components: ScopeSummaryDomain, ScopeSummaryContains, ScopeSummaryAssetCounts, ScopeSummaryCheck,
ScopeSummaryScore, ScopeSummaryRun, ScopeSummaryActive. listScopes fills them in one pass from the stored rows, never
by resolving and never by a call per scope.
- **Consumers:** backend (models.py, services/genie_one_eval_scopes.py), frontend (types/index.ts,
  scope/ScopesList.tsx).

## package/observation.yaml v1.25 (2026-12-05, lane B26, the human's ruling on snippets; no schema change)
- Amends the lead's CD2a: a snippet names a source (rules/citations.py names_a_source). A cited snippet is listed
  with the answer's sources: the live answer's "Sources:" line, the view's Cited and found_sources.
- A snippet stays unstable for consistency (ADR-031): repeats citing different snippet IDs still agree.
- Stored citations keep their kinds; only what reads them changes.
- **Consumers:** packages/genie-one-eval (rules/citations.py; rules/sources.py), frontend (namesASource and its
  fixture), every reader of names_a_source (live ask, accept_answer, the question-set check, results, Chat).

## package/question_set.yaml v1.29 (2026-12-05, lane B26; amends 1.12's CD2a)
- A file declaring contract_version 1.12 with a snippet expected source now loads. Every expected-source kind now
  names a source, so the 1.12 refusal (SOURCE_NOT_CITABLE) can't be hit by a contract kind. Draft saves and CSV rows
  keep a snippet source.
- accept_answer keeps an answer's cited snippet as an expected source, its label the source's name.
- An expected snippet is matched by kind and ref like any source, so a matched one shows its citation's label. It
  is never counted as missing, and on its own it doesn't make the sources check evaluable, until the human rules
  on what identifies a snippet across asks (below). The sources check's grading is unchanged for every stored run.

## api/openapi.yaml v1.132 (2026-12-05, lane B26; wording only)
- Citation.kind's and the sources result's descriptions name snippet among the kinds that name a source, and say an
  expected snippet is shown and matched, never missing.

## api/openapi.yaml v1.133 (2026-12-05, lane M23, the lead's walk W22 and W23)
Comments only: PersonaSetupStep.reason. The group step's kind is SCIM meta.resourceType (Group, an account group;
WorkspaceGroup, a workspace-local group). When the name lookup's answer doesn't state it, the group is read again by
its id (the SDK's groups.get, the full resource). A read that still states no kind is unknown, reason kind_unread
(new); a failed read is unknown with its lookup_* code; unknown_kind is only a stated kind that is neither. Only
workspace_local (with missing) means the group isn't an account group. The data_grant step's too_many_assets needs
every probed asset to have answered; an asset whose probe failed names its own lookup_* code first. Schema unchanged.
- **Consumers:** backend/services/genie_one_eval_personas.py; the persona setup's copy (personas-copy.ts).

## package/observation.yaml v1.26 (2026-12-05, lane B27, the lead's walk W1 a and W2; no schema change)
- W2: Genie One's real source block for a knowledge snippet has no type line: "Source <N>: Knowledge snippet", then
  the snippet's text. Such a block (no "<TYPE>: <ref>" line naming a known type) is a snippet, ref = the anchor's
  <id> after "source-". Before, its citation was unknown and named no source, so "Sources:" and the kept sources
  left it out. B25's KNOWLEDGE_SNIPPET / SNIPPET type line is unchanged.
- W1 a: path_reasons gains trace_store_unreachable, written by the live ask's trace build beside trace_status failed
  when the trace's export failed because the workspace's trace storage host was unreachable from the app. A verdict
  on such an answer answers 409 answer_has_no_trace: trace_store_unreachable at once, with no wait or re-read.
- Stored citations and observations keep what they hold; only new asks are read this way.
- **Consumers:** packages/genie-one-eval (contracts/observation.py parse_citations), backend (live ask: trace_obs,
  _judged_observation), frontend (markdown-sources.ts, which mirrors the block rule for the answer's footer).

## api/openapi.yaml v1.134 (2026-12-05, lane B27, the lead's walk W1 c; additive)
- info.x-grant-ids gains app_sp.trace_store.write ("Answer traces can be saved"), after
  app_sp.experiment_folder.can_manage: optional, M2, probed by GET /config with one bounded probe trace (written,
  read back, deleted) in the chat experiment, as the live ask writes its trace. missing with reason
  trace_store_unreachable when the storage host can't be reached; unknown on anything else it can't decide.
- GrantStatus gains reason, optional and nullable: a status's reason code where the row's x-probe names one (only
  app_sp.trace_store.write today).
- **Consumers:** backend (genie_one_eval_grants GRANTS, models.GrantStatus), frontend (types GrantStatus, the setup
  checklist's row words), docs (permissions.md §3, runbook.md).

## api/openapi.yaml v1.135 (2026-12-05, lane M24, the human's walk and DI-1)
Additive, optional: EvaluationIdentity {kind, display_name}, on GenieOneEvalConfig.evaluation_identity and
ScopeAccess.evaluation_identity. Who a run's job asks Genie One as on this install, by name: kind eval_sp when the
install sets G1E_EVAL_SECRET_SCOPE (the dedicated evaluation service principal whose client-id and client-secret the
scope holds), app_sp otherwise (the job's run_as, the app's own service principal). display_name is read as the app
service principal: app_sp from current_user.me().display_name; eval_sp from the newest eval_sp run's recorded
eval_principal_name (null before one). Never a secret, never an application ID. Absent from an older backend and when
it can't be read; ScopeAccess.identity and every asset status are unchanged.
- **Consumers:** backend/services/genie_one_eval_answers_as.py (new), backend/routers/genie_one_eval.py (GET /config,
  GET /scopes/{scope_id}/access); the Access step, Setup and access, and the persona choice's copy.

## api/openapi.yaml v1.136 (2026-12-05, lane B28, the human's UT-1a, ADR-114)
Additive. Two x-grant-ids rows for the shared trace tables <catalog>.<control schema>.g1e_trace_otel_{spans,logs,
metrics,annotations}: app_sp.trace_tables.read_write (MODIFY, SELECT; optional, M2) and eval_sp.trace_tables.read_write
(USE CATALOG, USE SCHEMA, MODIFY, SELECT; optional, M2, x-required-when eval_secret_scope is set). Each probes
tables.exists and grants.get_effective (MODIFY and SELECT by name, ALL_PRIVILEGES not counted; the app's own row
also takes ownership); missing names trace_tables_not_created or trace_tables_no_grant; grant_sql is the explicit GRANT
text, and nothing is ever granted. app_sp.trace_store.write's probe writes to the bound chat experiment and reads
back, never deletes, and a refused connection during it is missing, trace_store_unreachable, at once. Comments: every
trace_id is one of two opaque forms, tr-<32 hex> or trace:/<catalog>.<schema>.<prefix>/<32 hex>; no route takes one in
its path.
- **Consumers:** backend/services/genie_one_eval_grants.py, backend/services/genie_one_eval_live_ask.py;
  frontend/src/lib/genie-one-eval-setup.ts; docs permissions.md and runbook.md.

## uc/genie_one_eval.yaml v1.57 (2026-12-05, lane B28, the human's UT-1a, ADR-114)
Comments only: the control schema also holds MLflow's trace tables g1e_trace_otel_*, created by MLflow when the first
experiment is bound; ensure_tables never creates, alters or reads them; the app never deletes their rows.
- **Consumers:** none changed.

## package/mlflow_conventions.yaml v1.42 (2026-12-05, lane B28, the human's UT-1a, ADR-114)
Additive. experiment.trace_location: every experiment the app or the jobs create is created with
trace_location=UnityCatalog(<catalog>, <control schema>, table_prefix g1e_trace), MLFLOW_TRACING_SQL_WAREHOUSE_ID set
first; an experiment found active and bound there is used; a deleted, unbound or elsewhere-bound one is passed over
for <scope>.2 to <scope>.6 (fresh names); with no catalog or schema nothing is bound (ADR-111's rule). trace.id: two
opaque forms. trace.retire: replace_trace reads a UC trace's home from its ID against the run experiment's bound
location and never deletes a UC trace. Every search_traces filters on g1e.run_id or g1e.item_id. allowlist
tracing/experiment.py gains get_experiment, get_tracking_uri and entities.trace_location.UnityCatalog (called only).
not_used's UC row narrows to its filters and views.
- **Consumers:** tracing/experiment.py, tracing/location.py (new), tracing/build.py, contracts/mlflow_conventions.py,
  pipeline.py, jobs/generate_entry.py, the backend's callers of ensure_experiment.

## package/observation.yaml v1.27 (2026-12-05, lane B28, the human's UT-1a)
Comments only: trace_id is MLflow's ID in either form.
- **Consumers:** none changed.

## package/scope.yaml v1.34 (2026-12-06, lane M24b, F-150; the human's CS-1 option A and CS-2 option (a))
Text only, no shape change: the scope check's curation actions. Amending W5 (2026-11-21) and D4 (2026-12-01), a weak
asset lists every action that raises it, one row per action code: beside its own action (add_measure_definition,
create_metric_view or certify_metric_view), a table, view or metric view that no statement in resolution.curated reads
also gets add_curated_sql (owner_role agent_author; an owner's query over it, as a Genie Agent's benchmark SQL or a
dashboard dataset, which generate routes with, AC-WI-M3G-36.1), raises_to defined, with the same questions. The
screen's cap of two actions per check is unchanged. add_comment stays in the enum and is never produced: a comment
describes and never defines (AC-WI-M3G-26.1).
- **Consumers:** packages/genie-one-eval generate/scope_check.py (produces it); backend
  genie_one_eval_scopes.py (passes the stored resolution, curated included); the Scope check panel's copy.

## api/openapi.yaml v1.137 (2026-12-05)
Additive: ScopeAssetOption.subtitle and ScopeAssetOption.description, optional, a domain only: its Domains API
subtitle (a short line under its name) and description (long, shown collapsed); absent when unset.
Wording: ScopeAssetOption.name for a domain is its tag_key's last segment (a sub-domain's tag_key is its path,
"Parent/Child"), else its subtitle, else "Unnamed domain"; never the Domains API's name, which is a resource path
(domains/<id>). Domains sort by it. ScopeSummaryDomain.name is read from the tag_key the same way, never the stored
name. listScopeAssets q: a domain also matches on its subtitle.
Request: the lead's Q26 brief (2026-12-05), the human's walk of the New scope wizard's By domain lens.

## package/question_set.yaml v1.30 (2026-12-06, lane B28c, F-082)
Additive. Question.expect, optional: a generated item's BenchmarkItem.expect (answer, partial, refusal, clarify,
no_data), set from its stored item at prepare and grade (run_keys.with_stored_item), never from the dataset record.
Absent reads as answer.
- **Consumers:** contracts/question_set.py, run_keys.py, scorers (exact, special, __init__).

## package/diagnosis.yaml v1.16 (2026-12-06, lane B28c, F-082, AC-WI-M3G-07.1, 07.2)
Additive. Two checks, only on a question whose expect is no_data or clarify:
- data_unavailable (exact): the out_of_scope rule, no number and an availability statement (RegexMatch).
- intent_clarify (ai, uncalibrated): the intent judge over {question, answer}.
Both have step and measure null and makes_miss false. rows_match on such a question is not_evaluable, reason
expect_no_data or expect_clarify, decided right after repeat_error, so the row check never grades it.
- **Consumers:** scorers/exact.py, scorers/special.py, scorers/slots.py, scorers/__init__.py, scorers/feedback.py,
  report/scorecard.py CHECKS, frontend DRAWER_CHECK_LABEL and the reason texts.

## package/mlflow_conventions.yaml v1.43 (2026-12-06, lane B28c, F-082)
Additive. judges.intent_clarify: intent_clarify@1 is a grade judge, judged inside evaluate. Its prompt is synced at
prepare with the runner's (RUNNER_PROMPTS). It isn't registered as a judge.
- **Consumers:** pipeline.py RUNNER_PROMPTS, scorers/feedback.py.

## api/openapi.yaml v1.138 (2026-12-06, lane B28d, the pre-walk review 3.1, 3.3 and its live item)
Additive.
- RunHeadline: on a run over a generated benchmark version, every count is the by-level headline's (Certified and
  Defined, outside the held-out slice, contaminated left out; one function, genie_one_eval_scorecard). The new
  optional levels is [certified, defined] there and absent on a curated run. When the by-level figures can't be read,
  the headline is null, never the blend.
- ChangeSummary and RunChanges: a contaminated question of either run is in no count and no ID list. versions_differ
  for two benchmark runs compares their pinned benchmark datasets (config_json.dataset_ref).
- Scorecard: a contaminated question is in no measure, total, miss or failed_question_ids.
- **Consumers:** backend/services/genie_one_eval_results.py, genie_one_eval_scorecard.py, backend/models.py;
  frontend types and every reader of RunSummary.headline.

## package/benchmark.yaml v1.46 (2026-12-06)
Additive: Correction.draft_id and Correction.draft_revision, optional: the draft and revision whose curated save
wrote the correction; left out when absent. curated_version.identity and curated_version.retry: a save whose version
was written but whose draft wasn't moved onto it (the draft store failed after the write) is saved again from the
same draft and revision; when the newest version is N+1 and an item of it carries a correction of this draft at this
revision, the draft is moved onto it and the save answers N+1, writing nothing; otherwise stale_version (409).
Identity, never a comparison of contents.
Request: the lead's Q26c brief (2026-12-06), pre-walk review 4.13.

## api/openapi.yaml v1.139 (2026-12-06)
Wording: saveQuestionSetDraft: a generated benchmark's save retried after its version was written but its draft
wasn't moved onto it answers that version (200, nothing written) when the version names this draft and revision
(package/benchmark.yaml Correction.draft_id, draft_revision); otherwise 409 stale_version as before. ItemCorrection
is unchanged: the draft identity is never shown.
Request: the lead's Q26c brief (2026-12-06), pre-walk review 4.13.

## api/openapi.yaml v1.140 (2026-12-06, lane B28e, the pre-walk review 3.2 and 3.8)
Additive.
- RunHeadline.wrong_question_ids, optional: this headline's wrong answers by ID, sorted, so their number is
  evaluable - right. On a benchmark run, it lists the Certified or Defined questions only. Wrong answers opens them.
- LevelScorecard.safety: out_of_scope counts the data_unavailable verdicts and ambiguity the intent_clarify judge's
  verdicts (diagnosis 1.16); the row check grades neither. ambiguity is uncalibrated, so it shows as a count, never a
  percentage.
- **Consumers:** backend/services/genie_one_eval_results.py, genie_one_eval_scorecard.py, backend/models.py;
  frontend types, RunSummary and the Overview (Wrong answers), and the by-level card's Safety, coverage, review and
  scope check readers.

## api/openapi.yaml v1.141 (2026-12-06)
Wording, no schema change: getRunMap scope=estate passes through the run map's one redaction (F-104). Its only
readers, an owner of the scope or an admin, see it whole and no read check runs; were it served to anyone else, each
node they can't read is removed with its edges and its ID from every path and missing, and a redacted question's path
is withheld, as on scope=run.
Request: the lead's Q26d brief (2026-12-06), pre-walk review 2's M3.

## api/openapi.yaml v1.142 (2026-12-06, lane Q27e; pre-walk review 2, X2)
Additive: POST /runs refuses a second run of a question set while one of it is going. After the grants and the
history-clearing checks, a run of the same question_set_ref whose row reads queued or running (Chat's interactive runs
aside), whose job run is recorded, and whose job run the Jobs API doesn't say ended (one it can't read counts as
going), answers 409 MissingGrantsError with code run_going, missing_grants [] and detail "A run of this benchmark is
already going. Wait for it to finish, or open it."; no runs row is written and no job starts. A row with no job run is
a start that failed, and a job that died without updating its row never blocks the set for good. Two runs of one set
would each clear the same role's Genie One history under the other. The check reads the runs table before the row is
written, so two starts in the same instant can still both pass it. A run of another set, or any finished run, doesn't
block.
- **Consumers:** backend genie_one_eval.py start_run, genie_one_eval_store.py runs_going_for_set and
  genie_one_eval_jobs.py job_run_ended; the frontend's start error text (runGoingText in lib/genie-one-eval.ts), shown
  under Run benchmark and the launch panel.

## serving/genie_one_api.yaml v1.3 (2026-12-06, lane H1, F-065 on dev)
Text only. The list lags an acknowledged delete: qa's R4 listed one in the same second as the last delete (gone by
R6, about 20 minutes later), and on dev 2026-12-06 four acknowledged deletes were still listed across three listings
in 30 s. While a deleted conversation is still listed, deleting it again answers 404. So a 404 on deleting an ID the
caller's own listing just returned is "already deleted": never a failure, and never another identity's (Who: the list
holds only the caller's own). It counts as deleted, and clearing's listing after the deletes decides, within its
bound. Errors: 404 on such a delete is named.
- **Consumers:** history.py (clear_history step 7). The client is unchanged: it still reports the 404 as
  delete_failed with status 404, and history reads it.

## uc/genie_one_eval.yaml v1.58 (2026-12-06, lane H1, F-065 on dev)
Text only, no column or key change. preflight.genie_one_history.deleted also counts a listed conversation whose
delete answered 404. verify_attempts is 1 to 10 (was 1 to 4): the verification waits out the listing's lag for up to
10 minutes (VERIFY_BOUND_S 600), backing off 2, 4, 8, 16, 32, 64, 120, 120, 120 s. delete_failed with verify_attempts
set: every delete was acknowledged or already deleted, but the listing still showed one when the bound ran out (or one
shown gone was listed again); with verify_attempts null, a delete failed.
- **Consumers:** history.py; qa's E-14 (reads verify_attempts; its range changes); app-backend reads status, reason
  and deleted only (no change).

## api/openapi.yaml v1.143 (2026-12-06, lane H1)
Additive. RunSummary.questions_left_out, optional, null by default: {awaiting_approval, rejected, retired}, how many of
the pinned version's questions prepare left out of the run, from runs.config_json awaiting_approval.items,
rejected.items (uc 1.30, 1.31) and run_keys.retired's entries (AC-WI-M3G-11.2); null when none. RunSummary
.questions_total gains its description: the rows prepare's snapshot wrote, before clearing and any ask.
- **Consumers:** backend/models.py RunSummary, genie_one_eval_results._summary, genie_one_eval_store run columns;
  frontend types RunSummary and the run screen's header.

## api/openapi.yaml v1.144 (2026-12-06, lane M24d; the pre-walk review's P0 2.1)
Additive, optional: QuestionResult.answer_outcome and QuestionDetail.answer_outcome (pass | fail | null, default null),
the question's one answer verdict as every figure counts it, by rules/answer.py answer_verdict over its combined
(repeat 0) rows: rows_match for reference SQL; facts_match, then the Correctness judge, for expected facts; the
Correctness judge alone for an expected answer (HG1: it counts directly); the conversation verdict for a conversation.
Null when it counts in no figure. The screens read it and never re-derive it from the checks, so a facts-only
question or a Chat question saved Right reads Right or Wrong as the headline counts it, never Not evaluable. A
person's own verdict on this run is composed over it (listRunVerdicts); saved_grade only informs disagrees. The list
and the detail read the same rows, so they agree. QuestionResult.outcome (every check combined) is unchanged.
Absent from an older backend.
- **Consumers:** backend/services/genie_one_eval_results.py (run_detail, question_detail); frontend
  lib/genie-one-eval-questions.ts answerStateOf and every screen that reads it.


Second commit, also alone: `JudgeTrust.reason`'s description, text only (the reason is an open string).

## api/openapi.yaml v1.144 (2026-12-06, lane M24d; the pre-walk review's 2.8), text only
JudgeTrust.reason: a judge with no calibration row on the run reads not_run when it gave no verdict on the run, and
not_calibrated when it gave verdicts but no calibration was recorded; never fewer_than_30_pairs, which now means only a
calibration that ran on too few pairs. The screen words every reason and never shows the code.
- **Consumers:** backend/services/genie_one_eval_scorecard.py _judge_trust; the scorecard's trust line
  (v2/results/LevelHeadline.tsx).


Third commit (branch `lane-m24f`, the pre-walk review's 1.1), also alone: a new route and schema, additive.

## api/openapi.yaml v1.144 (2026-12-06, lane M24d; the pre-walk review's 1.1)
Additive: POST /api/genie-one-eval/recommendations/retest/plan (planRetest), body RetestRequest, answering
RetestPlanView {recommendation_ids, question_ids, before_run_id, must_never_break_run_id (null when the set has none)}.
The same checks and refusals as retestRecommendations (403 for a fix withheld from the caller; 404; 409 with
MissingGrantsError for missing grants; 422), except a run going for the identity, which only a start checks; nothing is
written and no job starts. The retest dialog reads the runs it compares with and asks again from here, never from the
capped runs list, so an older must-never-break run is never "none yet".
- **Consumers:** backend/routers/genie_one_eval.py, backend/services/genie_one_eval_fixes.py (retest_plan_view);
  frontend lib/api.ts planGenieOneEvalRetest, v2/fixes/RetestDialog.tsx.

## api/openapi.yaml v1.145 (2026-12-06, lane H1b, walk 3 L3-42 and L3-29), text only
retestRecommendation, retestRecommendations, planRetest: the before run's pinned dataset may be a benchmark
version's (<catalog>.<schema>.benchmark_<s>__b<N>, what a scope's Run benchmark pins), a target set's, as a
dataset_<s> one is; before, every run started from a scope was refused "pinned no evaluation dataset". The one
"pinned no dataset" 409 is four, each in its own words: no pinned dataset; a pinned dataset that isn't a target set's;
no pinned question set version; no scope recorded on the run. RunSummary.scope_id, scope_version and
benchmark_version are read on every read of a run (GET /runs with or without scope_id, GET /runs/{run_id}), not only
on GET /runs?scope_id; null when the run has none or the runs table has no such column yet.
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-42, L3-29); pending text .harness/reports/2026-12-06-h1b-contracts-pending.md.
- **Consumers:** backend genie_one_eval_fixes.plan_retest, the retest router, genie_one_eval_question_sets
  (pinned_dataset), genie_one_eval_store (run_row, list_runs); the frontend reads benchmark_version for the run's
  version label (no type change).

## package/mlflow_conventions.yaml v1.44 (2026-12-06, lane B28i, walk 3 L3-34)
Additive. assessments.human_verdict.read_your_writes: a person's current verdict is MLflow's read with the last
verdict write MLflow acknowledged in this process (per trace and person) laid over it, until MLflow's read holds that
assessment_id, or for acknowledged_for (900 s). Every verdict read-back (GET /ask/{ref}/verdict, Chat's notes check,
accept_answer, the run verdicts list) and record_verdict's own read go through it, so a verdict just recorded is
the one read. MLflow stays the one source; another person's write is never laid over a read.
- **Consumers:** packages/genie-one-eval tracing/verdict.py.
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-34).

## api/openapi.yaml v1.146 (2026-12-06, lane B28i, walk 3 L3-46)
Additive. NotUsedCheck.why gains runs_trace_as_app. eval_sp.trace_tables.read_write gains x-not-used
runs_trace_as_app: an evaluation run's traces are written as the job's run_as (the app service principal), so the
row is never listed; GET /config puts it in not_used, and app_sp.trace_tables.read_write is the grant a run needs.
- **Consumers:** backend/services/genie_one_eval_grants.py, backend/models.py; frontend notUsedText
  (lib/genie-one-eval-setup.ts) and the NotUsedCheck type.
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-46).

## package/diagnosis.yaml v1.17 (2026-12-06, lane Q26g, walk 3 L3-15)
Rule: conflicting_definitions never places for an answer that went off its route or never reached its expected
source. Neither of its rules places it when any repeat's route_match failed (off_route or route_differs);
consistency's answer_and_citations_differ places it only when some repeat cited every expected source
(citation_match pass). Such a fail holds step 2 as any unplaced exact fail does (no_rule).
Request: the lead's Q26g brief (2026-12-06), walk 3 L3-15.

## package/recommendation.yaml v1.9 (2026-12-06, lane Q26g, walk 3 L3-39 and L3-14)
Rule: no recommendation is proposed from a held-out question (holdout true); its diagnosis is stored, and it is
left out before grouping. benchmark_fix is the one exception (it corrects the benchmark's own item).
Rule: the context categories whose fix changes a source (conflicting_definitions, stale_context, vague_context,
unsupported_claim) propose nothing when the diagnosis has no asset_ref, so a question ID is never such a fix's
subject or the asset an owner is looked up for; the other categories act with no asset as before.
Request: the lead's Q26g brief (2026-12-06), walk 3 L3-39 and L3-14.

## package/benchmark.yaml v1.47 (2026-12-06, lane M24h; walk 3 L3-26, B6)
Additive: degenerate_key also refuses a key whose grouping column (a lookup's answer column, or a measure's group_by)
holds one distinct non-NULL value in the key's rows (reason single_value), or holds in every row its own name in words,
a header loaded as data (reason header_value; the column passenger_name holding "Passenger Name"); detail.dimension
names the column. Both are checked before the existing pass. Codes join CHECK_REASONS; excluded_by_reason counts them
as degenerate_key:single_value and degenerate_key:header_value.
- **Consumers:** packages/genie-one-eval generate/qualify_checks.py and contracts/benchmark.py; the Review and Plan
  set-aside reason words (frontend plan/plan-view.ts).
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-26).

## package/scope.yaml v1.35 (2026-12-06, lane M24h; walk 3 L3-28, B6), text only
The default plan's pick within an asset (1.27): within the unused-concepts-first and the rest groups, an asset that has
measures puts its lookups (shape lookup, no measure) after its measure cells, each part still in its SHA-256 order. An
asset given one or a few questions asks about its measures first, never "list the distinct X" ahead of them.
- **Consumers:** packages/genie-one-eval generate/plan.py default_plan.
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-28).

## api/openapi.yaml v1.147 (2026-12-06, lane Q27h; walk 3 L3-51, L3-8, L3-50)
Additive, all optional:
- RunSummary.retest_before_run_id: the run before the fixes, the one a retest compares with (uc 1.20
  config_json.retest.fixes[].before_run_id), when every fix names the same run; null for a run that isn't a retest, a
  record whose fixes can't be read or name more than one run, and absent from an earlier backend. A retest's Summary
  compares with it and reads each fix's verdict from that run's listRunRecommendations, where Fixes reads it.
- ScopeSummary.last_result: the scope's newest run that finished succeeded or partial, not a retest, in latest_run's
  shape, so a row whose latest run failed or is still going shows the result before it; null when latest_run is itself
  that run or the scope has none.
- Benchmark.latest_run: the newest run of the benchmark's latest version that isn't a retest, in
  ScopeSummary.latest_run's shape; null when that version never ran.
- **Consumers:** backend genie_one_eval_results.py (retest_before_run_id), genie_one_eval_scopes.py list_scopes
  (last_result), genie_one_eval_benchmarks.py (latest_run); the run Summary's retest card, the scopes list's row, the
  Benchmarks list.
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-51, L3-8, L3-50).

## package/mlflow_conventions.yaml v1.45 (2026-12-06, lane B28j, the human's VS-1)
Additive. assessments.human_verdict.pending_store: where read_your_writes keeps the writes MLflow acknowledged and
doesn't show yet.
- port: tracing/verdict.py PendingWrites; the package never imports the app.
- shared: with Lakebase configured, genie.g1e_pending_verdicts (trace_id, source_id, verdict, assessment_id,
  acknowledged_at), created at startup in lakebase._ensure_schema. Every process and restart reads the same rows.
- fallback: with no Lakebase, in-process, as 1.44.
- unreachable: with Lakebase configured but not connected or failing, the verdict read or write fails as an MLflow
  failure does (502), never the in-process fallback.
- lapse: a row is deleted on sight once MLflow's read holds its assessment_id, or once it is older than
  acknowledged_for.
MLflow stays the one record (MF1).
- **Consumers:** packages/genie-one-eval tracing/verdict.py; backend/services/genie_one_eval_pending_verdicts.py (new),
  lakebase.py, main.py.
Request: .harness/requests/human/2026-12-06-lead-human-verdict-store.md (VS-1).

## package/observation.yaml v1.28 (2026-12-06, lane Q27h; walk 3 L3-54)
Additive, no schema change: a link's label and a source block's name and ref are read with markdown character
references decoded (CommonMark 6.2: decimal and hex, and the named amp, lt, gt, quot, apos and nbsp; any other name
stays as written; "&amp;" is "&"), in the one pass that undoes backslash
escapes, so a backslash-escaped "&" stays literal. Labels are stored as plain text and a screen escapes them once
(dev run 5bfde345's map read "Airline Maintenance &amp; Engineering"). Stored citations keep their labels.
- **Consumers:** genie_one_eval.contracts.observation (parse_citations, source_blocks); the estate map's node labels
  and every citation chip read them.

## api/openapi.yaml v1.148 (2026-12-06, lane Q27h; walk 3 L3-55)
Additive, optional:
- RunSummary.retest_before_started_at: when retest_before_run_id's run started, read with the runs it's listed with
  (one read for all of them), so a retest's Summary names the run it compares with by its date without reading that
  run's detail; null when retest_before_run_id is null or its run isn't found, and absent from an earlier backend.
- **Consumers:** backend genie_one_eval_results.py (the runs list and the run detail); the run Summary's retest card.

## api/openapi.yaml v1.148 (2026-12-06, lane Q27h; walk 3 L3-56)
Additive, optional:
- Benchmark.earlier_run (new schema BenchmarkEarlierRun: version, run_id, started_at): when latest_run is null, the
  newest run of an earlier version that isn't a retest, read for the whole list in one statement; null when
  latest_run is set or no earlier version ran, and absent from an earlier backend. The Benchmarks list says "This
  version hasn't run; vN last ran <when>" instead of "No run yet".
- **Consumers:** backend genie_one_eval_benchmarks.py (list_benchmarks); the Benchmarks list's Result column.
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-54, L3-55, L3-56).

## api/openapi.yaml v1.149 (2026-12-06, lane M24i; the pre-walk review's 1.8, 1.9, 1.13)
- markRecommendationApplied: additive, an optional body MarkAppliedRequest {before_run_id}. The before run is the run
  the fix was proposed from (the recommendation's run_id) when that's a finished (succeeded or partial) run of the set
  that isn't a retest, else the set's last finished run as before; a body's before_run_id chooses another, which must
  be such a run of the same set and kind, else 422 before any write. Marking it again keeps the rule, so the comparison
  run never moves to a newer run unless the person chooses it. A benchmark_fix is 409 (new), nothing written: only
  saving the benchmark applies it.
- retestRecommendation, retestRecommendations: text only. The "another run is going for the identity" check and the
  runs row are one claim (a conditional insert), so two retests, or a retest and a run of the identity, starting
  together never both start; the loser is the same 409 and starts no job.
- **Consumers:** backend/services/genie_one_eval_fixes.py (mark_applied), genie_one_eval_store.py (the claimed insert),
  backend/routers/genie_one_eval.py; frontend lib/api.ts markGenieOneEvalRecommendationApplied.

## api/openapi.yaml v1.149 (2026-12-06, lane M24i; the pre-walk review's 2.14)
Additive, optional: ConversationTurn.disagrees (boolean, default false): the turn's outcome differs from its
saved_grade, by QuestionResult.disagrees's rule; false when either is null or the turn is not evaluable. The question
workspace marks a turn's disagreement as it marks a question's.
- **Consumers:** backend/services/genie_one_eval_results.py (conversation_turns); frontend QuestionWorkspace.
Request: .harness/reports/2026-12-06-prewalk-review.md (1.8, 1.9, 1.13, 2.14).

## package/observation.yaml v1.29 (2026-12-06, lane Q27i; walk 3 L3-36, request ac)
Additive, no schema change: a markdown link's text may hold balanced brackets, one level deep, as CommonMark allows
("[[dev team] Revenue](#source-…)"), so a source whose name holds a bracketed tag is cited and its label is the whole
name. Before, such a link was no citation at all. Stored citations keep their kinds and labels.
- **Consumers:** genie_one_eval.contracts.observation (parse_citations); the shared fixture
  frontend/src/lib/g1e-citations.fixture.json (answer bracketed_agent_name); the footer's parse (markdown-sources).

## api/openapi.yaml v1.150 (2026-12-06, lane Q27i; walk 3 L3-36, dev's raw shape)
Descriptions only, no field added: Genie One cuts a cited agent's name at its first "]" (its link holds only the
bracket tag; its source block reads "\[dev …"), so a cited agent or dashboard is named by its title read by its ref.
- Citation.label, LiveAnswerCitation.label and a citation PathEvent's label: the run's listing's title (uc
  eval_identity_assets, the title the map names it by), else the caller's own read, at read time; the citation's text
  only when no title can be read. The stored observation keeps Genie One's text. The stream's citation event names it
  the same way.
- DraftSource.name: accept_answer keeps that title as a cited agent's or dashboard's name.
- The map node label (1.95): a genie_agent or dashboard takes the listing's title first, a path event's or citation's
  label only when the listing gives none (it was the other way round).
- **Consumers:** backend genie_one_eval_titles.py (new), genie_one_eval_results.py (question detail),
  genie_one_eval_live_ask.py (the stream and the stored-answer reader); genie_one_eval.map.graph (_named); Markdown's
  link text and Sources list, which take a source's name from the answer's citations.
Request: .harness/reports/2026-12-06-lead-walk-3.md (L3-36, L3-21); .harness/requests/lead/2026-12-06-chat-lead-ac-bracketed-source-names.md.


Request: .harness/requests/human/2026-12-06-lead-human-walk-3-calls.md (W3-1); .harness/reports/2026-12-06-prewalk-review-2.md (A24).

## package/diagnosis.yaml v1.18 (2026-12-06, lane Q26i, walk 3 W3-1)

Additive: `steps`, the miss path's six steps, each with its label, named as a stage: where on the path the answer
went wrong, never what went right. The labels are Understanding the question, Finding the sources, Routing,
Querying, Answering and Keeping track. A cause reads "<step label> · <category label>", for example "Finding the
sources · Conflicting definitions". This is the one label map: every screen that names a step reads these labels,
and none keeps its own. No step number, category, check or rule changes.

- **Consumers:** frontend `STEP_LABEL` (`frontend/src/lib/genie-one-eval-v2.ts`), held to this list by
  `genie-one-eval-diagnosis-contract.test.ts`; it is read by the question panel's "Where it went wrong", Fixes'
  cause line and its step filters.
- **Request:** the lead's Q26i brief (2026-12-06), walk 3 W3-1
  (`.harness/requests/human/2026-12-06-lead-human-walk-3-calls.md`).

## api/openapi.yaml v1.151 (2026-12-06, lane Q26i, pre-walk review 2 A24)

Additive: `ScopeErrorResponse.code` gains `warehouse_not_configured` and `user_token_missing`, both a 409 on
`POST /scopes/{scope_id}/resolve` (a new response there). `warehouse_not_configured` means this deployment names no
SQL warehouse for the evaluation's reads. `user_token_missing` means the request carries no signed-in user token,
so the Genie Agents and dashboards can't be read as the caller. In both cases nothing is read or stored. Before
this change, both failed as a 502 with an error class, and the screen showed "Couldn't resolve the scope." with no
cause.

- **Consumers:** backend `genie_one_eval_scopes.resolve_scope` and `models.ScopeErrorResponse`; frontend
  `SCOPE_ERROR_CODES` and `ROUTE_ERROR_CODES.resolveScope`, and the Choose step's resolve error.
- **Request:** the lead's Q26i brief (2026-12-06), pre-walk review 2 A24
  (`.harness/reports/2026-12-06-prewalk-review-2.md`).

## api/openapi.yaml v1.152 (2026-12-06, lane Q27j; BH-1 phase 1, the benchmark is the one home)
Additive. GET /benchmarks (listBenchmarks) is the one reader every screen lists benchmarks through:
- It also lists each imported question set (a .yaml file in the question_sets volume, read as GET /question-sets
  reads it) as a benchmark of source imported: benchmark_id "set_" + the first 12 hex of its ref's SHA-256, its file
  name, latest_version 1. A volume that can't be listed leaves them out (logged); the rest answer.
- Benchmark.source gains imported.
- Benchmark.origin, optional: generated, chat, upload or imported, as Home labels it.
- Benchmark.question_set_ref, optional: the ref its latest version runs as (POST /runs' question_set_ref); an old
  ?set=<ref> link resolves to the benchmark it names.
- Benchmark.kind, optional: an imported set's target or must_never_break; null otherwise.
- An imported set's latest_run is its newest run that isn't a retest, found by the ref it was started on
  (runs.question_set_ref, the volume path a YAML run keeps, uc 1.12), its headline the run's Answer accuracy.
- Benchmark.trend, optional (new schema BenchmarkTrendPoint: run_id, started_at, value): the series its Overview
  plots, oldest first, at most 12: its finished runs that aren't retests, answered as the same identity as its newest
  such run, each with the figure the Overview shows; read for the whole list in one runs read and one scorecard read.
- **Consumers:** backend genie_one_eval_benchmarks.py (list_benchmarks); the Home list, the benchmark page, the run's
  breadcrumb and the ?set= and ?scope= redirects, all through listBenchmarks.
Request: .harness/requests/human/2026-12-06-lead-human-benchmark-home.md (BH-1).

## uc/genie_one_eval.yaml v1.59 (2026-12-06, lane M24j; the human's Q25)
scopes: resolve writes no version. It updates resolved_assets_json and readiness_json of the scope's latest version in
place, so a stored version counts saves only (create, PUT, plan save), and a brand-new scope resolved is version 1.
Resolve only ever resolves the latest version; an older version keeps the resolution it holds and is never
re-resolved. Rows a resolve wrote before uc 1.59 stay as stored, never renumbered. version: never +1 on a resolve.
- **Consumers:** backend/services/genie_one_eval_scopes.py (resolve_scope); every reader of a scope version reads the
  version a save wrote (runs.scope_version, the plan and generate, readiness, Settings, the version picker, the
  Benchmark's "generated from scope version N").

## api/openapi.yaml v1.153 (2026-12-06, lane M24j; the human's Q25)
resolveScope: the resolution is stored on the latest version in place; no version is written, and the response's
version is that version. New 409 code generate_running, nothing read or stored, while a generate run of the scope is
queued or running (it reads that version's resolution).
- **Consumers:** backend/routers/genie_one_eval.py (resolve); the wizard's Choose step and Re-check.

## uc/genie_one_eval.yaml v1.59, continued (lane M24j follow-up; a stored version counts real saves of the definition)
scopes: a plan save writes no version either: it updates plan_json of the latest version in place, so only create and
PUT write a version. A resolve whose resolution differs from the stored one (an asset added or removed, or one's kind,
status, read_as or included_because changed) also sets the plan's needs_recheck in the same update; one that changes
nothing leaves plan_json as stored. Neither runs while a generate run of the scope is live. A plan replaced in place
is no longer stored: generate_runs and benchmarks keep its scope_version and plan_version, not its document. Rows a
plan save wrote before uc 1.59 stay as stored, never renumbered. version: +1 only on a PUT.
- **Consumers:** backend/services/genie_one_eval_scopes.py (save_plan, resolve_scope, start_generate).

## package/scope.yaml v1.36 (lane M24j follow-up)
plan gains optional needs_recheck (boolean; absent is false, and a plan without it is stored byte for byte as before):
set by a resolve that changed the resolution the plan was checked against; cleared only by a plan save. New rule
plan_needs_recheck: such a plan is never generated from until it's saved again.
- **Consumers:** genie_one_eval.contracts.scope.Plan; the backend's resolve, plan save and generate start.

## api/openapi.yaml v1.153, continued (lane M24j follow-up)
saveScopePlan: stored on the latest version in place, no version written; the response's scope_version is that
version; new 409 generate_running while a generate run is live. resolveScope: a changed resolution marks the saved
plan needs_recheck. Plan gains optional needs_recheck; GET /plan on such a plan gives the stored cells as saved when
the live forecast refuses. startGenerate: new 409 plan_needs_recheck. ScopeErrorResponse.code gains
plan_needs_recheck.
- **Consumers:** the Plan step (PlanGrid), Settings, the wizard's Run step.

## uc/genie_one_eval.yaml v1.59, continued (lane M24j follow-up 2)
generate_runs gains plan_json (STRING, nullable, appended by store/ddl.py ensure_tables): the plan the router started
the run from, as stored on the scopes row at start, written once. The one reader of the plan that made a benchmark
version: the estimate by plan_version and a restart of a plan_version that's no longer the scope's draft read the
newest copy of that scope and plan_version, never the scopes row by number; the generate entry point reads its plan
from its own row's copy. Null on rows before uc 1.59 and on a curated save's hold: read from the scopes row by
plan_version as before; when that's gone, not recorded, never guessed.
- **Consumers:** store/ddl.py GENERATE_RUNS; backend/services/genie_one_eval_scopes.py (start_generate, get_estimate);
  genie_one_eval.jobs.generate_entry (the plan phase).

## api/openapi.yaml v1.153, continued (lane M24j follow-up 2)
getScopeEstimate: plan_version N reads the plan a generate run recorded for N first, then the scope's stored plans;
404 when neither holds N (a benchmark whose plan wasn't recorded). startGenerate: a plan_version other than the
scope's draft starts from that recorded copy.
- **Consumers:** Settings' Repeats line ("This benchmark's plan wasn't recorded." on that 404), Run benchmark, the Run step.
Request: .harness/requests/human/2026-12-06-lead-human-permissions-and-approvals.md (Q25).

## api/openapi.yaml v1.154 (2026-12-06, lane Q26j, ADR-116)

Additive, optional: `InventoryLine.scope` (in, out, unknown), `InventoryLine.readable` (yes, hidden, denied,
unknown) and `InventoryLine.observed_by` (citation, sql, handoff, tool_call, none). An observed read or agent line
carries `scope` from the grade's `scope_match` evidence, so the view and the cause read the same thing. The
inventory builder moves into the engine (`genie_one_eval/inventory.py`) as the one builder, and the backend uses it.
Each field is null from an earlier backend.

- **Consumers:** engine `genie_one_eval.inventory`; backend `genie_one_eval_inventory` (now a thin wrapper) and
  `models.InventoryLine`; frontend `InventoryView` (types only for now).
- **Request:** the lead's Q26j brief (2026-12-06); ADR-116 section 2 and the human's answer Q4.

## package/diagnosis.yaml v1.19 (2026-12-06, lane Q26j, ADR-116)

Additive. ADR-116 option C (CF-1).
- A new check, `scope_match` (exact, step 3, `makes_miss: false`). It fails with reason `out_of_scope_agent` or
  `out_of_scope_source` when the answer used a Genie Agent, or a table, view or metric view, outside the run's scope.
- A new optional key, `places_when_missed`. A fail still names the cause on a question another check already
  made a miss; alone it is a finding.
- Two new categories: `out_of_scope_agent` (step 3, routing, ahead of `wrong_agent`) and `out_of_scope_source`
  (step 2, context, last in step 2's order).
- The 1.17 guard widens to a `scope_match` fail. A `scope_match` fail also stands for the unplaced step-2
  citation and consistency holds it explains.
- `ref_kinds` gains `view` and `dashboard`, and `view` maps to the `comments` sublayer.
- **Consumers:** engine `scorers/scope_match.py`, `attribution/rules.py`, `contracts/diagnosis.py`; backend and
  frontend category labels.
- **Request:** the lead's Q26j brief; ADR-116 sections 6 and 9, the human's answer Q1.

## package/recommendation.yaml v1.10 (2026-12-06, lane Q26j, ADR-116)

- `out_of_scope_agent` and `out_of_scope_source` propose nothing without an `asset_ref`.
  - On a domain, each takes the domain lever's `assign_domain` note.
  - `out_of_scope_agent` on an agent takes Auto-Optimize seeds.
  - `out_of_scope_source` on a table, view or metric view takes the comment lever.
- A fix whose target is a domain goes to the domain's Business owner (`business_owner_ids`), else its Technical
  owner (`technical_owner_ids`), per PP-1.
- With neither owner set, `owner_ref` is `platform_admin:no_domain_owner`. With the Domains API unreadable, it is
  `platform_admin:domain_owners_unreadable`. The words name MANAGE DOMAIN as the privilege that curates the domain,
  and the owner is never guessed.
- Two new owner fallback reasons: `no_domain_owner`, `domain_owners_unreadable`.
- **Consumers:** engine `recommend/owners.py` (a new Domains reader), `recommend/levers`, `recommend/__init__.py`;
  frontend `OWNER_FALLBACK_TEXT`.
- **Request:** the lead's Q26j brief; ADR-116 section 11 Q3 and the human's PP-1.

## package/seeded_defects.yaml v1.1 (2026-12-06, lane Q26j, ADR-116)

Additive. Two seeds, `out_of_scope_agent` (asset domain, lever domain) and `out_of_scope_source` (asset table,
lever comment). Both use check `scope_match`, owner_role `domain_curator`, tier exact, and are `offline_only`. They
are walk 3 L3-15's shape: the scope names the cause of a question already missed.

- **Consumers:** `packages/genie-one-eval/tests/unit/seeded_defects.py`.
- **Request:** the lead's Q26j brief; ADR-116 section 9 ("the new L3-15 plant").
Request: .harness/decisions/ADR-116.md (Accepted); .harness/requests/human/2026-12-06-lead-human-permissions-and-approvals.md (PP-1).

## api/openapi.yaml v1.155 (2026-12-06, lane Q27k; dev's recheck of api 1.152)
Descriptions only. listBenchmarks: a file Chat's save wrote before ADR-112 (api 1.86's save: one file named by the
draft and its revision, draft-<draft_id>-r<revision>.yaml) is a saved version of the authored benchmark its draft was
saved into (the draft's recorded benchmark_id), listed with that benchmark and never on its own. A file whose draft
names no listed benchmark is listed as source imported, origin chat, named "Saved from Chat" with the file's date,
never its file name. Benchmark.latest_run: an authored benchmark's is its newest run that isn't a retest over every
one of its versions (each version's dataset and those files), and its trend reads the same runs; its earlier_run keeps
its meaning, set whenever its latest version hasn't run, latest_run set or not (walk 3's L3-56 line stays). Benchmark.origin:
chat for such an unowned file.
- **Consumers:** backend genie_one_eval_benchmarks.py (list_benchmarks), genie_one_eval_drafts.py (draft_targets), the
  router's listBenchmarks; Home's list and the benchmark page, through the reader.
Request: .harness/requests/human/2026-12-06-lead-human-benchmark-home.md (BH-1), the lead's dev recheck.

## api/openapi.yaml v1.156 (2026-12-06, lane Q26k, OC-5 and ADR-117)

OC-5 and ADR-117 (the human's PP-1, Q2 to Q4).
- **`GET /owners` (`listScopeOwnerEntries`, x-auth obo)** gains optional `domains` and `domains_unreadable`.
  - `domains` is the Domains list (`GET /api/2.0/domains`) read with the caller's own token. Each entry is a new
    `OwnerDomain`: domain_id, tag_key, name, `business_owners` and `technical_owners`, and `catalog_explorer_url`.
    Each owner is a new `DomainOwnerName` {id, name}; name is null when the caller's directory read can't name the
    ID ("an owner the app can't name").
  - `domains_unreadable` is no_user_token, refused or null.
  - `entries` are retired. They are listed once so an admin can set them in Catalog Explorer, and none grants.
- **`POST /owners` (`addScopeOwnerEntry`) and `POST /owners/{entry_id}/end` (`endScopeOwnerEntry`) are removed**,
  with `OwnerEntryAddRequest`. A domain's owners are changed in Catalog Explorer, so OC-5's sign-in change for these
  two routes is moot.
- **`OwnerSource`** drops source 3 (`owner_setting`) and its reason `setting_unreadable`.
- **`ScopeDomain`** gains optional `business_owner_ids` and `technical_owner_ids`, which resolve records as the
  resolving person saw them (package/scope.yaml 1.37).
- **Consumers:**
  - backend `genie_one_eval_owner_entries` (the caller's Domains read and directory names), the routes and models;
  - engine `scope_ownership` (the union without source 3);
  - frontend `OwnersSection` (read-only, with Catalog Explorer links) and Fixes (a domain fix's current owners, live).
- **Request:** the lead's Q26k brief (2026-12-06);
  `.harness/requests/human/2026-12-06-lead-human-adr-117-and-acs.md`.

## package/scope.yaml v1.37 (2026-12-06, lane Q26k, OC-5 and ADR-117)

Additive, optional: `resolution.domain_owners`. Each entry is {tag_key, business_owner_ids, technical_owner_ids},
read at resolve from the resolving person's Domains list (`GET /api/2.0/domains`) and matched by tag key. It is
stored with the resolution and, like `curated`, never served by the API. It is absent when that list couldn't be
read, or when the version was resolved before this change. The grade job's fix recipient reads it (ADR-117 Q1).

Where the fields live: the lead's brief named the definition's domain entry. The first draft of this contract
(`7be827280`) put them there; the next commit moves them into the resolution. uc 1.59 (the human's Q25) updates only
the derived columns in place and never the definition, and these fields are derived at resolve.

The api change above no longer touches `ScopeDomain`: its owner fields were dropped from the api contract with this
move.

- **Consumers:** backend `resolve_scope`; engine `contracts/scope.py`, and `pipeline._scope_domains` with
  `recommend/owners.StoredDomainOwners`.
- **Request:** the lead's Q26k brief; ADR-117 section 8, Q1.

## uc/genie_one_eval.yaml v1.60 (2026-12-06, lane Q26k, OC-5 and ADR-117)

Comments only, no DDL. `scope_owner_entries` is retired: nothing writes it, and it grants nothing. `GET /owners`
reads it once so an admin can set the entries in Catalog Explorer. The table is kept, never dropped.

- **Consumers:** backend `genie_one_eval_owner_entries`, `genie_one_eval_scope_owners`.
- **Request:** the lead's Q26k brief; ADR-117 section 8, Q3 and Q4.

Request: .harness/requests/human/2026-12-06-lead-human-adr-117-and-acs.md (ADR-117, OC-5).

## package/question_set.yaml v1.31 (2026-12-06, lane B28m; request ad, walk 4 W4-3)
A draft keeps an expected source only when it has a lasting identity a later run can match. accept_answer (and
add_conversation's turns) keep a citation only when its kind is an expected source's, names a source and is stable
(rules/citations.py UNSTABLE_CITATION_KINDS), and it carries a ref: a cited knowledge snippet (its ref is the answer's
own source anchor) and a source with no ref are dropped and named in dropped_citations. New draft.edits.lasting_sources:
an add or edit naming a snippet is refused (422 naming edits[i].expected_sources[j].kind, or the persona's), a CSV row
naming one is refused alone; a draft already holding one is never changed silently: its read leaves it out and names
it, the next edit or CSV import drops it from the stored draft and names it, a save writes the version without it and
names it. A question set file or saved version holding a snippet still loads and matches as 1.29 says.
- **Consumers:** backend genie_one_eval_drafts.py (_accepted, _apply, read/create/edit/import/save); Chat's card
  (chat-3ap) words the dropped citations; the Screens drawer offers no snippet.

## api/openapi.yaml v1.157 (2026-12-06, lane B28m; request ad, walk 4 W4-3)
DroppedCitation: also a citation with no lasting identity (a knowledge snippet, or a source with no ref: ref empty),
and a source a draft still held with none, named once by the read, edit, CSV import or save that leaves it out.
Draft, SavedVersion and DraftCsvResult gain optional dropped_citations (empty when none); DraftEditResult's carries
the held ones its edit dropped too.
- **Consumers:** the drafts routes (read, create, edit, CSV, save) through backend/models.py; frontend types mirror.
Request: .harness/requests/human/2026-12-06-lead-human-walk-4.md (W4-3); .harness/requests/lead/2026-12-06-chat-lead-ad-snippet-not-kept.md.

## api/openapi.yaml v1.158 (2026-12-06, lane B28o; ADR-118, ID-2, ID-3, ID-4)
Additive: the asking group at start, the picker's named-group check, the Act-as Setup rows, a run's asking runs, and
two start refusal codes. Nothing removed or retyped; pins hold at 1.
- New route `GET /api/genie-one-eval/groups/check?name=` (operationId checkGroup, x-auth obo, 200 GroupCheck, 403, 404,
  422, 502): the picker's named-group check, as the caller. The person's Act-as is read from the group's rule set
  with the person's own token; a refused read (scope or permission) fails closed to membership only, read from the
  person's identity, so an Assume-only group is not_eligible with the reason in words. The app's Act-as is confirmed
  at submit. `waiting_for_manager` is derived from the live check, never stored. Admins, users, account users and
  workspace-local groups are not_eligible.
- New schemas: GroupCheck; ManagerRequest (the ready request for the group's manager: to, subject, what, why,
  permissions_url, app_name, person_name, one_command; text only, nothing is sent); ActAsRow (two rows per group in
  use; fix is manager_request); AskingRun (group_name, group_id, asking_run_id, run_page_url, status, error,
  submitted_at).
- `StartRunRequest.asking_group` (optional string, 1 to 256 characters): the account group the run asks as, by
  display name. Absent: the scope's last-used asking group, else the shared default role (G1E_DEFAULT_ASK_GROUP) for a
  workspace admin or a named curator, else 409 `no_asking_group`. A scope's personas add asking groups, each checked
  the same way. No base ask as the app's service principal.
- GenieOneEvalConfig gains `act_as` (ActAsRow[], default []). RunDetail gains `asking_runs` (AskingRun[], default []).
- MissingGrantsError gains `act_as` (ActAsRow[], default []) and the codes `act_as_missing` (the app or the person
  can't act as a group the run asks as) and `no_asking_group` (missing_grants []; detail says why and the fix).
Request: .harness/decisions/ADR-118.md; ID-2, ID-3, ID-4 (`.harness/requests/human/2026-12-06-lead-human-adr-118-check-in.md`).

## uc/genie_one_eval.yaml v1.61 (2026-12-06, lane B28o; ADR-118)
Comments only: runs.config_json gains asking_runs, a list written by the ask task (the app's service principal) on a
run that asks as a group: one entry per asking run, {group_name, group_id, asking_run_id, run_page_url, status, error,
submitted_at}. group_id is the value Genie One's aid takes. The asking run never writes a table. No table or column
changes; pins hold at 1. No act_as_grants table: the app writes no grant in this build (ID-3), so there is nothing
to log.
Request: .harness/decisions/ADR-118.md; ID-3, ID-4.

## api/openapi.yaml v1.159 (2026-12-06, lane Q27l; CM-1 and CM-5, the human's 2026-12-06 decision)
Additive. New schema MapLayer, a string enum in the one fixed layer order of every map, top to bottom: domain,
sub_domain, page, genie_agent, dashboard, metric_view, table, view, skill, mcp_server. Its bands (the rows a map
draws) are genie_agent with dashboard, table with view, and skill with mcp_server. Compare (the question panel's
third view) and the estate map (scope=estate) use it; the frontend reads it from one module. No field is added to an
existing schema. getRunMap, scope estate: the estate map is drawn in MapLayer order (the frontend places the nodes),
and the Coverage tab's "the expected sources missed most" is read from the same reply: a source's misses are the
questions whose missing_ids hold its node ID, a held_out question is not counted, and missing definitions and
ungrouped assets are not sources in that table. No new route: the reply already holds every question's missing_ids.
Consumers: the frontend's pathmap (map-layers.ts, the estate map, Compare, the Coverage table). Pins hold at 1.
Request: `.harness/requests/human/2026-12-06-lead-human-compare-and-checks.md` (CM-1, CM-5).

## api/openapi.yaml v1.160 (2026-12-06, lane Q26l; CM-3)
DraftSource and SourceItem kinds gain mcp_server and skill (question_set 1.32: an expected MCP server or skill,
matched by the observation's tool calls, never by a citation). InventoryLine.asset_kind gains mcp_server and skill
(tool lines). InventoryRow: a tool line is graded by citation_match; not_checked with reason tool_calls_unobserved or
skill_unobserved while its calls aren't read, or for a skill. Additive. Request: CM-3
(`.harness/requests/human/2026-12-06-lead-human-compare-and-checks.md`).

## package/question_set.yaml v1.32 (2026-12-06, lane Q26l; CM-3)
expected_sources (and a persona's and a turn's) gain kinds mcp_server and skill. Each is matched by the observation's
tool calls (service for mcp_server), never by a citation; not_evaluable while the calls aren't read
(tool_calls_unobserved) or for a skill (skill_unobserved), never a fail. expected_tools (1.20) is unchanged. Additive.
Request: CM-3.

## package/benchmark.yaml v1.48 (2026-12-06, lane Q26l; CM-3)
A correction's expected_sources may name kind mcp_server or skill (question_set 1.32). Additive. Request: CM-3.

## package/mlflow_conventions.yaml v1.46 (2026-12-06, lane M24k; MX-1 G1, G3, G4)
experiment.path and one_per name the benchmark, not the YAML's scope (MX-1 G1, G4). experiment.path is
<experiment_folder>/<key>, and experiment.key says what <key> is per origin: a generated benchmark's is its scope key
<s> (unchanged, so its experiment is unchanged); an authored benchmark's is its benchmarks.benchmark_id; an imported
question set's is set_ plus the first 12 hex of the SHA-256 of its ref (the BH-1 reader's benchmark_id, listBenchmarks
1.152); a legacy Chat file draft-<draft_id>-r<revision>.yaml whose draft's recorded benchmark is a listed authored
benchmark takes that benchmark's key (listBenchmarks 1.155); a dataset-set run's is dataset_scope. The YAML's scope no
longer names an experiment. Chat's asks outside any benchmark use the reserved key chat.asks (MX-1 G3); no benchmark
key can take it. Earlier experiments are not moved or renamed; a run reads the experiment it recorded.
datasets.experiment_link (MX-1 G1): an imported set's version dataset is associated with the set's own experiment when
it isn't already (genai.datasets.add_dataset_to_experiments); no record is written, merged or deleted.
Consumers: the engine (prepare's experiment step), the backend's benchmark reader (the set_ key), the backend's
run start (the legacy draft's key). No api, uc or job parameter changes.
Request: MX-1 (lead, 2026-12-06).

## package/observation.yaml v1.30 (2026-12-06, lane UT-1, WI-M3-26, the unified trace table)
Additive, every new field optional and nullable, schema_version stays 1. `trace` (object, null when G1E_TRACE_TABLE is empty):
join_status pending | joined | not_evaluable, reason, and the trace's turn record (root status, channel, response ID and whether it
matches the ask's, requester corroboration only (ADR-118), error code, citation count, duration), tool_calls (MCP server or tool, kind
mcp_server | tool | skill, status, order, duration, established, agrees_with_audit, at), sql_attempts (status, order, the matched query
item), handoffs (status, order, duration, agent and question match), disagreements (audit_only, status_differs, trace_only) and
payload_truncated (the 180 KiB attribute cap, or the 128 tool spans per turn cap). Every entry has source trace. `genie_one_tool_calls`
entries gain `order` and `trace` (set only when a trace span matched an audit-established call; the trace never adds an entry). Path
reasons, an open list: trace_turn_ambiguous, trace_span_unrecognised, trace_payload_truncated, genie_one_tool_call_trace_only,
trace_audit_disagree, trace_turn_not_in_table (absent past the hour the docs allow for delivery: the table has no managed retention, so
an old turn reads as not in the table any more, never as a miss). Amended in the same lane: `tool_calls[].at`, for the path's time
order. Observation 1.9 holds: only an audit row establishes a call; right_tool reads genie_one_tool_calls only, so no score changes.
Request: requests/human/2026-12-06-lead-human-compare-and-checks.md (UT-1); reports/2026-12-06-ut1-feature-draft.md.

## api/openapi.yaml v1.161 (2026-12-06, lane UT-1, WI-M3-26)
Additive: x-grant-ids gains app_sp.trace_table.select (the unified trace table named by G1E_TRACE_TABLE; x-milestone M2; grant_sql is
the GRANT for the owner of the object (a filtered view by default: USE CATALOG, USE SCHEMA and SELECT ON VIEW for the app service principal);
x-probe SELECT 1 ... LIMIT 0 as the app service principal). GrantStatus gains not_configured (the optional setting is empty or its
placeholder unpatched; nothing is probed; never missing, never blocks Start). Pins hold.
Request: requests/human/2026-12-06-lead-human-compare-and-checks.md (UT-1); reports/2026-12-06-ut1-feature-draft.md.

## package/mlflow_conventions.yaml v1.47 (2026-12-06, lane M24l; MX-1 G2, option A)
experiment.key.draft and experiment.key.asks (MX-1 G2, option A): a draft's experiment key is fixed when the draft is
created, in the new Lakebase column genie.question_set_drafts.experiment_key (ensure_table adds it additively; no api
reply carries it). A draft opened from a benchmark takes that benchmark's key. Any other draft takes the authored-benchmark
name rule's key (key_of(name), or chat_draft; when taken, cut to 55 characters, _, and the draft's first 8 hex
characters), checked against scopes, benchmarks, reserved keys and the other drafts' keys (the draft itself excepted).
Its first save makes the benchmark under that key. A retarget before the first save moves the key for later asks only.
A Chat ask with a draft uses the draft's key; a Chat ask with no draft (draft_id absent) uses chat.asks. A draft from
before the column takes its key at its first ask. A draft's runs and verdicts follow its benchmark's experiment.
experiment.key.ask_record: a Chat interactive run's config_json.experiment_keys maps each asked question_id to the
experiment key it was asked under; a missing trace is re-read from that experiment; no entry reads chat.asks.
Consumers: backend drafts (create, save, retarget, ensure_table), live ask (per-ask key, recover), router live ask.
Request: MX-1 G2, option A (the lead, 2026-12-06).

## package/recommendation.yaml v1.11 (2026-12-06, lane J1; JR-1 P0-3, P2-1)
recommendation 1.11 (lane J1, JR-1 P0-3, ADR-116 A.1): auto_optimize_seeds carries the question's shape, never its
text or reference SQL. A seed is {"shapes": [...]}: pattern_id (when stored), route_kind, measure, group_by, time_grain,
assets (kind and ref), filters (dimension and op, never values). Built from a generated item's stored golden_route; a
curated question has no stored shape, so its seed is the template's question-ID form (open: see below).
levers.auto_optimize_seeds destination: benchmark_owner -> agent_author (new gated destination, drafted never).
benchmark_owner owner_roles: [question_set_author, agent_author] -> [question_set_author]; it now holds benchmark_fix only.
The R1 routing check no longer covers wrong_agent or wrong_query_in_agent (not benchmark content).
gate.precision (JR-1 P2-1): (a) a label word right before a number of at most two digits ("Step 1", "row 3", "#2") names a
label, not a value; (b) a bare four-digit year (1900 to 2100) is a corpus value only as an expected fact's own value
(benchmark_corpus.fact_numbers); (c) a magnitude word (K, thousand, M, million, B, billion) reads the full value, and a
corpus number of at least 1000 also matches its rounding to two or three significant figures; the digits as written
stay compared exactly (fail closed).
benchmark_corpus.fact_numbers: the fact_value numbers kept as their own set, for rule (b).
Request: JR-1 (`.harness/reports/2026-12-06-jr1-judging-and-fixes-review.md`).

## package/diagnosis.yaml v1.20 (2026-12-06, lane J1; JR-1 P1-5, P2-6)
diagnosis 1.20 (lane J1, JR-1 P1-5): rows_match gains the not_evaluable reason value_overflow. A cell whose decimal value
can't be written at its scale in the row check's arithmetic (80 digits; wider than any DECIMAL(38, s) at its scale)
makes the item not evaluable; the check is not_evaluable value_overflow when every item is so, with the item ID in the
evidence. The row check never raises and writes no fail for it. A result hashed at ask time with such a cell carries
an empty rows_hash.
diagnosis 1.20 (lane J1, JR-1 P2-6): scope_match's domain is the scope's domain tag key that sorts first by code point,
not the first one the evidence lists.
Request: JR-1 (`.harness/reports/2026-12-06-jr1-judging-and-fixes-review.md`).

## package/mlflow_conventions.yaml v1.48 (2026-12-06, lane J1; JR-1 P2-2, P1-6)
mlflow_conventions 1.48 (lane J1, JR-1 P2-2): judges.build gains inference_params {temperature: 0.0, timeout: 60}
(the call's TIMEOUT_S). A grade judge is made at temperature 0 with a bounded call. Registered judges (judges.register)
keep no inference parameters, as before.
Also (JR-1 P1-6, commit 766aade4b): the judges' prompt versions move to context_sufficiency@3, groundedness@3,
correctness@4 and reference_wrong@4, and judges.correctness's prompt becomes correctness@4. Each frame sits before
{{ inputs }}; answer, sources and result_rows are wrapped in their tags, escaped, as untrusted data. The registry
copies register at prepare, and calibration reopens for the four judges.
Request: JR-1 (`.harness/reports/2026-12-06-jr1-judging-and-fixes-review.md`).

## api/openapi.yaml v1.162 (2026-12-06, lane H1c; ADR-118 "Removed", ID-4, ID-5, ID-6, decision 5)
Removed (breaking for the removed shapes; nothing else in the API depends on them):
- The eval_sp mode: its grant rows (`eval_sp.persona_data.select`, `eval_sp.genie_agents.can_view`,
  `eval_sp.trace_tables.read_write`) and `app_sp.eval_secret_scope.read` leave `info.x-grant-ids`, so GET /config lists
  no secret or evaluation-principal row.
- `no_eval_secret_scope` leaves `NotUsedCheck.why`.
- GET /config's `evaluation_identity` and the `EvaluationIdentity` schema, and `ScopeAccess.evaluation_identity` (the
  second reference to it, on the scope access read).
- The persona setup's `eval_identity_name` (api 1.80).
- `run_as` drops `eval_sp`: the pattern is `^(app_sp|persona:[a-z0-9][a-z0-9_-]{0,63})$`. A generate ask runs as the
  scope's asking group (ID-5 item 2).
- `GrantStatus.identity` drops `eval_sp` and gains `asking_group`. `not_yet_observed` is kept, reworded for the asking
  group. No grant row in this build uses `asking_group`; the asking group's Act-as is `ActAsRow`.
- The `GrantStatus.principal` and the `not_yet_observed` descriptions, `GrantStatus.status` and `ScopeAccess.identity`
  are reworded from the evaluation identity to the asking group.
Additive:
- New route `GET /api/genie-one-eval/asking-group?question_set_ref=` (operationId `getAskingGroupChoice`, x-auth obo):
  the asking group a run would ask as if it started now, the same choice `POST /runs` makes when it names none (the
  scope's last-used asking group, else the shared default role `G1E_DEFAULT_ASK_GROUP` for an admin or a named curator).
  Answers 200 with `AskingGroupChoice`, or 200 with null when there is none (the start would refuse with 409
  `no_asking_group`). Nothing is started or written.
- New schemas: `AskingGroupChoice` (name, group_id, source: last_used | default_role) and `AskingGroupRef` (name,
  group_id).
- `ScopeAccess.asking_group` (AskingGroupRef, optional): the scope's last-used asking group, which `ScopeAccess.identity`
  names.
- `ScopeAccess.identity` is re-based on the scope's last-used asking group: observed (the newest finished run that asked
  as it recorded its group), not_yet_observed, or unknown (the scope has no asking group yet, or none can be read).
- `RunSummary.eval_identity` gains `group` (`app` and `eval_sp` stay, for history). `eval_principal` for a group run is
  the group's ID.
- `GroupCheck.status` `not_eligible` gains the fail-closed case: a group the person can only assume (Assume-only), when
  the rule set can't be read with their own token and they're not a member; the reason is in words in the frontend.
- The retest's description: it asks as its before run's asking group.
Why: ADR-118 "Removed", "The asking group at start", "Viewing the run in Genie One"; ID-4 item 1 and 2; ID-5 items 2,
4, 6, 7; the check-in ID-3.
Consumers: backend/models.py (the mirror), backend/services/genie_one_eval_*.py (the removal and the route, lane H1c
steps 2 and 4), frontend/src/types/index.ts, frontend/src/lib/api.ts (the route client, step 4), the contract tests
under tests/contract/g1e.

Additive and text only; version values unchanged.
- `RunSummary.eval_identity` enum gains `person`: a Chat run, asked as the signed-in person. Its principal is
  `eval_principal` and its display name `eval_principal_name` (both in `config_json`). Chat runs no longer write the
  principal as the kind.
- `ScopeAccess.identity` text is rewritten to decision 5: the asking group's effective reads come by group name, before
  any run (Unity Catalog's effective permissions, read as the app's service principal); `observed` when a finished run
  as that group has confirmed them; `not_yet_observed` when they're read but not yet confirmed; `unknown` when the scope
  has no asking group yet or the read was refused, reading "unknown until a run", never ok. The group's ID is the
  principal key of the snapshot (`eval_identity_snapshots`) and appears only in `asking_group` and `grant_sql`.
- Why: ADR-118 decision 5 (ScopeAccess) and ID-6 (Chat runs are `person`).
- Consumers: `backend/models.py` (`RunSummary.eval_identity` Literal), `backend/services/genie_one_eval_live_ask.py`
  (the Chat run writer), `backend/services/genie_one_eval_results.py` (`_IDENTITY_KINDS`), `frontend/src/types/index.ts`
  (step 3's commit).

## uc/genie_one_eval.yaml v1.62 (2026-12-06, lane H1c; ADR-118 ID-5 items 4, 8; comments only)
Comments only. No table or column changes; pins hold at 1.
- `runs.eval_identity` holds the kind a run asked as: `group` (new runs), `app` (before asking groups) or `eval_sp`
  (the old evaluation principal; history). The `eval_sp` mode is removed, so new runs never write `eval_sp` or
  `config_json.eval_secret_scope`; both columns stay as history.
- For a group run, `runs.eval_principal` and `runs.eval_principal_name` hold the chosen asking group's ID and name
  (the ID is the value Genie One's aid takes).
Why: ADR-118 "Removed"; ID-5 items 4 and 8.
Request: .harness/decisions/ADR-118.md; ID-4, ID-5 (`.harness/requests/human/2026-12-06-lead-human-adr-118-check-in.md`).

## api/openapi.yaml v1.163 (2026-12-07, lane H1d; ADR-119)
Additive; version values unchanged in the file until the lead numbers it.
- New route POST /api/genie-one-eval/scopes/{scope_id}/access/grants/run (operationId runScopeGrantsAsMe, x-auth obo).
  It runs the scope's generated GRANT statements as the caller, each on its own, through the app's SQL warehouse with
  the caller's own token (the Statement Execution API under the sql scope). The body names statements by ID only
  (GrantRunRequest.statement_ids, 1 to 200). The server re-generates the access statements and runs only those it
  generated for this scope. An ID it didn't generate is refused with 422 statement_not_generated, and nothing runs.
  Only GRANT on a catalog, schema or table (USE CATALOG, USE SCHEMA, SELECT); never REVOKE, DENY or ownership. The app's
  service principal never grants (ADR-052). 404 when GenieOneEvalConfig.run_grants_as_me is off (the ship guard).
  409 scope_not_resolved, warehouse_not_configured or user_token_missing: nothing runs.
- New schemas: GrantStatement (id, asset_ref, privilege, securable_type, securable, grantee, sql), GrantRunRequest
  (statement_ids), GrantStatementResult (statement_id, status done | refused | failed, reason in words, ask_owner for a
  refusal), GrantRunResult (scope_id, scope_version, run_id, run_at, logged, results in request order, and access: the
  ScopeAccess read after the run).
- AssetAccess.grant_statements (array of GrantStatement, default []): the same statements as grant_sql, in its order,
  each with its ID. grant_sql is unchanged, so Copy keeps working.
- GenieOneEvalConfig.run_grants_as_me (boolean, default false): the ship guard. True when the app setting
  G1E_RUN_GRANTS_AS_ME is on. Off until the lead confirms the action once inside the deployed app (SPK-119's caveat).
- ScopeErrorResponse codes gain statement_not_generated.
Why: ADR-119 decisions 1 to 7 (GA-1, approved by the human 2026-12-06); SPK-119 (.harness/human/ux/spikes/spk-119-result.md).
Consumers: backend/models.py (the mirror), backend/routers/genie_one_eval.py and backend/services/genie_one_eval_scopes.py
and genie_one_eval_grant_runs.py (lane H1d step 2), frontend/src/types/index.ts and frontend/src/lib/api.ts (step 3),
the contract tests under tests/contract/g1e.

## uc/genie_one_eval.yaml v1.63 (2026-12-07, lane H1d; ADR-119)
Additive: one new table, grant_runs. No existing table or column changes; pins hold at 1.
- grant_runs (primary key grant_run_id): one row per run of a scope's generated GRANT statements as the person who ran
  them. Columns: grant_run_id (UUID), run_by (the caller, from the forwarded user header), run_at (UTC), scope_id,
  scope_version (INT), statements_json (the generated statements that were run, in request order: id, asset_ref,
  privilege, securable_type, securable, grantee, sql), results_json (each statement's own result: statement_id,
  status done | refused | failed, reason, ask_owner).
- Written only by the app's service principal, after each run; append-only. The app bootstraps it before its first
  write (CREATE TABLE IF NOT EXISTS with these columns, never an ALTER or DROP), as fix_applications is. No token, no
  row data and no warehouse result is written.
Why: ADR-119 decision 6 (the log of each run: who, when, which scope, the statements, each result).
Consumers: backend/services/genie_one_eval_grant_runs.py (the bootstrap and the insert, lane H1d step 2). The Table
definition lives in the app's service module, since packages/genie-one-eval is not this lane's to change; the engine's
ddl.py (its ensure_tables) does not own this table.

## package/diagnosis.yaml v1.21 (2026-12-06, lane J2)
The walk's precedence (JR-2 item 1, the human's decision taken by the lead): a placed rows_match finding (exact,
wrong_query_in_agent, step 4) is the primary cause over a placed uncalibrated AI finding at any step, so a wrong answer
that also mismatches its rows is the exact cause and an uncalibrated vague_context (step 2) is secondary. No other
exact check takes this precedence (wrong agent and missing facts keep the step order). An unplaced exact fail (a
holder) ahead of the rows_match finding still holds the walk. The step order itself, and every category, owner and
asset, is unchanged. Comment text updated. Request: JR-2 item 1; review JR-1 P1-2.

## package/seeded_defects.yaml v1.2 (2026-12-06, lane J2)
The vague_context seed under diagnosis 1.21 (JR-2 item 1). An uncalibrated vague_context finding is secondary to an
exact cause when the answer's rows also differ, so the seed is caught as vague_context on a rows-match replay only.
The offline replay is re-cut to that shape. Fields, tier and twin unchanged. Request: JR-2 item 1.

## package/mlflow_conventions.yaml v1.49 (2026-12-06, lane J2)
The judges' untrusted inputs, closed (JR-1 P1-6's open part). context_sufficiency@4 fences its cited context (<context>)
and its result rows (<result_rows>); reference_wrong@5 fences its answer (<answer>), its cited sources (<cited_sources>)
and its row-match result (<row_match>). Each frame names the tags its judge sends. groundedness@3 and correctness@4 are
unchanged. Calibration reopens for context_sufficiency and reference_wrong. Request: JR-1 P1-6, lane J2.

## package/diagnosis.yaml v1.22 (2026-12-07, lane J2)
A repeatability cause (RT-1, the human's ruling 2026-12-06): ambiguous_repeatable, step 4, for a question whose repeats
disagree on the rows with nothing changed. It replaces wrong_query_in_agent on that failing repeat, so repeat noise is
never read as an agent's wrong query. No lever yet: no recommendation.

## package/diagnosis.yaml v1.23 (2026-12-07, lane J2)
ambiguous_repeatable's owner_role is agent_author (FX-1 answer 2), not question_set_author. Its fix is ADR-120's
repeatability row (lane FX-1); no lever until then.

## uc/genie_one_eval.yaml v1.64 (2026-12-07, lane J2; after H1d's 1.63)
RT-1 (the human's ruling 2026-12-06): verifications.detail_json holds the verdict's control, held-out, Inferred and
repeatability parts. verifications.result's regressed is the state Worse. The expectations of a generated question
carry key_strength and holdout when set. A retest asks its control and held-out companions as target rows.

## package/seeded_defects.yaml v1.3 (2026-12-07, lane J2)
ambiguous_repeatable is deferred (named in `deferred`, with its reason): the offline runner asks each question once, so
repeat disagreement has no seed.

## package/fix_catalogue.yaml v1.0 (2026-12-07, lanes FX-1 and FX-2; ADR-120; a new contract)
New: the fix catalogue, one contract for the path from a cause to its fix. One row per fix kind, in CM-1's layer order
(layer, sublayer, cause, ref kind, lever, action, owner role and privilege, applier, firewall destination, status built
or designed), the levers table, and the Python mirror `genie_one_eval/contracts/fix_catalogue.py`.
`contracts/recommendation.py`'s `LEVER_DESTINATION` and `LEVER_OWNER_ROLE` read the built levers from it. A test holds
the catalogue, its mirror and recommendation.yaml's levers equal. Built: 17 rows and 9 levers, with the revoke lever
`access_removal` and row `access.revoke_too_much`, `gso_handoff` with `agent.update_instructions`, and
`repeatability_note` with `repeatability.note`. Designed: 17 rows and 5 levers, which carry no code. Request: ADR-120;
FX-1 and FX-2 (`.harness/requests/human/2026-12-06-lead-human-autonomy.md`).

## package/diagnosis.yaml v1.24 (2026-12-07, lane FX-1; ADR-120 step 2)
Additive: the category `too_much_access` (layer access, step 2, owner source_owner). It is placed by persona_outcome's
access_leak, the one persona row a cause reads, after hidden_from_identity in step 2's order. Its asset_ref is the first
table or metric view the persona's answer cited; with none, there is no fix. This amends AC-WI-M3-23.2: an access leak
is still never a CONTEXT diagnosis, but it now places the access-layer cause. The check row persona_outcome is step 2,
exact. Request: ADR-120 section 2.2, FX-1 answer 3.

## package/seeded_defects.yaml v1.4 (2026-12-07, lane FX-1; ADR-120 step 2)
Additive: one seed for too_much_access (check persona_outcome, owner source_owner, lever access_removal). Its offline
case is a known gap: the offline runner replays base answers only. Request: ADR-120; FX-1.

## package/recommendation.yaml v1.12 (2026-12-07, lanes FX-1 and FX-2; ADR-120 steps 2, 3, 5 and 7)
Additive. Three new levers:
- `access_removal`: destination asset_owner, owner role source_owner, action `revoke_access`. It is a drafted REVOKE
  for the asset's UC owner, never run.
- `gso_handoff`: action `update_instruction_section`, destination `gso_gate`, which is gated and never drafted. It
  names GSO's lever 5, the agent and the question's shape, never a question text or SQL. The agent's CAN_MANAGE
  holder starts the run, never the app (FX-1 answer 1).
- `repeatability_note`: action `review_repeatability`, destination agent_author. It is a template, never AI-drafted;
  ambiguous_repeatable now has its fix (FX-1 answer 2).
An access fix names its persona's asking group, one GRANT per distinct group. owner_fallback_reasons gains
`no_manage_discover_holder`: a Page whose author and curators can't be read is named by MANAGE DISCOVER (PP-1).
Request: ADR-120; FX-1 and FX-2.

## api/openapi.yaml v1.164 (2026-12-07, lanes FX-1 and FX-2; ADR-120)
Additive: the recommendation lever enum gains `access_removal`, `gso_handoff` and `repeatability_note`, mirroring
recommendation 1.12. Request: ADR-120.

## package/job_params.yaml v1.6 (2026-12-07, lane B28p; ADR-118, ID-4, ID-5)
Breaking for the runner's declared parameters, minor for the contract's pin (major 1 holds). eval_identity and
eval_secret_scope are retired from genie-one-eval-runner. A run asks as its asking groups, which the app writes at
start (runs.config_json.asking_groups), so no job parameter names an identity and the runner holds no secret. The
runner's required set is run_id, catalog, schema, question_set_ref, repeats, concurrency and warehouse_id. The optional
M2 keys are llm_endpoint and experiment_folder; clear_history is unchanged. databricks.yml's runner parameters and
scripts/deploy_lib/g1e_job.py's mirror change in the same deploy as the engine. Request: ADR-118; ID-4, ID-5.

## package/job_params.yaml v1.7 (2026-12-07, lane B28t; ADR-118, AU-4 decision 4)
eval_secret_scope is retired from generate_job, and eval_secret_keys with it. Generate's hand-off questions are asked
as the generate run's asking groups (generate_runs.config_json.asking_groups), so the generate job holds no secret.
generate_job's other keys are unchanged. databricks.yml's generate parameters and the deploy mirror change in the same
deploy as the engine. Request: ADR-118; AU-4 decision 4.

## uc/genie_one_eval.yaml v1.65 (2026-12-07, lanes B28s and B28t; ADR-118)
generate_runs gains one nullable column, config_json STRING: the generate run's recorded config, schema_version 1, null
for a run that asked nothing. It holds asking_groups ({group_name, group_id, source}, source chosen | persona |
default), in exactly runs.config_json's shape, written by the app at generate start with the same chooser as a run's
start. It also holds asking_runs, which the generate job's asking runs record. Comments only:
runs.config_json.asking_runs entries gain history {status, deleted, failed, reason}, the asking run's own clearing as
the group. Pins hold at 1. Request: ADR-118; AU-4 decision 1; the lead's answer 1 to B28r.

## api/openapi.yaml v1.165 (2026-12-07, lane FX-3; FD-3 / RT-3)
Additive: Verification gains `detail` (nullable, not required), a closed VerificationDetail: control {read, recovered,
not_recovered, p_value}, fix {read} (nullable), worse_reason (must_never_break | recovered_less_than_control |
more_regressed_than_improved | null), held_out {read, now_pass}, inferred {count} and repeatability {count}. Counts
only: no question text, SQL or question IDs. Null for a row written before uc 1.64. The fix's verdict line uses RT-1's
words, and the frontend's floor is verify/verdict.py's MIN_READ (G-REC-11). Request: FD-3; RT-1.

## uc/genie_one_eval.yaml v1.66 (2026-12-07, lane FX-3; FD-3; comments only)
verifications.detail_json's comment adds fix {read} and worse_reason. The engine (verify/publish.py) writes both; rows
from before lack them, and the API reads them as null. Request: FD-3.

## package/fix_catalogue.yaml v1.1 (2026-12-07, lane FX-3; FD-1)
Additive: the row source.unsupported_claim (cause unsupported_claim; ref kinds table, view and metric_view; lever
comment, action extend_comment, owner source_owner, applier drafted, firewall genie_context, status designed). Each
cause's diagnosis owner now has a row, and a contract test holds the two sources consistent. rules.py is unchanged.
Request: FD-1.

## api/openapi.yaml v1.166 (2026-12-07, lane FX-4; FD-7)
Additive. AskingRun gains `history` (nullable), a closed AskingRunHistory: status (cleared | not_cleared), reason (null
| preview_off | forbidden | run_in_progress | delete_failed | error), deleted and failed (integers or null). It is read
from uc 1.65's runs.config_json.asking_runs[].history, null when the asking run never reached its clearing, and a
wrong shape reads as null. A group run's clearing stage reads its asking runs. POST /scopes/{scope_id}/generate's 409
may also be a MissingGrantsError (no_asking_group or act_as_missing), in the run start's shape and words, documented
in the 409's description. GenerateRequest gains asking_group (optional), checked as a run's start checks it. Request:
FD-7; FX-4.

## package/scope.yaml v1.38 (2026-12-07, lane G1, FD-10)
Text only. A cross_asset cell's views may be a metric view or a table.
- `PlanCell.asset_ref`: for cross_asset, the numerator's view is a metric view or a table.
- `PlanCell.cross`: the denominator's view is a metric view or a table; a table part's measure is one its owner defines
  (table_sql's rule, benchmark 1.22); the two parts may sit in different schemas.
- `PlanCell.cross.second`: a resolved metric view's or table's ref, with status ok.
- **Why:** the dev walk's scope of three joinable tables and one certified metric view got 22 questions and no cross cell,
  because the planner paired metric views only (human AU-3: "cross domain, cross table etc where possible").

## package/benchmark.yaml v1.49 (2026-12-07, lane G1, FD-10)
Text only. A cross_asset route's parts may be a metric view's MEASURE() key or a table's table_sql key.
- `route_kinds` note for `cross_asset` (1.31): two views' keys over a shared dimension, each a metric view's MEASURE() key
  or a table's table_sql key; defined or inferred, never certified.
- `GoldenRoute.kind` description: the same wording.
- `GoldenRoute.cross.parts`: "each a metric view or a table, its measure, and its own level".
- **Level rule unchanged:** the weakest of the two parts' and the join's, at most defined (`cross_level`). A table part is
  defined (owner's definition, table_sql) or inferred (no owner definition, which no cross cell pairs).
- **Consumers:** `contracts/scope.py` (`PlanCell`), `contracts/benchmark.py` (`GoldenRoute`, `cross_level`) read no new text.

## api/openapi.yaml v1.167 (2026-12-07, lane G1, FD-10)
Text only, mirroring the two files above.
- `GoldenRoute.kind` (api 1.67): cross_asset is two views, each a metric view or a table, over a shared dimension.
- The version comment: the same FD-10 note.
- **Consumers:** the API's `PlanCell.cross` and `GoldenRoute.cross` read no new field; the frontend's Plan grid shows a cross
  cell by its first asset's name and the route label "Cross-asset", the same for a table part.

## package/scope.yaml v1.39 (2026-12-07, lane G1; FD-10 follow-up)
Text only. A cross part on a table with no owner's definition takes the key two models of different families agree on,
the same rule a table_sql cell uses (Inferred). Owner-defined pairs are planned first, then pairs with an inferred
part, each tier cross-schema first, under CROSS_CELLS. Request: FD-10; AU-3.

## package/benchmark.yaml v1.50 (2026-12-07, lane G1; FD-10 follow-up)
Text only. A cross_asset route's table part with no owner's definition carries the two models' agreed key, inferred;
the route's level is the weakest part's and the join's, as before. Request: FD-10; AU-3.

## api/openapi.yaml v1.168 (2026-12-07, lane FX-7; the review of HW-2; numbered by the lead at merge)
Additive: Recommendation.source_questions (array of SourceQuestion, default []; not required), and the SourceQuestion
object (closed): question_id, text (the question's own words, read from its run's questions), run_id, run_started_at
(date-time, null when the run's start isn't recorded). Filled by the backend from the run's questions for the
question IDs in expected_effect.question_ids; a question the run no longer has is absent. A withheld recommendation
carries none. expected_effect is unchanged.
Why: the lead's review of HW-2 (the human asked which question a fix was based on): each source question reads as its
own text, with its run's date.
Request: .harness/requests/human/2026-12-06-lead-human-autonomy.md (HW-2); FX-7.

## api/openapi.yaml v1.169 (2026-12-07, lane W2; AR-1; comments only)
A person's Act-as is membership, read from their own identity; the rule-set reads are removed. GET /groups/check,
GroupCheck and ActAsRow.you_can_act describe membership; the app's own Act-as still comes from its submit. No schema
change. Request: AR-1 (the human, 2026-12-07).

## package/mlflow_conventions.yaml v1.50 (2026-12-07, lane G1; FD-11)
`judges.build` reads `judge_inference(model)`, and a new `judges.sampling` table holds what each model family
accepts. A sampling parameter is sent only where the table says so: claude-opus-5 refuses `temperature`, which was
proven on dev, where every quality check failed as completer_error and generate qualified nothing. No family is listed
as accepting it yet, so no judge sends temperature; the timeout always goes. A refused call's check names its cause.
route_sql@4 (FD-12): the writer prompt names the measure's alias. Request: FD-11, FD-12.

## package/benchmark.yaml v1.51 (2026-12-07, lane G1; FD-13)
`excluded_by_reason` gains `not_built`: a planned cell whose kind generate doesn't build is counted once, never routed
and never a route error. The store's empty-version reason is no_cells when no planned cell is a built kind. Request:
FD-13.

## package/scope.yaml v1.40 (2026-12-07, lane G1; FD-13)
The scope check's built kinds are generate's own list (generate/kinds.py: metric_view, table_sql, agent_handoff,
cross_asset, follow_up), so cross and follow-up cells no longer count as not built. Request: FD-13.

## package/mlflow_conventions.yaml v1.51 (2026-12-07, the lead; FD-11 completed)
`judges.sampling.request_bounds` is empty. The judge put `timeout` into `inference_params`, which MLflow sends in the
model call's body, and the model refuses an input it doesn't define (dev: "timeout: Extra inputs are not permitted"),
so every quality check stayed completer_error after FD-11. A call's bound is the client's own. Request: FD-11.

## api/openapi.yaml v1.170 (2026-12-07, lane FX-9; FD-9)
AskingGroupChoice.source is chosen | default, the one chooser's own words: chosen is the group the scope's newest run or
generate run recorded; default is the shared default group. last_used and default_role are removed; the router no
longer maps them. A removed enum value is a narrowing of a response field the frontend reads; its mirror moves with it.
Request: FD-9.

## package/scope.yaml v1.41 (2026-12-07, lane G1; G4, AU-3)
Reverses AC-WI-M3G-26.3's numeric rule, under AU-3: an unowned table's numeric columns that aren't identifier-like
are Inferred candidate measures (SUM, or AVG for a rate word), chosen by the two-writer agreement, never by one model.
An identifier-like column is never a measure or a dimension (Skipped.reason gains identifier). COUNT(*) stays a
fallback. Candidates are never owner definitions. Request: AU-3; G4.

## package/benchmark.yaml v1.52 (2026-12-07, lane G1; G4)
A cross cell's ratio is planned only where its two parts make a business quantity: never the same measure, two
counts of one grain, or an average. A pair that can't make one isn't planned. Request: AU-3; G4.

## package/mlflow_conventions.yaml v1.52 (2026-12-07, lane G1; G4)
question_quality@3 rejects a count of records or rows, a count per identifier, a count over a count and a
meaningless ratio, and asks for the asset's own words. phrase_question@2 names a measure in business words.
route_sql@5 passes the agreed aggregate to the writers. Request: AU-3; G4.

## api/openapi.yaml v1.171 (2026-12-07, lane FX-10; W39)
Additive: info.x-grant-ids gains asking_group.code_read (identity asking_group, CAN READ on the job's code folder,
required, M2, m2-gate). The app's service principal reads the folder from the job's own notebook task and its
permissions, read-only: ready, missing (naming the folder and who can grant it), or unknown. A start with it missing
is refused in words before any asking run is submitted. Request: W39 (the dev walk; an --update install never gets
the installer's CAN_READ).

## api/openapi.yaml v1.172 (2026-12-07, lane FX-11; W39, FD-14)
asking_group.code_read checks every workspace path the asking run reads, from the job itself: each notebook task's
folder and each workspace dependency of its environments (the engine wheel, a requirements file). Ready only when all
give users CAN READ; the words name each missing folder. A volume path needs READ VOLUME, so it is named in words and
the row reads unknown rather than blocking. Request: W39; FD-14.

## package/scope.yaml v1.42 (2026-12-07, lane G1; G5, AU-3)
A numeric time part (year, quarter, month, week, day, hour, period, fiscal_*, *_year, ...) is a time dimension, never
a measure (Skipped.reason time_part). With no date column it is the table's grain for comparison and aggregation
cells. A cross cell's kind is ratio (two facts) or grouped_by (a fact's measure grouped by an attribute only the
dimension table has, joined on the shared key). Request: AU-3; G5.

## package/benchmark.yaml v1.53 (2026-12-07, lane G1; G5)
cross_asset routes carry their kind. grouped_by's golden SQL joins the fact to the dimension on the shared key and
sums the fact's measure per the dimension's attribute, after a fan-out probe. A grouped_by part's measure may be null
(the dimension), which the schema now allows. The level is the weakest part's and the join's. Request: AU-3; G5.

## package/mlflow_conventions.yaml v1.53 (2026-12-07, lane G1; G5)
phrase_cross_asset@2 and round_trip_cross_asset@2 phrase and read back a grouped_by question ("revenue by alliance")
as well as a ratio, in business words. Request: AU-3; G5.

## api/openapi.yaml v1.173 (2026-12-07, lane G1; G6)
Mirrors scope 1.42 and benchmark 1.53: PlanCell.cross gains kind (ratio, the default, or grouped_by) and a nullable
second_measure; GoldenRoute.cross parts' measure is nullable; the combination op is ratio | grouped_by. The backend's
closed models predated G5, so every plan with a grouped_by cell failed with 502. Request: G5, G6.

## package/diagnosis.yaml v1.25 (2026-12-07, lane G1; G7, from the dev walk)
stale_context needs a meaningful gap: an expected-source comparison places it only when the cited source's last
change is older by more than STALE_GAP (24 hours). Same-load times never place it, and a stale-only same-load fail
holds no step. A baseline stale entry keeps its rule. On dev, a one-second gap had placed it. Request: G7.

## package/diagnosis.yaml v1.26 (2026-12-07, lane G1; FD-15, from the dev walk)
Additive: the category uncertified_source (step 2, owner curator, layer context, since M3). It is placed by
source_certified's fail when an expected table or metric view is certified and the best cited one isn't, and only when
another check made the question a miss. It ranks above stale_context in step 2's order. source_certified's fail carries
cited_status and expected_status. A deprecated cited source keeps its own cause. On dev, citing a table where the
golden route expects a certified metric view was read as stale context. Request: FD-15.

## package/fix_catalogue.yaml v1.2 (2026-12-07, lane G1; FD-15)
Additive: the row source.point_to_certified (cause uncertified_source, lever page, action point_to_certified, owner
curator, applier drafted, firewall genie_context, status designed). The recommender drafts a curator's review note.
Request: FD-15.

## package/seeded_defects.yaml v1.5 (2026-12-07, lane G1; FD-15)
uncertified_source is a named deferral: the offline twin plants no certified metric view, so it has no seed yet.
Request: FD-15.

## package/benchmark.yaml v1.54 (2026-12-07, lane G1; G9, from the dev walk)
Every RouteRefused carries a closed code, and the excluded reason reads route_error:<Class>:<code> (never a message or
a value), so a refused cell says which gate refused it; dev's cross refusal showed only the class. A grouped_by
dimension with validity columns (an is_current flag, or an effective_to style end date) is read on its current rows,
named in the golden SQL; with no marker, its history still refuses as fan_out. Request: G9.

## package/scope.yaml v1.43 (2026-12-07, lane G1; G9)
The personal-name rule: a column naming a person (a person word beside "name", or email, phone, ssn, date of birth) is
never planned as a lookup, grouping, filter value or grouped attribute. Validity columns are never the grouped
attribute. Request: G9.

## package/mlflow_conventions.yaml v1.54 (2026-12-07, lane G1; G9)
question_quality@4 also rejects a degenerate count, a count of everything with no filter and no breakdown. Request: G9.

## api/openapi.yaml v1.174 (2026-12-07, lane FX-14; W47, from the sandbox)
app_sp.engine_schema.prompt_registry also probes the service: one read-only search of the engine schema's prompts as
the app's service principal. FEATURE_DISABLED makes the row missing with reason prompt_registry_feature_disabled and
the words naming the workspace's MLflow Prompt Registry preview; other refusals are unknown. A generate start is
refused in those words (409 generate_not_configured) before the job is read. On the sandbox the row had read ok while
the preview was off. Request: W47.

## package/mlflow_conventions.yaml v1.55 (2026-12-07, lane FX-14; W47)
prompts.registry.errors gains prompt_registry_feature_disabled, mapped from the error's code (FEATURE_DISABLED) at
every read, register and load, never from its message. Request: W47.

## package/benchmark.yaml v1.55 (2026-12-07, lane FX-14; W47)
generate_errors gains (resolve, prompt_registry_feature_disabled), so generate_runs.error names the cause.
Request: W47.

## package/mlflow_conventions.yaml v1.56 (2026-12-07, lane G1; G10, from the dev walk)
The group path's ask trace is the parent's: the child asking run returns its observations and raw exchanges and writes
nothing, and the parent ask task builds each observation's trace as the app's service principal. runs.config_json's
mlflow_errors records ask.trace_run: unavailable (no trace run) and ask.trace: <class> (a repeat's trace that failed to
build), so a run without traces says why. On dev, 1 of 14 repeats had a trace and nothing said why. Request: G10.

## uc/genie_one_eval.yaml v1.67 (2026-12-07, lane G1; G10; comments only)
runs.config_json.mlflow_errors gains ask.trace_run and ask.trace, as above. A resume ignores recorded mlflow_errors.
Request: G10.

## api/openapi.yaml v1.175 (2026-12-07, lane FX-16; W52, from the dev walk)
Additive: RetestPlanView gains control {count}, held_out {count}, decisive {fix, control}, can_verdict and
verdict_reason (fix_all_inferred | fix_below_min_read | control_below_min_read | no_before_run), computed by the
engine's own planner (verify/control.py) with verify/verdict.py's MIN_READ. The retest dialog says what it will ask, and
before the start whether it can give a verdict. New schemas RetestCount and RetestDecisive. Request: W52.

## package/scope.yaml v1.44 (2026-12-07, lane FX-16; W46)
The run estimate counts the asking run's start-up once (run start to the asking window's start), then questions ×
repeats at the run's own seconds per ask, as the median over the newest 20 finished runs with a readable window.
Personas are no longer counted twice. On dev it had said 113 to 136 minutes for a run that took about 20. Request: W46.

## package/mlflow_conventions.yaml v1.57 (2026-12-07, lane P1; PR-1, the human)
The Prompt Registry is optional. The package's pinned prompt (id, version, SHA-256) is the one source of a prompt's
text. When the registry is on, the pin is registered and loaded by version, and its hash is checked (a mismatch is
still prompt_mismatch, which stops). When it's off or unavailable, the pin's own text is sent with status off. Judge
feedback carries g1e.prompt_registry (and g1e.prompt_uri when registered); generate spans carry prompt_sha256 and
prompt_registry. The registry's off codes are no longer mlflow_errors. Amends ADR-053. Request: PR-1 ("make the
package's pinned prompts the only required source, use the registry when it's switched on").

## package/benchmark.yaml v1.56 (2026-12-07, lane P1; PR-1)
generate_errors loses prompt_registry_unavailable and prompt_registry_feature_disabled: generate never stops for the
registry. Request: PR-1.

## api/openapi.yaml v1.176 (2026-12-07, lane P1; PR-1)
The Prompt Registry Setup row is optional, with the words "Prompt Registry: off (optional). Prompts run from the app's
pinned versions; turn the preview on to see them in MLflow." A generate start is no longer refused for it. Request:
PR-1.

## uc/genie_one_eval.yaml v1.68 (2026-12-07, lane P1; PR-1; comments only)
runs.config_json and generate_runs record prompts: each pin's ref, sha256, registry status, and the reason when off.
Request: PR-1.

## package/mlflow_conventions.yaml v1.58 (2026-12-07, lane G1; G12)
On the group path (ADR-118) the ask writes each observation and no trace. Grade builds each repeat's trace from the final observation (after the gateway join, the hand-off read and the result re-hash), as the in-process path does, so the judges read a trace in sync with it. The ask-time trace records (ask.trace_run, ask.trace, 1.56) are retired. Why: dev's group run 8 read grade.trace_stale 14 and feedback_missing 214, and every AI judge not evaluable (no_trace).
Request: W50 (the lead's P0), from the human's walk on dev.

## uc/genie_one_eval.yaml v1.69 (2026-12-07, lane G1; G12; comments only)
config_json.mlflow_errors' ask.trace_run and ask.trace entries are retired; grade builds the group path's traces (mlflow_conventions 1.58).
Request: W50.

## api/openapi.yaml v1.177 (2026-12-07, lane FX-17 slice 1)
The Genie One MCP and Genie One API preview rows in GET /config are probed run-free as the app's service principal, with no ask: the preview by one read of the conversations (404 is the preview off), MCP by initialize and tools/list. Both are config-sourced, so a missing one blocks Start; the words say the app's service principal was tested and that the asking group's own access is confirmed at the run's start. The rows were decided by a run's recorded probe, so a missing one never blocked Start.
Request: PR-1's audit (.harness/reports/2026-12-07-pr1-feature-dependency-audit.md, Setup gap 1).

## package/recommendation.yaml v1.13 (2026-12-08, lane G1; P0)
The page lever's actions gain point_to_certified (FD-15, cause uncertified_source): the Page names the certified source Genie One should use. Its template ships; a Page has no prose field, so it isn't drafted. Why: dev run 9's grade raised "point_to_certified: not an action of the page lever".
Request: FD-15; the lead's P0 from dev run 9.

## package/fix_catalogue.yaml v1.3 (2026-12-08, lane G1; P0)
source.point_to_certified goes from designed to built, now that its lever action exists (recommendation 1.13). The template-to-catalogue test covers uncertified_source.
Request: FD-15; P0.

## package/mlflow_conventions.yaml v1.59 (2026-12-08, lane G1; P0 and G13 part 1)
One recommendation never fails the grade: a recommendation whose build raises is left out and recorded as grade.recommendation: <ErrorClass>. A failed grade-time trace rebuild unlinks the repeat and records grade.trace_rebuild: <ErrorClass>; it is never graded as in sync. No silent fallback.
Request: P0 (dev run 9); G13 part 1 (W50).

## uc/genie_one_eval.yaml v1.70 (2026-12-08, lane G1; G13; comments only)
config_json.mlflow_errors also takes grade.trace_rebuild: <ErrorClass> and grade.recommendation: <ErrorClass> (mlflow_conventions 1.59).
Request: G13, P0.

## package/benchmark.yaml v1.57 (2026-12-08, lane G1; G13 part 2)
The generate summary gains excluded_detail: each set-aside candidate's structured reason beside its class (error condition, SQLSTATE, and for a permission error the privilege and securable; for a refusal, the field the view lacks), counted. Closed fields, never a message or a data value. The human chose this over reading the warehouse's history (AU-7).
Request: AU-7; sandbox generate 7 (19 of 30 set aside for INSUFFICIENT_PERMISSIONS).

## api/openapi.yaml v1.178 (2026-12-08, lane G1; G13 part 2)
GenerateSummary.excluded_detail, a named component (GenerateExcludedDetail), nullable and additive (benchmark 1.57).
Request: AU-7.

## package/scope.yaml v1.45 (2026-12-08, lane G1; G13 part 3)
One identity decides unread: resolve decides with the route's own read (the app service principal's LIMIT 0 read), so a cell is never planned on an asset the route can't read. The assets_unread row carries the GRANT for the app service principal.
Request: G13 part 3; sandbox generate 7.

## api/openapi.yaml v1.179 (2026-12-08, lane PERF-1)
GET /runs gains the optional per_set flag: one read of every question set's newest runs, for the Benchmarks tab, with a constant number of statements. Refused with question_set_ref or scope_id. GrantStatus.reason gains probe_timed_out: Setup's probes run at once, each bounded, and a probe past its bound is unknown with that reason, never ok. Why: the human found the Benchmarks tab slow on dev (runs list about 4 s warm; Setup checklist 19 s cold). F-154 gains AC-WI-UX2-23.5 and 23.6.
Request: the human, 2026-12-07 (the Benchmarks tab's load time).

## api/openapi.yaml v1.180 (2026-12-08, lane G1; G13 part 2)
BenchmarkCoverage gains excluded_detail, by $ref to GenerateExcludedDetail (one shape): the benchmark screen shows why items were set aside.
Request: AU-7.

## package/benchmark.yaml v1.58 (2026-12-08, lane G1; G13 part 2)
GenerateSummary.excluded_detail is nullable ([array, null]), as the model and the api have it.
Request: AU-7.

## api/openapi.yaml v1.181 (2026-12-08, lane FX-17: FD-16 and slices 2 to 4)
- FD-16: the Genie One API preview row and history clearing classify one listing (targets/genie_one_api.listing_check). Missing says to turn the preview on, or to opt out of clearing as an admin (clear_history false), with the contamination risk. An unknown row carries its reason.
- Slice 2: eval_identity.app_sp.act_as_default (the app's Act-as on the default asking group, read as the asking check reads it; not_applicable with no default group) and user_authorization.scopes (the app's user_api_scopes against the scopes Chat and ADR-119 need). GrantStatus.status gains not_applicable.
- Slice 3: app_sp.lakebase.pool (optional; only Chat drafts need it). app_sp.ai_gateway.route states the configured LLM route, with no probe. The runner row's words point to serverless.
- Slice 4: each grant row carries x-stage (ga, public_preview, beta) from one table; GrantStatus gains stage and stage_label, absent where the table names none.
Request: PR-1's audit, Setup gaps 1 and 2; FD-16 (the human chose option 1).

## package/mlflow_conventions.yaml v1.60 (2026-12-08, lane G1; P0, W50 again)
grade.trace_rebuild gains not_in_sync: grade checks each rebuilt trace (read back by its id) against the observation it hands to evaluate. A trace that doesn't hold that observation's evidence unlinks the repeat and is recorded, so a stale trace never reaches evaluate unrecorded. Why: dev run 11 read grade.trace_stale 14 on the group path with no rebuild failure recorded.
Request: W50.

## package/mlflow_conventions.yaml v1.61 (2026-12-08, lane G1; P0, W50 again)
grade.trace_rebuild: not_in_sync names the parts that differ: not_in_sync:<part>[+<part>]: <count>. The parts are answer, sources, reads, polls, reply, hand_off, tools and unread: names, never values, computed from the same per-part rows both fingerprints use. Why: one dev run must show which part of a group-path trace differs from its observation.
Request: W50.

## package/mlflow_conventions.yaml v1.62 (2026-12-08, lane G1; P0, W50 root cause)
Grade's trace sync rebuilds every repeat's trace first, then waits once per run, in total, up to 90 s (GRADE_SYNC_BUDGET_S), with backoff, until each trace's spans have landed and hold its observation's evidence. Only then does it hand traces to evaluate. A trace whose spans haven't landed by the end is unlinked and recorded as grade.trace_rebuild: not_landed: <count>, distinct from not_in_sync. Why: dev run 14 showed every rebuilt UC trace read back empty, since UC span ingestion lags (ADR-114, B28i), so the judges never saw a trace on a group run.
Request: W50.

## api/openapi.yaml v1.182 (2026-12-08, lane G2)
RunDetail gains mlflow_issues: the run's recorded MLflow step errors (runs.config_json.mlflow_errors), parsed once (genie_one_eval.rules.mlflow_issues) into {step, reason, count}, names and counts only; MlflowIssue is its schema. The run page names an issue in plain words with one next step. Why: sandbox run 15's judges had no trace, and nothing in the app said why.
Request: the human's approval, 2026-12-08 (mlflow errors in the run detail).

## package/mlflow_conventions.yaml v1.63 (2026-12-08, lane G2; W50's root cause, W62)
Grade's trace comparison reads both sides in the storage form. On read-back from Unity Catalog trace storage, span inputs and outputs are JSON text, scalar attributes are text, and the trace gains attributes the build never wrote (the trace's user). The evidence keys are the ones the build writes, plus EVIDENCE_ATTRIBUTES. A change to the evidence itself is still caught part by part. Why: dev run 16 (after the 90 s wait) recorded not_in_sync on every part of all 14 traces; the lead's read-back of one trace showed these storage differences, not different evidence.
Request: W50, W62.

## api/openapi.yaml v1.183 (2026-12-08, lane FD-17)
RunDetail gains target (RunTarget: initial mcp, switched_to api or null, at {question_id, repeat}, reason guardrail_refused, words), and RunComparison gains targets ({run, with}) and target_note. A run switches to the Genie One API on the first guardrail refusal of the MCP route when the API is available. The screen shows the words, never the fields. Why: the human's FD-17 ("consider API as seamless fallback alternative when available").
Request: FD-17.

## package/observation.yaml v1.31 (2026-12-08, lane FD-17)
Additive: error.code gains guardrail_refused (the Unity Gateway MCP policy refused the ask, -32003), and an observation records the target that asked (mcp or api). Schema_version stays 1. Scorers read a refused repeat through contracts.observation.errored_reason.
Request: FD-17.

## serving/genie_one_mcp.yaml v1.4 (2026-12-08, lane FD-17)
The header notes -32003 as the gateway guardrail's refusal, distinct from other errors, and the engine's switch to the API on it.
Request: FD-17.

## uc/genie_one_eval.yaml v1.71 (2026-12-08, lane FD-17; comments only)
runs.config_json.target {initial, switched_to, at, reason}, written by the ask phase; a run from before it has no target key and reads as initial mcp with no switch. An observation's target is recorded with it.
Request: FD-17.

## package/mlflow_conventions.yaml v1.64 (2026-12-09, lane G1; W63)
Grade bounds its one evaluate call at EVALUATE_BUDGET_S (1800 s, half the grade task's timeout). Past it, the call is abandoned and recorded as grade.evaluate: TimeoutError; the AI checks are unjudged (grader_error), and the run goes on to publish. Why: dev run 17's scorers each waited out MLflow's 300 s scorer timeout, and grade ran into the task's 2-hour timeout, so publish never ran. The scorer hang's root cause is open (W63).
Request: W63.

## package/mlflow_conventions.yaml v1.65 (2026-12-09, lane G1; W63's root cause, S1e)
Before mlflow.genai.evaluate, grade warms on the main thread the lazy imports MLflow's own harness warms, and resolves every judge's prompt pin (Judge.prepare), so no registry lookup or first-time import runs on an evaluate thread. Each judge call is bounded in process at JUDGE_CALL_BUDGET_S (120 s), recorded by its class; the bound is never sent in the request body (1.51). The conversation-turns evaluate runs under EVALUATE_BUDGET_S too. Why: spike S1e's thread dumps showed the judge's prompt-registry request holding the import locks while about 15 of MLflow's scorer telemetry threads waited on the same module locks; dev run 17's judges never reached the gateway (system usage: zero calls). Proof: the stalling variant now finishes with verdicts, and the job environment with 14 traces takes 37.8 s.
Request: W63.

## api/openapi.yaml v1.184 (2026-12-09, lane W64)
RunDetail.error and RunProgress.error list the closed words of a run whose job ended without recording its end: '<phase>: timed_out | cancelled | failed | internal_error | unrecorded'. One rule (backend run_end.ended_rows) decides a run's end from the Jobs API for every reader and writes it back once. Why: dev run 17's job was killed at the grade task's timeout, and its row read running forever.
Request: W64.

## uc/genie_one_eval.yaml v1.72 (2026-12-09, lane W64; comments only)
runs.status, error and finished_at gain one more writer: the app's job-end write-back (store.mark_run_ended_by_job), as the app service principal. It updates only a row still queued or running, so it is idempotent and never touches a finished row.
Request: W64.

## api/openapi.yaml v1.185 (2026-12-09, lane TIDY)
RunSummary.error and ScopeSummaryRun.error, optional: runs.error as RunDetail.error gives it, through W64's one rule, so the Benchmarks card says why a run stopped, in the run page's words.
Request: pending P2-17.

## package/mlflow_conventions.yaml v1.66 (2026-12-09, lane JR1)
judges.register is retired, not removed: the app registers no AI judge on any experiment (never register, start, update or delete). Grade's judges are called directly, as before, and record the same verdict, prompt pin and rationale. Runs prepared before this still carry prepare.judges: judges_unregistered:<reason>, so the words stay readable. Why: Databricks creates a paused Trace Metrics Computation Job for every experiment with registered scorers; the human chose to stop registering (JR-1).
Request: JR-1.

## api/openapi.yaml v1.186 (2026-12-09, lane JR1; descriptions only)
MlflowIssue's step prepare.judges and its unregistered-judge reasons are described as retired: only runs from before JR-1 carry them.
Request: JR-1.

## api/openapi.yaml v1.187 (2026-12-09, lane PERF2)
GET /benchmarks gains runs (default true). runs=false is the Benchmarks screen's first paint: the list without its runs, read with the scopes' heads only. A warehouse that isn't running yet answers 503 WarehouseStartingError {detail, code: warehouse_starting} with Retry-After, and the screen says "Starting the SQL warehouse…" and reads again. Why: the first load on dev timed out ("Request timed out"): about 20 statement waves, including a full list_scopes, against a 30 s client timeout on a cold warehouse.
Request: pending P1-13.

## package/benchmark.yaml v1.59 (2026-12-09, lane GQ4)
Generate quality part 4. GenerateSummary.excluded_detail counts every set-aside candidate once, under its first reason, with the statement's closed fields (condition with its subclass, sqlstate, privilege, securable), qualify's set-asides included. A cross_asset ratio is planned only between related measures: one source, a declared relationship (a UC foreign key or an agent join edge), or a shared entity key. Why: route_error:SqlError carried no cause, and the planner paired unrelated measures ("elevation per seat").
Request: pending P2-16.

## package/mlflow_conventions.yaml v1.67 (2026-12-09, lane G1; W63 P0)
A judge's Feedback is read from evaluate's result, or, where the result frame has no entry for that trace and check, from the stored trace's assessments carrying the evaluation key. The frame still wins; only when judging is on. Why: for a Unity Catalog trace, MLflow 3.17.2's result frame holds an empty assessments list while the Feedback is on the stored trace, so no verdict reached the regrade (feedback_missing 294). Proof in the job environment: 14 stored traces, 56 verdicts reached the regraded rows.
Request: W63.

## package/mlflow_conventions.yaml v1.68 (2026-12-09, lane G1; W63 P1-11)
The intent judge (intent_clarify) is pinned at version 2, whose text carries the {{ inputs }} placeholder make_judge requires. Version 1's text had none, so make_judge refused it and every intent check was grader_error; version 1 is kept as registered, never edited.
Request: pending P1-11.

## api/openapi.yaml v1.188 (2026-12-09, the lead; W68)
RetestPlanView gains reachable (required): the verdicts the retest can reach (verified, no_effect, regressed), from the engine's verify.verdict.reachable, which asks decide itself over every count up to decisive.fix and decisive.control and over the must-never-break check, so the dialog never re-derives the rule. can_verdict and verdict_reason keep their values and now say what they always computed: whether the retest can reach Verified (MIN_READ counted questions in each group) and why not. Why: on the walk the retest dialog said "This retest can't give a verdict" for a fix with one counted question, and the retest recorded "No effect · 0 of 1 changed": the engine reaches No effect with one question and Worse through a must-never-break break with none; MIN_READ bounds Verified only (RT-1). The human's FD-3: the verdict reaches the screen as the engine decided it, from one source.
Request: pending P1-13b (W68).

## api/openapi.yaml v1.189 (2026-12-09, the lead; W69)
Descriptions only. GrantStatus.reason's probe_timed_out is past the row's own bound: 10 s (AC-WI-UX2-23.6) unless its x-probe names another; app_sp.trace_store.write's is its 20 s (1.134). It reads no other row's status, so it starts with the SQL warehouse row's probe and a fresh check answers within 20 s, inside the client's 30 s. Why: the trace store row read unknown, probe_timed_out on dev and on the sandbox, though dev writes and reads traces (the walk's judges read them). Measured on dev through the probe's own path: the experiment set-up 3.6 s on a process's first probe, the write and flush 1.7 to 2.6 s, the read-back through the SQL warehouse 3.7 to 11.5 s. One probe had two bounds, and the checklist's 10 s cut the row's own 20 s.
Request: pending P1-7.

## api/openapi.yaml v1.190 (2026-12-09, the lead; W73)
Additive: LevelScorecard.route_and_relay gains off_route_ids (required in the response), the questions its off_route count counts, from the same rule (a right answer whose route_match failed with off_route). Why: on dev the Summary said "1 off-route" and its link opened the route:off_route filter, which keeps every question whose route check says off_route, right or wrong: 5 questions. Two rules decided one set; the link now opens the counted IDs.
Request: the lead's bucket-B walk (W70's recheck on dev).

## package/observation.yaml v1.32 (2026-12-09, lane TT1; the human's TT-1)
Amends 1.9. When an observation's trace join is joined, the trace's tool calls establish genie_one_tool_calls (source trace, a new enum value), one entry per call; an audit call matched to a span corroborates it; an audit call no span shows is kept (source audit, counted audit_only); the list is never null. ToolCall.service may be null (a turn's own tool span names no server). tracing.unified_trace.tool_call_source is the one rule for who established the list. While the trace is off, pending or not evaluable, the audit and gateway join stands. A run's grade also completes the still-pending joins of the same asking group's earlier runs (started within 7 days, the newest 5); their scores stay their own grade's. Why: dev run 18's joins stayed pending (grade ran before the system tables ingested the asks, and nothing re-ran it, W72); the human: "Keep Both, Trace First. Test Both."
Request: TT-1 (pending item 28).

## api/openapi.yaml v1.191 (2026-12-09, lane TT1; the human's TT-1 and PR-1)
Descriptions and one nullable widening. Setup's trace table row says it is the primary source of an ask's turn, tool calls, SQL attempts and hand-offs and what is used until it is set; the system table rows say they are the fallback and what each gives; the Prompt Registry row reads not_configured when the workspace's preview is off (PR-1: optional, nothing blocked). LiveAnswerTool.service may be null (a call the trace established from a turn's own span).
Request: TT-1, PR-1.

## package/scope.yaml v1.46 (2026-12-09, lane GQ5; the human's GQ-5)
Two candidate cells are never planned, each by one rule the planner and qualify share (generate/question_rules.py): count_of_everything (a measure that counts every row, with no group_by, filter or time_grain; an ungrouped SUM keeps its total) and single_valued_dimension (a dimension with exactly one value read is never grouped, compared, ranked or filtered on). plan.planner_version records the planner that built or saved a plan; a stored plan built by an older planner reads needs_recheck with recheck_reason planner_changed (API-only), so generate refuses it until it is saved again; an unedited default plan is replaced by today's. Why: the mande generate qualified 3 of 41 (a stale 20 Nov plan, ungrouped counts the quality judge always rejects, status dimensions with one value).
Request: GQ-5.

## package/benchmark.yaml v1.60 (2026-12-09, lane GQ5; the human's GQ-5)
degenerate_key gains count_of_everything: qualify sets such a candidate aside by rule (scope 1.46), before the quality judge is asked.
Request: GQ-5.

## api/openapi.yaml v1.192 (2026-12-09, lane GQ5; the human's GQ-5)
Plan mirrors scope 1.46's planner_version and recheck_reason (resolution_changed, planner_changed); startGenerate's plan_needs_recheck also refuses a plan an older planner built, and its words say the planner changed since the plan was made and that saving the plan is the recheck.
Request: GQ-5.

## package/scope.yaml v1.47 (2026-12-09, the lead; the human's GQ-5 D4)
The default plan plans no lookup of a data asset (a table, view or metric view): its candidates are aggregations by each plain dimension, ungrouped aggregations (scope 1.46's rules), comparisons, top_n, filtered aggregations and time_filters; an asset with no measure plans none of its own. A Genie Agent's hand-off cell and the out_of_scope item keep the lookup shape; a person may still add a lookup cell to an edited plan, and stored benchmarks' lookup items stay readable. Why: quality v3's pass needs a business quantity, which a "distinct values of X" question never asks; on the mande generate all 16 Defined picks were lookups and all were set aside. The human: "Drop the lookup shape."
Request: GQ-5 D4.

## api/openapi.yaml v1.193 (2026-12-09, lane W75; the human's FL-1)
x-grant-ids gains app_sp.genie_agents.can_manage: the app service principal at CAN MANAGE on each Genie Agent a run's hand-offs reach, the least the Genie API documents for listing another principal's conversations (include_all). Optional, shown once M2 is installed, read from the newest run's preflight.handoff_access (uc 1.73), with the UI path (the agent's Share, the app at Can Manage); a Genie space permission is a workspace permission, not SQL, so "Run these grants as me" can't offer it. Why: under ADR-118 the asking group owns the hand-off conversation; the reader listed only the app's own (no include_all), and its refusal named the retired eval_sp grant, which no Setup row covered (dev evaluation 20: 7 hand-offs unreadable with no instruction, W75).
Request: FL-1 (W75).

## uc/genie_one_eval.yaml v1.73 (2026-12-09, lane W75; comments only)
runs.config_json.preflight.handoff_access: grade records each hand-off agent's read (ok or no_access), the record Setup's app_sp.genie_agents.can_manage row reads.
Request: FL-1 (W75).

## package/diagnosis.yaml v1.27 (2026-12-09, lane W75; comments only)
rows_match's hand-off no-access reason names the app service principal's grant (app_sp.genie_agents.can_manage); a stored eval_sp.genie_agents.can_view reason is read as it.
Request: FL-1 (W75).

## package/benchmark.yaml v1.61 (2026-12-09, lane F082; the human's FL-1)
§5b: out_of_scope and ambiguous items are generated and gated by their kind's own rule: duplicate (now one item per pattern_id and item kind) and leaks_context run; the key checks and round_trip are not_run no_key; quality runs (out_of_scope passes on pass; ambiguous on judged_ambiguous, a pass failing the new reason not_ambiguous); never repaired. An out_of_scope item names a real table or view of its asset's schema the scope doesn't hold (NoAssetOutsideScope when none); an ambiguous one removes the stated period from a Certified or Defined question (NoPeriodToRemove when none). Why: no run had ever asked either kind (the planner's cells were not built).
Request: F-082 (FL-1).

## package/scope.yaml v1.48 (2026-12-09, lane F082; the human's FL-1)
out_of_scope and ambiguous cells are built, no longer counted not built; the follow_up cell's measure isn't a count of everything (scope 1.46) and its group_by names two dimensions that vary (single_valued_dimension), in drill-down order. Why: every follow-up was set aside at turn 1 ("the total count overall").
Request: F-082 (FL-1).

## package/benchmark.yaml v1.62 (2026-12-09, lane SK2; the human's EV-2)
approval.keyless_has_none: an item with no key (key_strength draft: out_of_scope, ambiguous) has no approval reasons, even when a repair was tried before qualify settled it; the review and prepare read that one rule. §5b's out_of_scope measure is the first real quantity column (table_semantics.measure_like: numeric, not an identifier, not a time part), its total or average by aggregate_for, and its question names the asset and measure in words, never a catalog path. Why: dev evaluation 22 phrased "the total ad_compliance_id in <catalog path>" (qualify excluded it) and held every ambiguous item for approval, its failed round trip and quality read as a repair.
Request: EV-2.

## api/openapi.yaml v1.194 (2026-12-09, lane TS1; the human's TS-1)
Additive: GET and PUT /api/genie-one-eval/settings/trace-table (getTraceTableSetting, saveTraceTableSetting) and POST /api/genie-one-eval/settings/trace-table/grants/run (runTraceTableGrantsAsMe, obo, ADR-119); TraceTableSaveRequest, TraceTableStatement, TraceTableSetting, TraceTableGrantRun. The setting is the trace table or a view over it (catalog.schema.table), or empty for off; a save checks its shape, re-probes Setup's trace table row and says the next run uses it; the row shows the filtered view's statement (the installer's one template) and the GRANT SELECT to the app's service principal, run by an admin as themselves and logged. Why: the trace table could be set only at install.
Request: TS-1.

## uc/genie_one_eval.yaml v1.74 (2026-12-09, lane TS1; the human's TS-1)
Additive: app_settings (append-only, the newest set_at per setting_key wins), the app's own settings row; app.yaml's G1E_TRACE_TABLE is read once into it when it has no value, then the row wins; runs.config_json.preflight.trace_table records the trace object a run read; grant_runs rows with scope_id app_settings.trace_table, scope_version 0. Why: the setting needs one home the engine, the backend and Setup all read; before it, the job was never passed the trace table at all.
Request: TS-1.

## api/openapi.yaml v1.195 (2026-12-10, lane CAL1; the human's JUDGE-1)
Descriptions and examples only: an AI judge's outcome is its verdict (pass or fail) and counts as any check's; uncalibrated is never returned, and an older run's stored uncalibrated row reads as its evidence's verdict (else not_evaluable). LevelScorecard.judge_trust is always empty, RunSummary.uncalibrated_questions always 0 and InventoryRow.uncalibrated always false; the fields stay for older readers.
Request: JUDGE-1.

## uc/genie_one_eval.yaml v1.75 (2026-12-10, lane CAL1; the human's JUDGE-1)
Comments only: an AI judge's scores row is its verdict (pass or fail), counted as any check's; uncalibrated is legacy, read as its evidence's verdict; calibrations is no longer written.
Request: JUDGE-1.

## package/benchmark.yaml v1.63 (2026-12-10, lane CAL1; the human's JUDGE-1)
Comments only: no run calibrates a judge; calibration's bar (bar, min_pairs) is the release test's, on a fixed labelled set.
Request: JUDGE-1.

## package/diagnosis.yaml v1.28 (2026-12-10, lane CAL1; the human's JUDGE-1)
Comments only: an ai check's outcome is its verdict and counts wherever its check counts; there is no per-run calibration; an older uncalibrated row reads as its evidence's verdict.
Request: JUDGE-1.

## package/mlflow_conventions.yaml v1.69 (2026-12-10, lane CAL1; the human's JUDGE-1)
An AI judge's Feedback value is its verdict (pass or fail); no Feedback carries uncalibrated.
Request: JUDGE-1.

## package/recommendation.yaml v1.14 (2026-12-10, lane CAL1; the human's JUDGE-1)
Comments only: a cause only an AI grader placed is Possible, with no calibration behind it (JUDGE-1 retires per-run calibration; the rule itself is unchanged).
Request: JUDGE-1.

## api/openapi.yaml v1.196 (2026-12-10, lane N1; the human's NIGHT-1)
Additive: AccessBlock (asset, missing privileges, grant_sql); MissingGrantsError.code asking_group_cannot_read with the optional unreadable list, so POST /runs refuses an asking group the Access step's rule confirms can't read the scope's data (a read that fails or can't tell lets the run start); QuestionResult.access_blocked and QuestionDetail.access_blocked, optional and null until a later slice fills them (walk item 2b).
Request: NIGHT-1.

## package/scope.yaml v1.49 (2026-12-10, lane W81; found live on the sandbox)
The personas table is the one source of a scope's personas: the planner reads its persona IDs for the persona cell and the estimate's persona count, not the definition's personas list, which stays so stored definitions validate and isn't read for planning. A persona_id the table didn't hold marks a saved plan needs_recheck. The persona cell's measure is the first that isn't a count of everything (the follow_up's rule); with none, no persona cell is planned.
Request: W81 and W82 (the lead's persona walk, 2026-12-10).

## uc/genie_one_eval.yaml v1.76 (2026-12-11, lane L3)
Comments only: the trace table's filtered view (app_settings.TRACE_VIEW_TEMPLATE, the one template) also keeps the engine's own gateway MCP call spans (service app_settings.GATEWAY_SERVICE_NAME) that name an engine conversation in their arguments or their result's structuredContent, for delivery evidence only (Setup's arrival read): they prove the asks reached the table and never establish a tool call (observation 1.33). Columns unchanged.
Request: the human's trace validation (2026-12-10).

## package/observation.yaml v1.33 (2026-12-11, lane L3)
The engine's own calls to the Genie One MCP server (gateway MCP spans whose tool is one of targets/genie_one_mcp.py GENIE_ONE_TOOLS) are not Genie One's tool calls: they never establish genie_one_tool_calls and never make a trace join joined. A join with no turn span stays pending inside the delivery grace, then not_evaluable (trace_turn_not_in_table). A gateway span of another tool, whose requester isn't the evaluation identity, is a call the turn made, matched by the conversation ID in its arguments or its result's structuredContent. The table's _is_root is read as its int.
Request: the human's trace validation (2026-12-10).

## api/openapi.yaml v1.197 (2026-12-11, lane L3)
Additive: GrantStatus.observed_at (on app_sp.trace_table.select with status ok only: the newest span of the engine's asks in the filtered view, over 30 days); the trace row's reason codes trace_turn_arrived, trace_no_turn_arrived, trace_no_span_arrived, trace_arrival_unread; the row's object names no environment variable.
Request: the human's trace validation (2026-12-10).

## api/openapi.yaml v1.198 (2026-12-11, lane L2)
Additive: AccessBlock gains kind (sql, the default, or genie_agent_share) and, for a share, agent_id, agent_name and permission (CAN_MANAGE, no SQL); RunGrant (with the id POST .../access/grants/run takes); ScopeAccess.run_grants, one combined list a run needs: the asking group's and the scope's persona groups' missing SQL GRANTs, deduplicated and ordered catalog, schema, tables, then one CAN MANAGE share per Genie Agent in the scope; the start's asking_group_cannot_read lists the whole list in unreadable and its detail says how many (a share alone never refuses); QuestionResult and QuestionDetail.access_blocked filled; the not-evaluable reason access_blocked.
Request: the human's access design (2026-12-10).

## api/openapi.yaml v1.199 (2026-12-11, lane L2b)
Additive: MissingGrantsError gains run_grants (the scope's whole run_grants list, with the IDs POST .../access/grants/run takes) and scope_id, on asking_group_cannot_read.
Request: the human's access design (2026-12-10).

## package/benchmark.yaml v1.64 (2026-12-11, lane WC)
degenerate_key reads a row count's measure (COUNT(*)) as the one key column beside the grouping columns, under any alias the writer used; two or more such columns stay undecidable no_measure_column.
Request: the yield investigation (2026-12-11) and the human's HO-1.

## package/scope.yaml v1.50 (2026-12-11, lane WC)
A planner pool holds no pattern key a live carried item holds (runnable, unretired items of the scope); the used keys no longer only sort the pool. A pool that runs dry plans fewer cells for that asset. PLANNER_VERSION 6.
Request: the yield investigation (2026-12-11) and the human's HO-1.

## package/scope.yaml v1.51 (2026-12-11, lane WC)
A count-only table's row count plans grouped aggregations by a plain dimension and no other cell (no filtered count, no time_filter on it). A table with a real measure is unchanged. PLANNER_VERSION 6.
Request: the yield investigation (2026-12-11) and the human's HO-1.

## package/observation.yaml v1.34 (2026-12-11, lane WC)
Additive path reason handoff_no_step: a cited Genie Agent whose Genie One path has no hand-off step, with no conversation of that agent in the window, is recorded once and never re-read; the answer's own SQL is graded (no handoff_unread for it). The human's HO-1.
Request: the yield investigation (2026-12-11) and the human's HO-1.

## package/benchmark.yaml v1.65 (2026-12-11, lane WC)
The phrase gate's allowed literals include the route's own LIMIT n (from its SQL), so a top-N question's number isn't refused as a key value; a date's components are still never literals.
Request: the yield investigation (2026-12-11) and the human's HO-1.

## package/benchmark.yaml v1.66 (2026-12-11, lane WC)
The quality judge's call is retried once on a completer error; a second failure is undecidable completer_error with the last call's error class as its cause.
Request: the yield investigation (2026-12-11) and the human's HO-1.

## package/benchmark.yaml v1.67 (2026-12-11, lane WC)
Additive: round_trip's detail names the miss's class (diff) on key_not_reproduced.
Request: the yield investigation (2026-12-11) and the human's HO-1.

## api/openapi.yaml v1.200 (2026-12-11, lane L5)
Additive: PersonaVerdict gains reason (the persona_outcome check's reason, null on pass) and unreadable (the expected assets the persona's group can't read). Persona and PersonaUpsertRequest expect_defaults retired (a response carries {}, a request's value is ignored). The planned route type persona stays a readable legacy value, never planned. CostEstimate.personas may be 0 and asks = questions x repeats x (1 + personas).
Request: the human's persona model (2026-12-10).

## package/scope.yaml v1.52 (2026-12-11, lane L5)
The persona cell is not planned (a stored legacy persona cell reads not_built); the estimate's asks = questions x repeats x (1 + personas), personas may be 0. PLANNER_VERSION 7: a stored planner-6 plan may hold a persona cell and reads needs_recheck.
Request: the human's persona model (2026-12-10).

## package/benchmark.yaml v1.68 (2026-12-11, lane L5)
Persona items are not generated: a persona's expectation is derived at run time from its group's access (the Access rule, recorded at the run's start), never stored on the item.
Request: the human's persona model (2026-12-10).

## uc/genie_one_eval.yaml v1.77 (2026-12-11, lane L5)
Comment only: personas.expect_defaults_json retired (written {}, read by nothing; the column kept).
Request: the human's persona model (2026-12-10).

## api/openapi.yaml v1.201 (2026-12-11, lane L2c)
SH-1: a genie_agent_share line is a manual step the app never runs (Databricks Apps offers no permissions scope); POST .../access/grants/run refuses a share line's ID with 422 not_runnable (a new ScopeErrorResponse code) and runs nothing. RunGrant gains agent_name (the title in the asking group's newest identity snapshot, read as the app service principal) and grantee_name (share lines; null when unknown). SC-1: user_authorization.scopes names genie and sql. The trace row reads the newest run's recorded arrival (uc 1.78), with no view read at Setup; reason trace_arrival_not_checked before any run has recorded one.
Request: the human's SH-1, SC-1 and trace decisions (2026-12-11).

## uc/genie_one_eval.yaml v1.78 (2026-12-11, lane L2c)
Additive, no DDL: runs.config_json.preflight.trace_arrival ({table, observed_at, turn_seen}), written by grade from the trace read it made.
Request: the human's trace decision (2026-12-11).

## uc/genie_one_eval.yaml v1.79 (2026-12-11, lane DB1)
Comment only: eval_identity_snapshots.principal is the app service principal's application ID (the job's identity, which lists); readers never key by a group ID.
Request: the lead's dashboard walk (F-139), found on the sandbox.

## package/scope.yaml v1.53 (2026-12-11, lane DB1)
The reverse reach's dashboards come from the app service principal's snapshot, read as app_sp; Genie Agent candidates stay the caller's list.
Request: the lead's dashboard walk (F-139), found on the sandbox.

## api/openapi.yaml v1.202 (2026-12-11, lane DB1)
Descriptions only: RunGrant.agent_name and the asset picker's dashboards read the app service principal's snapshot.
Request: the lead's dashboard walk (F-139), found on the sandbox.

## package/scope.yaml v1.54 (2026-12-11, lane DB2)
Identity: a dashboard is read as the app service principal (app_sp) everywhere the resolver reads it (explicit, domain and reverse reach); the caller's token reads Genie Agents only (user_token). The app's user API scopes carry no AI/BI dashboard scope, so the caller's token was refused for every dashboard. A route row's read_as is app_sp for a dashboard, user for a Genie Agent. Dashboard read failures are logged by error class only.
Request: the lead's dashboard walk (F-139), found on the sandbox: the picker listed the dashboard, but the scope excluded it as no_metadata_access.

## api/openapi.yaml v1.203 (2026-12-11, lane CH2)
Additive: DraftEdit gains op add_turn and turn (2..20): add_turn {question_id, turn, observation_ref, goal?} attaches a held live turn as the parent item's next turn; a plain item becomes a conversation whose turn 1 is its own question and ground truth; refused for a generated item. add_conversation stays in the contract; Chat no longer sends it.
Request: the human's CH-2 (2026-12-11).

## api/openapi.yaml v1.204 (2026-12-11, lane CV1)
Additive: a run map's question entry gains turns [{turn, path_ids}] (MapTurn, MapQuestion.turns), so a conversation's path is drawn per turn; DraftEdit.turn also applies to op edit (1 to 20): an edit naming a conversation's turn changes that turn's expected answer, facts or sources only. A conversation repeat counts as one ask (progress, publish), erroring only when no turn answered.
Request: the human's conversation-run reports (2026-12-11).

## package/diagnosis.yaml v1.29 (2026-12-11, lane CS1)
citation_match: an expected source of kind agent (a Genie Agent) is satisfied by citing the agent or a table or metric view the run's scope's resolution records for that agent (its own tables, or the table it was found from); with no record (a set with no scope) the match stays strict, and a fail names such agents in its evidence (agent_tables_unknown). Whether Genie One used the agent itself stays route_match's.
Request: the human's CS-1 (2026-12-11).

## api/openapi.yaml v1.205 (2026-12-11, lane PX1)
Descriptions only: a persona's data_grant setup step is ok only when every in-scope asset the probe reads is readable; one unreadable asset makes it missing with that asset's GRANT.
Request: the lead's persona run (2026-12-11).

## package/mlflow_conventions.yaml v1.70 (2026-12-11, lane PX1)
A persona's repeat is its own trace: trace.one_per is (run_id, question_id, repeat, persona); the g1e.persona tag is the observation's asker (base for the run's own group; traces written before keep "default").
Request: the lead's persona run (2026-12-11).

## api/openapi.yaml v1.206 (2026-12-11, lane SU1)
Additive: GET and PUT /api/genie-one-eval/settings/default-asking-group (admin-only PUT; 422 invalid_default_asking_group): the default asking group as an admin setting, its source, and on save the Act-as check's steps in words (never SQL); clearing it saves none, and a run then names its group.
Request: the human's SU-1 (2026-12-11).

## uc/genie_one_eval.yaml v1.80 (2026-12-11, lane SU1)
Additive, no DDL: app_settings gains the setting_key default_asking_group (the account group's name, or none); the newest row wins; app.yaml's G1E_DEFAULT_ASK_GROUP is saved once as the starting value when no row exists.
Request: the human's SU-1 (2026-12-11).

## package/benchmark.yaml v1.69 (2026-12-11, lane DB3)
Additive wording: a dashboard dataset's curated SQL has its bare table names completed by the dataset's catalog and schema (dashboard_dataset, and curated_sql's "as written"), so a dashboard written the way AI/BI dashboards are (bare names, catalog and schema as the dataset's defaults) routes as curated_sql at Defined instead of being refused curated_unparsed. One grammar: the names query_tables reads are the names completed.
Request: the lead's dashboard generate (2026-12-11) set aside every cell curated_unparsed; the human approved the dashboard proof (NR-1).

## package/scope.yaml v1.55 (2026-12-11, lane DB3)
Additive wording: curated.statements of a dashboard dataset hold its SQL with bare names completed by the dataset's catalog and schema (benchmark 1.69); generate's route step reads statements from here only. A resolution stored before this keeps its bare statement until the scope is resolved again.
Request: as benchmark v1.69.

## api/openapi.yaml v1.207 (2026-12-11, lane MX1)
Additive: MapQuestion and MapTurn gain optional expected_ids, the node ID of each source the question (or turn) expected, reached or not, once each in the question's order; a missing definition stays in missing_ids only. The Path map grades a reached node matched when it was expected (missing_ids alone, the missed subset, had been read as the whole expected set, so a question that missed nothing drew every source as "Extra, scope not known"). A map stored before this has no key; the screen falls back to missing_ids for it. Redaction clears or filters the field as it does path_ids, a redacted question's turns included. uc map_snapshots unchanged (graph_json defers to RunMap; schema_version 1).
Request: the lead's overnight walk (2026-12-11, NR-1): a fully matched question's Path map read "Extra" with a divergence at step 1.

## package/benchmark.yaml v1.70 (2026-12-11, lane DB4)
Additive: inferred.route_kinds gains curated_sql. A curated statement from a Genie Agent or dashboard found only from a table, uncertified and unconfirmed, is Inferred (1.36 D5, levels.source_level), and the item model now admits it (LEVELS_OF_KIND curated_sql: certified, defined, inferred), so the route's level and BenchmarkItem's rule agree. Before this, every such item was refused at build and the generate failed store: phase_error ValueError with nothing written.
Request: the lead's spare dashboard generate (2026-12-11, NR-1) failed at store after lane DB3 let the dashboard's statement route.

## api/openapi.yaml v1.208 (2026-12-11, lane CV2)
Additive, all optional: ConversationTurn.sources (the turn's own sources check, QuestionSources' rule on the turn's expected sources), ConversationTurnRepeat.error (why a turn's ask errored, ObservationError, the field a single question's repeat already has, from one reader), and QuestionSources.turn (for a conversation, the block reads its turns and names the turn its lists show; null for a single question). Redaction withholds each turn's sources.
Request: the lead's conversation run (2026-12-11, NR-1): the question's sources block read the conversation item's empty expectations, and an errored turn repeat said nothing.

## package/benchmark.yaml v1.71 (2026-12-11, lane DB5)
Wording, no field change: a curated statement over a table keys a cell only when it answers that cell (the cell's measure as its owner defines it, its grouping, filters and time grain; generate/curated_answer.py), else the table builder keys it (Defined from the owner's definition where there is one); several statements: the one that answers keys it, different answers are AmbiguousCurated, never a silent pick. The plan forecasts by the same function, so plan and route agree. A dashboard's dataset (a widget's input, often SELECT *) no longer keys every cell over its table.
Request: the lead's DB-5 (2026-12-11, in the night-close record), from lane DB4's finding on the spare dashboard generate.

## api/openapi.yaml v1.209 (2026-12-11, lane PX2)
Additive: PersonaVerdict gains access_reason (a fixed code, or null) and cant_tell (each asset whose access couldn't be told, with its code; withheld from a redacted question); RunSummary.personas is filled on GET /runs/{id} (declared in 1.85, never filled), each entry with its role group, status (ok or unknown, from the start's access read), checked_at, access_reason and cant_tell; the persona matrix counts each persona that asked a question, gains an overall cell per persona, and each row gains access_reason and not_evaluable_reasons.
Request: the human's PX-2/PX-3 (2026-12-11): the persona rerun fanned out right but every persona result read access_unknown with no reason, and no screen showed the persona results.

## package/benchmark.yaml v1.72 (2026-12-11, lane PX2)
Additive: persona_outcome's evidence gains access_reason (the start's code, or not_recorded when the run holds no entry for the persona) and cant_tell [{asset, reason}] (not_read when the record doesn't list the asset). The derivation is unchanged: every expected asset readable expects the answer, any missing one a refusal, anything else unknown, now with its code.
Request: as api v1.209.

## uc/genie_one_eval.yaml v1.81 (2026-12-11, lane PX2)
Additive, no DDL: runs.config_json.persona_access is documented (it was written by the app at start but not in the contract): each persona's role group and asset states, with reason (group_refused or read_failed:<Class>) and cant_tell codes (grants_unreadable, read_failed:<Class>, read_timeout, unsafe_name); the new key persona_access_reason (no_scope, scope_unpinned, scope_unresolved, read_failed:<Class>); prepare keeps both, and benchmark_key, when it rebuilds the config (it had dropped them).
Request: as api v1.209.

## package/scope.yaml v1.56 (2026-12-11, lane JL2)
The planner owns a question's structure (the human's JL-2): an identifier-like dimension is never grouped, compared, ranked, filtered on, drilled or shared by a ratio on a metric view either (as on tables); two parts that both count every row of one source table make no ratio; G9's count of every row with no filter and no breakdown also covers an owner-defined bare COUNT (question_rules.counts_every_row, read by qualify too). PLANNER_VERSION 8: a plan saved under 7 reads needs_recheck.
Request: the human's JL-2 (2026-12-11), from the yield investigation's cause 4.

## package/mlflow_conventions.yaml v1.71 (2026-12-11, lane JL2)
question_quality@5: the quality judge judges wording only (would a person ask it in these words, one reading given the definition, no hint of the answer); the structural rules left the prompt for the planner. Its input gains measure {name, definition} from the one place the key's definition comes from (levels.owner_definitions), or null. The four choices are unchanged; the generate job pins @5 and resolve registers it.
Request: as scope v1.56.

## package/benchmark.yaml v1.73 (2026-12-11, lane JL2)
Additive: the quality check's payload carries the measure's definition (question_quality@5); count_of_everything's rule reads question_rules.counts_every_row, shared with the planner; ExcludedDetail gains an optional undecidable (one lower_snake word, from the check's own detail; contracts.benchmark.undecidable_of), so a round_trip:undecidable set-aside says why.
Request: as scope v1.56; the undecidable word for the spare dashboard generate's 12 undecidable set-asides.

## api/openapi.yaml v1.210 (2026-12-11, lane JL2)
Additive, optional: GenerateExcludedDetail.undecidable and SetAsideQuestion.undecidable, the word a <check>:undecidable set-aside carries (one lower_snake word); the review and Benchmark screens say it in words.
Request: as benchmark v1.73.

## package/observation.yaml v1.35 (2026-12-11, lane CV3)
Additive: error.code gains conversation_not_continued, for a follow-up turn sent a conversation whose ask result names another conversation, or none (rules/asks.continued); the turn is status error, retryable false, with fixed words; its answer, evidence and the conversation it landed in are kept; scorers read it not evaluable with that reason, never a pass.
Request: the lead's conversation run (2026-12-11, NR-1): turn 2 of one repeat polled a response its conversation didn't hold (HTTP 404).

## serving/genie_one_mcp.yaml v1.5 (2026-12-11, lane CV3)
Every later call of an ask (poll, settle, cancel, query result) names the ids its own genie_ask returned; an ask result with no conversation_id or response_id fails the repeat at once as tool_error and nothing is polled.
Request: as observation v1.35.

## package/scope.yaml v1.57 (2026-12-11, lane JL3)
The default plan phrases a scalar aggregate (a total or average with no grouping and no grain) with a period: the latest complete year or quarter a period dimension's values hold, else the calendar year before the plan's day on the asset's one date column; an asset with no date column, or two, keeps the cell as before; a cell already filtered on the period's dimension gets no second filter. PLANNER_VERSION 9.
Request: the human's JL-3 (2026-12-11): a question with no period is ambiguous, so the planner names one (the yield investigation's cause 5).

## package/scope.yaml v1.58 (2026-12-12, lane SC1)
Additive, optional: readiness.scope_check.planner_version, the PLANNER_VERSION of the default plan the check forecast; the engine stamps it on every check, and a check stored before this reads none.
Request: the lead's dev walk (2026-12-12, W23): a stored check described an older plan above the current default plan with no note.

## api/openapi.yaml v1.211 (2026-12-12, lane SC1)
Additive, optional: ScopeCheck.planner_version mirrors scope 1.58; the Plan step says "This check is from an earlier plan. Re-check to update it." when the check names no planner or an older one than the plan shown.
Request: as scope v1.58.

## api/openapi.yaml v1.212 (2026-12-12, lane W20)
Additive: a brief is proposed in the background. POST /scopes/{scope_id}/plan/brief/proposals (proposePlanFromBrief) answers 202 with a BriefProposal (proposing); GET .../proposals/{proposal_id} (getBriefProposal) reads it as it stands (proposing, proposed with its unsaved Plan, or failed with a BriefFailure code: model_timeout, model_rate_limited, model_unavailable, brief_call_failed, proposal_timed_out, asset_outside_scope, brief_invalid, scope_not_found, scope_not_resolved, semantics_missing, upstream_error). A proposal is its caller's and its scope's only and is never stored; the saved plan changes only on PUT /plan. planFromBrief is deprecated, unchanged, and no longer reads join evidence.
Request: the lead's dev walk (2026-12-12, W20): the brief's model call ran past the platform's 30 s request limit and the screen said only "Couldn't propose a change."

## api/openapi.yaml v1.213 (2026-12-12, lane BR2)
Additive: BriefFailure gains rule (required, nullable), the fixed code of the brief rule a refused proposal broke (scope 1.59 brief_rules); set for brief_invalid and asset_outside_scope, null otherwise. A proposal makes at most two model calls (one repair).
Request: the lead's dev re-walk (2026-12-12): an ordinary steer ("more work orders and defects, fewer reliability") was refused brief_invalid after about 3 minutes.

## package/scope.yaml v1.59 (2026-12-12, lane BR2)
New brief_answer (the brief's input now carries the current plan's cells; the answer is new targets by cell_id or new cells, read tolerantly; a refused answer gets one repair call naming its rule) and brief_rules (17 codes: brief_empty, brief_names_outside_asset, answer_not_json, answer_shape, no_cells, unknown_cell, cell_fields, answer_names_outside_asset, shape_or_route_type, cross_asset, time_grain, target_count, measure, group_by, filter, rubric_items, no_questions). plan_brief@2.
Request: as api v1.213.

## api/openapi.yaml v1.214 (2026-12-12, lane GR3)
Wording only, no shape change: a run start's refusal detail carries no SQL (its statements are in unreadable and run_grants, shown as a copyable block); on a SQL grant row whose app application ID is unresolved, the first line is a "-- Replace" comment saying what to put in its place; the Domains row is numbered Discover steps (Unity Catalog has no SQL grant on a domain); CurationAction.grant follows scope 1.60.
Request: the human (2026-12-12): grant statements a user can copy and paste, with the app's service principal filled in.

## package/scope.yaml v1.60 (2026-12-12, lane GR3)
Wording only: a request_access action's grant names the app's service principal application ID when the app knows it, else the placeholder with a "-- Replace" comment line first; each USE CATALOG and USE SCHEMA appears once.
Request: as api v1.214.

## package/diagnosis.yaml v1.30 (2026-12-13)
For a completed persona turn with expected data assets, `exact.conversation@2` uses the recorded
refusal verdict when access requires refusal. Unknown required access prevents a pass (`access_unknown`,
optional `access_unknown_turns` in evidence). A known wrong turn still fails. A persona access finding
needs persona evidence, not the app's visibility. No schema migration, regrade or change to main-group accuracy.
Request: human decision on F-100/F-105, 13 December, after M11 review.

## api/openapi.yaml v1.215 (2026-12-13)
Eval-to-Fix T2–T4 (F-089/117): optional, read-only `QuestionDetail.review_step` for Questions
and the existing Chat detail tool. Omit on redaction. Older readers ignore it. No stored fields,
new privileges, score changes, or permission to create or apply a recommendation.

## package/diagnosis.yaml v1.31 (2026-12-13)
T3/T5, human decision: preserve findings without inferring the editable target from them.

## package/seeded_defects.yaml v1.6 (2026-12-13)
T3/T5, human decision: three catalogue controls must find the problem but generate no edit.

## package/recommendation.yaml v1.15 (2026-12-13)
T2/T9, human decision: optional internal, versioned prediction links. Consumers are grade,
publish and the app reader. No permissions, raw answers, new actions or changes to RT-1.

## package/benchmark.yaml v1.74 (2026-12-13)
T4a/b, human decision: confirmed qualified recurring calculation and approval coverage per
member for curated save, review and prepare. Legacy correction fields retain their meanings.

## package/question_set.yaml v1.33 (2026-12-13)
T4a, human decision: optional recurring selection on a generated draft's owner save.

## uc/genie_one_eval.yaml v1.82 (2026-12-13)
T2/T4/T9, human decision: nullable decision coverage, prediction in expected effects and
optional direct counts alongside retest details. Readers and compatible schema before writers.

## api/openapi.yaml v1.216 (2026-12-13)
T2/T4/T9, human decision: refuse hidden changes before recording them. Optional generated
draft calculation choices, versioned approval counts and direct evidence for the affected viewer.

## api/openapi.yaml v1.217 (2026-12-13)
T4b, approved member-specific coverage: optional BenchmarkItem.awaiting_approval. A mixed
pattern can contain both automatically ready and waiting members with the same review tag.

## uc/genie_one_eval.yaml v1.83 (2026-12-13)
T2/T9, M11 correction to the approved versioned comparison. Pin proposal and membership
at application and bind the direct result to that application and run pair. Compatible
readers and separately approved nullable column required before activation.

## api/openapi.yaml v1.218 (2026-12-13)
T9, M11: optional verification_run_id on listRunRecommendations for the historical
pair. Keep the default latest-state read, caller restrictions and RT-1 unchanged.

## api/openapi.yaml v1.219 (2026-12-13)
T4a/T9, M12: draft list and Ground truth use optional DraftSummary.revision_saved to
distinguish a new correction from a retry. Summary and Report read optional
RunRecommendations.compared_fixes for a verified pair with a different proposal run.
Do not mix these with the baseline's own suggestions or report a direct check.

## uc/genie_one_eval.yaml v1.84 (2026-12-14)
Task 2A: additive UC Delta schema for versioned, staged, integrity-verified authoritative
evaluation results. Appends nullable `publication_required_version`, `publication_id` and
`publication_meta_json` to `runs`; adds `question_evaluation_results` and
`run_evaluation_results` keyed by `(run_id, publication_id, ...)`; defines logical views
`eval_question_results`, `eval_run_measures`, `eval_review_findings` and `eval_fix_outcomes`
over committed runs (`r.publication_id IS NOT NULL AND t.publication_id = r.publication_id`).
No destructive DDL, no new privileges, no raw judge text or personal feedback in published rows.

## api/openapi.yaml v1.220 (2026-12-14)
Task 3: additive, permission-filtered, publication-aware review read model. Adds optional
`include_review` query parameter (default false) to `listRunRecommendations`, new schemas
`PublicationInfo`, `ReviewReason` (closed 12-code vocabulary), `ReviewItem` and `RunReview`,
optional `review` and `publication` on `RunRecommendations`, optional `review_findings` and
`publication` on `QuestionDetail`, and optional `publication` on `RunDetail` and `Scorecard`.
Absent `review` means unavailable, never clean; redacted questions omit `review_findings` and
withheld questions never expose counts or reasons.

## uc/genie_one_eval.yaml v1.85 (2026-12-14)
Task 6A.1: defines the separate governed Advisor serving schema (`advisor_serving_schema`,
default `genie_one_eval_advisor`, never the engine schema) with four caller-aware views
(`advisor_run_measures`, `advisor_question_results`, `advisor_review_findings`,
`advisor_fix_outcomes`) over committed Task 2A publications only. Enforces caller OBO identity,
holdout redaction, disputed-benchmark exclusion, both-side comparison authorization and NULL
unknown totals when restricted members exist; forbids raw answers, traces, artifacts, SQL,
judge prose and owner emails. No automatic DDL execution.

## serving/eval_advisor.yaml v1.0 (2026-12-14)
Task 6A.3: serving contract for Genie One Eval Advisor Agent mode
(`POST /api/2.0/genie/agents/{agent_id}/responses` with `stream: true`, `execution_mode: STANDARD`
and explicit `POST .../conversations/{conversation_id}/responses/{response_id}/cancel`). Caller OBO
token only (`genie` scope, zero SP fallback, zero automatic paid retry). Strict fragmented SSE
frame parser requiring strictly increasing `sequence_number`, matching IDs, bounded bytes, and
terminal `response.completed`; rejects interactive tool/approval/sign-in requests fail-closed.

## api/openapi.yaml v1.221 (2026-12-14)
Task 6A.3-6A.4: additive, OBO-only Eval Advisor review chat endpoints
(`POST /api/genie-one-eval/chat/review/turn`, `GET /api/genie-one-eval/chat/review/sessions/{session_id}`,
`POST /api/genie-one-eval/chat/review/sessions/{session_id}/turns/{turn_id}/cancel`) and schemas
(`ReviewChatTurnRequest`, `ReviewChatTurnCancelResponse`, `ReviewChatSession`, `ReviewChatMessage`,
`ReviewChatDestination`, `ReviewChatEvidenceRef`, `ReviewChatGuideRef`). Strictly filters SSE
events pre-wire so raw upstream deltas, reasoning, tool I/O, SQL, tables, and unverified links
never reach the browser.

## api/openapi.yaml v1.222 (2026-12-15)
Diagnosis & review §8 (additive): optional `question_label` on `ReviewItem` carrying the visible
question text (trimmed single-line label; omitted for withheld or held-out items) so Review queues
across Benchmarks and Runs render meaningful labels without per-question waterfalls.

## api/openapi.yaml v1.223 (2026-12-15)
Diagnosis & review §11 contract parity: align `ReviewChatTurnRequest.run_id` and
`ReviewChatSession.run_id` UUID pattern with `backend/models.py`'s `_UUID` and required-field parity.

## uc/genie_one_eval.yaml v1.86 (2026-12-15)
Task 2A, offline M9-7: version 2 of the existing publication JSON pins each member's
proposal content, eligibility and confidence and both revisions of each proven verification.
No new columns, migration, historical rewrite or activation. V1 remains readable.

## api/openapi.yaml v1.224 (2026-12-15)
Task 6A.3–4, offline M9-6/8: review turns may pin the displayed publication,
benchmark and version, positive repeat and turn, and a specific proposal retest.
The server resolves these references against the authorized run and binds them to the turn.

## uc/genie_one_eval.yaml v1.87 (2026-12-15)
Task 2A/6A.1: the four logical SQL projections verify committed member sets and
content before exposing results. Fix outcomes require both V2 verification revisions.
The governed projections reuse this SQL. No table changes or installation.

## uc/genie_one_eval.yaml v1.88 (2026-12-15)
Task 2A, offline M9-7: bind V2 base-asker eligibility to the originally recorded
group. Both revisions of a group comparison must prove the same binding. The
optional digest adds no column or principal text. No migration or backfill.

## uc/genie_one_eval.yaml v1.89 (2026-12-15)
Task 2A, offline M9-7: append nullable verifications.publication_id, extend the
logical key for insert-only revisions and pin content-addressed reports with
output_version and report_sha256. Historical rows keep their null key. Readers
must precede storage and all incompatible writers must be retired before use.

## api/openapi.yaml v1.225 (2026-12-15)
Task 6A.5, offline M9-6/8: optional caller-specific advisor_enabled on the
existing config response. Off unless explicitly available. No live binding.

## uc/genie_one_eval.yaml v1.90 (2026-12-15)
Task 2A, M11: reject incomplete or malformed output pins at the shared SQL
commit gate. Only headers with both keys absent are historical. No DDL change.

## uc/genie_one_eval.yaml v1.91 (2026-12-15)
Task 2A, M12: require exactly 64 characters in a report digest. A regex
end anchor alone can accept a trailing line break. No storage change.

## serving/eval_advisor.yaml v2.0 (2026-12-15)
Task 6A.3, M9-6 offline only. One user message with input_text replaces
string input. Remove stream and warehouse_id. Bind indexed activity to
terminal output and Stop to the returned space, conversation and message.
No change to the Workbench HTTP API, no managed binding or sends.

## serving/eval_advisor.yaml v2.1 (2026-12-15)
Task 6A.3, M11: the response schema covers both documented v2 variants.
Distinguish the turn envelope from the uppercase Stop receipt, including
its required IDs. Same consumers, requests and managed operations.

## api/openapi.yaml v1.226 (2026-12-16)
Chat §10.4 (additive): `Genie-One-Eval-Reply-Format: blocks-v1` on review turn
POST (including replay) and session GET permits optional `ReviewChatMessage.blocks`
only for reproducible, verified assistant replies after reauthorization. One optional
binding pairs a cited handle with an existing typed destination. Preserve legacy
content and fallback; no new POST, stored history change or migration.

## api/openapi.yaml v1.227 (2026-12-16)
Additive: optional `Draft.revision_saved` on draft reads and edit replies, as
`DraftSummary.revision_saved` (1.219). A Save of an already saved revision replies
with `base_version`; a client now confirms that reply exactly instead of refusing
it. No stored data, route or request change.

## uc/genie_one_eval.yaml v1.92 (2026-12-16)
Additive, no DDL: app_settings gains the key `publication_writer`. Its newest value
`single_install` lets the runner of one dev installation mark and publish runs without a
protected wheel's rollout file. Unset, unreadable or any other value is off, and a rollout
file, when present, is still checked. The human's ruling for dev and sandbox testing.

## uc/genie_one_eval.yaml v1.93 (2026-12-16)
Additive, no DDL: app_settings gains the key `advisor_binding`, written by the admin's
single-install provisioner. Its value is a JSON object with exactly the dedicated Advisor's
agent, warehouse, serving schema, guide volume and both hashes. At startup the app reads
back every object exactly and checks each viewer live; any mismatch leaves the Advisor off.

## api/openapi.yaml v1.229 (2026-12-17)
Additive: optional `ReviewChatMessage.note` on a verified Advisor reply, at most 280 characters:
the Agent's own one or two sentences, kept only when every number and question it names is in
the turn's evidence and the recorded facts don't contradict it; otherwise the note is dropped and
the server-rendered reply stands. It's stored with the reply and checked again on replay.

## uc/genie_one_eval.yaml v1.94 (2026-12-17)
No DDL: publishing is on by default. With no `publication_writer` row, the runner marks and
publishes new runs as with `single_install`, and the app creates the publication storage
(runs' publication columns, `question_evaluation_results`, `run_evaluation_results`) at
startup in the engine schema, owned by the app. A newer row with any other value turns it
off; an unreadable setting is off. The full install now writes `advisor_binding` itself,
after the app's first start.

## api/openapi.yaml v1.228 (2026-12-17)
Additive: optional `DraftEditResult.proposed_facts`. After an `accept_answer` edit, up to four
checkable facts drawn deterministically from the kept answer's lead (no model call), for
the author to confirm, edit or remove. Nothing is saved until confirmed. Diagnosis plan
§9 Phase 1, the root cause behind Task 5.

## api/openapi.yaml v1.230 (2026-12-22)
Behaviour, no schema change: `DraftEdit` with `op: edit` and a `turn` may now also set that
conversation turn's `expected_tools` (the whole list; empty clears it). Before, a turn's tools were
fixed by the answer it kept and an edit naming them was refused. A turn's tools are graded per turn
by the Tools check (`QuestionTurn.as_question`), so a person can now remove a tool a kept answer
happened to use. Like an item's, they leave the turn's verdict as it is. A turn's question and
personas are still refused. The chat's `set_expected_tools` takes the turn the same way.

## api/openapi.yaml v1.231 (2026-12-22)
Additive: `GET /api/genie-one-eval/groups/mine` (`listMyGroups`, `MyGroups`, `MyGroup`). The
picker's list of the person's own account groups a run could ask as, so a person chooses a group
instead of typing its name: membership from their own identity, each group looked up in the
directory, never admins, users, account users or a workspace-local group. `default` names the
admin's default asking group. A group chosen from the list is still checked with `checkGroup`, and
any other group can still be typed. The request came from a screenshot of the Run panel's empty
"Name a group" field.


## package/mlflow_conventions.yaml v1.72 (2026-12-22)
The Correctness judge is `correctness@6`: one holistic judge. Every expected fact is judged strictly, and the
expected response by meaning: the same conclusion, scope and definitions on what the question asks. Side context
the answer adds or leaves out, wording and layout don't count; a contradiction, another figure or measure given as
the answer, or another scope, definition, period or unit does. Its inputs are unchanged, and `expected_response`
is fenced as data (`GraderPrompt.fenced`), like the answer: it's an earlier Genie One answer a person kept.
- **Why:** `correctness@4` (ADR-112 phase 2a) required every statement of the expected response. A Chat question
  graded Right keeps Genie One's whole answer, so its side notes became requirements, and a later right answer that
  left one out was wrong (the dev Southwest walk, 2026-12-22; the dev net-sales Wrong, 2026-12-17).
- **Gate:** the live gate (`tests/unit/test_correctness_v6_gate_live.py`) on dev's gateway route, over the labelled
  set (now with 14 holistic pairs) and the Task 7 failure-mode suite's decidable cases: 73 of 73, kappa 1.0, no wrong
  answer passed. `correctness@4` on the same cases: kappa 0.70, 9 right answers failed. The suites are synthetic.
- **Consumers:** `scorers/prompts` (`CORRECTNESS`), `scorers/ai.py` (`Judge.ask` fences `prompt.fenced`).

## package/diagnosis.yaml v1.32 (2026-12-22)
The route is a requirement, on every question. `route_match`'s `route_differs` and `off_route` both make the
question a miss (`makes_miss: true`), and a question with an answer check whose `route_match` failed is wrong
(`rules/answer.py` `answer_verdict`): the right answer by another route is a wrong answer. A curated question whose
`expected_route` names a Genie Agent fails `route_differs` when its path, with citations, reaches no Genie Agent
(before: not evaluable, `no_agent_reached`); its evidence names what it reached instead (`route_differs.reached`).
`off_route` holds step 3 with no rule, so it isn't placed (`no_rule`); its best-asset finding is unchanged.
A curated question with no `expected_route` and exactly one Genie Agent among its `expected_sources` expects that
agent as its route (`expected_agent_route`): Chat's Right keeps the agent the answer cited as an expected source, so
existing benchmarks need no new field and count the route from their next run. Two agents derive no route.
- **Why:** the human, 2026-12-22: Genie One answered a question whose kept answer went through a Genie Agent straight
  from that agent's metric view, and that should be wrong. Reverses 1.7's "off_route never makes a miss" and 1.11's
  not-evaluable "no agent reached".
- **Consumers:** `scorers/sources.py`, `rules/answer.py`, `rules/published_results.py` (`is_miss_check`),
  `rules/review.py`, `attribution/rules.py`; earlier publications are unchanged.

## api/openapi.yaml v1.232 (2026-12-22)
Additive: optional `QuestionDetail.verdict_reasons` (`VerdictReason[]`, at most 4). For a Wrong answer, one line per
requirement it missed: its route (`route_match`, diagnosis 1.32, naming what the answer reached instead), the
reference rows, an expected value it doesn't state, or the Correctness judge's verdict. Each line is built from the
check rows' own evidence, never from a judge's prose: Task 4's gate (2026-12-14) keeps AI reviewer notes off the
screen until a note is cleared, and that's unchanged. Absent for any other verdict and for a conversation.
- **Why:** a run showed Wrong with no reason, beside labels from checks that don't decide the verdict (the dev
  Southwest walk, 2026-12-22).
