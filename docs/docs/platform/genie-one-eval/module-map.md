---
sidebar_position: 3
description: "Every module of the Genie One Eval engine, what it does, whether it does I/O, and the tests that import it; then the backend services and the frontend areas."
---

# Module map

This page is generated from the code: each row's description is the module's own docstring summary, its I/O column comes from `scripts/tools/purity_map.py`, and its tests are the test files that import it. When a module changes, update its docstring; the [architecture page](./architecture.md) explains how the modules fit together.

The engine lives in `packages/genie-one-eval/src/genie_one_eval/`. **I/O** reads `pure` (no I/O: test it directly), `net` (network: MLflow, the SDK, HTTP), `fs` (files), `proc` (subprocesses), `adapter` (I/O only through an injected client) or `clock` (reads the time).

## Package root

Modules at the package root: the public API, the asking and history steps, settings, ownership and keys.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `__init__.py` | Genie One Eval: asks Genie One a known question set, grades the answers and the path to them, and recommends context fixes to the people who own them. | pure | - |
| `api.py` | Public Python API. | pure | `test_adr118_prepare_stops_early.py`, `test_s005_wiring.py`, `test_wi_m1_review_r1.py` and 2 more |
| `app_settings.py` | The app's own settings (uc 1.74 app_settings), one home for each. | pure | `test_ts1_app_settings.py`, `test_wi_l3_trace_raw_shape.py` |
| `ask.py` | One question's ask, as a package function. | pure | `test_wi_m3_05_ask_direct.py`, `test_wi_m3_05_rest_of_52.py`, `test_wi_m3_06_seam.py` |
| `diagnostics.py` | MLflow's and the Databricks SDK's own diagnostics, withheld at their source. | net | `test_wi_m2_25_diagnostics.py` |
| `domain_names.py` | A domain's name as a person reads it, the one rule for every reader of the Domains list. | pure | `test_q26_domain_names.py` |
| `errors.py` | The engine's named stops, with no dependencies, so any module can raise one. | pure | `test_lane_b28p_group_ask.py`, `test_single_attempt_asking.py`, `test_wi_m3_05_ask_as_persona.py` and 5 more |
| `eval_identity_snapshot.py` | What the evaluation identity can see of Genie Agents and dashboards. | adapter,clock | - |
| `group_ask.py` | A run's asks as its asking groups, through one-time asking runs. | adapter,clock | `test_fd17_guardrail_switch.py`, `test_lane_b28p_group_ask.py`, `test_wi_m1_08_job_phases.py` and 1 more |
| `history.py` | Clearing the asking group's Genie One history before its asks. | pure | `test_wi_m2_29_client.py`, `test_wi_m2_29_guard.py`, `test_wi_m2_29_history.py` and 1 more |
| `inventory.py` | The answer inventory: what a right answer uses beside what one repeat used, the one builder for the grade and the view. | pure | `test_q26j_scope_match.py` |
| `persona_ask.py` | Who each question is recorded as asking, failing closed. | pure | `test_adr113_turn_judges.py`, `test_adr120_p6_persona_recommend.py`, `test_cv3_follow_up_conversation.py` and 8 more |
| `pins.py` | The run's timezone and warehouse pins. | pure | - |
| `pipeline.py` | Phase orchestration used by the job tasks and by tests. | clock | `test_adr113_conversation_run.py`, `test_adr113_turn_judges.py`, `test_adr_112_authored_prepare.py` and 64 more |
| `review_rule.py` | Review and prepare use the same member evidence. Examples are for display only. | pure | - |
| `run_keys.py` | Keys recomputed when a run starts. | pure | `test_f082_special_generate.py`, `test_generated_answer_controls.py`, `test_lv1_draft_not_checked.py` and 2 more |
| `scope_ownership.py` | Scope ownership and view-time redaction. | pure | `test_wi_m3_22_scope_owners.py` |
| `sqlcheck.py` | A small Databricks SQL tokenizer for the engine's statement checks. | pure | `test_db3_dashboard_bare_names.py`, `test_lane_m4_route_error_classes.py`, `test_wi_m3g_03_measure_sql.py` and 4 more |

## `advisor/`

The Eval Advisor's portable definition and its knowledge bundle.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `advisor/__init__.py` | Portable Genie One Eval Advisor definition & managed-volume knowledge bundle. | pure | - |
| `advisor/definition.py` | Portable, deterministic Genie One Eval Advisor Agent definition. | pure | `test_advisor_definition.py`, `test_advisor_examples.py`, `test_advisor_managed.py` |
| `advisor/knowledge.py` | Deterministic managed-volume knowledge bundle builder & whole-volume validator. | fs | `test_advisor_knowledge.py`, `test_eval_advisor.py` |
| `advisor/managed.py` | Offline Genie v2 handoff, not a provisioning client or a qualification check. | pure | `test_advisor_managed.py` |

## `attribution/`

Combining repeats, diagnosis rules and persona memory.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `attribution/__init__.py` | Attribution: combining repeats; the step decision table arrives. | pure | `test_fx1_access_persona.py`, `test_l5_persona_model.py`, `test_rules_citations.py` and 4 more |
| `attribution/combine.py` | Combining repeats into a question's verdict. | pure | `test_direct_publication.py`, `test_eval_to_fix_inventory.py`, `test_eval_to_fix_review.py` and 5 more |
| `attribution/memory.py` | Persona memory: isolation, recall and carry-over, reported and never scored. | pure | - |
| `attribution/rules.py` | Rules-based diagnosis (package/diagnosis.yaml@1). | pure | `test_adr120_p6_persona_recommend.py`, `test_eval_to_fix.py`, `test_eval_to_fix_context.py` and 19 more |

## `contracts/`

The versioned record shapes, mirroring `contracts/package/*.yaml` and `contracts/uc/`.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `contracts/__init__.py` | Versioned data shapes the modules exchange. Every persisted shape carries schema_version. | pure | `test_db3_dashboard_bare_names.py`, `test_db4_curated_inferred_store.py`, `test_eval_to_fix_inventory.py` and 73 more |
| `contracts/benchmark.py` | Benchmark shapes (contract package/benchmark.yaml@1.5). | pure | `test_adr_112_curated_version.py`, `test_db4_curated_inferred_store.py`, `test_f082_special_generate.py` and 37 more |
| `contracts/checkable.py` | The grammar of a fact's numbers and quoted values, and the one checkability rule (question_set 1.11). | pure | `test_fact_proposals.py` |
| `contracts/diagnosis.py` | Diagnosis, schema_version 1 (contract package/diagnosis.yaml@1). | pure | `test_adr120_p6_persona_recommend.py`, `test_adr120_step3_gso_handoff.py`, `test_adr120_step5_repeatability.py` and 30 more |
| `contracts/fact_proposals.py` | Facts proposed from an answer graded Right. | pure | `test_fact_proposals.py` |
| `contracts/fix_catalogue.py` | One row per fix kind, in CM-1's layer order. | pure | `test_adr120_step3_gso_handoff.py`, `test_adr120_step5_repeatability.py`, `test_fx1_access_persona.py` |
| `contracts/live.py` | The Chat 3 live ask's shared facts (contract uc 1.43 runs.config_json, api 1.90, mlflow_conventions 1.26). | pure | - |
| `contracts/mlflow_conventions.py` | Every MLflow name the engine writes or reads (contract package/mlflow_conventions.yaml@1.5). | pure | `test_adr113_turn_judges.py`, `test_p0_grade_trace_sync.py`, `test_px1_persona_feedback.py` and 9 more |
| `contracts/observation.py` | Observation, schema_version 1 (contract package/observation.yaml@1.13). | pure | `test_b27_snippet_blocks.py`, `test_cs1_agent_tables.py`, `test_cv1_conversation_path.py` and 112 more |
| `contracts/persona.py` | Persona expectations (contract package/question_set.yaml@1.7 `personas`, uc personas). | pure | `test_eval_to_fix_context.py`, `test_eval_to_fix_inventory.py`, `test_g10_group_traces.py` and 4 more |
| `contracts/question_set.py` | Question set, schema_version 1 (contract package/question_set.yaml@1.7). | pure | `test_adr113_conversation_run.py`, `test_adr113_turn_judges.py`, `test_adr120_p6_persona_recommend.py` and 105 more |
| `contracts/recommendation.py` | Recommendation, schema_version 1 (contract package/recommendation.yaml@1). | pure | `test_adr120_step3_gso_handoff.py`, `test_direct_publication.py`, `test_j1_seeds_shape.py` and 18 more |
| `contracts/rows.py` | Cell normalization and the row hash shared by the target and the row check. | pure | `test_eval_to_fix_review.py`, `test_generated_answer_controls.py`, `test_generated_ground_truth_journey.py` and 10 more |
| `contracts/run.py` | RunConfig and run statuses. | pure | `test_adr113_turn_judges.py`, `test_deployed_rollout.py`, `test_f2_reimport.py` and 22 more |
| `contracts/scope.py` | Scope shapes (contract package/scope.yaml@1.10). | pure | `test_db5_curated_answers_cell.py`, `test_f082_follow_up_plan.py`, `test_g4_meaningful_measures.py` and 23 more |
| `contracts/score.py` | Score: one check outcome, one row of `scores` (contract uc/genie_one_eval.yaml@1). | pure | `test_adr120_p6_persona_recommend.py`, `test_advisor_views.py`, `test_direct_effect.py` and 40 more |
| `contracts/source_kinds.py` | The asset-kind to expected-source mapping: the one public home. | pure | - |
| `contracts/target.py` | A run's Genie One target as the record and the words name it (uc runs.config_json.target, api). | pure | `test_fd17_guardrail_switch.py` |

## `datasets/`

Question-set loaders: YAML files in the `question_sets` volume and MLflow evaluation datasets.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `datasets/__init__.py` | Question-set loaders: yaml.py; MLflow evaluation datasets arrive. | pure | `test_adr113_conversation_run.py`, `test_adr_112_authored_records.py`, `test_lane_b11_fake_mlflow.py` and 7 more |
| `datasets/mlflow_uc.py` | MLflow evaluation datasets backed by Unity Catalog, one per YAML version and set kind. | adapter,clock,net | `test_adr_112_authored_prepare.py`, `test_adr_112_correctness_expected_response.py`, `test_adr_112_curated_version.py` and 17 more |
| `datasets/yaml.py` | Question sets from YAML files in the `question_sets` volume. | fs | - |

## `experiments/`

Offline experiments. Nothing in production imports this package; a unit test guards that.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `experiments/__init__.py` | Offline experiments behind a human gate. Nothing in production imports this package (a unit test guards it). | pure | `test_structured_judges.py`, `test_task7_judge_fields.py`, `test_task7_trial.py` and 1 more |
| `experiments/structured_judges.py` | Arm B+ (offline only): candidate structured Correctness and Groundedness judges. | pure | - |
| `experiments/structured_trial.py` | Arm B+ trial runner: the three arms and the official judge on the synthetic failure-mode suite. | fs | - |

## `generate/`

Benchmark generation for a scope: resolve, read semantics, plan, route, phrase, qualify, store.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `generate/__init__.py` | Scoped benchmark generation: resolve, plan, route, phrase, qualify. | pure | `test_adr_112_curated_version.py`, `test_br2_brief_steer.py`, `test_db3_dashboard_bare_names.py` and 96 more |
| `generate/agent_ask.py` | The Genie Agents Conversation API through the Databricks SDK (`w.genie`), for a hand-off cell's route (`route.route_agent`). | clock | - |
| `generate/agent_questions.py` | A hand-off cell's question. | pure | - |
| `generate/agent_semantics.py` | A Genie Agent's owner definitions, from its serialized space (package/scope.yaml 1.7 `agent_semantics`). | pure | `test_wi_m3g_31_agent_semantics.py` |
| `generate/cross_asset.py` | Cross-asset family 1 (benchmark 1.31; mlflow_conventions 1.25): the phrase, the closed-plan round trip, the qualification and the stored item. | pure | `test_generation_quality_cases.py` |
| `generate/curated_answer.py` | Whether a curated statement answers a table cell (package/benchmark.yaml 1.71). | pure | - |
| `generate/curated_sql.py` | Curated SQL from a Genie Agent's benchmarks and a dashboard's datasets (package/benchmark.yaml 1.0 `curated_sources`, `GoldenRoute.curated`, `Provenance.source`). | pure | `test_db4_curated_inferred_store.py`, `test_generation_quality_cases.py`, `test_wi_m3g_02_resolve.py` and 6 more |
| `generate/dashboard_semantics.py` | A dashboard's owner definitions, from its serialized body. | pure | `test_db5_curated_answers_cell.py`, `test_wi_m3g_32_dashboard_semantics.py` |
| `generate/follow_up.py` | Follow-up items. | pure | - |
| `generate/identity.py` | An item's deterministic ID. | pure | `test_db4_curated_inferred_store.py`, `test_wi_m3g_07_follow_up.py`, `test_wi_m3g_10_phases.py` |
| `generate/join_evidence.py` | The evidence a cross-asset join rests on (benchmark 1.31). | pure | `test_gq4_generate_quality.py`, `test_jl2_planner_structure.py`, `test_lane_m9_cross_listed_twice.py` and 4 more |
| `generate/kinds.py` | The route kinds generate builds (benchmark 1.50's `not_built`). | pure | - |
| `generate/levels.py` | Answer-key levels. | pure | - |
| `generate/measure_sql.py` | One read-only SELECT over a metric view, with no model call. | pure | `test_mv_lint.py`, `test_wi_cross_04_route.py`, `test_wi_m3g_03_measure_sql.py` and 5 more |
| `generate/mv_lint.py` | How to query a metric view: the one rule text every SQL-writing prompt sends, and the lint that holds model SQL to it before the warehouse sees it (package/benchmark.yaml 1.8). | pure | `test_wi_m3g_05_route.py` |
| `generate/phrase.py` | The phraser: one question from a golden route's meaning, never its key. | pure | `test_g4_meaningful_measures.py`, `test_generation_quality_cases.py`, `test_jl3_planner_period.py` and 9 more |
| `generate/plan.py` | The coverage plan and its cost estimate. | pure | `test_g13_detail_unread.py`, `test_generation_quality_cases.py`, `test_wi_m3g_02_resolve.py` and 6 more |
| `generate/ported/__init__.py` | Pure modules ported from the Ontology Map; each header names its source. | pure | `test_db4_curated_inferred_store.py`, `test_wi_m3g_02_certification.py`, `test_wi_m3g_04_plan.py` and 6 more |
| `generate/ported/benchmark_checks.py` | SQL shapes that can't give a stable key (`deterministic`). | pure | - |
| `generate/ported/certification.py` | Certification status from an asset's tag rows. | pure | - |
| `generate/ported/concepts.py` | The canonical concept identity behind `pattern_id`, which `duplicate` compares. | pure | - |
| `generate/ported/pagerank.py` | Asset centrality on the lineage graph: PageRank, degrading to degree. | pure | - |
| `generate/ported/repair.py` | The bounded repair pass. | pure | - |
| `generate/ported/usage.py` | Usage normalisation: canonical asset names and 30-day use as a planning weight. | pure | - |
| `generate/qualify.py` | Qualification's gate. | pure | `test_fd11_judge_sampling.py`, `test_g2_quality_completer.py`, `test_g4_meaningful_measures.py` and 6 more |
| `generate/qualify_checks.py` | Qualification's deterministic checks. | adapter | `test_db4_curated_inferred_store.py`, `test_f082_special_gate.py`, `test_lane_m4_route_error_classes.py` and 7 more |
| `generate/question_rules.py` | The rules that decide a cell can't make a question, each in one place, read by the planner (which then never plans the cell) and by qualify (which sets such a candidate aside). | pure | - |
| `generate/read_errors.py` | The error classes a metadata read names when it fails (the class only, never the upstream message). | adapter | - |
| `generate/recurring.py` | Confirmed measure changes on a generated version (benchmark 1.74). | pure | - |
| `generate/reply.py` | A model's reply as the generate job's parsers read it. | pure | - |
| `generate/route.py` | Golden routes and their keys (05.2 and 05.5), to /sprints/008/ai-engineer/ 3.1 and 3.2. | pure | `test_f082_special_generate.py`, `test_g11_grouped_fields.py`, `test_g5_grouped_cross.py` and 10 more |
| `generate/scope.py` | Resolve a scope definition to a closed asset list, and its readiness summary. | pure | `test_wi_m3g_02_resolve.py`, `test_wi_m3g_05_doubles.py`, `test_wi_m3g_08_checks_shapes.py` and 7 more |
| `generate/scope_check.py` | The scope check (package/scope.yaml 1.6 `readiness.scope_check`). | pure | - |
| `generate/semantics.py` | Asset semantics: a metric view's measures, dimensions and time dimensions (which the coverage planner imports). | pure | `test_br2_brief_steer.py`, `test_g4_meaningful_measures.py`, `test_gq4_generate_quality.py` and 25 more |
| `generate/semantics_merge.py` | One semantics record per table from every source's entries (package/scope.yaml 1.8). | pure | `test_db5_curated_answers_cell.py`, `test_wi_m3g_26_plan_wiring.py`, `test_wi_m3g_32_dashboard_semantics.py` and 1 more |
| `generate/semantics_read.py` | The scope's semantics, read as the service principal. | pure | `test_g13_detail_unread.py`, `test_w20_join_reads.py`, `test_wi_m3g_10_phases.py` and 6 more |
| `generate/special.py` | Out-of-scope and ambiguous items. | pure | - |
| `generate/store.py` | The benchmark store. | clock | `test_adr_112_authored_prepare.py`, `test_db4_curated_inferred_store.py`, `test_fd13_not_built.py` and 10 more |
| `generate/table_lint.py` | The rules for any statement over a table, as `mv_lint` holds the rules for a metric view. `lint` names what a statement breaks before it runs, one code per rule, in `CODES` order; a new rule is one code | pure | `test_wi_m3g_26_table_lint.py` |
| `generate/table_semantics.py` | A table's or view's semantics, from its columns and key constraints. | pure | `test_db5_curated_answers_cell.py`, `test_fd15_uncertified_source.py`, `test_g11_grouped_fields.py` and 18 more |
| `generate/table_sql.py` | The table builder: one read-only SELECT over one table from a measure's definition, with no model call. | pure | `test_wi_m3g_26_table_route.py`, `test_wi_m3g_26_table_sql.py` |
| `generate/values.py` | The low-cardinality values read (benchmark 1.4 literal values; scope 1.27's `values`), one reader for generate and the backend's default plan. | pure | - |

## `jobs/`

What the job's notebook tasks run (`jobs/run_*.py` are the thin notebooks; `entry.py` reads the parameters).

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `jobs/__init__.py` | Notebook entry points for the genie-one-eval-runner job: run_prepare, run_ask, run_grade, run_publish. | pure | `test_deployed_rollout.py`, `test_entry_ask_binds_from_recorded_groups.py`, `test_eval_to_fix_corrections.py` and 36 more |
| `jobs/deployed_rollout.py` | Read-only publication admission for one isolated installation. | adapter,clock,fs,net | - |
| `jobs/entry.py` | What each notebook task runs: read the job parameters, then run one phase as the job's identity. | net | `test_publication_single_install.py`, `test_rollout_provider.py`, `test_wi_m1_08_job_phases.py` and 2 more |
| `jobs/execution_limits.py` | Optional, restrictive execution window in an operator-built wheel. | net | - |
| `jobs/generate_entry.py` | What the generate job's notebook, jobs/run_generate.py, runs. | clock,net | `test_eval_to_fix_inventory.py`, `test_g13_detail_unread.py`, `test_gq4_generate_quality.py` and 2 more |
| `jobs/generate_progress.py` | What a generate run has decided so far, written to generate_progress (uc 1.25) as the job goes. | pure | `test_wi_ux2_11_progress.py` |
| `jobs/group_child.py` | The asking run's notebook task: what `jobs/run_ask_as_group.py` runs, as the group. | net | - |
| `jobs/params.py` | Job parameters (contract package/job_params.yaml@1.2, and 1.3's optional clear_history). | pure | `test_s005_contract_switches.py`, `test_wi_m1_08_job_phases.py`, `test_wi_m1_review_r1.py` and 2 more |

## `map/`

The observed path of each ask and the run's map.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `map/__init__.py` | The observed path and run graphs. | pure | `test_wi_m3b_05_cap.py`, `test_wi_m3b_05_estate_map.py`, `test_wi_m3b_05_grade_map.py` |
| `map/graph.py` | A run's map (api 1.77 RunMap, uc 1.38 map_snapshots). | pure | `test_cv1_conversation_path.py`, `test_lane_m_node_names.py`, `test_mx1_map_expected_ids.py` and 6 more |
| `map/lineage.py` | Tables a statement read, from `system.access.table_lineage`. | pure | `test_s005_wiring.py`, `test_wi_m2_21_lineage_transport.py`, `test_wi_m2_21_path.py` |
| `map/path.py` | The observed path of one repeat (package/observation.yaml `path`). | pure | `test_eval_to_fix_flights.py`, `test_eval_to_fix_opinion.py`, `test_generated_answer_controls.py` and 5 more |

## `recommend/`

Recommendations from diagnoses: the levers, owners, the draft brief and the firewall.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `recommend/__init__.py` | Recommendations from diagnoses (package/recommendation.yaml@1). | pure | `test_adr120_p6_persona_recommend.py`, `test_adr120_step3_gso_handoff.py`, `test_adr120_step5_repeatability.py` and 25 more |
| `recommend/artifact.py` | What a lever generator hands to `recommend`. | pure | `test_adr120_p6_persona_recommend.py`, `test_adr120_step3_gso_handoff.py`, `test_eval_to_fix_flights.py` and 13 more |
| `recommend/brief.py` | The closed draft brief: the only thing the AI drafter is shown (package/recommendation.yaml 1.3 `draft_brief`). | pure | `test_wi_m2_12_report.py`, `test_wi_m2_20_brief.py`, `test_wi_m2_20_draft_trace.py` and 2 more |
| `recommend/corpus.py` | The run's benchmark corpus: the one list of secrets. | pure | `test_j1_firewall_precision.py`, `test_j1_seeds_shape.py`, `test_j2_page_synonyms.py` and 6 more |
| `recommend/evidence.py` | Attempt-level support for a proposed change. A diagnosis alone is a review finding. | pure | `test_eval_to_fix_flights.py` |
| `recommend/firewall.py` | The one gate (package/recommendation.yaml 1.3 `gate`): no text bound for Genie's context, for Genie One or for an asset owner may carry a corpus value (`recommend/corpus.py`, the one list). | pure | `test_wi_m2_20_corpus.py`, `test_wi_m2_20_gate.py`, `test_wi_m3g_35_key_facts.py` |
| `recommend/leak_check.py` | The firewall's benchmark-echo check (step 5), in the engine. | pure | - |
| `recommend/levers/__init__.py` | The lever generators (package/recommendation.yaml 1.3 levers). | pure | `test_adr120_step3_gso_handoff.py`, `test_adr120_step5_repeatability.py`, `test_fx1_access_persona.py` and 3 more |
| `recommend/levers/access.py` | The access lever: for Hidden from this identity, to the platform admin. | pure | - |
| `recommend/levers/auto_optimize_seeds.py` | The Auto-Optimize seeds lever: the question's SHAPE for the agent author, never its text. | pure | - |
| `recommend/levers/comment.py` | The comment lever: a Unity Catalog comment, extended and never replaced. | pure | - |
| `recommend/levers/domain.py` | The domain lever: a plan that puts an asset in a domain. | pure | - |
| `recommend/levers/grant_sql.py` | The statements a person runs and a lever drafts. | pure | - |
| `recommend/levers/gso_handoff.py` | A Genie Agent's cause as the Genie Space Optimizer (GSO) levers it runs for, pre-selected, for the agent's CAN_MANAGE holder to start. | pure | - |
| `recommend/levers/invariants.py` | The action invariants of a Page or domain plan. | pure | - |
| `recommend/levers/page.py` | The page lever: a Genie One Page in Markdown, for the curator. | pure | - |
| `recommend/levers/readers.py` | The domain lever's readers, as the app service principal. | adapter | - |
| `recommend/levers/refs.py` | The small pieces every lever shares: a diagnosis's target as (kind, name), and Unity Catalog names written into SQL. | pure | - |
| `recommend/levers/repeatability_note.py` | The repeatability note: a note for the agent's author when a question's answer changes across its repeats with nothing changed. | pure | - |
| `recommend/levers/revoke_sql.py` | The too-much-access lever. | pure | - |
| `recommend/owners.py` | Owners of a recommendation's target. | adapter | `test_q26j_recommend_scope.py`, `test_q26k_domain_owners.py`, `test_wi_m2_19_owner_privacy.py` and 1 more |
| `recommend/templates.py` | The recommendation templates (package/recommendation.yaml levers). | pure | - |

## `report/`

Run reports computed from the engine's own rows: scorecard, layers, cost, Markdown.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `report/__init__.py` | Run reports computed from the engine's rows only (no MLflow, no network). | pure | `test_lane_m11_expected_tools.py`, `test_publication_interleaving.py`, `test_publication_recovery.py` and 11 more |
| `report/cost.py` | A run's cost (uc/genie_one_eval.yaml 1.15 `runs.cost_json`). | pure | - |
| `report/layers.py` | Misses by layer (package/diagnosis.yaml `categories`, `layers`). | pure | `test_wi_m2_21_path.py` |
| `report/markdown.py` | The run's Markdown report. | fs | `test_adr113_turn_judges.py`, `test_eval_to_fix_corrections.py`, `test_eval_to_fix_inventory.py` and 2 more |
| `report/scorecard.py` | The scorecard's 6 measures, from `scores`, `diagnoses` and `recommendations` rows . | pure | `test_eval_to_fix_flights.py`, `test_eval_to_fix_inventory.py`, `test_generated_answer_controls.py` and 10 more |

## `review/`

The review queue curators confirm labels in.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `review/__init__.py` | The review queue: the MLflow labeling session curators confirm labels in. | pure | `test_wi_m3_25_review_queue.py` |
| `review/queue.py` | The review queue. | net | `test_wi_m3_25_review_queue.py` |

## `rules/`

Pure rules shared by the engine, the backend and the MCP server; they import only an allow-list.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `rules/__init__.py` | The pure rules: importable by the engine, the backend services and the MCP server, and importing only AD-2's allow-list (`tests/unit/test_rules_imports.py`). | pure | `test_advisor_views.py`, `test_g2_mlflow_issues.py`, `test_publication_v2.py` and 3 more |
| `rules/access_blocked.py` | The one rule for "the answer says the asker was denied access" (contract api 1.198, rules.access_blocked). | pure | `test_l2_access_blocked_rule.py` |
| `rules/answer.py` | Which check grades a question's answer, and whether it counts: the one rule. | pure | `test_adr113_conversation_run.py`, `test_adr_112_correctness_expected_response.py`, `test_eval_to_fix.py` and 22 more |
| `rules/asks.py` | What one ask is, for a run's ask tally (problem A; the a dev run read "all 2 repeats errored" for a set holding only a conversation item, because the tally read plain asks alone). | pure | `test_cv1_conversation_tally.py`, `test_cv3_follow_up_conversation.py` |
| `rules/certify.py` | A certifying check is an allow-list by construction. | pure | `test_rules_certify.py` |
| `rules/citations.py` | Which citation kinds name a source the answer used, and which name a stable asset. | pure | `test_b27_snippet_blocks.py`, `test_cw9_citations.py`, `test_eval_to_fix_review.py` and 8 more |
| `rules/contamination.py` | The run-start exclusion shared by the benchmark scorecard and recommendation selection. | pure | - |
| `rules/known.py` | A count or rate a person reads: `Known(n)` or `Unknown(reason)`. | pure | `test_rules_known.py` |
| `rules/mlflow_issues.py` | A run's recorded MLflow step errors, read as names and counts (api, RunDetail.mlflow_issues). | pure | - |
| `rules/proposal.py` | Internal application and verification pins, shared by the app and the job (uc 1.83). | pure | `test_advisor_examples.py`, `test_advisor_views.py`, `test_direct_publication.py` and 3 more |
| `rules/publication_proofs.py` | Immutable references to replaceable proposals and verification rows. | pure | `test_advisor_views.py`, `test_publication_interleaving.py`, `test_publication_v2.py` and 3 more |
| `rules/published_results.py` | Pure projection and integrity verification for authoritative evaluation publication. | pure | `test_advisor_definition.py`, `test_advisor_knowledge.py`, `test_deployed_rollout.py` and 12 more |
| `rules/review.py` | A reading of existing checks, never an instruction to change an asset or a grade. | pure | `test_advisor_views.py`, `test_direct_effect.py`, `test_eval_to_fix_flights.py` and 6 more |
| `rules/sources.py` | The sources rule: one place for which citation matches which expected source, and for the diff that follows. | pure | `test_cs1_agent_tables.py`, `test_lane_b26_snippet_sources.py`, `test_q26l_mcp_skill_sources.py` and 1 more |
| `rules/target.py` | A run's Genie One target record and words, for the backend's results (the backend reads the rules package only). The definitions live in contracts/target; this module names them for the backend. | pure | - |

## `scorers/`

The grading cascade: exact checks, AI judges, calibration, conversation and persona grading.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `scorers/__init__.py` | The grading cascade: the exact checks, then the step slots. | pure | `test_adr113_turn_judges.py`, `test_eval_to_fix_context.py`, `test_eval_to_fix_corrections.py` and 59 more |
| `scorers/ai.py` | The AI tier's model calls. | env,net | `test_adr113_turn_judges.py`, `test_adr_112_correctness_expected_response.py`, `test_br2_brief_steer.py` and 56 more |
| `scorers/bounded.py` | A call bounded in total, in this process. | pure | - |
| `scorers/calibrate_run.py` | One row per AI judge on a graded run. | pure | `test_wi_m3g_14_run_calibration.py` |
| `scorers/calibration.py` | Correctness judges calibrated against value-level exact checks (package/benchmark.yaml calibration_strengths). | pure | `test_wi_m3g_14_calibration.py`, `test_wi_m3g_14_grade_wiring.py`, `test_wi_m3g_14_run_calibration.py` |
| `scorers/context.py` | What the checks read besides the observations. | adapter | `test_adr113_turn_judges.py`, `test_adr120_p6_persona_recommend.py`, `test_eval_to_fix.py` and 41 more |
| `scorers/conversation.py` | A conversation's grading (package/diagnosis.yaml check_ids.conversation). | pure | `test_generated_answer_controls.py` |
| `scorers/earlier_conversation.py` | Earlier_conversation (package/diagnosis.yaml 1.5). | pure | `test_wi_m2_30_earlier_conversation.py`, `test_wi_m2_30_flag.py` |
| `scorers/exact.py` | Row match and headline values, the exact tier of the grading cascade. | pure | `test_eval_to_fix_evidence.py`, `test_eval_to_fix_flights.py`, `test_eval_to_fix_opinion.py` and 33 more |
| `scorers/exists.py` | Missing versus hidden. | pure | `test_wi_m2_09_rules.py`, `test_wi_m2_18_sdk_reader.py`, `test_wi_m2_18_source_exists.py` |
| `scorers/facts.py` | The facts check and its Correctness grader. | pure | `test_adr_112_correctness_expected_response.py`, `test_eval_to_fix_corrections.py`, `test_eval_to_fix_evidence.py` and 9 more |
| `scorers/feedback.py` | The cascade's scorers for `mlflow.genai.evaluate`: Feedback built from the Delta scores. | net | `test_wi_m2_24_evaluate.py`, `test_wi_m3g_07_run_grading.py`, `test_wi_m3g_13_grade_wiring.py` and 1 more |
| `scorers/follow_up.py` | A follow_up is a conversation of origin generated, so each turn is mapped onto a conversation turn by the one mapping (question_set `turn_from_route`: its golden route's SQL as its key, its accepted sources as its expected sources) and graded by the cascade a single question gets, the turn's key as its reference result. | pure | `test_wi_m3g_07_follow_up.py` |
| `scorers/freshness.py` | Freshness and definition agreement. | pure | `test_g7_stale_gap.py`, `test_s004_invariant.py`, `test_s004_wiring.py` and 2 more |
| `scorers/judges.py` | The AI checks as judges inside `mlflow.genai.evaluate` (mlflow_conventions 1.9 `judges.grade`). | net | `test_adr113_turn_judges.py`, `test_eval_to_fix_context.py`, `test_eval_to_fix_inventory.py` and 7 more |
| `scorers/labels.py` | Curator labels. | pure | `test_wi_m3_25_labels.py`, `test_wi_m3_25_review_queue.py` |
| `scorers/persona.py` | Per-persona outcomes: the one rule for each expectation. | pure | `test_adr120_p6_persona_recommend.py` |
| `scorers/prompts/__init__.py` | Grader prompts, versioned in code as the pins the Prompt Registry holds. | pure | `test_adr113_turn_judges.py`, `test_adr_112_correctness_expected_response.py`, `test_br2_brief_steer.py` and 53 more |
| `scorers/prompts/registry.py` | The Prompt Registry (mlflow_conventions 1.9 `prompts.registry`). | net | - |
| `scorers/reference.py` | Reference-data access. | pure | `test_wi_m1_20_reference_access.py` |
| `scorers/reference_wrong.py` | The "is the reference wrong?" check. | pure | `test_eval_to_fix.py`, `test_eval_to_fix_corrections.py`, `test_eval_to_fix_opinion.py` and 7 more |
| `scorers/right_tool.py` | The "right tool" check: a deterministic MLflow `@scorer` over the TOOL spans of an ask trace. | net | `test_p0_uc_read_back_shape.py`, `test_tt1_trace_first.py`, `test_w65_storage_form_cycle.py` and 1 more |
| `scorers/rubric.py` | Rubric judges (package/diagnosis.yaml 1.7 `rubric:<rubric_id>`, package/scope.yaml rubric_items). | pure | `test_eval_to_fix_context.py`, `test_wi_m3a_02_prompt_registry.py`, `test_wi_m3g_12_14_pipeline_wiring.py` and 3 more |
| `scorers/run.py` | The run's MLflow run. | net | `test_adr113_turn_judges.py`, `test_lane_m11_expected_tools.py`, `test_px1_persona_feedback.py` and 6 more |
| `scorers/scope_match.py` | Scope_match. | pure | `test_eval_to_fix_corrections.py`, `test_q26j_scope_match.py` |
| `scorers/single_judge.py` | A single-turn MLflow judge with the pilot's one-send transport. | net | `test_single_judge.py` |
| `scorers/slots.py` | The step slots. | pure | `test_s005_contract_switches.py`, `test_wi_m2_28_slots.py`, `test_wi_m2_30_earlier_conversation.py` and 2 more |
| `scorers/sources.py` | Source checks. | pure | `test_cs1_agent_tables.py`, `test_direct_effect.py`, `test_eval_to_fix_evidence.py` and 13 more |
| `scorers/special.py` | Grading of the out_of_scope and ambiguous expectations. | net | `test_judge1_release.py`, `test_w63_p1_intent_clarify.py`, `test_wi_m3a_02_prompt_registry.py` and 1 more |

## `signals/`

Read-only production signals and draft suggested questions.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `signals/__init__.py` | Read-only production signals and draft suggested questions. | pure | `test_wi_m3_09_sdk_logging.py`, `test_wi_m3_09_signals.py` |
| `signals/collectors.py` | Production signal collectors. | adapter | - |
| `signals/suggest.py` | Draft suggested questions from production. | pure | `test_wi_m3_09_screening_r2.py`, `test_wi_m3_09_signals.py` |

## `simulate/`

Scripted conversations, one Genie One conversation per session.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `simulate/__init__.py` | Scripted conversations, one Genie One conversation per session. | pure | `test_eval_to_fix_inventory.py`, `test_wi_m3_06_seam.py`, `test_wi_m3_06_sessions.py` and 2 more |
| `simulate/driver.py` | Run scripted conversations. | pure | - |
| `simulate/follow_up.py` | A follow_up is a conversation of origin generated, so it runs through the one replay path, `simulate.replay`; this name stays for its callers. | pure | - |
| `simulate/goal.py` | The scripted conversation's per-turn goal check: after each turn, the model says whether the goal is reached, and a yes ends the session early. | pure | - |
| `simulate/replay.py` | A conversation's replay (replay only): its turns asked verbatim, in order, in one Genie One conversation through the scripted-conversation driver (`session.run_session`). | pure | `test_cv3_follow_up_conversation.py` |
| `simulate/session.py` | One scripted conversation, one session. | pure | `test_cv3_follow_up_conversation.py` |
| `simulate/trace.py` | The scripted conversation's live per-turn trace (mlflow_conventions simulate_trace 1.35). | pure | - |
| `simulate/user_model.py` | The scripted conversation's user model: the simulated user writes each turn after the opening. | pure | - |

## `store/`

The engine's Delta tables and volumes: additive DDL, idempotent writes, guarded publication.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `store/__init__.py` | The engine's Delta tables and volumes: additive DDL, idempotent writes. | pure | `test_additive_upgrade.py`, `test_adr_112_curated_version.py`, `test_eval_to_fix_opinion.py` and 37 more |
| `store/advisor_views.py` | Governed serving schema views for the Genie One Eval Advisor. | pure | `test_advisor_definition.py`, `test_advisor_managed.py`, `test_advisor_views.py` and 2 more |
| `store/ddl.py` | The engine's tables and volumes (contract uc/genie_one_eval.yaml@1.19). | pure | `test_advisor_views.py`, `test_deployed_rollout.py`, `test_eval_to_fix_corrections.py` and 39 more |
| `store/fake.py` | An in-memory SQL engine for offline tests. | pure | `test_additive_upgrade.py`, `test_advisor_views.py`, `test_lane_m_node_names.py` and 27 more |
| `store/guard.py` | Recommend only: the engine writes nothing outside its own schema. | pure | `test_lane_m4_route_error_classes.py`, `test_wi_m1_08_job_phases.py`, `test_wi_m1_20_reference_access.py` and 5 more |
| `store/publication.py` | Guarded staged-then-committed publication writer and committed-only reader. | env,fs | `test_deployed_rollout.py`, `test_publication_compatibility.py`, `test_publication_recovery.py` and 7 more |
| `store/publication_sql.py` | UC logical SELECTs. Advisor inlines these; the contract freezes their SQL. | pure | `test_advisor_views.py`, `test_publication_cutover.py` |
| `store/reader.py` | Reads of the engine's tables, with values coerced by the DDL column types. | pure | `test_adr118_baseline_and_joins_by_kind.py`, `test_advisor_views.py`, `test_lane_b28p_group_ask.py` and 2 more |
| `store/rollout.py` | Reader-before-writer preflight for a new publication marker. | pure | `test_publication_compatibility.py` |
| `store/sql.py` | Protocols, identifier quoting, and Databricks SDK adapters. | adapter | `test_additive_upgrade.py`, `test_direct_publication.py`, `test_eval_to_fix_pipeline.py` and 48 more |
| `store/writer.py` | Idempotent writes: every row is upserted by its primary key with MERGE. | clock,fs | `test_direct_publication.py`, `test_wi_m2_20_levers_guard.py`, `test_wi_m3g_09_sdk_logging.py` |

## `targets/`

Evaluation targets: Genie One over MCP or its API, the Advisor transport, and offline fakes.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `targets/__init__.py` | Evaluation targets. Genie One MCP calls live only in this package. | pure | `test_single_attempt_asking.py`, `test_wi_m2_18_source_exists.py`, `test_wi_m2_20_levers_guard.py` |
| `targets/base.py` | The EvalTarget protocol: something that answers one question as one Observation. | pure | - |
| `targets/eval_advisor.py` | Genie One Eval Advisor Agent mode transport (contract serving/eval_advisor.yaml@2.1). | pure | `test_eval_advisor_live_stream_shape.py`, `test_eval_advisor_transport.py`, `test_eval_advisor.py` |
| `targets/fake.py` | Offline targets built on the recorded 06 fixtures (tests/fixtures/mcp/). | pure | `test_eval_to_fix_corrections.py`, `test_eval_to_fix_flights.py`, `test_eval_to_fix_pipeline.py` and 25 more |
| `targets/genie_one_api.py` | The Genie One API (contract serving/genie_one_api.yaml@1). | adapter,clock,net | `test_cw9_citations.py`, `test_lane_b28p_group_ask.py`, `test_s005_raw_http_guard.py` and 7 more |
| `targets/genie_one_mcp.py` | Genie One over MCP through Unity Gateway (contract serving/genie_one_mcp.yaml@1). | clock,net | `test_cv3_follow_up_conversation.py`, `test_cw9_citations.py`, `test_fd17_guardrail_switch.py` and 17 more |
| `targets/run_target.py` | The one decision that switches a run from the MCP route to the Genie One API. | pure | `test_fd17_guardrail_switch.py` |

## `tracing/`

MLflow traces, the experiment, the unified trace table, hand-offs and the system-table joins.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `tracing/__init__.py` | MLflow tracing and the scope's experiment. | pure | `test_g10_group_traces.py`, `test_lane_b28_uc_trace_location.py`, `test_lane_b28i_read_your_writes.py` and 27 more |
| `tracing/answer_tables.py` | The result tables a Genie One answer shows, and whether a query result is one of them. | pure | `test_wi_m2_02_answer_tables.py` |
| `tracing/build.py` | One MLflow trace per ask, built after the fact from the recorded Observation. | adapter,clock,env,net | `test_lane_m9_trace_failure_class.py`, `test_mf3_result_rows.py`, `test_px1_persona_feedback.py` and 8 more |
| `tracing/draft.py` | One MLflow trace per AI draft attempt (package/mlflow_conventions.yaml 1.6 `draft_trace`). | pure | `test_wi_m2_20_draft_trace.py`, `test_wi_m3g_28_tokens.py` |
| `tracing/emit.py` | The one module that calls MLflow's span-starting and tagging API (trace review r2, decided past the cap). | net | `test_wi_m3_06_seam.py` |
| `tracing/experiment.py` | One MLflow experiment per benchmark, created by prepare if missing. | env,net | `test_mx1_experiment_per_benchmark.py`, `test_wi_m2_25_diagnostics.py`, `test_wi_m2_03_yaml_import_matches.py` |
| `tracing/gateway_join.py` | Gateway, audit and query-history joins, filled in grade. | adapter,fs | `test_g10_group_traces.py`, `test_lane_m11_expected_tools.py`, `test_s004_invariant.py` and 10 more |
| `tracing/generate.py` | One MLflow trace per item a generate run built (package/mlflow_conventions.yaml 1.16 `generate_trace`). | net | `test_pr1_prompt_registry_off.py`, `test_wi_m3g_27_traces.py` |
| `tracing/handoff.py` | Genie Agent hand-offs from the Genie Conversation API. | adapter | `test_s004_invariant.py`, `test_s004_wiring.py`, `test_s005_wiring.py` and 6 more |
| `tracing/location.py` | Where traces live, and the two forms a trace ID takes (mlflow_conventions 1.42 experiment.trace_location and trace.id). No MLflow here: plain names and checks, read by tracing/ and the app. | env | - |
| `tracing/session.py` | A scripted conversation's turn traces, read back for its session judges (get_trace, flush_trace_async_logging). | net | `test_wi_m3_06_seam.py` |
| `tracing/storage_form.py` | The storage-invariant form of a trace's values. A trace read back from Unity Catalog holds inputs and outputs as JSON text and scalar attributes as text; both sides of every comparison go through this one function. | pure | `test_w65_storage_form_cycle.py` |
| `tracing/unified_trace.py` | The unified trace table as the primary source for an ask's path (observation 1.30). | adapter,clock | `test_tt1_trace_first.py`, `test_wi_l3_trace_raw_shape.py`, `test_wi_m3_26_unified_trace.py` and 1 more |
| `tracing/verdict.py` | A person's Right or Wrong on one live ask, as an MLflow assessment with a human source on the ask's trace. | clock,net | - |

## `verify/`

Verifying a fix after its owner applied it: the retest, its control set and the verdict.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `verify/__init__.py` | Verify a fix after a person applied it (uc 1.20). | pure | `test_direct_effect.py`, `test_fx3_verdict_reason.py`, `test_publication_recovery.py` and 3 more |
| `verify/control.py` | A retest's control set and held-out second line. | pure | - |
| `verify/direct_effect.py` | Pair an existing proposal's own failed checks, independently of the verdict. | pure | `test_direct_publication.py` |
| `verify/publish.py` | Publish's verdicts. | pure | `test_direct_publication.py`, `test_publication_rollout_and_parity.py`, `test_publication_v2.py` and 3 more |
| `verify/retest.py` | A retest's record and its questions (uc 1.20 `runs.config_json.retest`, 19.7). | pure | `test_rt1_verify.py` |
| `verify/verdict.py` | A fix's verdict (19.4; uc 1.20 verifications, uc 1.64). | pure | - |

## `versions/`

Context snapshots per scope as external MLflow LoggedModels.

| Module | What it does | I/O | Tests that import it |
|---|---|---|---|
| `versions/__init__.py` | Context snapshots per scope as external LoggedModels. | pure | - |
| `versions/snapshot.py` | The scope's context snapshot. | net | `test_s004_wiring.py`, `test_wi_m2_25_context_snapshot.py`, `test_wi_m2_25_diagnostics.py` |

## Backend services

In `backend/services/`. Routers in `backend/routers/genie_one_eval.py` and `genie_one_eval_chat.py` call these; every route runs `genie_one_eval_access.py`'s gate first.

| Module | What it does |
|---|---|
| `genie_one_eval_access.py` | Genie One Eval's access gate: the one implementation every eval route runs, the Screens router's and the Chat router's alike (chat-lead-g; lists this module in Chat's calls_into). |
| `genie_one_eval_answers_as.py` | The app service principal's display name, for the screens that name it. |
| `genie_one_eval_asking.py` | The group a run asks Genie One as, and whether the person and the app can act as it. |
| `genie_one_eval_benchmark_csv.py` | A CSV file of questions, read for a draft (phase 1b; question_set draft.csv). |
| `genie_one_eval_benchmarks.py` | The top-level benchmark's registry (uc benchmarks 1.45, api listBenchmarks and its routes). |
| `genie_one_eval_brief_proposals.py` | A plan proposed from a brief, in the app's background (api 1.212). |
| `genie_one_eval_cache.py` | One in-process TTL cache for the Genie One Eval reads a wizard repeats within a minute. |
| `genie_one_eval_default_group.py` | The default asking group as an admin setting. |
| `genie_one_eval_diagnostics.py` | The Databricks SDK's and its HTTP transport's diagnostics, withheld at their source while a block that reads protected text runs. |
| `genie_one_eval_drafts.py` | The draft, the edit area of an authored benchmark (api 1.86). |
| `genie_one_eval_estate.py` | Who may read a run's estate map. |
| `genie_one_eval_fixes.py` | Mark a fix applied, and plan its retest (api 1.22, uc 1.20). |
| `genie_one_eval_grant_runs.py` | "Run these grants as me": a scope's generated GRANT statements, run by the person through the app. |
| `genie_one_eval_grants.py` | The Genie One Eval setup checklist: one probe per grant. |
| `genie_one_eval_identity.py` | Who the caller is, for Genie One Eval's access check. |
| `genie_one_eval_inventory.py` | The answer inventory: what a right answer uses beside what one repeat used. |
| `genie_one_eval_jobs.py` | The Genie One Eval job (genie-one-eval-runner) through the Jobs API, as the app SP. |
| `genie_one_eval_keys.py` | The one check every creator of a benchmark key calls (gap 4; mlflow_conventions experiment.key): scope creation, benchmark creation and draft creation. |
| `genie_one_eval_levels.py` | The one level map as the backend shows it: a stored key strength's level, derived from the engine's map (`genie_one_eval.contracts.benchmark.LEVEL_OF_STRENGTH`), never a second copy. |
| `genie_one_eval_live_ask.py` | The live ask as the caller, and the caller's verdict on it. |
| `genie_one_eval_matrix.py` | The persona x domain matrix, read from the stored persona outcomes. |
| `genie_one_eval_memory.py` | GET /runs/\{run_id\}/memory (the run's memory report, read from the memory_results rows publish writes (attribution/memory.py's memory_rows). |
| `genie_one_eval_owner_entries.py` | The Owners section's read (Accepted). |
| `genie_one_eval_pending_verdicts.py` | The pending verdict writes in Lakebase (option 1; mlflow_conventions 1.45 assessments.human_verdict.pending_store). |
| `genie_one_eval_personas.py` | The persona registry, starter suggestions and setup status. |
| `genie_one_eval_question_sets.py` | Question-set files in the `question_sets` volume, for GET /question-sets. |
| `genie_one_eval_redaction.py` | One rule, one helper. |
| `genie_one_eval_results.py` | Run summaries, results and progress, built from the uc/genie_one_eval.yaml@1 tables. |
| `genie_one_eval_retest_plan.py` | What a retest will ask, and whether it can give a verdict, from the engine's own planner. |
| `genie_one_eval_review.py` | Review by pattern and the decision ledger. |
| `genie_one_eval_run_end.py` | The one rule for a run's effective status when its job ended without the run writing its end. |
| `genie_one_eval_schema.py` | Genie One Eval's additive schema step at app startup. |
| `genie_one_eval_scope_owners.py` | The backend's one scope-owner read: whether a viewer owns a scope, read at this view. |
| `genie_one_eval_scopes.py` | Scopes, coverage plans and generate runs. |
| `genie_one_eval_scorecard.py` | A benchmark run's accuracy by answer-key level (api 1.61). |
| `genie_one_eval_settings.py` | Genie One Eval app settings, read from the environment on every call. |
| `genie_one_eval_store.py` | Reads and writes on the Genie One Eval Delta tables (uc/genie_one_eval.yaml@1). |
| `genie_one_eval_titles.py` | A cited Genie Agent's or dashboard's one name is its title read by its ref. |
| `genie_one_eval_trace_setting.py` | The unified trace table setting (api 1.194, uc 1.74 app_settings). |

Chat and the Eval Advisor, in `backend/services/genie_one_eval_chat/`:

| Module | What it does |
|---|---|
| `__init__.py` | The Genie One Eval Chat face's backend: its agent, prompt and sessions, on the shared agent runtime. |
| `action_tools.py` | An action's button in the agent's message. |
| `agent.py` | The Chat agent: an AgentSpec on the shared runtime (contract f), its LLM calls tagged `g1e-chat` , ). |
| `ask_tools.py` | How the agent asks. |
| `draft_tools.py` | The agent's draft tools, on the drafts module (`genie_one_eval_drafts`; api 1.86's Draft, DraftEdit and SavedVersion). |
| `notes.py` | What a button already did, told to the agent. |
| `prompts.py` | The Chat agent's system prompt. |
| `quoted.py` | Chat-3ac (text from outside the app, quoted as data. |
| `review.py` | Eval Advisor turn & cancel orchestration service. |
| `review_binding.py` | Read-only Advisor inventory for the administrator, never a request or startup probe. |
| `review_context.py` | Bounded per-turn evidence packet assembly for the Eval Advisor. |
| `review_qualification.py` | Opt-in deployment boundary for the managed Eval Advisor. No discovery, provisioning or I/O. |
| `review_reply.py` | Closed-intent validation, server-rendered official facts, fail-closed fallback & strict SSE filter. |
| `review_runtime.py` | Opt-in Eval Advisor composition. Nothing here provisions a resource or discovers a binding. |
| `review_session.py` | Genuine cross-worker durable Eval Advisor review sessions & turn reservations. |
| `review_single_install.py` | The Eval Advisor on one installation. |
| `session.py` | A chat session: the conversation (in the shared agent_sessions table, kind `g1e_chat`) and what it points to in the evaluation store, its draft set and its runs. |
| `tools.py` | Read-only views of runs, their results per question, their fixes and what changed. |

## Frontend

Screens are in `frontend/src/components/genie-one-eval/`; the page shell is `frontend/src/pages/GenieOneEval.tsx`; API calls and display rules are in `frontend/src/lib/genie-one-eval*.ts`; types mirror the API in `frontend/src/types/index.ts`.

| Folder | Files |
|---|---|
| `components/genie-one-eval/assistant/` | 1 |
| `components/genie-one-eval/assistant/activity/` | 1 |
| `components/genie-one-eval/assistant/composer/` | 1 |
| `components/genie-one-eval/assistant/content/` | 5 |
| `components/genie-one-eval/assistant/conversation/` | 3 |
| `components/genie-one-eval/assistant/evidence/` | 1 |
| `components/genie-one-eval/assistant/workspace/` | 3 |
| `components/genie-one-eval/chat/` | 42 |
| `components/genie-one-eval/owners/` | 2 |
| `components/genie-one-eval/personas/` | 4 |
| `components/genie-one-eval/plan/` | 11 |
| `components/genie-one-eval/review/` | 7 |
| `components/genie-one-eval/scope/` | 15 |
| `components/genie-one-eval/v2/` | 6 |
| `components/genie-one-eval/v2/benchmark/` | 8 |
| `components/genie-one-eval/v2/benchmark-home/` | 7 |
| `components/genie-one-eval/v2/benchmarks/` | 9 |
| `components/genie-one-eval/v2/fixes/` | 13 |
| `components/genie-one-eval/v2/home/` | 2 |
| `components/genie-one-eval/v2/how/` | 3 |
| `components/genie-one-eval/v2/levels/` | 2 |
| `components/genie-one-eval/v2/new-scope/` | 10 |
| `components/genie-one-eval/v2/pathmap/` | 25 |
| `components/genie-one-eval/v2/questions/` | 17 |
| `components/genie-one-eval/v2/results/` | 13 |
| `components/genie-one-eval/v2/run/` | 13 |
| `components/genie-one-eval/v2/scope-page/` | 5 |
| `components/genie-one-eval/v2/set/` | 4 |
| `components/genie-one-eval/v2/shell/` | 16 |
