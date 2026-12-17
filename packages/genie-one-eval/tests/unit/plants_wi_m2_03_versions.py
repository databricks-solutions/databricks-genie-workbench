"""F-073 option (c)'s planted faults (AC-WI-M2-03.11 to 03.13; question_set 1.3, mlflow_conventions 1.4,
uc 1.12; the human's conditions 1, 2, 4 and 6): run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

TV = "tests/unit/test_wi_m2_03_versions.py::"
UC = "src/genie_one_eval/datasets/mlflow_uc.py"
RUN = "src/genie_one_eval/contracts/run.py"
QS = "src/genie_one_eval/contracts/question_set.py"
PIPE = "src/genie_one_eval/pipeline.py"
NAME = "    name = dataset_ref(catalog, schema, question_set.scope, question_set.kind, version=version)\n"

KIT = "tests/unit/plantkit.py"
TK = "tests/unit/test_s006_plantkit.py::"

PLANTS = [
    # plantkit itself (qa's request 2026-11-04): each run compiles what is on disk.
    Plant("plantkit writes bytecode (a same-second restore runs the plant's code)", KIT,
          '    env["PYTHONDONTWRITEBYTECODE"] = "1"\n', "",
          TK + "test_s006_plantkit_runs_compile_what_is_on_disk"),
    # The name: a YAML import writes only its version's dataset; a plain name is never written.
    Plant("the import writes the plain name", UC, NAME,
          "    name = dataset_ref(catalog, schema, question_set.scope, question_set.kind)\n",
          TV + "test_wi_m2_03_a_new_version_is_created_and_pinned_and_recorded_as_the_dataset_ref"),
    Plant("the import writes the plain name (an old plain dataset is merged into)", UC, NAME,
          "    name = dataset_ref(catalog, schema, question_set.scope, question_set.kind)\n",
          TV + "test_wi_m2_03_a_plain_named_dataset_is_never_written"),
    # Written once (condition 2).
    Plant("an existing version merged without the written-once check", UC,
          "    lacking = written_once(held, wanted, name)\n", "    lacking = wanted\n",
          TV + "test_wi_m2_03_an_edited_version_is_refused_and_nothing_is_written"),
    Plant("a record that isn't the YAML's accepted (the sha8 collision merged)", UC,
          "    if any(h not in ours for h in held_ids):\n", "    if False:\n",
          TV + "test_wi_m2_03_a_sha8_collision_is_refused_and_nothing_is_written"),
    Plant("a complete version merged again (digest moves)", UC,
          "    if not lacking:\n        return dataset  # complete: no record is written\n",
          "    if lacking is None:\n        return dataset  # complete: no record is written\n",
          TV + "test_wi_m2_03_a_complete_version_is_reused_with_no_write"),
    Plant("a partial version merged with every record, not only those it lacks", UC,
          "    return dataset.merge_records(lacking)\n", "    return dataset.merge_records(wanted)\n",
          TV + "test_wi_m2_03_a_partial_earlier_import_is_completed_with_only_the_records_it_lacks"),
    Plant("MLflow's own tags compared (every second import refused on the real store)", UC,
          'if mlflow_tags and str(k).startswith("mlflow."):', "if False:",
          TV + "test_wi_m2_03_mlflow_own_tags_on_a_held_record_are_not_another_record"),
    Plant("tags left out of the comparison", UC,
          '"tags": part(_doc(row.get("tags")), mlflow_tags=True)}', '"tags": {}}',
          TV + "test_wi_m2_03_any_other_record_refuses_the_version"),
    Plant("expectations left out of the comparison", UC,
          '"expectations": part(_doc(row.get("expectations")))', '"expectations": {}',
          TV + "test_wi_m2_03_an_edited_version_is_refused_and_nothing_is_written"),
    # No delete, ever (condition 1): each name planted in datasets/.
    Plant("delete_records called on an edited version", UC,
          "    lacking = written_once(held, wanted, name)\n",
          "    dataset.delete_records([r['dataset_record_id'] for r in held])\n"
          "    lacking = written_once(held, wanted, name)\n",
          TV + "test_wi_m2_03_no_engine_or_backend_source_names_a_dataset_delete"),
    Plant("delete_dataset called to start a version again", UC,
          "    held = _rows(dataset.to_df())\n",
          "    mlflow.genai.datasets.delete_dataset(name=name)\n    held = _rows(dataset.to_df())\n",
          TV + "test_wi_m2_03_no_engine_or_backend_source_names_a_dataset_delete"),
    # The name's parts (condition 4).
    Plant("dataset_scope keeps the version", RUN,
          "    found = _VERSION_SUFFIX.search(rest)\n", "    found = None\n",
          TV + "test_wi_m2_03_every_version_and_kind_of_a_scope_has_the_same_scope"),
    Plant("a name whose scope holds a version accepted as a dataset ref", RUN,
          "    return bool(_DATASET_SCOPE.match(scope)) and not VERSIONED_SCOPE.search(scope)\n",
          "    return bool(_DATASET_SCOPE.match(scope))\n",
          TV + "test_wi_m2_03_a_versioned_name_is_a_valid_dataset_ref"),
    Plant("a version that isn't a SHA-256 cut to 8 characters", RUN,
          "    if not isinstance(version, str) or not _SHA256.match(version):\n",
          "    if not isinstance(version, str) or not version:\n",
          TV + "test_wi_m2_03_a_version_that_isnt_a_sha256_is_refused"),
    # The loader (condition 3's refusal).
    Plant("a scope holding the version suffix loads", QS,
          "        if VERSIONED_SCOPE.search(scope):\n", "        if False:\n",
          TV + "test_wi_m2_03_a_scope_holding_the_version_suffix_is_refused_at_load"),
    Plant("only __v refused, not --v, -_v or _-v", QS,
          'VERSIONED_SCOPE = re.compile(r"[_-]{2}v[0-9a-f]{8}")', 'VERSIONED_SCOPE = re.compile(r"__v[0-9a-f]{8}")',
          TV + "test_wi_m2_03_a_scope_holding_the_version_suffix_is_refused_at_load"),
    Plant("the refusal reaches the near misses (7 hex refused)", QS,
          'VERSIONED_SCOPE = re.compile(r"[_-]{2}v[0-9a-f]{8}")', 'VERSIONED_SCOPE = re.compile(r"[_-]{2}v[0-9a-f]{7}")',
          TV + "test_wi_m2_03_a_scope_near_the_version_suffix_still_loads"),
    # The scope key <s> (question_set 1.5, mlflow_conventions 1.5): each site it feeds.
    Plant("a YAML launch names its experiment from the YAML's dashed scope", PIPE,
          "        experiment_id = ensure_experiment(config.experiment_folder, key)\n",
          "        experiment_id = ensure_experiment(config.experiment_folder, scope)\n",
          "-k test_wi_m2_03_case_1_a_yaml_launch_of_a_dashed_scope_is_named_from_its_key"),
    Plant("a YAML launch uses the scope key instead of the benchmark experiment key (MX-1)", PIPE,
          "    key = experiment_key_for(config.question_set_ref, _recorded_config(run_id, s))\n",
          "    key = shared\n",
          TV + "test_wi_m2_03_case_2_several_versions_of_each_set_share_its_experiment",
          r"AssertionError: expected one experiment per benchmark key"),
    Plant("a listed version's rerun lands apart from its YAML launch", PIPE,
          "    shared = scope_key(scope)\n", "    shared = scope\n",
          "-k test_wi_m2_03_case_3_a_rerun_of_a_listed_version_ref_is_named_from_its_key"),
    Plant("a plain-named ref's run lands apart from the YAML launch", PIPE,
          "    shared = scope_key(scope)\n", "    shared = scope\n",
          "-k test_wi_m2_03_case_4_an_existing_plain_named_ref_is_named_from_its_key"),
    Plant("the g1e.scope run tag from the YAML's form", PIPE,
          "            key.SCOPE: shared,\n", "            key.SCOPE: scope,\n",
          "-k test_wi_m2_03_case_1_a_yaml_launch_of_a_dashed_scope_is_named_from_its_key"),
    Plant("the MLflow run name from the YAML's form", PIPE,
          "        mlflow_run_id = open_run(experiment_id, shared, run_id, tags, dataset=pinned.dataset)\n",
          "        mlflow_run_id = open_run(experiment_id, scope, run_id, tags, dataset=pinned.dataset)\n",
          "-k test_wi_m2_03_case_1_a_yaml_launch_of_a_dashed_scope_is_named_from_its_key"),
    Plant("the context snapshot's LoggedModel from the YAML's form", PIPE,
          "_context_snapshot(run_id, shared, asked + guarded, experiment_id, s)",
          "_context_snapshot(run_id, scope, asked + guarded, experiment_id, s)",
          "-k test_wi_m2_03_case_1_a_yaml_launch_of_a_dashed_scope_is_named_from_its_key"),
    Plant("the trace's g1e.scope from runs.scope's YAML form", PIPE,
          '        scope=scope_key(run.get("scope") or ""),', '        scope=run.get("scope") or "",',
          "tests/unit/test_s005_wiring.py::test_s005_ask_builds_no_trace_and_grade_builds_each_after_the_observation_is_written"),
    Plant("runs.scope rewritten as the key on a YAML run (uc keeps the YAML's form)", PIPE,
          "    s.store.update_run(run_id, scope=scope, question_set_version=pinned.digest,",
          "    s.store.update_run(run_id, scope=shared, question_set_version=pinned.digest,",
          "-k test_wi_m2_03_case_1_a_yaml_launch_of_a_dashed_scope_is_named_from_its_key"),
    Plant("the dataset name's scope not the key (two functions, not one)", RUN,
          "    written = scope_key(scope)\n", "    written = scope\n",
          "-k test_wi_m2_03_case_3_a_rerun_of_a_listed_version_ref_is_named_from_its_key"),
    # uc 1.12 config_json.dataset_ref.
    Plant("dataset_ref not written with question_set_version", PIPE,
          ", **recorded, DATASET_REF: name}", ", **recorded}",
          TV + "test_wi_m2_03_the_dataset_ref_is_written_with_the_version"),
    Plant("dataset_ref dropped by prepare's own last write", PIPE,
          "    context[DATASET_REF] = name\n", "",
          TV + "test_wi_m2_03_a_new_version_is_created_and_pinned_and_recorded_as_the_dataset_ref"),
    Plant("dataset_ref dropped by a repaired prepare", PIPE,
          'CONTEXT_KEYS = ("context_manifest", "context_hash", "context_snapshot", DATASET_REF, RUN_KEYS, RUBRIC_ITEMS, CONTAMINATED,\n                AWAITING_APPROVAL, REJECTED)',
          'CONTEXT_KEYS = ("context_manifest", "context_hash", "context_snapshot", RUN_KEYS, RUBRIC_ITEMS, CONTAMINATED,\n                AWAITING_APPROVAL, REJECTED)',
          TV + "test_wi_m2_03_a_repaired_prepare_keeps_the_dataset_ref"),
    Plant("a YAML run pins the plain name", PIPE,
          "            name = dataset_ref(config.catalog, config.schema, scope, loaded.question_set.kind, version=loaded.version)\n",
          "            name = dataset_ref(config.catalog, config.schema, scope, loaded.question_set.kind)\n",
          TV + "test_wi_m2_03_an_edited_yaml_is_a_new_version_and_the_old_one_stays"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, extra=("backend",)))  # the delete guard scans backend/ too
