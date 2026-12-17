"""option (c) planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m2_03.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the failure-mode row or criterion of
it breaks.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

QS = "backend/services/genie_one_eval_question_sets.py"
RES = "backend/services/genie_one_eval_results.py"
ST = "backend/services/genie_one_eval_store.py"
ROUTER = "backend/routers/genie_one_eval.py"
GUARD = "backend/tests/test_wi_m2_03_backend_dataset_guard.py"
T = "backend/tests/test_wi_m2_03_versions.py"
T13 = "backend/tests/test_wi_m2_13_genie_one_eval_m2_routes.py"
T14 = "backend/tests/test_wi_m1_14_genie_one_eval_results.py"
TE = "backend/tests/test_wi_m2_03_engine_rows.py"  # rows prepare itself wrote
CONTROL = (T, TE, GUARD, T13, T14, "backend/tests/test_wi_m1_13_genie_one_eval_router.py",
           "backend/tests/test_wi_m2_35_mlflow.py")

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # A benchmark version's dataset is a valid ref, only the names the package's one parse reads.
    ("WI-M3G-11: a malformed benchmark ref accepted by POST /runs", QS,
     "            and run_contract.is_dataset_ref(ref, settings.catalog, settings.schema))",
     "            and True)",
     ("backend/tests/test_wi_m3g_11_benchmark_run_ref.py::test_wi_m3g_11_start_run_refuses_a_malformed_benchmark_ref_and_starts_nothing",)),
    # Question_set 1.3's scope rule.
    ("AC-01: the version-part scope rule dropped", QS,
     "    if _VERSION_PART.search(scope):\n        _fail(",
     "    if False:\n        _fail(",
     (f"{T}::test_wi_m2_03_scope_with_a_version_part_is_refused",
      f"{T14}::test_wi_m1_14_question_set_validator_matches_contract_examples")),
    ("AC-01: only __v refused, not the - forms", QS,
     '_VERSION_PART = re.compile(r"[_-]{2}v[0-9a-f]{8}")',
     '_VERSION_PART = re.compile(r"__v[0-9a-f]{8}")',
     (f"{T}::test_wi_m2_03_scope_with_a_version_part_is_refused",
      f"{T14}::test_wi_m1_14_question_set_validator_matches_contract_examples")),
    # AC-02 and R-08: the list.
    ("R-08 late: versions ordered by their newest run", QS,
     "first_pinned = min((store.as_datetime", "first_pinned = max((store.as_datetime",
     (f"{T}::test_wi_m2_03_versions_newest_first_by_first_pin",)),
    ("AC-02: plain-named datasets before the versions", QS,
     "_SET_KINDS.index(dataset.kind), dataset.sha8 is None,",
     "_SET_KINDS.index(dataset.kind), dataset.sha8 is not None,",
     (f"{T}::test_wi_m2_03_versions_newest_first_by_first_pin",)),
    ("AC-02: kinds not grouped", QS,
     "    return (dataset.written_scope, _SET_KINDS.index(dataset.kind), dataset.sha8 is None,",
     "    return (dataset.written_scope, 0, dataset.sha8 is None,",
     (f"{T}::test_wi_m2_03_versions_newest_first_by_first_pin",)),
    ("AC-02: a version listed under its plain name", QS,
     "            name=(dataset.versioned_name(forms.get(dataset.written_scope)) if dataset.sha8\n"
     "                  else dataset.plain_name),",
     "            name=dataset.plain_name,",
     (f"{T}::test_wi_m2_03_versions_newest_first_by_first_pin",
      f"{TE}::test_wi_m2_03_engine_rows_list_each_version_once")),
    # question_set 1.4: the scope key <s> groups, and the newest YAML run's form is shown.
    ("1.4: a version labelled with its newest run's scope", QS,
     "name=(dataset.versioned_name(forms.get(dataset.written_scope)) if dataset.sha8",
     "name=(dataset.versioned_name(scope) if dataset.sha8",
     (f"{T}::test_wi_m2_03_dashed_scope_lists_as_one_group_with_the_yaml_form",)),
    ("1.4: the form from the oldest YAML run", ST,
     '"ORDER BY newest DESC, scope ASC"', '"ORDER BY newest ASC, scope ASC"',
     (f"{T}::test_wi_m2_03_scope_form_is_the_newest_yaml_runs",)),
    ("1.4: the form from any run, dataset runs too", ST,
     "\"WHERE question_set_ref LIKE '/Volumes/%' AND scope IS NOT NULL GROUP BY scope \"",
     '"WHERE scope IS NOT NULL GROUP BY scope "',
     (f"{T}::test_wi_m2_03_dashed_scope_lists_as_one_group_with_the_yaml_form",)),
    ("1.4: a run's name uses its own scope", RES,
     "        return (dataset.versioned_name(forms.get(dataset.written_scope)) if dataset.sha8",
     '        return (dataset.versioned_name(row.get("scope")) if dataset.sha8',
     (f"{T}::test_wi_m2_03_dashed_scope_lists_as_one_group_with_the_yaml_form",
      f"{TE}::test_wi_m2_03_engine_rows_names_in_the_list_and_detail")),
    ("1.4: compare matches scopes as written", RES,
     "    keys = [question_sets.scope_key(s) if isinstance(s := r.get(\"scope\"), str) and s else None",
     "    keys = [s if isinstance(s := r.get(\"scope\"), str) and s else None",
     (f"{T}::test_wi_m2_03_dashed_scope_lists_as_one_group_with_the_yaml_form",
      f"{TE}::test_wi_m2_03_engine_rows_compare_by_their_labels")),
    ("1.4: the 409 shows this run's own scope", RES,
     "        scope = question_sets.scope_forms(settings).get(keys[0]) or keys[0]",
     '        scope = row.get("scope")',
     (f"{T}::test_wi_m2_03_dashed_scope_lists_as_one_group_with_the_yaml_form",
      f"{TE}::test_wi_m2_03_engine_rows_compare_by_their_labels")),
    ("AC-02: scope from the newest run, even with none", QS,
     '        scope = next((r["scope"] for r in rows if isinstance(r.get("scope"), str) '
     'and r["scope"]),\n                     None)',
     '        scope = rows[0].get("scope")',
     (f"{T}::test_wi_m2_03_versions_newest_first_by_first_pin",)),
    ("R-08: YAML runs' dataset_ref not read", ST,
     "\"OR get_json_object(config_json, '$.dataset_ref') IS NOT NULL) \"", '") "',
     (f"{T}::test_wi_m2_03_versions_newest_first_by_first_pin",)),
    ("R-08 truncated: a present but bad dataset_ref hides the ref", QS,
     '    return (parse_dataset_ref(settings, row.get("dataset_ref"))\n'
     '            or parse_dataset_ref(settings, row.get("question_set_ref")))',
     '    if row.get("dataset_ref") is not None:\n'
     '        return parse_dataset_ref(settings, row.get("dataset_ref"))\n'
     '    return parse_dataset_ref(settings, row.get("question_set_ref"))',
     (f"{T}::test_wi_m2_03_malformed_dataset_ref_is_not_listed",)),
    ("R-08 partial: a version with no digest hidden", QS,
     "    for ref, rows in runs.items():\n        dataset, row = parsed[ref], newest[ref]",
     "    for ref, rows in runs.items():\n        if newest[ref] is None:\n            continue\n"
     "        dataset, row = parsed[ref], newest[ref]",
     (f"{T}::test_wi_m2_03_version_without_digest_is_listed_with_nulls",)),
    ("R-08 error: a dataset read error read as no datasets", QS,
     "    files, datasets = store.together(lambda: _list_files(settings), lambda: list_datasets(settings))\n"
     "    return files + datasets",
     "    files = _list_files(settings)\n    try:\n        datasets = list_datasets(settings)\n"
     "    except Exception:\n        datasets = []\n    return files + datasets",
     (f"{T}::test_wi_m2_03_question_sets_dataset_read_error_is_502",)),
    ("R-08 empty: no runs table is an error", ST,
     '    return _rows_or_empty(\n        settings,\n'
     '        f"SELECT run_id, question_set_ref, question_set_version, scope, started_at, "',
     '    return execute(\n        settings,\n'
     '        f"SELECT run_id, question_set_ref, question_set_version, scope, started_at, "',
     (f"{T}::test_wi_m2_03_no_dataset_runs_lists_only_files",)),
    ("R-08 wrong owner: any catalog and schema", QS,
     '    prefix = f"{settings.catalog}.{settings.schema}.dataset_"\n'
     '    if not ref.startswith(prefix):\n        return None\n    rest = ref[len(prefix):]',
     '    if ".dataset_" not in ref:\n        return None\n'
     '    rest = ref.split(".dataset_", 1)[1]',
     (f"{T}::test_wi_m2_03_foreign_or_ambiguous_dataset_ref_is_not_listed",
      f"{T}::test_wi_m2_03_start_refuses_an_ambiguous_dataset_name",
      f"{T}::test_wi_m2_03_foreign_or_plain_dataset_ref_is_unlabelled")),
    ("R-08 wrong owner: upper-case names accepted", QS,
     '    if not re.fullmatch(r"[a-z0-9_]+", rest):',
     '    if not re.fullmatch(r"[A-Za-z0-9_]+", rest):',
     (f"{T}::test_wi_m2_03_foreign_or_ambiguous_dataset_ref_is_not_listed",
      f"{T}::test_wi_m2_03_start_refuses_an_ambiguous_dataset_name")),
    ("A-06: a name with two version parts accepted", QS,
     "    if not written or _VERSION_PART.search(written):", "    if not written:",
     (f"{T}::test_wi_m2_03_foreign_or_ambiguous_dataset_ref_is_not_listed",
      f"{T}::test_wi_m2_03_start_refuses_an_ambiguous_dataset_name")),
    # AC-03 and R-09: names and labels.
    ("AC-03: a YAML run's name without its label", RES,
     '    return f"{name} ({label})" if label else name', "    return name",
     (f"{T}::test_wi_m2_03_run_names_carry_the_version_label",)),
    ("AC-03: a version dataset's label shown twice", RES,
     "        return (dataset.versioned_name(forms.get(dataset.written_scope)) if dataset.sha8\n"
     "                else dataset.plain_name)",
     "        name = (dataset.versioned_name(forms.get(dataset.written_scope)) if dataset.sha8\n"
     "                else dataset.plain_name)\n"
     "        label = version_label(settings, row)\n"
     '        return f"{name} ({label})" if label else name',
     (f"{T}::test_wi_m2_03_run_names_carry_the_version_label",)),
    ("A-05: a plain dataset run named by its full ref", RES,
     "                else dataset.plain_name)\n    name = ref.rsplit",
     "                else ref)\n    name = ref.rsplit",
     (f"{T}::test_wi_m2_03_run_names_carry_the_version_label",)),
# A registered YAML run's label is its validated pin, never its digest.
    ("P1-1: the old invariant, a pin must match the digest as a file SHA", RES,
     "        if is_file and has_folder:",
     "        if (is_file and has_folder and isinstance(version, str)\n"
     "                and version[:8] == dataset.sha8):",
     (f"{TE}::test_wi_m2_03_engine_rows_compare_by_their_labels",
      f"{TE}::test_wi_m2_03_engine_rows_names_in_the_list_and_detail",
      f"{T}::test_wi_m2_03_registered_yaml_run_is_labelled_by_its_pin_whatever_its_digest")),
    ("P1-1: a pin with no folder labels a YAML run", RES,
     "        if is_file and has_folder:", "        if is_file:",
     (f"{T}::test_wi_m2_03_inconsistent_dataset_ref_is_unlabelled",)),
    ("P1-1: a pin whose <s> isn't the run's scope key", RES,
     "                or question_sets.scope_key(scope) != dataset.written_scope):",
     "                ):",
     (f"{T}::test_wi_m2_03_inconsistent_dataset_ref_is_unlabelled",)),
    ("P1-1: the file-SHA fallback used on a registered run", RES,
     '    if (is_file and row.get("config_is_object") == 1 and not row.get("mlflow_experiment_folder")\n'
     "            and isinstance(version, str) and _SHA256.fullmatch(version)):",
     '    if (is_file and row.get("config_is_object") == 1\n'
     "            and isinstance(version, str) and _SHA256.fullmatch(version)):",
     (f"{T}::test_wi_m2_03_no_folder_yaml_run_labels_from_its_digest",
      f"{T}::test_wi_m2_03_run_names_carry_the_version_label",
      f"{T}::test_wi_m2_03_compare_unlabelled_against_labelled_is_409")),
    ("R-09 partial: a dataset-set pin not checked against its ref", RES,
     "        if question_sets.is_dataset_ref(settings, ref) and pinned == ref:",
     "        if question_sets.is_dataset_ref(settings, ref):",
     (f"{T}::test_wi_m2_03_dataset_set_run_whose_pin_isnt_its_ref_is_unlabelled",)),
    ("R-09 truncated: an array config counts as an object", ST,
     "\"AND substr(ltrim(config_json), 1, 1) = '{' THEN 1 ELSE 0 END AS config_is_object, \"",
     "\"THEN 1 ELSE 0 END AS config_is_object, \"",
     (f"{T}::test_wi_m2_03_unreadable_config_is_unlabelled",)),
    ("R-09 truncated: an unreadable config read as no folder", RES,
     '    if (is_file and row.get("config_is_object") == 1 and not row.get("mlflow_experiment_folder")',
     '    if (is_file and row.get("config_is_object") is not None\n'
     '            and not row.get("mlflow_experiment_folder")',
     (f"{T}::test_wi_m2_03_unreadable_config_is_unlabelled",)),
    ("R-09 empty: a label from a version that isn't a SHA-256", RES,
     '_SHA256 = re.compile(r"[0-9a-f]{64}")', '_SHA256 = re.compile(r"[0-9a-fA-F]{8,64}")',
     (f"{T}::test_wi_m2_03_no_folder_yaml_run_labels_from_its_digest",)),
    ("R-09 wrong owner: a bad pin falls back to the file's SHA-256", RES,
     '    pinned = row.get("dataset_ref")\n    if pinned is not None:',
     '    pinned = row.get("dataset_ref")\n'
     "    if question_sets.parse_dataset_ref(settings, pinned) is not None:",
     (f"{T}::test_wi_m2_03_foreign_or_plain_dataset_ref_is_unlabelled",)),
    ("R-09 late: unlabelled and labelled compared as one version", RES,
     '        return version is not None and version == other.get("question_set_version")\n'
     "    return False",
     '        return version is not None and version == other.get("question_set_version")\n'
     "    return True",
     (f"{T}::test_wi_m2_03_compare_unlabelled_against_labelled_is_409",
      f"{T13}::test_wi_m2_13_compare_a_different_version_is_409")),
    # Compare like for like.
    ("AC-04: labels ignored, digests compared", RES,
     "        return labels[0] == labels[1]",
     '        return row.get("question_set_version") == other.get("question_set_version")',
     (f"{T}::test_wi_m2_03_compare_same_version_is_200",
      f"{TE}::test_wi_m2_03_engine_rows_compare_by_their_labels")),
    ("AC-04: the detail's labels swapped", RES,
     "({named[0]} and {named[1]})", "({named[1]} and {named[0]})",
     (f"{T}::test_wi_m2_03_compare_different_versions_is_409_naming_both",)),
    ("AC-04: an unlabelled run not named as api 1.13 says", RES,
     'UNNAMED_VERSION = "an unnamed version"', 'UNNAMED_VERSION = "unknown"',
     (f"{T}::test_wi_m2_03_compare_unlabelled_against_labelled_is_409",
      f"{T13}::test_wi_m2_13_compare_a_different_version_is_409")),
    # AC-05 and R-10: different sets.
    ("AC-05: scope not compared", RES,
     "    if not (keys[0] is not None and keys[0] == keys[1]",
     "    if not (True",
     (f"{T}::test_wi_m2_03_compare_different_kind_is_a_different_set",
      f"{T13}::test_wi_m2_13_compare_a_different_set_is_409")),
    ("AC-05: two missing scopes compared as one", RES,
     "(keys[0] is not None and keys[0] == keys[1]", "(keys[0] == keys[1]",
     (f"{T}::test_wi_m2_03_compare_both_without_scope_or_kind_is_a_different_set",)),
    ("R-10 empty: two unknown kinds compared as one", RES,
     "            and kinds[0] is not None and kinds[0] == kinds[1]):",
     "            and kinds[0] == kinds[1]):",
     (f"{T}::test_wi_m2_03_compare_both_without_scope_or_kind_is_a_different_set",)),
    ("R-10 wrong owner: one run's kind for both", RES,
     '    kinds = [set_kind(r["run_id"], summaries.get(r["run_id"], {}).get("kinds", set()), is_retest(r))\n'
     "             for r in (row, other)]",
     '    kinds = [set_kind(row["run_id"], summaries.get(row["run_id"], {}).get("kinds", set()),'
     ' is_retest(row))] * 2',
     (f"{T}::test_wi_m2_03_compare_different_kind_is_a_different_set",
      f"{T}::test_wi_m2_03_compare_unknown_scope_or_kind_is_a_different_set")),
    ("R-10 error: a kinds read error read as no kinds", RES,
     '    summaries = store.question_summaries(settings, [row["run_id"], other["run_id"]])',
     "    try:\n"
     '        summaries = store.question_summaries(settings, [row["run_id"], other["run_id"]])\n'
     "    except Exception:\n        summaries = {}",
     (f"{T}::test_wi_m2_03_compare_read_error_is_502",)),
    # R-11: the scope forms read.
    ("R-11 error: a forms read error read as no forms", QS,
     "    for scope in store.yaml_run_scopes(settings):  # newest first",
     "    try:\n        scopes = store.yaml_run_scopes(settings)\n    except Exception:\n"
     "        scopes = []\n    for scope in scopes:  # newest first",
     (f"{T}::test_wi_m2_03_scope_forms_read_error_is_502",)),
    ("R-11 wrong owner: a form matched to a key by case-folding", QS,
     "            forms.setdefault(scope_key(scope), scope)",
     "            forms.setdefault(scope_key(scope).lower(), scope)",
     (f"{T}::test_wi_m2_03_scope_forms_skip_unusable_scopes",)),
    # A version's dataset as a question_set_ref.
    ("AC-06: a version's dataset name refused", QS,
     "    written, sha8 = (versioned[1], versioned[2]) if versioned else (rest, None)",
     "    written, sha8 = (rest, None)",
     (f"{T}::test_wi_m2_03_start_with_a_version_dataset_runs_it_as_a_dataset_set",
      f"{T}::test_wi_m2_03_versions_newest_first_by_first_pin")),
    ("AC-06: POST /runs takes files only", ROUTER,
     "    if (question_sets.is_file_ref(settings, ref) or question_sets.is_dataset_ref(settings, ref)\n",
     "    if (question_sets.is_file_ref(settings, ref)\n",
     (f"{T}::test_wi_m2_03_start_with_a_version_dataset_runs_it_as_a_dataset_set",)),
    # The dataset guard.
    ("AC-07: a dataset write in the backend", QS,
     "def is_dataset_ref(settings: EvalSettings, ref: str) -> bool:",
     "def _top_up(ds, records):\n    ds.merge_records(records)\n\n\n"
     "def is_dataset_ref(settings: EvalSettings, ref: str) -> bool:",
     (f"{GUARD}::test_wi_m2_03_backend_names_no_dataset_write_or_delete",)),
    ("AC-07: the keyword form not detected", GUARD,
     "        elif isinstance(node, ast.keyword) and node.arg in PROTECTED:",
     "        elif isinstance(node, ast.keyword) and False:",
     (f"{GUARD}::test_wi_m2_03_each_dataset_write_or_delete_form_is_refused",)),
    ("AC-07: an MLflow routine left unclassified", GUARD,
     '"has_records", "list_versions", "to_df",',
     '"list_versions", "to_df",',
     (f"{GUARD}::test_wi_m2_03_every_mlflow_dataset_routine_is_classified",)),
    ("AC-07: set_profile not protected", GUARD,
     '"add_dataset_to_experiments", "set_profile"})', '"add_dataset_to_experiments"})',
     (f"{GUARD}::test_wi_m2_03_every_mlflow_dataset_routine_is_classified",
      f"{GUARD}::test_wi_m2_03_each_dataset_write_or_delete_form_is_refused")),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
