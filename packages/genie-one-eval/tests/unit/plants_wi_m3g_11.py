"""Planted faults in the run-start key check (run_keys.py) and the benchmark question_set_ref
parse (contracts/run.py), run by path (see plantkit). Each breaks one rule and the named test must fail on its own
assertion. The prepare plants for scope_id and scope_version (from benchmark_items) come with their refusal code.

    .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_m3g_11.py [--scratch DIR]
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

K = "src/genie_one_eval/run_keys.py"
KT = "tests/unit/test_wi_m3g_11_run_keys.py::"
R = "src/genie_one_eval/contracts/run.py"
RT = "tests/unit/test_wi_m3g_11_benchmark_refs.py::"
VALID = RT + "test_wi_m3g_11_a_benchmark_ref_is_a_valid_dataset_ref"
MALFORMED = RT + "test_wi_m3g_11_a_malformed_benchmark_ref_is_refused"
SC = "tests/unit/test_wi_m3g_11_benchmark_scope.py::"
PREP = "tests/unit/test_wi_m3g_11_benchmark_prepare.py::"
STORED = "tests/unit/test_wi_m3g_11_stored_routes.py::"
B = "src/genie_one_eval/pipeline.py"

PLANTS = [
    # AC-WI-M3G-11.3 (uc 1.26): the scope comes from benchmark_items, never from the name, and a disagreement or a
    # missing item refuses the run before anything is asked
    Plant("the scope id parsed from the name, not read from the items", K, "    (scope_id,) = scopes\n",
          "    scope_id = key\n",
          SC + "test_wi_m3g_11_the_scope_and_scope_version_come_from_the_items"),
    Plant("a disagreeing scope accepted", K, '    scopes = {r["scope_id"] for r in found}\n',
          '    scopes = {min(r["scope_id"] for r in found)}\n',
          SC + "test_wi_m3g_11_a_benchmark_run_whose_items_disagree_is_refused_with_its_reason"),
    Plant("an item not found ignored", K,
          '    if {r["item_id"] for r in found} != wanted or not wanted:',
          "    if not wanted:",
          SC + "test_wi_m3g_11_an_item_of_another_scope_disagrees_and_a_missing_one_is_not_found"),
    Plant("the run's scope not recorded", B, "    benchmark_columns = {} if benchmark is None else {",
          "    benchmark_columns = {} if True else {",
          PREP + "test_wi_m3g_11_a_benchmark_run_records_its_scope_scope_version_and_benchmark_version"),
    # Every golden route is re-executed at prepare
    Plant("a golden route never re-executed", K, "        try:\n            execute(sql)",
          "        try:\n            pass",
          KT + "test_wi_m3g_11_prepare_reexecutes_every_golden_route"),
    Plant("a write sent to the warehouse", K, "        if not is_read_only(sql):",
          "        if False:", KT + "test_wi_m3g_11_an_access_refusal_or_a_write_retires_the_route_and_a_write_is_never_sent"),
    # AC-WI-M3G-11.1 (uc 1.32 prepare): a dataset-pinned run keys each question by its stored item's route, which the
    # dataset's record doesn't carry; with no stored routes nothing is executed and the write-through test fails
    Plant("prepare recomputes nothing for a dataset-pinned run", B,
          "                                     routes=None if stored is None else run_keys.routes_of(stored))",
          "                                     routes=None)",
          STORED + "test_wi_m3g_11_1_a_dataset_pinned_run_recomputes_each_key_from_its_stored_route"),
    # AC-WI-M3G-11.1, 12.1 (mlflow_conventions 1.25b; run 6 on dev graded route_match not_built): a benchmark
    # question takes its stored item's fields, at prepare and at grade
    Plant("a benchmark question asked without its stored route", K,
          '    fields = {"golden_route": item.golden_route,', '    fields = {"golden_route": None,',
          PREP + "test_wi_m3g_11_a_benchmark_run_grades_route_match_from_its_stored_routes_never_not_built"),
    Plant("a benchmark question asked without its stored key strength", K,
          '"key_strength": item.key_strength, "provenance": item.provenance,',
          '"key_strength": None, "provenance": item.provenance,',
          PREP + "test_wi_m3g_11_a_benchmark_run_grades_route_match_from_its_stored_routes_never_not_built"),
    Plant("the stored items' parse moved back inside the MLflow step", B,
          "            step = None  # the stored items' parse is the store's own error, never an MLflow step's\n",
          "            step = \"dataset_pin\"\n",
          PREP + "test_wi_m3g_11_a_stored_item_that_doesnt_parse_is_the_stores_own_error_never_an_mlflow_step[stored_items]"),
    Plant("grade scores a benchmark question without its stored item", B,
          "    all_questions = _graded_questions(run_id, s)  # a benchmark question with its stored item's fields (1.25b)",
          "    all_questions = [_question_from_row(r) for r in s.store.questions(run_id)]",
          PREP + "test_wi_m3g_11_a_benchmark_run_grades_route_match_from_its_stored_routes_never_not_built"),
    Plant("grade grades a benchmark question that has no stored item", K,
          "    if question.id not in items:\n        raise StoredItemMissing",
          "    if question.id not in items:\n        return question\n        raise StoredItemMissing",
          PREP + "test_wi_m3g_11_grade_stops_on_a_benchmark_question_with_no_stored_item_never_grading_it_without_its_route"),
    Plant("a question with no stored item kept and asked", K,
          "        elif q.id not in routes:\n            retired[q.id] = ROUTE_FAILED  # no stored item to key it by (AC-WI-M3G-11.2)\n            continue",
          "        elif q.id not in routes:\n            kept.append(q)\n            continue",
          KT + "test_wi_m3g_11_a_question_with_no_stored_item_is_retired_route_failed_and_never_run"),
    # A route that no longer runs is retired route_failed and asked in no measure
    Plant("a failing route kept in the run", K,
          "        except Exception:  # noqa: BLE001 -- the warehouse's refusal, an access refusal, a transport error alike\n"
          "            retired[q.id] = ROUTE_FAILED\n            continue",
          "        except Exception:  # noqa: BLE001 -- the warehouse's refusal, an access refusal, a transport error alike\n"
          "            kept.append(q)\n            continue",
          KT + "test_wi_m3g_11_a_route_that_no_longer_executes_is_retired_route_failed"),
    Plant("a stored route that fails is kept, at prepare", K,
          "        except Exception:  # noqa: BLE001 -- the warehouse's refusal, an access refusal, a transport error alike\n"
          "            retired[q.id] = ROUTE_FAILED\n            continue",
          "        except Exception:  # noqa: BLE001 -- the warehouse's refusal, an access refusal, a transport error alike\n"
          "            kept.append(q)\n            continue",
          STORED + "test_wi_m3g_11_1_a_dataset_pinned_run_recomputes_each_key_from_its_stored_route"),
    Plant("a stop with no reason named", K, "    if not check.retired:\n        return None",
          "    if False:\n        return None",
          KT + "test_wi_m3g_11_a_snapshot_whose_route_now_fails_stops_prepare_with_its_reason"),
    # The run records the benchmark version it asked (the one parse, in contracts/run.py)
    Plant("the benchmark version not read from the name", R, "    return None if parts is None else parts[1]",
          "    return None", KT + "test_wi_m3g_11_the_benchmark_version_a_run_asked_is_read_from_its_dataset_name"),
    # job_params 1.5: a generated benchmark version's dataset is a valid ref
    Plant("a benchmark ref refused as not a dataset", R, "        return benchmark_parts(ref) is not None",
          "        return False", VALID),
    Plant("a benchmark version of 0 accepted", R, "__b([1-9][0-9]*)$", "__b([0-9]+)$", MALFORMED),
    Plant("a benchmark ref with an extra suffix accepted", R, "__b([1-9][0-9]*)$", "__b([1-9][0-9]*)(?:__\\w+)?$",
          MALFORMED),
]

if __name__ == "__main__":
    raise SystemExit(run(PLANTS, sys.argv[1:]))
