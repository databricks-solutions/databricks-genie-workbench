"""Planted faults in the benchmark store, run by path (see plantkit). Each breaks one row of
lanes/store/requirements.md (R-01 to R-03, fail closed and idempotent) or one AC, and the named test must fail on
its own assertion."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

S = "src/genie_one_eval/generate/store.py"
D = "src/genie_one_eval/datasets/mlflow_uc.py"
G = "src/genie_one_eval/store/guard.py"
Q = "src/genie_one_eval/generate/qualify.py"
E = "src/genie_one_eval/jobs/generate_entry.py"
T = "tests/unit/test_wi_m3g_09_store.py::"
L = "tests/unit/test_wi_m3g_09_sdk_logging.py::"
Q8 = "tests/unit/test_wi_m3g_08_gate_qualify.py::"
P = "tests/unit/test_wi_m3g_10_phases.py::"

PLANTS = [
    # AC-01
    Plant("an excluded item not stored", S, "            out.append(f)  # an excluded item is stored",
          "            pass  # an excluded item is stored", T + "test_wi_m3g_09_a_version_is_written_to_the_table_and_the_dataset"),
    Plant("the dataset holds items a run can't read", S, "    return [dataset_record(item) for item in items if _runnable(item)]",
          "    return [dataset_record(item) for item in items]",
          T + "test_wi_m3g_09_a_version_is_written_to_the_table_and_the_dataset"),
    # The mapping's one home is contracts/source_kinds.py since lane R (Chat request r); generate imports it.
    Plant("a dashboard mapped to a question-set kind", "src/genie_one_eval/contracts/source_kinds.py",
          '    "genie_agent": "agent",\n})', '    "genie_agent": "agent",\n    "dashboard": "agent",\n})',
          T + "test_wi_m3g_09_dataset_records_are_the_contract_record"),
    # AC-02
    Plant("the holdout hash on 7 hex, not 8", S, '.encode()).hexdigest()[:8], 16) / 2**32 < share',
          '.encode()).hexdigest()[:7], 16) / 2**32 < share', T + "test_wi_m3g_09_holdout_is_the_seeded_hash_rule"),
    Plant("holdout_count counts items a run can't ask", S, "holdout_count=sum(i.holdout for i in items if _runnable(i)),",
          "holdout_count=sum(i.holdout for i in items),",
          T + "test_wi_m3g_09_a_first_versions_excluded_item_in_the_slice_is_stored_held_out_but_never_counted"),
    # AC-03
    Plant("a retired item loses its reason", S, '"retired_reason": retire.get(\n        p.item_id, "rejected" if concepts.is_rejected(p.pattern_id, rejected) else None)})',
          '"retired_reason": None})',
          T + "test_wi_m3g_09_retired_items_keep_their_reason_and_fresh_ones_fill_to_target"),
    Plant("fresh items fill past the target", S, "        elif need > 0:", "        elif True:",
          T + "test_wi_m3g_09_retired_items_keep_their_reason_and_fresh_ones_fill_to_target"),
    Plant("a retirement of an unknown item accepted", S,
          '            raise StoreError(f"retire[{item_id}]: not a live item of the last version")', "            pass",
          T + "test_wi_m3g_09_invalid_input_is_refused_before_any_read_or_write"),
    # checked before applied, idempotent
    Plant("a different existing version merged over", S,
          "    if any(item_id not in wanted or wanted[item_id] != row for item_id, row in held.items()):", "    if False:",
          T + "test_wi_m3g_09_a_different_existing_version_is_refused_and_nothing_written"),
    Plant("a different existing dataset not refused", S, '    if dataset == "different":', "    if False:",
          T + "test_wi_m3g_09_a_different_existing_version_is_refused_and_nothing_written"),
    Plant("the dataset compared loosely", D, '    return "same" if held == sorted(same_record(r) for r in wanted) else "different"',
          '    return "same"', T + "test_wi_m3g_09_dataset_failures_fail_closed"),
    Plant("a re-run writes the rows again", S, '    lacking = [r for r in rows if r["item_id"] not in held]',
          "    lacking = rows", T + "test_wi_m3g_09_a_rerun_writes_nothing"),
    Plant("a later version overwritten", S, "    if latest > version:", "    if False:",
          T + "test_wi_m3g_09_a_version_out_of_sequence_is_refused"),
    Plant("a version gap accepted", S,
          "    if version > latest + 1 or (version == latest + 1 and version > 1 and version - 1 not in stored):",
          "    if False:", T + "test_wi_m3g_09_a_version_out_of_sequence_is_refused"),
    # R-01, R-02
    Plant("a truncated read accepted", S, "    if result.incomplete is not None:\n        raise store_refusal",
          "    if False:\n        raise store_refusal", T + "test_wi_m3g_09_reads_fail_closed"),
    Plant("another scope's row accepted", S, '        if row.get("scope_id") != scope_id or row.keys() != _ITEM_TYPES.keys():',
          "        if row.keys() != _ITEM_TYPES.keys():", T + "test_wi_m3g_09_reads_fail_closed"),
    Plant("a read error's text kept", S,
          '    except Exception:  # the executor\'s, the SDK\'s, the transport\'s: never the text\n'
          '        raise store_refusal("benchmark_items: read failed", "items_unreadable") from None',
          "    except Exception as exc:\n        raise store_refusal(f\"benchmark_items: read failed {exc}\", \"items_unreadable\") from None",
          T + "test_wi_m3g_09_reads_fail_closed"),
    Plant("no re-read after the write", S,
          "    if lacking and _comparable(_read_scope(store, scope_id).get(version, [])) != wanted:", "    if False:",
          T + "test_wi_m3g_09_a_concurrent_writer_is_caught_before_the_dataset"),
    # R-03
    Plant("an MLflow message kept", S,
          '        except Exception:  # the code alone (mlflow_conventions 1.7): no message, and no reflection (WI-M2-27)\n'
          '            raise store_refusal("mlflow_unavailable:dataset_write: the dataset write failed", "dataset_write_failed") from None',
          '        except Exception as exc:\n            raise store_refusal(f"mlflow_unavailable:dataset_write: {exc}", "dataset_write_failed") from None',
          T + "test_wi_m3g_09_dataset_failures_fail_closed"),
    # R2 insert-only, R3 over_target, R10 a recognized not-found only, R11 routing keys
    Plant("the write upserts over another writer's row", S, "            store.insert_new(BENCHMARK_ITEMS, ",
          "            store.merge(BENCHMARK_ITEMS, ",
          T + "test_wi_m3g_09_a_concurrent_writers_row_under_the_same_key_is_never_overwritten"),
    Plant("an insert-only MERGE allowed a replace clause", G, "            elif tokens is not whole:",
          "            elif False:", T + "test_wi_m3g_09_the_guard_refuses_any_other_insert_only_shape"),
    Plant("a surplus qualified item dropped", S,
          '            out.append(f.model_copy(update={"retired_reason": "over_target"}))  # stored, never run or carried',
          "            pass", T + "test_wi_m3g_09_retired_items_keep_their_reason_and_fresh_ones_fill_to_target"),
    Plant("the target filled in plan order (benchmark 1.9)", S,
          "    for f in sorted(fresh, key=lambda f: f.item_id):", "    for f in fresh:",
          T + "test_wi_m3g_09_the_target_fills_by_item_id_whatever_the_plan_order"),
    Plant("a routing key retired key_wrong", S,
          '        if reason == "key_wrong" and live[item_id].key_strength == "routing":', "        if False:",
          T + "test_wi_m3g_09_a_routing_key_is_never_retired_key_wrong"),
    Plant("any failed dataset read taken as absent", D,
          '        if not_found(exc):\n            return "absent"\n        raise', '        return "absent"',
          T + "test_wi_m3g_09_a_failed_dataset_read_refuses_with_nothing_written"),
    Plant("any error code taken as not-found", D, "    return type(code) is str and code in NOT_FOUND_CODES",
          "    return True", T + "test_wi_m3g_09_a_failed_dataset_read_refuses_with_nothing_written"),
    # batch 3 review P2-3: a fresh persona item's entry is its route's persona
    Plant("a fresh persona entry unchecked", S, "        if ({k: v.model_dump() for k, v in item.personas.items()}\n"
          "                != personas(item.item_kind, run_as, item.expect)):", "        if False:",
          T + "test_wi_m3g_09_a_persona_item_reads_back_with_its_route_persona"),
    # benchmark 1.7 §5: a carried item is earlier than every fresh one (generate 4 of 4 on dev)
    Plant("any fresh item a carried ID holds dropped", S,
          "fresh = [f for f in fresh if not _rebuild_of_carried(f, live)]",
          "fresh = [f for f in fresh if f.item_id not in live]",
          T + "test_wi_m3g_09_any_other_fresh_item_a_carried_id_holds_is_refused"),
    Plant("a rebuild read from any duplicate exclusion", S,
          'and c.detail.get("duplicate_of") == item.item_id', "and True",
          T + "test_wi_m3g_09_any_other_fresh_item_a_carried_id_holds_is_refused"),
    Plant("a duplicate exclusion no carried item holds dropped", S, "return item.item_id in live and _own_duplicate(item)",
          "return _own_duplicate(item)", T + "test_wi_m3g_09_a_duplicate_exclusion_no_carried_item_holds_is_stored"),
    Plant("carried_ids counts items the version doesn't carry", S,
          "p in _live(_items_of(stored.get(target - 1, []))))", "p in _items_of(stored.get(target - 1, [])))",
          T + "test_wi_m3g_09_carried_ids_are_the_live_items_the_next_version_carries"),
    Plant("carried_ids reads the version itself", S, "_items_of(stored.get(target - 1, []))",
          "_items_of(stored.get(target, []))", T + "test_wi_m3g_09_carried_ids_are_the_live_items_the_next_version_carries"),
    Plant("carried items changed under the run not refused", S,
          "    if carried is not None and carried_from != set(carried):", "    if False:",
          T + "test_wi_m3g_09_a_version_whose_carried_items_changed_under_the_run_is_refused"),
    Plant("the gate ignores the carried IDs", Q, "    carried = frozenset(carried)\n", "    carried = frozenset()\n",
          Q8 + "test_wi_m3g_09_a_candidate_a_carried_item_holds_fails_duplicate_with_no_gate_model_call"),
    Plant("the gate checks a carried candidate's route again", Q,
          "deterministic_checks([c for c in candidates if c.item_id not in carried],", "deterministic_checks(candidates,",
          Q8 + "test_wi_m3g_09_a_candidate_a_carried_item_holds_fails_duplicate_with_no_gate_model_call"),
    Plant("the job reads no carried IDs", E,
          "    run.carried = _carried(run)\n    run.qualified = phases.qualify(run)\n", "    run.qualified = phases.qualify(run)\n",
          P + "test_wi_m3g_09_a_second_generate_carries_its_items_and_excludes_their_rebuilds"),
    Plant("the job passes the gate no carried IDs", E, "carried=(run.carried or ()) if repair else (),",
          "carried=(),",
          P + "test_wi_m3g_09_a_second_generate_carries_its_items_and_excludes_their_rebuilds"),
    Plant("a carried item's rebuild counted as lost machinery", E, 'or r.endswith(":undecidable")',
          'or r.endswith(":undecidable") or r.startswith("duplicate:")',
          P + "test_wi_m3g_09_a_carried_items_excluded_rebuild_loses_no_machinery"),
    # benchmark 1.23: the carried count, apart from qualified
    Plant("a carried item this version retired counted as carried", S,
          "if i.item_id in carried_from and _runnable(i))))", "if i.item_id in carried_from)))",
          T + "test_wi_m3g_09_carried_counts_the_last_versions_items_this_version_can_still_ask"),
    Plant("fresh items counted as carried", S,
          "if i.item_id in carried_from and _runnable(i))))", "if _runnable(i))))",
          T + "test_wi_m3g_09_carried_counts_the_last_versions_items_this_version_can_still_ask"),
    Plant("the summary's carried count left out", E,
          '        **({"carried": {"count": sum(stored.carried_split.values()), "strength_split": stored.carried_split}}\n'
          "           if stored is not None else {})})",
          "        })",
          "tests/unit/test_wi_m3g_17_generation.py::"
          "test_wi_m3g_17_the_next_generate_retires_a_rejected_patterns_items_and_routes_none"),
    Plant("the carried split re-graded instead of each row's stored level", S,
          "carried_split=dict(Counter(i.key_strength for i in items\n                                                    if i.item_id in carried_from",
          'carried_split=dict(Counter("draft" for i in items\n                                                    if i.item_id in carried_from',
          T + "test_wi_m3g_09_carried_counts_the_last_versions_items_this_version_can_still_ask"),
    # the read-level logging boundary
    Plant("the store doesn't withhold the SDK's diagnostics", S,
          "    diagnostics.install()  # before the first read (F-101 review r1 R1)\n", "",
          L + "test_wi_m3g_09_store_leaks_nothing_through_the_real_sdk"),
]

P = "tests/unit/test_wi_m3g_09_benchmark_pin.py::"
PLANTS += [  # mlflow_conventions 1.25a: the run's pin reads what the generate job wrote
    Plant("a benchmark record's missing set_kind refused again (no generated version can run)", D,
          "    untagged = implied if benchmark_parts(name) is not None else None  # 1.25a: a benchmark record carries no set_kind\n",
          "    untagged = None\n",
          P + "test_wi_m3g_09_a_benchmark_version_the_generate_job_wrote_is_pinned_as_a_target_set"),
    Plant("any dataset's untagged record taken as its name's kind (a question set's guard lost)", D,
          "    untagged = implied if benchmark_parts(name) is not None else None  # 1.25a: a benchmark record carries no set_kind\n",
          "    untagged = implied\n",
          P + "test_wi_m3g_09_a_question_set_record_with_no_set_kind_is_still_refused"),
    Plant("a record's own set_kind ignored for a benchmark", D,
          '    kind = tags.get("set_kind", untagged)\n',
          '    kind = untagged or tags.get("set_kind")\n',
          P + "test_wi_m3g_09_a_benchmark_record_carrying_another_set_kind_still_refuses_the_pin"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
