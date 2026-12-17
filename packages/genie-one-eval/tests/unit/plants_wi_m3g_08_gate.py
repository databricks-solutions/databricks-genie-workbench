"""WI-M3G-08 W-03, the gate: planted faults, run by path (see plantkit). One plant per fail-open decision of
qualify.py (the round trip, quality, the layering rule, the repair pass and the state), the port it runs on, and the
seams it shares with phrase.py and route.py."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

G = "src/genie_one_eval/generate/qualify.py"
P = "src/genie_one_eval/generate/ported/repair.py"
PH = "src/genie_one_eval/generate/phrase.py"
R = "src/genie_one_eval/generate/route.py"
C = "src/genie_one_eval/contracts/benchmark.py"
TQ = "tests/unit/test_wi_m3g_08_gate_qualify.py::test_wi_m3g_08_gate_"
TL = "tests/unit/test_wi_m3g_08_gate_layering.py::test_wi_m3g_08_gate_"
TR = "tests/unit/test_wi_m3g_08_gate_repair.py::test_wi_m3g_08_gate_"

RT_PASS = '        return _check("round_trip", "pass", None, **detail)\n'
RT_SQL_FAILED = '        return _check("round_trip", "fail", "round_trip_sql_failed", **detail)\n'
FAMILIES = ('    if model is None or None in (detail["family"], detail["phraser_family"]) or (\n'
            '            detail["family"] == detail["phraser_family"]):\n')
RT_INPUT = '    return {"question": candidate.question, "asset": _asset(metadata, candidate.asset_ref)}\n'
OFF_LIST = "    if set(entry) - METADATA_FIELDS or (isinstance(columns, (list, tuple)) and any(\n"
REPAIRABLE = ('    return (bool(failed) and all(c.check in QUESTION_CHECKS and c.reason != "undecidable" for c in failed)\n'
              '            and all(c.outcome != "not_run" or c.reason == "no_key" for c in checks))\n')
AMBIGUITY = ('    if (len(failed) == 1 and failed[0].check == "round_trip" and failed[0].reason in AMBIGUOUS_ROUND_TRIP\n'
             '            and holds([c for c in checks if c.check != "round_trip"])):\n')

PLANTS = [
    # the round trip: only the row check's pass passes
    Plant("a row-check miss read as a pass", G,
          '        return _check("round_trip", "fail", "key_not_reproduced", **detail, diff=diff)\n', RT_PASS,
          TQ + "the_round_trip_is_compared_by_the_row_check"),
    Plant("a not_evaluable row check read as a pass", G,
          '    return undecidable("not_evaluable")\n', RT_PASS.replace("        ", "    ", 1),
          TQ + "only_a_row_check_pass_passes"),
    Plant("a row check that raises read as a pass", G,
          '        return undecidable("compare_error")\n', RT_PASS,
          TQ + "a_row_check_that_raises_is_undecidable"),
    Plant("a ranking compared without its order", G,
          'order_sensitive=c.pattern_id.endswith(":top_n")', "order_sensitive=False",
          TQ + "the_round_trip_is_compared_by_the_row_check"),
    Plant("the reference read from the round trip's own result", G,
          "        reference = ReferenceResult(columns=_columns(c.key), rows=[list(r) for r in c.key.rows_sample])\n",
          "        reference = ReferenceResult(columns=_columns(got), rows=[list(r) for r in got.rows_sample])\n",
          TQ + "the_round_trip_is_compared_by_the_row_check"),
    # the round trip: one family rule
    Plant("a round trip by the phraser's own family", G,
          FAMILIES, '    if model is None or None in (detail["family"], detail["phraser_family"]):\n',
          TQ + "a_round_trip_without_a_distinct_model_never_passes"),
    Plant("a round trip by an unknown family", G,
          FAMILIES, '    if model is None or detail["family"] == detail["phraser_family"]:\n',
          TQ + "a_round_trip_without_a_distinct_model_never_passes"),
    Plant("a keyless item round-tripped", G,
          '    if c.key is None:\n        return _check("round_trip", "not_run", "no_key", **detail)\n', "",
          TQ + "a_keyless_item_runs_no_round_trip"),
    Plant("a partial route key compared", G,
          '    if not _complete(c.key):\n        return undecidable("partial_key")\n', "",
          TQ + "a_partial_route_key_is_never_compared"),
    # the round trip: the call, the answer and the SQL gate
    Plant("a round-trip call error read as a definite SQL failure (R1)", G,
          "    except Exception as exc:  # a gateway error or a timeout: undecided, never the exception's text\n"
          '        return undecidable("completer_error", cause=_cause(exc))\n    sql = _answer_sql(raw)\n',
          "    except Exception:\n" + RT_SQL_FAILED + "    sql = _answer_sql(raw)\n",
          TQ + "a_round_trip_call_error_fails_round_trip"),
    Plant("a round-trip answer with extra keys read", G,
          '    if not isinstance(doc, dict) or set(doc) != {"sql"} or not isinstance(doc["sql"], str) or not doc["sql"].strip():\n',
          '    if not isinstance(doc, dict) or not isinstance(doc.get("sql"), str) or not doc["sql"].strip():\n',
          TQ + "an_unusable_round_trip_answer_fails"),
    Plant("the route's SQL gate skipped", G,
          "not reads_only(sql, allowed={c.asset_ref}, must=c.asset_ref)", "False",
          TQ + "a_round_trip_sql_that_is_not_one_read_only_select_of_the_asset_fails"),
    Plant("a parameter marker executed with no value", G,
          "    if sql is None or _has_parameter(sql) or not reads_only(", "    if sql is None or not reads_only(",
          TQ + "a_round_trip_sql_that_is_not_one_read_only_select_of_the_asset_fails"),
    Plant("an access denial read as the SQL's failure", G,
          "        if error_class and not (exc.access_denied or is_no_access(str(exc))):\n",
          "        if error_class:\n",
          TQ + "a_round_trip_sql_error_fails"),
    Plant("an access denial the SDK flagged read as the SQL's failure", G,
          "        if error_class and not (exc.access_denied or is_no_access(str(exc))):\n",
          "        if error_class and not is_no_access(str(exc)):\n",
          TQ + "a_round_trip_sql_error_fails"),
    Plant("a failure with no error class read as the SQL's failure", G,
          "        if error_class and not (exc.access_denied or is_no_access(str(exc))):\n",
          "        if not (exc.access_denied or is_no_access(str(exc))):\n",
          TQ + "a_round_trip_sql_error_fails"),
    # finding C: a round trip that couldn't be decided is never a definite miss, so never an ambiguity test
    Plant("a statement error read as a definite miss", G,
          '            return _check("round_trip", "fail", "undecidable", **detail, undecidable="round_trip_sql_error",\n'
          '                          error_class=error_class)\n',
          '            return _check("round_trip", "fail", "key_not_reproduced", **detail)\n',
          TQ + "a_round_trip_sql_error_fails"),
    Plant("a statement error's message kept as its class", G,
          "        error_class = _error_class(str(exc))\n", "        error_class = str(exc)\n",
          TQ + "a_round_trip_sql_error_fails"),
    Plant("an unusable round-trip answer read as a definite miss", G,
          '        return undecidable("unusable_answer")  # the reader didn\'t write a usable query: nothing about the question\n',
          '        return _check("round_trip", "fail", "key_not_reproduced", **detail)\n',
          TQ + "an_unusable_round_trip_answer_fails"),
    Plant("a metric view's measures left out of the round trip", G,
          '    return {"name": asset_ref, "kind": kind, "columns": out, "measures": list(measures),\n',
          '    return {"name": asset_ref, "kind": kind, "columns": out, "measures": [],\n',
          TL + "a_metric_views_measures_reach_the_round_trip_and_its_prompt_reads_them_with_measure"),
    Plant("measures sent for an asset that has none", G,
          '            not isinstance(m, str) or not m for m in measures) or (measures and kind != "metric_view"):\n',
          "            not isinstance(m, str) or not m for m in measures):\n",
          TL + "a_metadata_entry_off_the_allow_list_is_refused_before_the_call"),
    Plant("an execution error read as the SQL's failure", G,
          "    except Exception:  # a refused identity, a timeout, the SDK: the warehouse didn't judge the SQL\n"
          '        return undecidable("execution_error")\n',
          "    except Exception:\n" + RT_SQL_FAILED,
          TQ + "a_round_trip_sql_error_fails"),
    Plant("an incomplete round-trip result compared", G,
          '    if not _complete(got):\n        return undecidable("incomplete_result")\n', "",
          TQ + "a_partial_round_trip_key_never_passes"),
    Plant("the round trip run as another identity (R3)", G,
          "        got = execute(sql, run_as=c.route.run_as)\n", '        got = execute(sql, run_as="app_sp")\n',
          TQ + "a_reproducing_round_trip_passes"),
    # the layering rule
    Plant("the key's rows in the round-trip payload", G,
          RT_INPUT, '    return {"question": candidate.question, "asset": _asset(metadata, candidate.asset_ref),\n'
                    '            "rows": None if candidate.key is None else candidate.key.rows_sample}\n',
          TL + "the_round_trip_input_holds_only_the_question_and_metadata"),
    Plant("the restatement in the repair payload", G,
          '    return {**route, "question": candidate.question,\n',
          '    return {**route, "question": candidate.question, "restatement": candidate.restatement,\n',
          TL + "the_repair_input_is_the_routes_phrase_allow_list"),
    Plant("an off-list metadata field trimmed and sent", G,
          OFF_LIST, "    if False and (isinstance(columns, (list, tuple)) and any(\n",
          TL + "a_metadata_entry_off_the_allow_list_is_refused_before_the_call"),
    Plant("an off-list column field trimmed and sent", G,
          "            isinstance(col, Mapping) and set(col) - COLUMN_FIELDS for col in columns)):\n",
          "            False for col in columns)):\n",
          TL + "a_metadata_entry_off_the_allow_list_is_refused_before_the_call"),
    # quality
    # quality, a pick-one judge
    Plant("every listed pick read as a pass", G,
          '    if pick == (SPECIAL_PASS[c.item_kind] if special else "pass"):\n', "    if pick in QUALITY_CHOICES:\n",
          TQ + "quality_verdicts_map_to_their_reasons"),
    Plant("a pick off the choices read as a pass", G,
          '    if not isinstance(pick, str) or pick not in QUALITY_CHOICES:\n        return undecidable("unusable_answer")\n',
          '    if not isinstance(pick, str):\n        return undecidable("unusable_answer")\n'
          '    if pick not in QUALITY_CHOICES:\n        return _check("quality", "pass", None, **detail)\n',
          TQ + "an_unusable_quality_answer_never_passes"),
    Plant("quality's own slot ignored", G,
          '        by_id["quality"] = _quality(c, metadata=metadata, completer=quality)\n',
          '        by_id["quality"] = _quality(c, metadata=metadata, completer=repair)\n',
          TQ + "quality_has_its_own_slot_and_none_is_undecidable"),
    Plant("no quality judge filled by the repair completer", G,
          '        by_id["quality"] = _quality(c, metadata=metadata, completer=quality)\n',
          '        by_id["quality"] = _quality(c, metadata=metadata, completer=quality or repair)\n',
          TQ + "quality_has_its_own_slot_and_none_is_undecidable"),
    # the repair pass
    Plant("an undecidable check repaired", G,
          REPAIRABLE, REPAIRABLE.replace(' and c.reason != "undecidable"', ""),
          TR + "only_a_definite_question_failure_is_repairable"),
    Plant("a route-level failure repaired", G,
          REPAIRABLE, REPAIRABLE.replace("c.check in QUESTION_CHECKS and ", ""),
          TR + "a_route_level_failure_is_excluded_without_a_repair_call"),
    Plant("a route error beside a question failure repaired", G,
          REPAIRABLE, REPAIRABLE.replace('all(c.outcome != "not_run" or c.reason == "no_key" for c in checks)', "True"),
          TR + "only_a_definite_question_failure_is_repairable"),
    Plant("a rewrite unchanged once folded accepted", G,
          "        if isinstance(c.question, str) and normalize(question) == normalize(c.question):\n",
          "        if question == c.question:\n",
          TR + "one_repair_pass_then_excluded_with_every_failed_check"),
    Plant("a rewrite taken past the phrase gate", G,
          "            question = gate_question(raw, c.route, key=NO_KEY if c.key is None else c.key)\n",
          '            question = json.loads(raw)["question"]\n',
          TR + "one_repair_pass_then_excluded_with_every_failed_check"),
    Plant("a rewrite's leaks_context not rerun", G,
          '        return tell(c, question_checks(c, [_leaks_context(c, contexts) '
          'if check.check == "leaks_context" else check\n'
          "                                           for check in checks]), last=True)\n",
          "        return tell(c, question_checks(c, checks), last=True)\n",
          TR + "a_repaired_question_found_in_the_context_fails_leaks_context"),
    Plant("a repair bound other than one accepted", G,
          "    if isinstance(max_repairs, bool) or not isinstance(max_repairs, int) or max_repairs != MAX_REPAIRS:\n",
          "    if max_repairs == 0:\n",
          TR + "a_repair_bound_other_than_one_is_refused_before_any_call"),
    Plant("a still-failing rewrite recorded as repaired", P,
          '        outcome = "repaired" if holds(again) else "still_failing"\n', '        outcome = "repaired"\n',
          TR + "a_repaired_question_still_judged_unrealistic_is_still_failing"),
    Plant("a failed rewrite rechecked as if it were new", P,
          "        new = reword(candidate, checks)\n        if new is None:\n",
          "        new = reword(candidate, checks) or candidate\n        if False:\n",
          TR + "one_repair_pass_then_excluded_with_every_failed_check"),
    Plant("a second repair pass", P,
          "        again = recheck(new, checks)\n",
          "        again = recheck(new, checks)\n        new = reword(new, again) or new\n",
          TR + "the_repair_pass_is_bounded_at_one"),
    # the state
    Plant("an undecidable round trip made an ambiguity test", G,
          AMBIGUITY, AMBIGUITY.replace(" and failed[0].reason in AMBIGUOUS_ROUND_TRIP", ""),
          TQ + "a_failed_round_trip_is_never_a_keyed_question"),
    Plant("a miss beside a route error made an ambiguity test", G,
          AMBIGUITY, AMBIGUITY.replace('\n            and holds([c for c in checks if c.check != "round_trip"])', ""),
          TQ + "a_failed_round_trip_is_an_ambiguity_test_or_dropped"),
    Plant("an ambiguity test kept as a keyed answer", G,
          '        candidate = replace(candidate, item_kind="ambiguous", expect="clarify", key_strength="draft")\n',
          '        candidate = replace(candidate, expect="clarify")\n',
          TQ + "a_failed_round_trip_is_an_ambiguity_test_or_dropped"),
    Plant("a later item reads the earlier item's checks (R10)", G,
          "            passes.append((c, tell(c, _later_duplicate(c) if i in later or c.item_id in carried\n"
          "                                   else question_checks(c, first[c.item_id]), last=False)))\n",
          "            passes.append((c, tell(c, question_checks(c, first[c.item_id]), last=False)))\n",
          TQ + "a_later_item_with_an_earlier_items_id_gets_its_own_checks"),
    # batch 4 review P1-1: only a keyed question is judged
    Plant("a planned ambiguous item judged by the keyed quality rule", G,
          '    if c.item_kind not in GATED_KINDS and not special:\n        return undecidable("kind_not_gated")\n'
          '    if model is None:\n',
          "    if model is None:\n",
          TQ + "a_kind_with_no_quality_rule_is_never_judged_or_repaired"),
    Plant("a planned ambiguous item round-tripped as a keyed one", G,
          '    if c.item_kind not in GATED_KINDS:\n        return undecidable("kind_not_gated")\n    if model is None or',
          "    if model is None or",
          TQ + "a_kind_with_no_quality_rule_is_never_judged_or_repaired"),
    # The back-quoted parameter marker, and a path read that isn't one
    Plant("a back-quoted parameter sent with no values", G,
          '        return (t.kind == "ident" and i >= 2', "        return (False and i >= 2",
          TQ + "a_back_quoted_marker_is_a_parameter_and_a_path_read_is_not"),
    Plant("a path read refused as a parameter", G,
          '                and tokens[i - 2].kind == "punct" and tokens[i - 2].text', "                and tokens[i - 2].text",
          TQ + "a_back_quoted_marker_is_a_parameter_and_a_path_read_is_not"),
    # The contract ties the state to the kind and the reasons
    Plant("a keyed ambiguity test accepted", C,
          '        if self.qualification.state == "ambiguity_test" and kind != "ambiguous":\n', "        if False:\n",
          TQ + "an_ambiguity_test_is_ambiguous_by_contract"),
    Plant("an ambiguity test with another check's reason accepted", C,
          '        if self.state == "ambiguity_test" and (len(self.reasons) != 1', "        if False and (len(self.reasons) != 1",
          TQ + "an_ambiguity_test_is_ambiguous_by_contract"),
    # the shared seams
    Plant("phrase() past the shared gate", PH,
          "    question = gate_question(raw, r, key=key, history=examples)\n", "    question = _question(raw)\n",
          TR + "phrase_runs_the_same_gate"),
    Plant("the route's gate answering yes on a stop", R,
          "    except _Stop:\n        return False\n", "    except _Stop:\n        return True\n",
          TL + "the_round_trip_sql_gate_is_the_routes"),
    # Round-trip SQL that breaks a metric view rule is never sent, and the prompt states the rules
    Plant("a round trip's metric view misuse sent to the warehouse", G,
          "if col[\"name\"] not in asset[\"measures\"]])\n        if violations:\n",
          "if col[\"name\"] not in asset[\"measures\"]])\n        if False:\n",
          "tests/unit/test_wi_m3g_08_gate_layering.py::test_wi_m3g_08_adr055_round_trip_sql_that_misuses_a_metric_view_is_never_run"),
    Plant("the round trip linted as a metric view whatever its kind", G,
          '    if asset["kind"] == "metric_view":  # SQL the warehouse refuses on a metric view is never sent (ADR-055)\n',
          "    if True:\n",
          "tests/unit/test_wi_m3g_08_gate_layering.py::test_wi_m3g_08_adr055_round_trip_sql_that_misuses_a_metric_view_is_never_run"),
    Plant("the round trip told no metric view rules", G,
          '    f"{mv_lint.RULES} Match a filter value', '    f"Match a filter value',
          TL + "prompt_hashes_are_pinned"),
    # M22 (1.2b): the gate's certifying checks through the allow-list helper
    Plant("no checks hold", P,
          '    return HOLDING.every(((c.outcome, c.reason) for c in checks), reason="check_not_held").passed\n',
          '    return all(HOLDING((c.outcome, c.reason), reason="check_not_held").passed for c in checks)\n',
          TR + "holds_is_an_allow_list_with_no_default"),
    Plant("a partial check list read as a state", G,
          "    if [c.check for c in checks] != list(QUALIFICATION_CHECKS):\n"
          '        raise ValueError("a qualification state is read from every qualification check, once each, in order")\n',
          "", TR + "a_state_is_read_only_from_every_check_in_order"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
