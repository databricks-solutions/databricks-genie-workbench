"""The hand-off claim's planted faults (ADR-011 amendment 2026-11-10): run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_02_handoffs.py::"
AT = "tests/unit/test_wi_m2_02_answer_tables.py::"
W = "tests/unit/test_s004_wiring.py::"
HO = "src/genie_one_eval/tracing/handoff.py"
TABLES = "src/genie_one_eval/tracing/answer_tables.py"
PIPE = "src/genie_one_eval/pipeline.py"
FLIGHT = "                        or any(in_flight(o, open_[0].created_at) for j, o in enumerate(observations) if j != i))"
TWO = "            return not (len(open_) > 1 or any(r.covers(open_[0].created_at) for r in runs)"
OPEN_REASON = ("                if len(known) < len(other_runs) and _other_run_kept_it(\n"
               "                        time_tells(known), lambda: _Account(agent, convs, out, owner, known, reader, results).claim(i)):")
UNIQUE = "                self._shown[j] = (\"one\", shown[0]) if len(shown) == 1 and len(may) == 1 else (\"none\", None)"
CONTRADICTION = ("        if any(s == \"one\" and e.conversation_id == shown.conversation_id\n"
                 "               for s, e in (self.shown_by(k) for k in self.in_flight_at(shown, but=j))):\n"
                 "            return \"no\", None\n")
WAITS = "            return (\"no_access\" if \"no_access\" in waits else \"unread\"), None"
UNKNOWN = "        if self.started_at is None or (self.finished_at is not None and self.started_at > self.finished_at):"
COVERS = "        return self.started_at <= at and (self.finished_at is None or at <= self.finished_at)"
IN_FLIGHT = "    return obs.asked_at <= at and (end is None or at <= end)"
READS = "            reads = [(c, self.read(c)) for c in window] if evidence else []"
PENDING = "            elif states & {\"no_access\", \"unread\"}:"
OWNS = ("        if state != \"one\" or shown.conversation_id == conv.conversation_id:\n"
        "            return \"no\", None")
SHOWN_BY_NONE = ("            if not pending:\n"
                 "                return \"ambiguous\", None  # another conversation in its window is no one's shown")
RIVAL = ("            if state == \"no\":\n"
         "                return \"ambiguous\", None  # an ask in flight when it was created may have made it")

PLANTS = [
    Plant("another ask in flight not checked", HO, FLIGHT,
          "                        )",
          T + "test_wi_m2_02_one_conversation_while_two_asks_were_in_flight_is_no_ones"),
    Plant("no check at all: claimed by ask order (the dev crossing)", HO, "        if not time_tells(other_runs):",
          "        if False:",
          T + "test_wi_m2_02_asks_in_flight_together_are_ambiguous_never_crossed"),
    Plant("only asks citing the same agent counted as in flight", HO, FLIGHT,
          "                        or any(in_flight(o, open_[0].created_at) for j, o in enumerate(observations)\n"
          "                               if j != i and cited_agent(o) == agent))",
          T + "test_wi_m2_02_an_ask_citing_no_agent_in_flight_still_makes_it_ambiguous"),
    Plant("two conversations in one window: the earliest taken", HO, TWO,
          "            return not (any(r.covers(open_[0].created_at) for r in runs)",
          T + "test_wi_m2_02_two_conversations_in_one_window_are_ambiguous"),
    Plant("another run going not checked", HO, TWO,
          "            return not (len(open_) > 1",
          T + "test_wi_m2_02_a_conversation_while_another_run_was_going_is_no_ones"),
    Plant("another run with no finish read as finished", HO, COVERS,
          "        return self.started_at <= at and self.finished_at is not None and at <= self.finished_at",
          T + "test_wi_m2_02_another_run_with_no_finish_may_still_be_asking"),
    Plant("another run with no start read as never going", HO, UNKNOWN,
          "        if self.started_at is None:\n            return False\n"
          "        if self.finished_at is not None and self.started_at > self.finished_at:",
          T + "test_wi_m2_02_another_run_with_no_start_cant_be_ruled_out"),
    Plant("a run whose start is after its finish read as a window (review r1 P3-4)", HO, UNKNOWN,
          "        if self.started_at is None:",
          T + "test_wi_m2_02_a_run_whose_start_is_after_its_finish_rules_out_everything"),
    Plant("a run's start and finish left out of its window (review r1 P3-1)", HO, COVERS,
          "        return self.started_at < at and (self.finished_at is None or at < self.finished_at)",
          T + "test_wi_m2_02_a_run_window_includes_its_start_and_its_finish"),
    Plant("an open-ended run that blocks a claim gives no reason (review r1 P2-3)", HO, OPEN_REASON,
          "                if False:",
          T + "test_wi_m2_02_another_run_with_no_finish_may_still_be_asking"),
    Plant("the open-run reason whenever such a run covers the window (review r2 P3-3)", HO, OPEN_REASON,
          "                if any(w.open_ended and w.covers(c.created_at) for c in open_ for w in other_runs):",
          T + "test_wi_m2_02_the_open_run_reason_only_when_that_run_kept_it_ambiguous"),
    Plant("a start after its finish not read as open-ended (review r2 P3-3)", HO,
          "        return (self.started_at is None or self.finished_at is None\n"
          "                or self.started_at > self.finished_at)",
          "        return self.started_at is None or self.finished_at is None",
          T + "test_wi_m2_02_the_open_run_reason_only_when_that_run_kept_it_ambiguous"),
    Plant("grade never reads the other runs", PIPE, "            others = _other_runs(run_id, s)",
          "            others = []",
          W + "test_wi_m2_02_grade_reads_the_identitys_other_runs_before_claiming"),
    Plant("other runs unread read as none", PIPE,
          "                log.warning(\"the evaluation identity's other runs unread; hand-offs left for the next grade\", exc_info=True)\n"
          "                reader = None",
          "                log.warning(\"the evaluation identity's other runs unread; hand-offs left for the next grade\", exc_info=True)",
          W + "test_wi_m2_02_other_runs_unread_leaves_the_hand_off_for_the_next_grade"),
    Plant("another run's start that isn't a time parsed as one (review r1 P3-1)", PIPE,
          "        return value if isinstance(value, datetime) and value.tzinfo is not None else None",
          "        if isinstance(value, str):\n            return datetime.fromisoformat(value)\n"
          "        return value if isinstance(value, datetime) and value.tzinfo is not None else None",
          W + "test_wi_m2_02_another_runs_start_that_isnt_a_time_is_unknown"),
    Plant("other_runs given a default again (review r1 P3-5)", HO,
          "                    other_runs: Sequence[RunWindow]) -> list[Observation]:",
          "                    other_runs: Sequence[RunWindow] = ()) -> list[Observation]:",
          T + "test_wi_m2_02_other_runs_must_be_given"),
    Plant("the window has no end (a conversation after the answer claimed)", HO, IN_FLIGHT,
          "    return obs.asked_at <= at",
          T + "test_wi_m2_02_a_conversation_after_the_answer_is_never_claimed"),
    Plant("an ask with no known end read as not in flight", HO, IN_FLIGHT,
          "    return obs.asked_at <= at and end is not None and at <= end",
          T + "test_wi_m2_02_an_ask_with_no_known_end_counts_as_in_flight"),
    Plant("a conversation before the ask claimed", HO, IN_FLIGHT,
          "    return end is None or at <= end",
          T + "test_wi_m2_02_a_conversation_before_the_ask_is_never_claimed"),
    Plant("an ask's ask and answer times left out of its flight (review r1 P3-1)", HO, IN_FLIGHT,
          "    return obs.asked_at < at and (end is None or at < end)",
          T + "test_wi_m2_02_an_ask_is_in_flight_from_its_ask_to_its_answer_inclusive"),
    # Where time can't tell: the answer's table, under a one-to-one account.
    Plant("a table its own query shows read as evidence", HO,
          "            if len(t.rows) * len(t.headers) >= EVIDENCE_CELLS and not any(might_show(t, r) for r in obs.result)]",
          "            if len(t.rows) * len(t.headers) >= EVIDENCE_CELLS]",
          T + "test_wi_m2_02_a_table_its_own_query_shows_is_no_evidence"),
    Plant("a table its own result shows re-sorted read as evidence (review r2 P2-1)", HO,
          "            if len(t.rows) * len(t.headers) >= EVIDENCE_CELLS and not any(might_show(t, r) for r in obs.result)]",
          "            if len(t.rows) * len(t.headers) >= EVIDENCE_CELLS and not any(shows(t, r) for r in obs.result)]",
          T + "test_wi_m2_02_a_table_its_own_result_shows_re_sorted_is_no_evidence"),
    Plant("an own result kept twice read as evidence (review r2 P3-1)", HO,
          "any(kept[k] != 1 for k in items)):", "any(kept[k] < 1 for k in items)):",
          T + "test_wi_m2_02_a_duplicated_own_result_is_no_evidence"),
    Plant("a table from its own SQL with no result kept read as evidence (review r1 P0-1)", HO,
          '    if (obs.status != "completed" or RESULT_SET_INCOMPLETE in (obs.path_reasons or [])\n'
          "            or any(kept[k] != 1 for k in items)):",
          '    if obs.status != "completed":',
          T + "test_wi_m2_02_a_table_from_its_own_sql_with_no_result_kept_is_no_evidence"),
    Plant("one shown value read as evidence", HO, "EVIDENCE_CELLS = 2", "EVIDENCE_CELLS = 1",
          T + "test_wi_m2_02_one_shown_value_is_no_evidence"),
    Plant("a two-cell table read as no evidence (review r1 P3-1)", HO, "EVIDENCE_CELLS = 2", "EVIDENCE_CELLS = 3",
          T + "test_wi_m2_02_a_one_by_two_or_two_by_one_table_is_evidence"),
    Plant("a table two conversations show: the first taken", HO, UNIQUE,
          "                self._shown[j] = (\"one\", shown[0]) if shown else (\"none\", None)",
          T + "test_wi_m2_02_a_table_that_is_the_head_of_another_result_claims_nothing"),
    Plant("a conversation in the window no one shows left unaccounted (review r1 P0-1)", HO, SHOWN_BY_NONE,
          "            if False:\n                return \"ambiguous\", None",
          T + "test_wi_m2_02_a_conversation_in_the_window_no_one_shows_keeps_every_claim_open"),
    Plant("another ask in flight not checked by the table", HO, RIVAL,
          "            if state == \"no\":\n                continue",
          T + "test_wi_m2_02_a_lone_conversation_stays_no_ones_while_a_rival_shows_nothing"),
    Plant("a rival showing nothing read as having made no hand-off (review r1 P0-1)", HO, OWNS,
          "        if state != \"one\":\n            return \"yes\", f\"rival-{j}\"\n"
          "        if shown.conversation_id == conv.conversation_id:\n            return \"no\", None",
          T + "test_wi_m2_02_a_lone_conversation_stays_no_ones_while_a_rival_shows_nothing"),
    Plant("a rival with no answer read as having made no hand-off", HO, OWNS,
          "        if state != \"one\" and not self.obs[j].final_answer:\n            return \"yes\", f\"rival-{j}\"\n"
          + OWNS,
          T + "test_wi_m2_02_a_lone_conversation_stays_no_ones_while_a_rival_shows_nothing"),
    Plant("the any-order uniqueness dropped: a crossing claimed (review r2 P2-1)", HO, UNIQUE,
          "                self._shown[j] = (\"one\", shown[0]) if len(shown) == 1 else (\"none\", None)",
          T + "test_wi_m2_02_two_answers_each_showing_the_others_result_claim_neither"),
    Plant("a rival another ask also shows read as owning it (review r2 P2-1)", HO, CONTRADICTION, "",
          T + "test_wi_m2_02_a_rival_another_ask_also_shows_owns_nothing"),
    Plant("two rivals owning one conversation accepted (review r2 P2-1)", HO,
          "        if len(owned) != len(set(owned)):\n"
          "            return \"ambiguous\", None  # two asks can't own one conversation\n", "",
          T + "test_wi_m2_02_two_rivals_owning_one_conversation_settle_nothing"),
    Plant("a rival's read still to come not waited for (review r2 P2-2)", HO,
          "        if waits:\n" + WAITS + "\n", "",
          T + "test_wi_m2_02_a_rivals_read_still_to_come_holds_the_claim"),
    Plant("a rival's forbidden read gives no grant reason (review r2 P3-4)", HO, WAITS,
          "            return \"unread\", None",
          T + "test_wi_m2_02_a_rivals_forbidden_read_gives_the_grant_reason"),
    Plant("a conversation that can't be read skipped (review r1 P0-1)", HO, READS,
          "            reads = [(c, r) for c in window for r in [self.read(c)] if r != \"unknown\"] if evidence else []",
          T + "test_wi_m2_02_an_unreadable_conversation_in_a_rivals_window_leaves_its_account_open"),
    Plant("a conversation not read yet skipped", HO, READS,
          "            reads = [(c, r) for c in window for r in [self.read(c)] if r != \"unread\"] if evidence else []",
          T + "test_wi_m2_02_a_conversation_not_read_yet_leaves_the_claim_for_the_next_grade"),
    Plant("a conversation not read yet settled as ambiguous", HO,
          "        if not conv.read:\n            return \"unread\"",
          "        if not conv.read:\n            return \"unknown\"",
          T + "test_wi_m2_02_a_conversation_not_read_yet_leaves_the_claim_for_the_next_grade"),
    Plant("a transient incomplete settled as ambiguous (review r1 P2-2)", HO,
          "        if isinstance(got, ResultIncomplete):\n            return \"unread\"",
          "        if isinstance(got, ResultIncomplete):\n            return \"unknown\"",
          T + "test_wi_m2_02_a_conversation_not_read_yet_leaves_the_claim_for_the_next_grade"),
    Plant("a cut result left for the next grade", HO,
          "        if isinstance(got, ResultCut):\n            return \"unknown\"",
          "        if isinstance(got, ResultCut):\n            return \"unread\"",
          T + "test_wi_m2_02_a_conversation_not_read_complete_is_ambiguous"),
    Plant("a statement that ended read as one still to finish (review r2 P3-1)", HO,
          "        raise ResultCut(\"the statement ended without succeeding\")",
          "        raise ResultIncomplete(\"the statement ended without succeeding\")",
          T + "test_wi_m2_02_a_cut_result_is_told_from_one_a_later_read_may_complete"),
    Plant("a stated truncation read as transient (review r2 P3-1)", HO,
          "        raise (ResultCut if manifest.truncated is True else ResultIncomplete)(\"not stated untruncated\")",
          "        raise ResultIncomplete(\"not stated untruncated\")",
          T + "test_wi_m2_02_a_cut_result_is_told_from_one_a_later_read_may_complete"),
    Plant("an unstated truncation read as cut (review r2 P3-1)", HO,
          "        raise (ResultCut if manifest.truncated is True else ResultIncomplete)(\"not stated untruncated\")",
          "        raise ResultCut(\"not stated untruncated\")",
          T + "test_wi_m2_02_a_cut_result_is_told_from_one_a_later_read_may_complete"),
    Plant("several chunks read as transient (review r2 P3-1)", HO,
          "        raise ResultCut(\"more than one chunk\")", "        raise ResultIncomplete(\"more than one chunk\")",
          T + "test_wi_m2_02_a_cut_result_is_told_from_one_a_later_read_may_complete"),
    Plant("a chunk to follow read as transient (review r2 P3-1)", HO,
          "        raise ResultCut(\"more chunks to read\")", "        raise ResultIncomplete(\"more chunks to read\")",
          T + "test_wi_m2_02_a_cut_result_is_told_from_one_a_later_read_may_complete"),
    Plant("a failed read settled as ambiguous", HO,
          "        if isinstance(got, BaseException):\n            return \"unread\"",
          "        if isinstance(got, BaseException):\n            return \"unknown\"",
          T + "test_wi_m2_02_a_conversation_not_read_yet_leaves_the_claim_for_the_next_grade"),
    Plant("a permanent incomplete outranks a read still to come (review r1 P2-2)", HO, PENDING,
          "            elif \"unknown\" in states:\n                self._shown[j] = (\"none\", None)\n" + PENDING,
          T + "test_wi_m2_02_a_read_still_to_come_outranks_a_permanent_incomplete_in_either_order"),
    Plant("a read still to come outranks the grant reason (review r1 P3-3)", HO,
          "                self._shown[j] = (\"no_access\" if \"no_access\" in states else \"unread\", None)",
          "                self._shown[j] = (\"unread\" if \"unread\" in states else \"no_access\", None)",
          T + "test_wi_m2_02_the_grant_reason_wins_whatever_order_the_conversations_come_in"),
    Plant("another run going not checked by the table", HO,
          "        if any(w.covers(c.created_at) for w in self.other_runs):", "        if False:",
          T + "test_wi_m2_02_another_run_going_rules_out_the_tables_claim_too"),
    Plant("a conversation claimed by its table left for another ask (review r1 P3-1)", HO,
          "                owner[(agent, conv.conversation_id)] = i\n"
          "                out[i] = _matched(obs, agent, conv, reader, claimed_by=\"answer_table\", result=result)",
          "                out[i] = _matched(obs, agent, conv, reader, claimed_by=\"answer_table\", result=result)",
          T + "test_wi_m2_02_no_conversation_is_claimed_twice_in_one_grade"),
    Plant("two shown columns read from one result column", TABLES, "    return _each_its_own(fits)",
          "    return all(fits)",
          AT + "test_wi_m2_02_a_column_may_be_left_out_or_moved_but_each_reads_its_own"),
    Plant("shown rows read in any order", TABLES,
          "             if all(isinstance(rows[i], list) and k < len(rows[i]) and cell_matches(table.rows[i][j], rows[i][k])\n"
          "                    for i in range(n))}",
          "             if all(any(isinstance(row, list) and k < len(row) and cell_matches(table.rows[i][j], row[k])\n"
          "                        for row in rows) for i in range(n))}",
          AT + "test_wi_m2_02_the_shown_rows_are_the_results_first_rows_in_order"),
    Plant("a shown number within a full unit either way (review r1 P2-1; a whole number shown whole too)", TABLES,
          "    if abs(actual - shown) <= unit / 2:\n        return True\n"
          "    return (actual >= 0) == (shown >= 0) and Decimal(0) <= abs(actual) - abs(shown) < unit",
          "    return abs(actual - shown) <= unit",
          AT + "test_wi_m2_02_a_cell_is_strict_on_content"),
    Plant("exactly half a unit off read as no match (review r2 P3-1)", TABLES,
          "    if abs(actual - shown) <= unit / 2:", "    if abs(actual - shown) < unit / 2:",
          AT + "test_wi_m2_02_a_cell_matches_loose_on_presentation"),
    Plant("might_show lets two shown columns read one result column", TABLES,
          "    if not _each_its_own(columns):\n        return False\n", "",
          AT + "test_wi_m2_02_might_show_takes_the_rows_in_any_order_and_nothing_looser"),
    Plant("only a value that isn't a number guarded: an overflow escapes (review r3 P1-A)", TABLES,
          "        return _number_fits(m, Decimal(value))\n    except DecimalException:\n        return False",
          "        actual = Decimal(value)\n    except DecimalException:\n        return False\n"
          "    return _number_fits(m, actual)",
          AT + "test_wi_m2_02_a_value_past_the_arithmetics_range_matches_nothing"),
    Plant("a fault in the table account escapes the grade (review r3 P1-A)", HO,
          "            try:\n"
          "                verdict, found = _Account(agent, convs, out, owner, other_runs, reader, results).claim(i)\n"
          "            except Exception:  # a fault in the account decides nothing for this ask; the grade goes on\n"
          "                log.warning(\"a hand-off's table account failed; left for the next grade\", exc_info=True)\n"
          "                continue\n",
          "            verdict, found = _Account(agent, convs, out, owner, other_runs, reader, results).claim(i)\n",
          T + "test_wi_m2_02_a_fault_in_the_table_account_leaves_the_ask_for_the_next_grade"),
    Plant("a fault in asking again escapes the grade (review r3 P1-A)", HO,
          "    try:\n        return claim_without()[0] != \"ambiguous\"\n    except Exception:\n"
          "        log.warning(\"a hand-off's table account failed; no open-run reason added\", exc_info=True)\n"
          "        return False",
          "    return claim_without()[0] != \"ambiguous\"",
          T + "test_wi_m2_02_a_fault_in_asking_again_adds_no_open_run_reason"),
    Plant("a cut read across zero (review r1 P2-1)", TABLES,
          "    return (actual >= 0) == (shown >= 0) and Decimal(0) <= abs(actual) - abs(shown) < unit",
          "    return Decimal(0) <= abs(actual) - abs(shown) < unit",
          AT + "test_wi_m2_02_a_cell_is_strict_on_content"),
    Plant("a link's text runs past a bracket: quadratic on a run of [ (D-LINKRE)", TABLES,
          '_LINK = re.compile(r"\\[([^\\[\\]]*)\\]\\([^()]*\\)")', '_LINK = re.compile(r"\\[([^\\]]*)\\]\\([^()]*\\)")',
          AT + "test_wi_m2_02_a_long_run_of_markup_parses_in_under_a_second"),
    Plant("a link's target runs past a parenthesis: quadratic on [ ]( pairs (D-LINKRE)", TABLES,
          '_LINK = re.compile(r"\\[([^\\[\\]]*)\\]\\([^()]*\\)")', '_LINK = re.compile(r"\\[([^\\[\\]]*)\\]\\([^)]*\\)")',
          AT + "test_wi_m2_02_a_long_run_of_markup_parses_in_under_a_second"),
    Plant("comments stripped by a lazy pattern: quadratic on unclosed <!-- (D-LINKRE)", TABLES,
          '    lines = _without_comments(markdown or "").splitlines()',
          '    lines = re.sub(r"<!--.*?-->", "", markdown or "", flags=re.DOTALL).splitlines()',
          AT + "test_wi_m2_02_a_long_run_of_markup_parses_in_under_a_second"),
    Plant("rival asks walked in input order (D-ORDER, review r4 note 1)", HO,
          "        return sorted((j for j, o in enumerate(self.obs) if j != but and in_flight(o, conv.created_at)),\n"
          "                      key=lambda j: _ask_order(self.obs, j))",
          "        return [j for j, o in enumerate(self.obs) if j != but and in_flight(o, conv.created_at)]",
          T + "test_wi_m2_02_a_rival_whose_tables_raise_gives_the_same_labels_in_every_input_order"),
    Plant("rival asks walked by input position, last first (D-ORDER)", HO,
          "                      key=lambda j: _ask_order(self.obs, j))", "                      key=lambda j: -j)",
          T + "test_wi_m2_02_a_rival_whose_tables_raise_gives_the_same_labels_in_every_input_order"),
    Plant("a delimiter cell read by a repeated group of unbounded parts (D-LINKRE)", TABLES,
          '_SEPARATOR_CELL = re.compile(r":?-+:?")', '_SEPARATOR_CELL = re.compile(r":?(?:-+\\s*)+:?")',
          AT + "test_wi_m2_02_no_pattern_repeats_a_group_that_holds_an_unbounded_quantifier"),
    Plant("an unfinished answer's partial table taken as evidence (G-ASK-03, M14)", HO,
          '    if (obs.status != "completed" or RESULT_SET_INCOMPLETE in (obs.path_reasons or [])',
          '    if (RESULT_SET_INCOMPLETE in (obs.path_reasons or [])',
          T + "test_wi_m2_02_a_rival_whose_answer_never_finished_shows_nothing_whatever_its_text"),
    Plant("only an errored answer shows nothing; a failed or stopped one is evidence (G-ASK-03)", HO,
          '    if (obs.status != "completed" or RESULT_SET_INCOMPLETE in (obs.path_reasons or [])',
          '    if (obs.status == "error" or RESULT_SET_INCOMPLETE in (obs.path_reasons or [])',
          T + "test_wi_m2_02_a_rival_whose_answer_never_finished_shows_nothing_whatever_its_text"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
