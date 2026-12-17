"""F-131's planted faults in the engine: run by path (see plantkit).

Each is a decision that would fail open: a verdict that skips the must-never-break precedence,
calls nothing compared "no effect", verifies on a weaker test, or reads verified or no effect
with the must-never-break questions unproven or unread; an earlier reading taken from a run that
isn't like the retest or finished after the fix, or from a row not asked as must-never-break; a
retest taken as the set's must-never-break run; a read not shown complete, or of every kind,
taken as the rows asked for; a before run on another version; a fix re-applied since its
retest, or already verified, verified again (and a repair that skips its own verdict); and a
retest record prepare can't match, or one asked as another eval_sp principal, run anyway; and a
pin's version that moves on a read, or that ignores or counts the wrong part of a record.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_ux2_19_verify.py::"
V = "src/genie_one_eval/verify/verdict.py"
P = "src/genie_one_eval/verify/publish.py"
R = "src/genie_one_eval/verify/retest.py"
S = "src/genie_one_eval/store/reader.py"
PL = "src/genie_one_eval/pipeline.py"
D = "src/genie_one_eval/datasets/mlflow_uc.py"
PV = "tests/unit/test_wi_m2_03_versions.py::"

PLANTS = [
    # The precedence.
    Plant("a must-never-break break doesn't regress", V,
          "    if must_never_break.breaks:\n", "    if False:\n",
          T + "test_wi_ux2_19_verdict_precedence"),
    Plant("nothing compared reads as no effect", V,
          "    elif not both:\n", "    elif False:\n",
          T + "test_wi_ux2_19_verdict_precedence"),
    Plant("the must-never-break check unproven or unread taken as held", V,
          "    held = must_never_break.status in (CHECKED, NO_SET)\n", "    held = True\n",
          T + "test_wi_ux2_19_verdict_precedence"),
    Plant("verified with the must-never-break check unproven or unread", V,
          "and improved > regressed and held):\n", "and improved > regressed):\n",
          T + "test_wi_ux2_19_verdict_precedence"),
    Plant("no effect with the must-never-break check unproven or unread", V,
          "    elif changed == 0 and held:\n", "    elif changed == 0:\n",
          T + "test_wi_ux2_19_verdict_precedence"),
    # P <= 0.10.
    Plant("a weaker sign test", V,
          "ALPHA = Fraction(1, 10)", "ALPHA = Fraction(1, 5)",
          T + "test_wi_ux2_19_sign_test_4_of_4_is_verified_and_3_of_3_is_not_enough"),
    # What can't be shown held is unproven.
    Plant("wrong now with no earlier reading held", V,
          "        elif (current == \"fail\" and then not in _READ) or (current not in _READ and then == \"pass\"):",
          "        elif current not in _READ and then == \"pass\":",
          T + "test_wi_ux2_19_the_must_never_break_check"),
    Plant("right then and unread now held", V,
          "        elif (current == \"fail\" and then not in _READ) or (current not in _READ and then == \"pass\"):",
          "        elif current == \"fail\" and then not in _READ:",
          T + "test_wi_ux2_19_the_must_never_break_check"),
    # The earlier reading: a like run, finished before the fix, of the same question.
    Plant("an earlier reading from after the fix", P,
          "             and r[\"finished_at\"] < cutoff and _like(run, r) and r[\"run_id\"] in guard_questions),",
          "             and _like(run, r) and r[\"run_id\"] in guard_questions),",
          T + "test_wi_ux2_19_an_unlike_earlier_reading_is_no_reading"),
    Plant("a target row of the same question ID read as a must-never-break reading", P,
          "            for row in self.store.questions_of_kind(GUARD_KIND):\n",
          "            for row in [*self.store.questions_of_kind(GUARD_KIND), *self.store.questions_of_kind(\"target\")]:\n",
          T + "test_wi_ux2_19_a_target_row_of_the_same_question_id_is_no_must_never_break_reading"),
    Plant("a retest taken as the set's must-never-break run", P,
          "        return not may_be_retest(run) and run[\"run_id\"] in self.guard_questions()",
          "        return run[\"run_id\"] in self.guard_questions()",
          T + "test_wi_ux2_19_a_retest_that_asked_must_never_break_questions_is_no_sets_must_never_break_run"),
    Plant("questions of every kind read as one kind's", S,
          "        return sorted(self.select(QUESTIONS, kind=kind),",
          "        return sorted(self.select(QUESTIONS),",
          T + "test_wi_ux2_19_questions_of_a_kind_are_read_by_kind_in_one_statement"),
    Plant("a read not shown complete taken as every row", S,
          "        if result.incomplete is not None:\n            raise OSError(f\"{table.name}: read incomplete\")",
          "        if False:\n            raise OSError(f\"{table.name}: read incomplete\")",
          T + "test_wi_ux2_19_a_read_not_shown_complete_is_refused"),
    Plant("an earlier reading of another question text", P,
          "                if (rows[q][\"question\"], rows[q].get(\"expectations_json\")) == asked[q] and q in verdicts:",
          "                if q in verdicts:",
          T + "test_wi_ux2_19_an_unlike_earlier_reading_is_no_reading"),
    Plant("an earlier reading with other repeats", P,
          "            and _scope(run) == _scope(other) and run.get(\"repeats\") == other.get(\"repeats\"))",
          "            and _scope(run) == _scope(other))",
          T + "test_wi_ux2_19_an_unlike_earlier_reading_is_no_reading"),
    # The before run: like the retest, and on its version.
    Plant("a before run on another version compared", P,
          "                or before.get(\"question_set_version\") != self.run.get(\"question_set_version\")):",
          "                ):",
          T + "test_wi_ux2_19_a_before_run_the_retest_isnt_like_reads_nothing"),
    # Which fixes a run verifies.
    Plant("a fix marked applied again verified by the older retest", P,
          "            and newest[\"applied_at\"] == fix.applied_at)",
          "            )",
          T + "test_wi_ux2_19_a_fix_marked_applied_again_waits_for_its_own_retest"),
    Plant("a full run verifies a fix applied after it started", P,
          "               if a.get(\"before_run_id\") and a[\"applied_at\"] < run[\"started_at\"]}",
          "               if a.get(\"before_run_id\")}",
          T + "test_wi_ux2_19_a_full_run_skips_a_fix_already_verified_or_applied_after_it_started"),
    Plant("a full run verifies a fix verified since its application", P,
          "        if any(reads.verified_since(application, row) for row in store.verifications(rec_id, headers=headers)):",
          "        if False:",
          T + "test_wi_ux2_19_a_full_run_skips_a_fix_already_verified_or_applied_after_it_started"),
    Plant("a full run's repaired publish skips its own verdict", P,
          "        if row[\"verified_at\"] <= application[\"applied_at\"] or row[\"retest_run_id\"] == self.run[\"run_id\"]:",
          "        if row[\"verified_at\"] <= application[\"applied_at\"]:",
          T + "test_wi_ux2_19_a_full_runs_repaired_publish_rewrites_its_own_verdict_and_skips_another_runs"),
    Plant("a full run's unread must-never-break questions shown as no set", P,
          "v.Guard(v.NOT_READ if _set_has_guard(reads) else v.NO_SET)",
          "v.Guard(v.NO_SET)",
          T + "test_wi_ux2_19_a_full_run_verifies_an_awaiting_fix_but_never_as_verified_unread"),
    # Prepare refuses what it can't match, before any ask.
    Plant("a retest on another version asked", R,
          "    if target.digest != retest.target_version:\n", "    if False:\n",
          T + "test_wi_ux2_19_a_retest_on_another_version_is_refused_before_any_ask"),
    Plant("a target dataset taken as the must-never-break set", R,
          "    if guard.kind != \"must_never_break\":\n", "    if False:\n",
          T + "test_wi_ux2_19_prepare_refuses_what_it_cant_match"),
    Plant("an empty must-never-break set asked", R,
          "    if not guard.questions:\n", "    if False:\n",
          T + "test_wi_ux2_19_prepare_refuses_what_it_cant_match"),
    Plant("a question in both sets asked twice", R,
          "    if {q.id for q in guard.questions} & set(retest.question_ids):\n", "    if False:\n",
          T + "test_wi_ux2_19_prepare_refuses_what_it_cant_match"),
    Plant("a retest asked as another eval_sp principal than its before run", PL,
          "        if own is None or before is None or identity_key(before) != own:\n",
          "        if own is None or before is None:\n",
          T + "test_wi_ux2_19_a_retest_whose_before_run_asked_as_another_identity_is_refused_before_any_ask"),
    # question_set 1.8: a pin's version is its records, so a retest matches its before run.
    Plant("the pin's version is the dataset's digest, which moves on every read", D,
          "        digest=pin_version(rows),\n", "        digest=str(dataset.digest),\n",
          T + "test_wi_ux2_19_a_retest_passes_prepare_and_writes_its_verdict_when_every_read_moves_the_digest"),
    Plant("the records' order changes the version", D,
          "json.dumps(sorted(_canonical(r, normal=False) for r in rows))", "json.dumps([_canonical(r, normal=False) for r in rows])",
          PV + "test_wi_m2_03_a_pins_version_ignores_order_and_mlflows_own_tags_but_not_any_other_change"),
    Plant("the records go in as dict cells, which the helper drops", D,
          "[json.dumps(sorted(_canonical(r, normal=False) for r in rows))]", "[json.loads(_canonical(r, normal=False)) for r in rows]",
          PV + "test_wi_m2_03_a_pins_version_ignores_order_and_mlflows_own_tags_but_not_any_other_change"),
    Plant("the raw rows, mlflow.* tags and all, make the version", D,
          "json.dumps(sorted(_canonical(r, normal=False) for r in rows))",
          "json.dumps(sorted(json.dumps(r, sort_keys=True, default=str) for r in rows))",
          PV + "test_wi_m2_03_a_pins_version_ignores_order_and_mlflows_own_tags_but_not_any_other_change"),
    # question_set 1.9: strict, never a str of a cell. (pin_version hashes _canonical(normal=False).)
    Plant("a cell json can't write is hashed as its str()", D,
          "sort_keys=True, default=_json_value, allow_nan=False)", "sort_keys=True, default=str)",
          PV + "test_wi_m2_03_a_pins_version_reads_numpy_as_its_values_and_refuses_what_isnt_json"),
    Plant("numpy arrays are hashed as their repr", D,
          "        return value.tolist()\n", "        return str(value)\n",
          PV + "test_wi_m2_03_a_pins_version_reads_numpy_as_its_values_and_refuses_what_isnt_json"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
