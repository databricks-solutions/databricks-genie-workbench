"""C01's Recommend cases (core harness G-REC-01 to G-REC-04, MR-REC-01): planted faults, run by path (see plantkit).

Each plant breaks one rule a case pins: an unread expected Page as a possible definition of a key term,
step 2's order, step precedence within a question and across its repeats, the not-evaluable reason, the
facts-only step, and the tie-breaks that keep a diagnosis independent of the order of its rows."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_m2_09_rules.py::"
S = "tests/unit/test_wi_m2_18_source_exists.py::"
R = "src/genie_one_eval/attribution/rules.py"
E = "src/genie_one_eval/scorers/exists.py"
EXPECTED_AND_CITED = (
    "        for ref in (*(u[\"ref\"] for u in unread if u[\"kind\"] == \"page\"),\n"
    "                    *(ref for _, ref, meta in candidates if meta is UNREAD)):\n")
KEY = "        return (self.step, order, self.category is None, self.confidence != \"exact\", self.repeat or 1_000_000)\n"
MR = T + "test_wi_m2_09_permuting_a_questions_failing_checks_changes_no_diagnosis"

PLANTS = [
    Plant("an unread expected Page not counted as a possible definition (G-REC-01, M14)", E, EXPECTED_AND_CITED,
          "        for ref in (ref for _, ref, meta in candidates if meta is UNREAD):\n",
          T + "test_wi_m2_09_an_expected_page_the_reader_cant_read_uncited_is_never_missing_context"),
    Plant("an unread expected Page listed after the cited ones (G-REC-01, M14)", E, EXPECTED_AND_CITED,
          "        for ref in (*(ref for _, ref, meta in candidates if meta is UNREAD),\n"
          "                    *(u[\"ref\"] for u in unread if u[\"kind\"] == \"page\")):\n",
          S + "test_wi_m2_18_a_term_an_unread_expected_page_could_define_is_undecided_not_missing[cited_too]"),
    Plant("an unread Page named in two cases listed twice (G-REC-01, M14)", E,
          "            first_seen.setdefault(ref.casefold(), ref)\n",
          "            first_seen.setdefault(ref, ref)\n",
          S + "test_wi_m2_18_a_term_an_unread_expected_page_could_define_is_undecided_not_missing[cited_too]"),
    Plant("a failure no rule places ranks above Hidden (G-REC-01)", R,
          "            order = self.rank if self.rank is not None else len(STEP_2_ORDER) + 1\n",
          "            order = self.rank if self.rank is not None else -1\n",
          T + "test_wi_m2_09_an_expected_page_hidden_and_uncited_is_hidden_not_missing"),
    Plant("Missing runs before Hidden in step 2 (G-REC-01)", R,
          "STEP_2_ORDER = (\"hidden_from_identity\", \"too_much_access\", \"missing_context\",",
          "STEP_2_ORDER = (\"missing_context\", \"hidden_from_identity\", \"too_much_access\",",
          T + "test_wi_m2_09_an_expected_page_hidden_and_uncited_is_hidden_not_missing"),
    Plant("the later step wins (G-REC-02)", R, KEY,
          "        return (-self.step, order, self.category is None, self.confidence != \"exact\", self.repeat or 1_000_000)\n",
          T + "test_wi_m2_09_step_2_beats_step_4_which_is_secondary"),
    Plant("repeats placed at different steps not marked inconsistent (G-REC-02)", R,
          "len(set(first_by_repeat.values())) > 1",
          "len(set(first_by_repeat.values())) > 2",
          T + "test_wi_m2_09_repeats_failing_at_different_steps_take_the_earlier_and_are_inconsistent"),
    Plant("no evaluable step read as no miss (G-REC-03)", R,
          "        return NotPlaced(NO_MISS if evaluable else NO_EVALUABLE_STEP)\n",
          "        return NotPlaced(NO_MISS)\n",
          T + "test_wi_m2_09_no_evaluable_step_writes_no_diagnosis"),
    Plant("a facts-only miss placed at step 4 (G-REC-04)", R,
          "    return Finding(5, \"unsupported_claim\", s.check_id, s.repeat, \"exact\", _sole_cited(f),\n",
          "    return Finding(4, \"unsupported_claim\", s.check_id, s.repeat, \"exact\", _sole_cited(f),\n",
          T + "test_wi_m2_09_facts_only_miss_is_step_5_unsupported_claim_naming_the_missing_fact_not_its_value"),
    Plant("a missing expected value quoted in the facts-only reason (G-REC-04, AC-WI-M2-09.6)", R,
          "    return (f\"The answer doesn't state expected {'fact' if len(places) == 1 else 'facts'} {listed} of {len(facts)}; \"\n",
          "    return (f\"The answer doesn't state expected {'fact' if len(places) == 1 else 'facts'} {listed} of {len(facts)} \"\n"
          "            f\"({', '.join(s.evidence.get('missing_values') or [])}); \"\n",
          T + "test_wi_m2_09_facts_only_miss_is_step_5_unsupported_claim_naming_the_missing_fact_not_its_value"),
    Plant("ties within a step left to the rows' order: no exact-before-AI, no repeat (MR-REC-01)", R, KEY,
          "        return (self.step, order, self.category is None)\n", MR),
    Plant("findings ordered by step alone, the rest in the rows' order (MR-REC-01)", R,
          "    findings.sort(key=Finding.key)\n",
          "    findings.sort(key=lambda x: x.step)\n", MR),
    Plant("repeat disagreement alone names a responsible asset (MR-REC-01)", R,
          '    return Finding(2, "conflicting_definitions", s.check_id, s.repeat, "exact", None,\n',
          '    return Finding(2, "conflicting_definitions", s.check_id, s.repeat, "exact", "page:unconfirmed",\n',
          T + "test_wi_m2_09_disagreement_across_attempts_cannot_identify_a_responsible_page"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
