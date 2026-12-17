"""Lane K (benchmark 1.29, uc 1.30; the human's decision 4 and choice 3): planted faults, run by path (see plantkit).

One plant per decision that would fail open: prepare asks a waiting pattern's items, an approved pattern's items are
kept out, the all-waiting run isn't refused, a re-run drops what prepare recorded, the representative is the wrong
item, a decided pattern still waits, the reasons lose the Inferred one, and the backend's review or level map diverges
from the one rule. The backend plants (the review and the level map) are in the backend's own files, so this runner
copies backend/ too and runs its tests (extra, root_on_path).

The 1.63 plant that held an Inferred card out of approval moved here with the rule (review_rule.py, benchmark 1.29).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

PIPE = "src/genie_one_eval/pipeline.py"
RULE = "src/genie_one_eval/review_rule.py"
REVIEW = "../../backend/services/genie_one_eval_review.py"
LEVELS = "../../backend/services/genie_one_eval_levels.py"
T_PREP = "tests/unit/test_lane_k_approval_prepare.py::test_lane_k_"
T_RULE = "tests/unit/test_lane_k_review_rule.py::test_lane_k_"
T_PARITY = "../../backend/tests/test_lane_k_review_parity.py::test_lane_k_"
T_FIELDS = "../../backend/tests/test_wi_m3g_17_review_fields.py::test_wi_m3g_17_1_63_"

PLANTS = [
    # prepare (benchmark 1.29): a waiting pattern's items are never asked, and nothing is left out when all wait.
    Plant("prepare asks a waiting pattern's items", PIPE,
          "            asked, awaiting = _awaiting_approval(benchmark, rows, asked, s)\n",
          "            asked, awaiting = asked, _awaiting_approval(benchmark, rows, asked, s)[1]\n",
          T_PREP + "items_of_a_waiting_pattern_are_not_asked_and_are_recorded"),
    Plant("prepare takes an approved pattern's items out", PIPE,
          "    skipped_waiting = [i for i in runnable if review_rule.pending(i, matched[i.pattern_id])]",
          "    skipped_waiting = [i for i in runnable if review_rule.pending(i, None)]",
          T_PREP + "an_approved_pattern_is_asked_and_nothing_is_recorded"),
    Plant("a run with every runnable item waiting isn't refused", PIPE,
          "    if runnable and len(skipped_waiting) + len(skipped_rejected) == len(runnable):\n",
          "    if False:\n",
          T_PREP + "when_every_runnable_item_waits_the_run_is_refused_before_any_question"),
    Plant("a re-run doesn't keep awaiting_approval as recorded", PIPE,
          "RUBRIC_ITEMS, CONTAMINATED,\n                AWAITING_APPROVAL, REJECTED)",
          "RUBRIC_ITEMS, CONTAMINATED,\n                REJECTED)",
          T_PREP + "a_rerun_keeps_awaiting_approval_as_recorded"),
    # benchmark 1.30: a rejected pattern's items are skipped this version too, matched by pattern key.
    Plant("prepare asks a rejected pattern's items", PIPE,
          "    left_out = {i.item_id for i in skipped_waiting + skipped_rejected}\n",
          "    left_out = {i.item_id for i in skipped_waiting}\n",
          T_PREP + "a_rejected_pattern_is_skipped_in_this_version_and_recorded_as_rejected"),
    Plant("a decision matches its exact pattern_id only", RULE,
          "    alias = decisions.get(other) if pattern_key(other) == key else None\n",
          "    alias = None\n",
          T_PREP + "a_rejection_recorded_under_the_other_pattern_form_still_skips"),
    # the one rule (benchmark 1.29): the representative, the decided patterns, the reasons.
    Plant("the representative is the highest item_id", RULE,
          "    return min(items, key=lambda item: (item.holdout, item.item_id))",
          "    return max(items, key=lambda item: (item.holdout, item.item_id))",
          T_RULE + "the_representative_is_the_lowest_item_id_outside_the_holdout"),
    Plant("a pattern ID alone approves all its members", RULE,
          "    return frozenset(i.pattern_id for i in items if pending(i, decision_of(i.pattern_id, decisions)))",
          "    return frozenset(i.pattern_id for i in items if i.pattern_id not in decisions and pending(i, None))",
          T_RULE + "pattern_id_alone_is_not_proof"),
    Plant("an approval covers new siblings without proof", RULE,
          "and self._coverage[1].get(item.item_id) == item.signature)",
          "and self._coverage[1])",
          "tests/unit/test_lane_k_approval_prepare.py::test_new_governed_sibling_and_earlier_versions_are_not_silently_covered"),
    Plant("an Inferred card isn't sent for approval (engine)", RULE,
          "    reasons = [INFERRED] if LEVEL_OF_STRENGTH[key_strength] == INFERRED else []\n",
          "    reasons = []\n",
          T_RULE + "reasons_are_inferred_then_each_repair_in_order_once"),
    # api 1.63.
    Plant("1.63: an Inferred card isn't sent for approval", RULE,
          "    reasons = [INFERRED] if LEVEL_OF_STRENGTH[key_strength] == INFERRED else []\n",
          "    reasons = []\n",
          T_FIELDS + "section_and_approval_reasons_follow_the_contract"),
    # the backend's review and level map are the engine's, not a copy that diverges.
    Plant("the backend's section is its own copy that ignores a decision", REVIEW,
          "section=review_rule.NEEDS_APPROVAL if waiting else review_rule.READY,",
          'section="needs_approval" if reasons else "ready",',
          T_PARITY + "the_backend_card_is_the_rules_reasons_and_section"),
    Plant("the backend's level map names routing as hand_off_check", LEVELS,
          '_NOT_LEVEL_NAME = {"hand_off_check": "handoff_check", "not_scored": "not_scored"}',
          '_NOT_LEVEL_NAME = {"hand_off_check": "hand_off_check", "not_scored": "not_scored"}',
          T_PARITY + "the_backend_level_map_is_the_engines_section_1b"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, extra=("backend",), root_on_path=True))
