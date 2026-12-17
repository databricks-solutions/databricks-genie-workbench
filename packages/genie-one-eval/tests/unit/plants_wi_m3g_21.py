"""WI-M3G-21 the AI checks as judges inside evaluate: planted faults, run by path (see plantkit). One plant
per fail-closed decision of scorers/judges.py (whose fields a judge gets, when a request has a verdict, what the
replay answers) and of grade's MLflow boundary (batch 7 review r1 P1-1)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

J = "src/genie_one_eval/scorers/judges.py"
RN = "src/genie_one_eval/scorers/run.py"
P = "src/genie_one_eval/pipeline.py"
T = "tests/unit/test_wi_m3g_21_judges_in_evaluate.py::test_wi_m3g_21_"

PLANTS = [
    # --- whose fields a judge gets, and where its answer lands ---------------------------------
    Plant("a judge sent another repeat's or question's fields for its check", J,
          "    asked = requests.asked[key]\n",
          "    asked = next(a for k, a in requests.asked.items() if k[2] == key[2])\n",
          T + "each_judge_call_is_sent_its_own_requests_fields_and_its_verdict_lands_on_that_row"),
    Plant("the Feedback's verdict not the judge's answer", J,
          "                conventions.VERDICT: answer,\n", '                conventions.VERDICT: "pass",\n',
          T + "each_judge_call_is_sent_its_own_requests_fields_and_its_verdict_lands_on_that_row"),
    # --- when a request has a verdict -----------------------------------------------------------------
    Plant("a repeat whose trace evaluate didn't judge read as judged", J,
          "        if trace_id is None or trace_id not in judged:\n", "        if trace_id is None:\n",
          "-k a_request_without_one_usable_verdict_gets_its_reason"),
    Plant("two landed verdicts read as one", J,
          "        if len(got) != 1 or ", "        if not got or ",
          "-k a_request_without_one_usable_verdict_gets_its_reason"),
    Plant("a swapped pick with the same binary result is accepted", J,
          "        if not legacy and issued != _feedback_digest(asked, got[0]):",
          "        if False:",
          "tests/unit/test_judge_feedback_replay.py::test_a_changed_judge_feedback_cannot_decide_a_key"),
    Plant("a failed judge's cause ignored", J,
          "        if key in requests.failed:\n", "        if False:\n",
          T + "a_failed_judges_cause_wins_over_what_landed"),
    Plant("a pick off the judge's choices accepted", J,
          "        if answer not in prompt.choices:\n            raise GraderError(\"the judge's answer isn't one of its choices\")\n",
          "",
          T + "a_pick_judges_landed_answer_is_its_pick_and_off_its_choices_is_none"),
    Plant("a yes/no answer off pass and fail read as a fail", J,
          '    if answer not in ("pass", "fail"):\n        raise GraderError("the judge\'s answer is neither pass nor fail")\n',
          "",
          "-k a_request_without_one_usable_verdict_gets_its_reason"),
    # --- what the replay answers ----------------------------------------------------------------------
    Plant("the replay answering a request made with other fields", J,
          "        if run_id != self.requests._run_id or asked is None or asked.prompt != prompt or asked.digest != _digest(fields):\n",
          "        if asked is None:\n",
          "-k the_replay_never_answers_a_request_the_first_pass_didnt_make"),
    # --- MLflow failing ------------------------------------------------------------------------
    Plant("a boundary failure before evaluate leaves the AI checks no_trace", P,
          '        unjudged = unjudged_rows(scores, requests, regrade, f"{step} failed")\n'
          "        _grade_io(s.store.upsert_scores, unjudged)\n        return unjudged\n",
          "        return scores\n",
          "-k a_boundary_failure_before_evaluate_leaves_every_asked_check_grader_error"),
    Plant("a boundary failure's rows returned but not written", P,
          "        _grade_io(s.store.upsert_scores, unjudged)\n        return unjudged\n", "        return unjudged\n",
          "-k a_boundary_failure_before_evaluate_leaves_every_asked_check_grader_error"),
    Plant("evaluate failing leaves the AI checks no_trace", RN,
          '        return Evaluation(unjudged_rows([s.model_copy(update={"trace_id": None}) for s in scores], requests, regrade,\n'
          '                                        "evaluate failed"), [f"{EVALUATE_ERROR}: {type(exc).__name__}"])\n',
          '        return Evaluation([s.model_copy(update={"trace_id": None}) for s in scores],\n'
          '                          [f"{EVALUATE_ERROR}: {type(exc).__name__}"])\n',
          T + "evaluate_failing_judges_nothing_and_keeps_the_exact_rows"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
