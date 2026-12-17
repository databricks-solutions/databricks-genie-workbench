"""When the answer has no rows to compare (no SQL, a hand-off whose rows aren't known, or
no result), the row check still records the reference's size, so the Question panel shows the reference's rows
beside the answer instead of "The check didn't record the reference's rows"."""

from __future__ import annotations

import pytest

from genie_one_eval.contracts.observation import Handoff
from genie_one_eval.scorers.exact import ReferenceResult, row_match

from .test_wi_m1_06_exact_checks import Q13_COLUMNS, _q13_rows, _question, load_fixture, observation_from_fixture


def _reference() -> ReferenceResult:
    return ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())


def _words_only():
    obs = observation_from_fixture(load_fixture("q02"))
    return obs.model_copy(update={"citations": [c for c in obs.citations if c.kind != "agent"], "handoff": None,
                                  "query_items": [], "result": [], "path_reasons": []})


@pytest.mark.parametrize("case", ["no_sql", "handoff_unread", "handoff_no_sql"])
def test_q26g_an_answer_with_no_rows_still_records_the_references_size(case):
    obs = _words_only()
    if case == "handoff_unread":
        obs = observation_from_fixture(load_fixture("q02")).model_copy(update={"query_items": [], "result": []})
    if case == "handoff_no_sql":
        obs = obs.model_copy(update={"handoff": Handoff(status="matched", agent_id="a1", agent_conversation_id="cv1", message_id="m1")})
    s = row_match(obs, _question(), _reference())
    assert s.reason == case
    assert s.evidence["reference_row_count"] == len(_q13_rows())
    assert s.evidence["reference_columns"] == len(Q13_COLUMNS)
