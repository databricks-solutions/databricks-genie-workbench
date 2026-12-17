"""CV1 problem B (a dev run, q1 turn 1): a Right verdict saved from Chat stores the answer's prose as the
expected answer, without its source anchors, source heading and type line. Its citable sources stay as the expected
sources, so the sources check and the judge compare like with like. Synthetic answer, shaped as Genie One writes it."""

from backend.services import genie_one_eval_drafts as drafts

AGENT = "00000000000040008000000000000a01"
ANSWER = (
    "## Southwest flights in 2024\n\nSouthwest had **1,200,000 scheduled flights** in 2024. Query Result "
    "[Southwest Airlines Flight Operations (twin)](#source-00000000-0000-4000-8000-0000000000a1-0-2)\n\n"
    '<a id="source-00000000-0000-4000-8000-0000000000a1-0-2"></a>\n'
    "**Source 2: Southwest Airlines Flight Operations \\(twin\\)**\n\nGENIE\\_SPACE: " + AGENT
)


def _right_answer():
    return {
        "final_answer": ANSWER,
        "citations": [("agent", AGENT, "Southwest Airlines Flight Operations (twin)"),
                      ("query_result", "23633c", "Query Result")],
        "graded_by": "reviewer@example.com", "trace_id": "tr-synthetic", "assessment_id": None, "tool_calls": None,
    }


def test_cv1_a_right_answer_saves_its_prose_as_the_expected_answer():
    question = {"id": "c1", "origin": "chat"}
    drafts._accepted(question, _right_answer())
    expected = question["expected_answer"]
    assert expected.startswith("## Southwest flights in 2024")
    assert "Southwest had **1,200,000 scheduled flights** in 2024." in expected
    for artifact in ("<a id", "GENIE", "Source 2", AGENT, "(#source", "Query Result ["):
        assert artifact not in expected, artifact


def test_cv1_a_right_answers_agent_stays_its_expected_source_and_the_query_result_is_not_one():
    question = {"id": "c1", "origin": "chat"}
    drafts._accepted(question, _right_answer())
    assert question["expected_sources"] == [
        {"kind": "agent", "ref": AGENT, "name": "Southwest Airlines Flight Operations (twin)"}]
