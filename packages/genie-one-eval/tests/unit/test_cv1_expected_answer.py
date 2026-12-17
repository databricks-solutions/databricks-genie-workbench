"""CV1 problem B (a dev run, question q1, turn 1): a ground-truth answer saved from Chat keeps the answer's
prose, not its source machinery. The saved turn held anchors, the bold "Source N" heading, the escaped "GENIE\\_SPACE:"
type line and the "Query Result [..](#source-..)" link, so the judge compared an answer with those against one without.
Synthetic answers, shaped as Genie One writes them."""

from genie_one_eval.contracts.observation import answer_text, parse_citations, source_blocks

# The turn-1 expected answer as dev stored it (synthetic numbers and names kept to the shape).
SAVED = (
    "## Southwest flights in 2024\n\nSouthwest had **1,200,000 scheduled flights** in 2024. Of those, **1,190,000 actually "
    "flew** and 10,000 were cancelled. Query Result [Southwest Airlines Flight Operations (twin)](#source-00000000-0000-4000"
    "-8000-0000000000a1-0-2)\n\n\n| airline_group | scheduled | operated | cancelled |\n| --- | --- | --- | --- |\n"
    "| SOUTHWEST | 1200000 | 1190000 | 10000 |\n\n\nThese numbers cover the Southwest group.\n\n"
    '<a id="source-00000000-0000-4000-8000-0000000000a1-0-2"></a>\n'
    "**Source 2: Southwest Airlines Flight Operations \\(twin\\)**\n\nGENIE\\_SPACE: 00000000000040008000000000000a01"
)


def test_cv1_the_saved_answer_keeps_its_prose_and_loses_its_source_machinery():
    text = answer_text(SAVED)
    assert "Southwest had **1,200,000 scheduled flights** in 2024." in text
    assert "| SOUTHWEST | 1200000 | 1190000 | 10000 |" in text
    assert "These numbers cover the Southwest group." in text
    for artifact in ("<a id", "source-", "GENIE", "Source 2", "0000000000004000", "Query Result [", "(#source"):
        assert artifact not in text, artifact
    assert text.startswith("## Southwest flights in 2024")
    assert "\n\n\n" not in text


def test_cv1_the_saved_answers_source_is_still_read_from_its_block():
    # The sources are kept apart, not lost: the block still names the agent by its ID (the one rule reads it).
    (citation,) = [c for c in parse_citations(SAVED, "host.example") if c.kind == "agent"]
    assert citation.ref == "00000000000040008000000000000a01"
    assert source_blocks(SAVED)["source-00000000-0000-4000-8000-0000000000a1-0-2"][0].startswith("Southwest Airlines")


def test_cv1_a_snippet_link_and_a_directive_are_taken_out_and_their_prose_kept():
    raw = ("Revenue rose 4%. [Knowledge snippet](#snippet-00000000-0000-4000-8000-0000000000b2) The data is BTS data."
           " :citation[knowledge_snippet.abc123] Done.")
    assert answer_text(raw) == "Revenue rose 4%. The data is BTS data. Done."


def test_cv1_a_prose_line_that_starts_like_a_source_heading_is_kept_when_no_anchor_came_before_it():
    raw = "Source 3: the 2024 schedule is the basis.\n\nMore prose."
    assert answer_text(raw) == raw


def test_cv1_a_knowledge_snippet_block_keeps_its_text_and_loses_its_heading():
    raw = ('<a id="source-9f2c"></a>\n**Source 1: Knowledge snippet**\n\nAirTran stopped flying in 2014.\n\n'
           "Operated flights exclude cancellations.")
    text = answer_text(raw)
    assert text == "AirTran stopped flying in 2014.\n\nOperated flights exclude cancellations."


def test_cv1_an_answer_with_no_sources_is_unchanged():
    raw = "Southwest had **1,200,000** flights.\n\n- one\n- two"
    assert answer_text(raw) == raw


def test_cv1_an_empty_answer_is_empty():
    assert answer_text(None) == "" and answer_text("") == ""
