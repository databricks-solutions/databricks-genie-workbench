"""Lane Q8 (observation 1.22; the human's live answer, MVP-blocking): Genie One names what a ``#source-<id>`` citation
cites in a source block in the answer itself: ``<a id="source-<id>"></a> **Source N: <name>**`` then ``<TYPE>: <ref>``.
The parser reads the kind from that block; with no block, 1.21's three-part-label rule stands. Synthetic answers in the
live shape only: every name and ID below is made up.
"""

from genie_one_eval.contracts.observation import parse_citations
from genie_one_eval.rules.citations import names_a_source

HOST = "workspace.example.com"
AGENT_ID = "01F1EECD000000000000000000000AB1"
DASH_ID = "01ef0000000000000000000000000d01"
ID2, ID3, ID4 = "a1b2c3d4-0-2", "a1b2c3d4-0-3", "a1b2c3d4-0-4"


def _answer(body: str, *blocks: tuple[str, int, str, str]) -> str:
    """An answer's text, then its source blocks: (anchor id, N, heading name, the line after the heading)."""
    tail = "\n".join(f'<a id="source-{i}"></a> **Source {n}: {name}**\n{line}\n' for i, n, name, line in blocks)
    return f"{body}\n\n{tail}"


def _kinds(answer: str):
    return [(c.kind, c.ref, c.label) for c in parse_citations(answer, HOST)]


def test_a_genie_space_block_makes_the_citation_that_genie_agent():
    answer = _answer(f"Flights were 1,380,086. Query Result [Synthetic Flight Operations (twin)](#source-{ID2})",
                     (ID2, 2, "Synthetic Flight Operations (twin)", f"GENIE_SPACE: {AGENT_ID}"))
    got = parse_citations(answer, HOST)
    assert [(c.kind, c.ref) for c in got] == [("agent", AGENT_ID.lower())]
    assert names_a_source(got[0].kind)


def test_a_table_or_metric_view_block_makes_the_citation_that_asset():
    answer = _answer(f"See [Orders](#source-{ID2}) and [Revenue](#source-{ID3}).",
                     (ID2, 2, "Orders", "TABLE: syn_cat.syn_sales.orders"),
                     (ID3, 3, "Revenue", "METRIC_VIEW: syn_cat.syn_sales.mv_revenue"))
    assert [(k, r) for k, r, _ in _kinds(answer)] == [("table_or_metric_view", "syn_cat.syn_sales.orders"),
                                                     ("table_or_metric_view", "syn_cat.syn_sales.mv_revenue")]


def test_a_dashboard_block_makes_a_dashboard_and_a_web_block_a_web_citation():
    answer = _answer(f"[Sales](#source-{ID2}) [Docs](#source-{ID3})",
                     (ID2, 2, "Sales", f"DASHBOARD: {DASH_ID.upper()}"),
                     (ID3, 3, "Docs", "WEB: https://docs.example.com/flights"))
    assert [(k, r) for k, r, _ in _kinds(answer)] == [("dashboard", DASH_ID), ("web", "https://docs.example.com/flights")]


def test_an_unavailable_source_stays_unknown_and_names_no_source():
    answer = _answer(f"[Flight-Count Disambiguation](#source-{ID3})",
                     (ID3, 3, "Flight-Count Disambiguation", "This source is unavailable in this response."))
    got = parse_citations(answer, HOST)
    assert [c.kind for c in got] == ["unknown"]
    assert not names_a_source(got[0].kind)


def test_a_type_it_doesnt_know_or_a_ref_off_its_shape_stays_unknown():
    answer = _answer(f"[A notebook](#source-{ID2}) [A bad agent](#source-{ID3}) [A two-part table](#source-{ID4})",
                     (ID2, 2, "A notebook", "NOTEBOOK: /Users/someone/notebook"),
                     (ID3, 3, "A bad agent", "GENIE_SPACE: not-an-id"),
                     (ID4, 4, "A two-part table", "TABLE: syn_sales.orders"))
    assert [k for k, _, _ in _kinds(answer)] == ["unknown", "unknown", "unknown"]


def test_the_label_is_the_blocks_heading_name():
    answer = _answer(f"[source 2](#source-{ID2})", (ID2, 2, "Synthetic Flight Operations (twin)", f"GENIE_SPACE: {AGENT_ID}"))
    assert _kinds(answer)[0][2] == "Synthetic Flight Operations (twin)"


def test_a_block_whose_heading_isnt_bold_still_reads():
    answer = f'[Ops](#source-{ID2})\n\n<a id="source-{ID2}"></a>\nSource 2: Ops\n\nGENIE_SPACE: {AGENT_ID}\n'
    assert [(k, r) for k, r, _ in _kinds(answer)] == [("agent", AGENT_ID.lower())]


def test_with_no_block_the_three_part_label_rule_of_1_21_stands():
    assert [(k, r) for k, r, _ in _kinds(f"From [syn_cat.syn_sales.orders](#source-{ID2}).")] == [
        ("table_or_metric_view", "syn_cat.syn_sales.orders")]
    assert [k for k, _, _ in _kinds(f"See [this table](#source-{ID2}).")] == ["unknown"]


def test_a_block_for_another_id_never_types_this_citation():
    answer = _answer(f"[Ops](#source-{ID2})", (ID3, 3, "Ops", f"GENIE_SPACE: {AGENT_ID}"))
    assert [k for k, _, _ in _kinds(answer)] == ["unknown"]


def test_the_live_answer_shape_cites_the_agent_once_and_the_unavailable_source_as_unknown():
    answer = _answer(
        f"Southwest operated 1,380,086 flights. Query Result [Synthetic Flight Operations (twin)](#source-{ID2}) "
        f"The count follows [Flight-Count Disambiguation](#source-{ID3}). Again [Synthetic Flight Operations (twin)](#source-{ID2}).",
        (ID2, 2, "Synthetic Flight Operations (twin)", f"GENIE_SPACE: {AGENT_ID}"),
        (ID3, 3, "Flight-Count Disambiguation", "This source is unavailable in this response."))
    assert [(k, r) for k, r, _ in _kinds(answer)] == [("agent", AGENT_ID.lower()), ("unknown", f"#source-{ID3}")]
