"""(section 12.1), the backend: an expected MCP server or skill is a source kind that the sources
result (api 1.91) and the answer inventory (api 1.58) read the same way the grade does.

- the sources result (question_sources) judges an MCP server by the calls the grade read: missing when none names it,
  not_evaluable while the grade hasn't read the calls or lists the server as unread, never a fail for that;
- a draft keeps an MCP server or a skill as a source with a lasting identity (its service or its name);
- the models accept the two kinds; the inventory wrapper builds a tool line from the view's tool_call path events.

Synthetic data only. No test calls a model.
"""

from types import SimpleNamespace

from backend.models import DraftSource, InventoryLine, SourceItem
from backend.services.genie_one_eval_drafts import _lasting
from backend.services.genie_one_eval_inventory import observed_lines
from backend.services.genie_one_eval_results import question_sources

SVC = "sales-mcp"
PAGE = "00000000-0000-4000-8000-000000000101"
EXPECT = {"expected_sources": [{"kind": "mcp_server", "ref": SVC}]}


def _repeat(citations=(), scores=(), path=(), repeat=1, status="completed"):
    return SimpleNamespace(repeat=repeat, status=status, citations=list(citations), scores=list(scores), path=list(path))


def _grade(evidence, repeat=1):
    return SimpleNamespace(check_id="citation_match", repeat=repeat, evidence=evidence)


def _call(service, tool="run_sql"):
    return SimpleNamespace(kind="tool_call", ref=f"{service}:{tool}")


def test_an_unread_server_is_not_evaluable_and_never_a_miss():
    out = question_sources(EXPECT, [_repeat(scores=[_grade({"unobserved": [["mcp_server", SVC, "tool_calls_unobserved"]]})])],
                           trusted=True)
    assert out.outcome == "not_evaluable"
    assert out.per_repeat[0].outcome == "not_evaluable"
    assert out.per_repeat[0].missing == []


def test_a_graded_repeat_whose_path_shows_the_server_passes():
    out = question_sources(EXPECT, [_repeat(scores=[_grade({})], path=[_call(SVC)])], trusted=True)
    assert out.outcome == "pass"
    assert out.per_repeat[0].outcome == "pass"


def test_a_graded_repeat_with_no_call_to_the_server_fails_on_it():
    out = question_sources(EXPECT, [_repeat(scores=[_grade({})], path=[])], trusted=True)
    assert out.outcome == "fail"
    assert [(m.kind, m.ref) for m in out.missing] == [("mcp_server", SVC)]


def test_a_repeat_not_graded_yet_is_not_judged_so_a_call_it_shows_is_not_a_pass():
    out = question_sources(EXPECT, [_repeat(path=[_call(SVC)])], trusted=True)
    assert out.outcome == "not_evaluable"
    assert out.missing == []


def test_a_draft_keeps_an_mcp_server_and_a_skill_as_sources_and_drops_a_snippet():
    assert _lasting("mcp_server", SVC)
    assert _lasting("skill", "lookup_orders")
    assert not _lasting("snippet", "00000000-0000-4000-8000-000000000003")


def test_the_backend_models_accept_the_two_kinds():
    assert DraftSource(kind="mcp_server", ref=SVC).kind == "mcp_server"
    assert SourceItem(kind="skill", ref="lookup_orders", label=None).kind == "skill"
    line = InventoryLine(kind="tool", ref=SVC, asset_kind="mcp_server", columns=[], row_count=None, sql=None,
                         measure=None, group_by=[], time_grain=None, behaviour=None, observed_by="tool_call")
    assert line.asset_kind == "mcp_server"


def test_a_csv_sources_cell_names_an_mcp_server_and_a_skill_as_sources():
    from backend.services import genie_one_eval_benchmark_csv as benchmark_csv

    rows = benchmark_csv.parse(
        b"question,expected_sources\n"
        b"What was net revenue?,mcp_server:sales-mcp;skill:lookup_orders\n")
    assert rows[0].reason is None
    assert rows[0].expected_sources == [{"kind": "mcp_server", "ref": SVC}, {"kind": "skill", "ref": "lookup_orders"}]


def test_the_view_inventory_reads_an_observed_call_as_a_tool_line_of_its_server():
    view = SimpleNamespace(final_answer="Net revenue was $3.9M.", query_results=[], citations=[], query_items=[],
                           handoff=None, path=[_call(SVC), SimpleNamespace(kind="answer", ref=None)])
    lines = [x for x in observed_lines(view, []) if x.kind == "tool"]
    assert [(x.ref, x.asset_kind, x.observed_by) for x in lines] == [(SVC, "mcp_server", "tool_call")]
