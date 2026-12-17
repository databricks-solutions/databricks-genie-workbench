"""F-150 (scope 1.23): the owners' curated statements are read at resolve
with the resolving user's token and stored as ``resolution.curated``, the only ones generate routes with.

- AC-WI-M3G-02.6: the reads use the user's client; the app service principal's is never asked for them.
- Excluded assets: their statements are never read (scope 1.9, 1.23).
- ``unread`` names a source that failed by its error class only, or whose whole input was refused (its code).
- ``readiness.curated_sql`` and the stored statements are one count.
"""

import copy
import json

import pytest

from genie_one_eval.contracts.scope import Resolution
from genie_one_eval.generate import scope as sc

from . import test_wi_m3g_02_readers as rd
from . import test_wi_m3g_02_resolve as rs

AGENT, DASH = "agent-finance-01", "dash-revenue-01"
FIX_STATEMENTS = [
    {"source": "agent_benchmark", "ref": f"{AGENT}/bench-1", "sql": "SELECT 1"},
    {"source": "agent_benchmark", "ref": f"{AGENT}/bench-2", "sql": "SELECT 2"},
    {"source": "dashboard_dataset", "ref": f"{DASH}/d1",
     "sql": "WITH d AS (SELECT * FROM main.demo.v_daily)\nSELECT EXTRACT(YEAR FROM day) AS y FROM d"},
    {"source": "dashboard_dataset", "ref": f"{DASH}/d2",
     "sql": "SELECT o.* FROM `main`.demo.orders o JOIN main.demo.customers c ON o.c = c.id"},
]


def q(item_id, sql):
    return {"id": item_id, "question": ["?"], "answer": [{"format": "SQL", "content": [sql]}]}


def space(questions=None, *, benchmarks=True):
    doc = copy.deepcopy(rs.FIX["serialized_space"])
    doc.pop("benchmarks", None)
    if benchmarks:
        doc["benchmarks"] = {"questions": questions if questions is not None else []}
    return doc


class StatementUser(rs.FakeUser):
    """A user reader that records whether each agent's statements were asked for."""

    def __init__(self, space_doc=None):
        super().__init__()
        if space_doc is not None:
            self.space = json.dumps(space_doc)
        self.statement_flags = []

    def agent(self, agent_id, *, statements=True):
        self.statement_flags.append((agent_id, statements))
        return super().agent(agent_id, statements=statements)


def run_with(space_doc=None, definition=None):
    return rs.run(definition, user=StatementUser(space_doc))


def test_wi_m3g_02_curated_statements_are_read_at_resolve_sorted_and_counted_once():
    r = rs.run()
    cur = r.resolution["curated"]
    assert cur == {"statements": FIX_STATEMENTS, "refused": [], "unread": []}
    assert Resolution.model_validate(r.resolution).curated is not None
    assert r.curated_sql == len(cur["statements"]) == sc.readiness(r)["curated_sql"] == 4


def test_wi_m3g_02_refused_items_carry_their_code_and_never_their_sql():
    questions = [
        q("bench-1", "SELECT 1"),
        q("bench-2", "DELETE FROM main.demo.orders"),
        q("bench-3", "SELECT * FROM main.demo.orders WHERE region = :region"),
        {"id": "bench-4", "question": ["?"], "answer": [{"format": "SQL", "content": ["SELECT 4"]},
                                                        {"format": "SQL", "content": ["SELECT 5"]}]},
        q("bench-1", "SELECT 6"),
        {"question": ["no id"], "answer": [{"format": "SQL", "content": ["SELECT 7"]}]},
    ]
    r = run_with(space(questions))
    cur = r.resolution["curated"]
    refused = sorted(((x["ref"] or ""), x["code"]) for x in cur["refused"] if x["source"] == "agent_benchmark")
    assert refused == [("", "no_id"), (f"{AGENT}/bench-1", "duplicate_id"), (f"{AGENT}/bench-1", "duplicate_id"),
                       (f"{AGENT}/bench-2", "not_read_only"), (f"{AGENT}/bench-3", "parameterized"),
                       (f"{AGENT}/bench-4", "several_answers")]
    assert [s["ref"] for s in cur["statements"] if s["source"] == "agent_benchmark"] == []
    text = json.dumps(cur)
    assert "DELETE" not in text and ":region" not in text and "SELECT 7" not in text


def test_wi_m3g_02_an_agents_whole_input_refused_is_unread_by_its_code_and_it_still_resolves():
    r = run_with(space(benchmarks=False))
    assert {a["ref"]: a["status"] for a in r.resolution["assets"]}[AGENT] == "ok"
    assert r.resolution["curated"]["unread"] == [{"kind": "genie_agent", "ref": AGENT, "reason": "no_benchmarks"}]
    assert [s["source"] for s in r.resolution["curated"]["statements"]] == ["dashboard_dataset"] * 2
    assert r.curated_sql == 2


def test_wi_m3g_02_a_statement_read_that_fails_is_unread_by_its_error_class_only(monkeypatch):
    def boom(agent_id, doc):
        raise RuntimeError(f"upstream said: tenant secret-123 for {agent_id}")

    monkeypatch.setattr(sc, "agent_benchmark_sources", boom)
    r = rs.run()
    assert r.resolution["curated"]["unread"] == [{"kind": "genie_agent", "ref": AGENT, "reason": "read_error:RuntimeError"}]
    assert "secret" not in json.dumps(r.resolution)
    assert AGENT in {a["ref"] for a in r.resolution["assets"]}


def test_wi_m3g_02_an_excluded_agents_statements_are_never_read():
    definition = rs.definition(excludes=[{"kind": "genie_agent", "ref": AGENT}])
    user = StatementUser()
    r = rs.run(definition, user=user)
    assert (AGENT, False) in user.statement_flags  # its space is read for its tables, its statements are not
    assert {"kind": "genie_agent", "ref": AGENT, "reason": "excluded_by_user"} in r.resolution["excluded"]
    assert all(not s["ref"].startswith(AGENT + "/") for s in r.resolution["curated"]["statements"])
    assert r.resolution["curated"]["unread"] == []
    assert [s["ref"].split("/")[0] for s in r.resolution["curated"]["statements"]] == [DASH, DASH]


def test_wi_m3g_02_curated_statements_are_read_by_each_identity_that_reads_their_asset():
    """Scope 1.23 with 1.54: an agent's statements are read with the user's token; a dashboard's, as the app SP."""
    sp, user = rd.sp_client(), rd.user_client()
    ex = rd.Executor(tags=rs.FIX["table_tags"], usage=rd.usage_rows())
    r = sc.resolve_with_clients(rs.definition(), sp_client=sp, sp_executor=ex, user_client=user, now=rd.NOW)
    assert r.resolution["curated"]["statements"] == FIX_STATEMENTS
    assert set(user.asked) == {"genie"} and "lakeview" in sp.asked and "genie" not in sp.asked


def test_wi_m3g_02_a_failed_dashboard_is_excluded_and_its_statements_are_not_kept():
    sp = rs.FakeSp()
    sp.dash = "{"
    r = rs.run(sp=sp, user=StatementUser())
    assert r.resolution["curated"]["statements"] == FIX_STATEMENTS[:2]
    assert r.resolution["curated"]["unread"] == []
    assert {"kind": "dashboard", "ref": DASH, "reason": "no_metadata_access"} in r.resolution["excluded"]


def test_wi_m3g_02_a_scope_over_the_cap_stores_no_curated_block():
    r = rs.run(rs.definition(asset_cap=1))
    assert r.resolution["error"] is not None and "curated" not in r.resolution
    assert r.curated_sql == 0
