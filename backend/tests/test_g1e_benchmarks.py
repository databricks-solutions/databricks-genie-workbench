"""phase 1a: the top-level benchmark, its registry, drafts that save into it, and accept_answer.

- A benchmark is top-level: authored ones are rows of the benchmarks table, generated ones are the scopes' (no row).
- A draft saves its benchmark's next version as one MLflow dataset, written once; an existing next version is 409 and
  nothing is written. needs_facts questions with no facts are left out and counted.
- accept_answer keeps a Right answer as the expected answer and its citable sources, with who graded it.

The warehouse is the rig's sqlite fake; the Lakebase draft store, the MLflow datasets and the verdict read are fakes.
"""

from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timezone

import pytest

from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_live_ask as live
from backend.services import lakebase
from backend.tests._g1e_fakes import ADMIN, CATALOG, MEMBER, SCHEMA, g1e  # noqa: F401 - g1e is a fixture

# The real held-keys reader, bound before any fixture patches the module attribute (the shared fixture stubs it).
REAL_HELD_KEYS = drafts.held_keys
from genie_one_eval.contracts.observation import Citation, Observation, ToolCall
from genie_one_eval.datasets import mlflow_uc

NOW = datetime(2026, 12, 4, 9, tzinfo=timezone.utc)
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:q-net-revenue:1"


class FakeDraftStore:
    def __init__(self):
        self.rows: dict[str, dict] = {}

    async def insert(self, row):
        self.rows[row["draft_id"]] = copy.deepcopy(row)

    async def get(self, draft_id):
        row = self.rows.get(draft_id)
        return None if row is None else copy.deepcopy(row)

    async def replace(self, draft_id, expected_revision, questions, updated_at):
        row = self.rows.get(draft_id)
        if row is None or row["revision"] != expected_revision:
            return False
        row.update(questions=copy.deepcopy(questions), revision=row["revision"] + 1, updated_at=updated_at)
        return True

    async def set_target(self, draft_id, benchmark_id, base_version, saved_revision, selection=None):
        row = self.rows[draft_id]
        if selection is not None:
            if (row.get("benchmark_id") != benchmark_id or row.get("base_version") != base_version - 1
                    or row["revision"] != saved_revision or (row.get("saved_revision") or 0) >= saved_revision):
                return
            if "questions" in selection:
                row["questions"] = copy.deepcopy(selection["questions"])
            else:
                row["questions"][0]["_saved_calculation"] = copy.deepcopy(selection)
        row.update(benchmark_id=benchmark_id, base_version=base_version, saved_revision=saved_revision)

    async def experiment_keys(self, except_draft):
        return {r["experiment_key"] for d, r in self.rows.items() if d != except_draft and r.get("experiment_key")}

    async def set_experiment_key(self, draft_id, key):
        self.rows[draft_id]["experiment_key"] = key


class FakeDatasets:
    """MLflow's benchmark datasets by name: written once, read back as records."""

    def __init__(self):
        self.by_name: dict[str, list[dict]] = {}
        self.writes: list[str] = []

    def state(self, name, wanted):
        held = self.by_name.get(name)
        if held is None:
            return "absent"
        same = sorted(map(mlflow_uc.same_record, held)) == sorted(map(mlflow_uc.same_record, wanted))
        return "same" if same else "different"

    def write(self, name, experiment_id, records):
        assert name not in self.by_name, "a version is written once"
        self.by_name[name] = copy.deepcopy(records)
        self.writes.append(name)


@pytest.fixture
def rig(g1e, monkeypatch):
    monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", "/Users/someone/g1e")
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER is in it
    store, datasets = FakeDraftStore(), FakeDatasets()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: store)

    async def _held_keys(except_draft=None):  # MX-1 gap 4: the creators read this store's held keys
        return await store.experiment_keys(except_draft)

    monkeypatch.setattr(drafts, "held_keys", _held_keys)
    monkeypatch.setattr(mlflow_uc, "benchmark_state", datasets.state)
    monkeypatch.setattr(mlflow_uc, "write_benchmark", datasets.write)
    monkeypatch.setattr(mlflow_uc, "benchmark_records",
                        lambda name, timings=None: copy.deepcopy(datasets.by_name.get(name)))
    monkeypatch.setattr(mlflow_uc, "benchmark_exists", lambda name: name in datasets.by_name)
    monkeypatch.setattr(benchmarks, "_experiment", lambda settings, key: "exp-1")
    g1e.drafts, g1e.datasets = store, datasets
    return g1e


def _name(key: str, n: int) -> str:
    return f"{CATALOG}.{SCHEMA}.benchmark_{key}__b{n}"


def _draft(rig, name="finance checks", **body) -> dict:
    response = rig.post("/question-sets/drafts", json={"name": name, **body}, headers=MEMBER)
    assert response.status_code == 201, response.text
    return response.json()


def _edit(rig, draft, revision, *edits):
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/edits",
                    json={"revision": revision, "edits": list(edits)}, headers=MEMBER)


def _save(rig, draft, revision, name: str | None = "draft's"):
    """The save; a new benchmark's name typed as the draft's own unless the test names one, or None for
    none typed (the dated default)."""
    body = {"revision": revision} | ({} if name is None else {"name": draft["name"] if name == "draft's" else name})
    return rig.post(f"/question-sets/drafts/{draft['draft_id']}/save", json=body, headers=MEMBER)


def test_the_first_save_names_the_new_benchmark_as_typed_else_by_the_dated_default(rig):
    """(Chat's demo gap 5): every new benchmark from Chat was "Chat questions"."""
    # MX-1 G2 option A: the key is fixed when the draft is created (its name's); the typed name is the benchmark's name
    typed = _draft(rig, name="Chat questions")
    _edit(rig, typed, 1, _add())
    typed_saved = _save(rig, typed, 2, name="Q4 revenue checks").json()
    assert typed_saved["benchmark_id"] == "chat_questions"
    listed = {b["benchmark_id"]: b["name"] for b in rig.get("/benchmarks", headers=MEMBER).json()}
    assert listed["chat_questions"] == "Q4 revenue checks"
    untyped = _draft(rig, name="Chat questions")  # its key is taken: the suffixed one, fixed at creation
    _edit(rig, untyped, 1, _add())
    today = datetime.now(timezone.utc).date().isoformat()
    saved = _save(rig, untyped, 2, name=None).json()
    assert saved["benchmark_id"].startswith("chat_questions_") and saved["benchmark_id"] != "chat_questions"
    listed = {b["benchmark_id"]: b["name"] for b in rig.get("/benchmarks", headers=MEMBER).json()}
    assert listed[saved["benchmark_id"]] == f"Chat questions {today}"
    again = _edit(rig, untyped, 2, _add("q-2")).json()  # a later save keeps the benchmark and its name
    assert _save(rig, untyped, again["revision"], name="Ignored").json()["benchmark_id"] == saved["benchmark_id"]


def _add(qid="q-net-revenue", **extra):
    return {"op": "add", "question_id": qid, "question": "What was net revenue last quarter?", **extra}


def _scope(rig, scope_id="finance-revenue", benchmark_version=None):
    rig.warehouse.create_contract_tables("scopes", "benchmark_items")
    rig.warehouse.insert("scopes", scope_id=scope_id, version=1, definition_json="{}", created_by="owner@example.com",
                         created_at=NOW.isoformat())
    if benchmark_version:
        rig.warehouse.insert(
            "benchmark_items", item_id="g-1", scope_id=scope_id, scope_version=1, benchmark_version=benchmark_version,
            question="How many orders?", restatement="orders", item_kind="keyed", expect="answer",
            key_strength="governed", provenance="{}", pattern_id="orders:count", holdout=False, review="auto_qualified",
            qualification_json='{"state": "qualified"}', created_at=NOW.isoformat())


# --- the registry ------------------------------------------------------------------------------------------------


def test_create_lists_an_authored_benchmark_beside_the_generated_ones(rig):
    _scope(rig, benchmark_version=2)
    created = rig.post("/benchmarks", json={"name": "Finance checks"}, headers=MEMBER)
    assert created.status_code == 201, created.text
    assert created.json()["benchmark_id"] == "finance_checks"
    assert created.json()["latest_version"] is None
    listed = {b["benchmark_id"]: b for b in rig.get("/benchmarks", headers=MEMBER).json()}
    assert listed["finance_checks"]["source"] == "authored"
    assert listed["finance_checks"]["owner"] == "member@example.com"
    generated = listed["finance_revenue"]  # the scope key, so today's datasets are its versions
    assert (generated["source"], generated["scope_id"], generated["latest_version"]) == (
        "generated", "finance-revenue", 2)


def test_a_key_taken_by_a_scope_or_a_benchmark_is_refused(rig):
    _scope(rig)
    assert rig.post("/benchmarks", json={"name": "finance revenue"}, headers=MEMBER).status_code == 409
    assert rig.post("/benchmarks", json={"name": "checks"}, headers=MEMBER).status_code == 201
    assert rig.post("/benchmarks", json={"name": "Checks"}, headers=MEMBER).status_code == 409
    assert len(rig.warehouse.rows("benchmarks")) == 1


def test_a_scope_whose_key_is_a_benchmark_is_refused(rig):
    assert rig.post("/benchmarks", json={"name": "ops_checks"}, headers=MEMBER).status_code == 201
    response = rig.post("/scopes", json={"scope_id": "ops-checks",
                                            "definition": {"name": "ops", "domains": [],
                                                           "assets": [{"kind": "metric_view", "ref": "main.ops.mv"}]}}, headers=MEMBER)
    assert response.status_code == 409, response.text


# --- save --------------------------------------------------------------------------------------------------------


def test_the_first_save_starts_a_benchmark_and_writes_version_1_as_mlflow_records(rig):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(expected_answer="Net revenue was 3.9 million dollars.",
                              expected_sources=[{"kind": "table_or_metric_view", "ref": "main.finance.revenue"}]))
    saved = _save(rig, draft, 2)
    assert saved.status_code == 200, saved.text
    body = saved.json()
    assert body == {"benchmark_id": "finance_checks", "version": 1, "question_set_ref": _name("finance_checks", 1),
                    "skipped": 0, "dropped_citations": []}  # api 1.157: empty when none
    (record,) = rig.datasets.by_name[_name("finance_checks", 1)]
    assert record["expectations"]["expected_response"] == "Net revenue was 3.9 million dollars."
    assert record["tags"]["origin"] == "chat"
    assert not rig.ws.uploads  # no YAML file
    reread = rig.get(f"/question-sets/drafts/{draft['draft_id']}", headers=MEMBER).json()
    assert (reread["benchmark_id"], reread["base_version"]) == ("finance_checks", 1)
    assert rig.get("/benchmarks", headers=MEMBER).json()[0]["latest_version"] == 1


def test_the_next_save_writes_the_next_version_and_an_existing_one_is_409(rig):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    _save(rig, draft, 2)
    _edit(rig, draft, 2, _add("q-orders", question="How many orders shipped?"))
    rig.datasets.by_name[_name("finance_checks", 2)] = [{"inputs": {"question": "x", "question_id": "x"}}]
    stale = _save(rig, draft, 3)
    assert stale.status_code == 409
    assert rig.datasets.by_name[_name("finance_checks", 2)] == [{"inputs": {"question": "x", "question_id": "x"}}]
    del rig.datasets.by_name[_name("finance_checks", 2)]
    saved = _save(rig, draft, 3).json()
    assert saved["version"] == 2
    assert len(rig.datasets.by_name[_name("finance_checks", 2)]) == 2


def test_saving_the_saved_revision_again_writes_nothing(rig):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    first = _save(rig, draft, 2).json()
    assert _save(rig, draft, 2).json() == first
    assert rig.datasets.writes == [_name("finance_checks", 1)]


def test_needs_facts_questions_without_facts_are_left_out_and_counted(rig):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(), _add("q-wrong", question="Which region grew most?", needs_facts=True),
          _add("q-fixed", question="What was gross margin?", needs_facts=True,
               expected_facts=["gross margin was 41 percent"]))
    body = _save(rig, draft, 2).json()
    assert body["skipped"] == 1
    saved = {r["inputs"]["question_id"] for r in rig.datasets.by_name[body["question_set_ref"]]}
    assert saved == {"q-net-revenue", "q-fixed"}


def test_save_then_start_a_run_on_the_returned_ref(rig):
    """The ref save returns is the ref POST /runs takes, and the run starts on it, against fakes."""
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    ref = _save(rig, draft, 2).json()["question_set_ref"]
    started = rig.post("/runs", json={"question_set_ref": ref}, headers=ADMIN)
    assert started.status_code == 200, started.text
    assert ref in str(rig.ws.run_now_calls[-1])


def test_a_failed_mlflow_write_is_502_naming_the_class_never_the_message(rig, monkeypatch):
    def fail(name, experiment_id, records):
        raise RuntimeError(f"cannot write {name}")

    monkeypatch.setattr(mlflow_uc, "write_benchmark", fail)
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    response = _save(rig, draft, 2)
    assert response.status_code == 502
    assert response.json()["detail"] == "Writing the benchmark version failed: RuntimeError"


def test_a_draft_opened_from_a_benchmark_holds_its_newest_version(rig):
    first = _draft(rig)
    _edit(rig, first, 1, _add(expected_answer="Net revenue was 3.9 million dollars."))
    _save(rig, first, 2)
    opened = _draft(rig, name="more checks", benchmark_id="finance_checks")
    assert (opened["benchmark_id"], opened["base_version"]) == ("finance_checks", 1)
    assert [(q["id"], q["expected_answer"]) for q in opened["questions"]] == [
        ("q-net-revenue", "Net revenue was 3.9 million dollars.")]
    _edit(rig, opened, 1, _add("q-orders", question="How many orders shipped?"))
    assert _save(rig, opened, 2).json()["version"] == 2


def test_versions_and_items_of_an_authored_benchmark(rig):
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(expected_answer="Net revenue was 3.9 million dollars."))
    _save(rig, draft, 2)
    versions = rig.get("/benchmarks/finance_checks/versions", headers=MEMBER)
    assert versions.status_code == 200, versions.text
    assert [(v["version"], v["dataset_ref"]) for v in versions.json()] == [(1, _name("finance_checks", 1))]
    items = rig.get("/benchmarks/finance_checks/versions/1/items", headers=MEMBER).json()
    assert [(i["question_id"], i["expected_answer"], i["origin"]) for i in items] == [
        ("q-net-revenue", "Net revenue was 3.9 million dollars.", "chat")]
    assert rig.get("/benchmarks/finance_checks/versions/2/items", headers=MEMBER).status_code == 404
    assert rig.get("/benchmarks/nothing_here/versions", headers=MEMBER).status_code == 404


def test_a_sources_name_is_kept_through_the_draft_and_its_saved_version(rig):
    """An expected source's name, as written, from the draft's edit to the saved version's items."""
    named = [{"kind": "agent", "ref": "01f1eecd315e18bca33a4cfa22b29593", "name": "Finance agent"},
             {"kind": "table_or_metric_view", "ref": "main.finance.revenue"}]
    draft = _draft(rig)
    edited = _edit(rig, draft, 1, _add(expected_answer="3.9 million dollars.", expected_sources=named))
    assert edited.status_code == 200, edited.text
    assert edited.json()["questions"][0]["expected_sources"] == named
    _save(rig, draft, 2)
    (item,) = rig.get("/benchmarks/finance_checks/versions/1/items", headers=MEMBER).json()
    assert item["expected_sources"] == named


# --- accept_answer -----------------------------------------------------------------------------------------------


def _answer(**overrides):
    answer = {"final_answer": "Net revenue was 3.9 million dollars.",
              "citations": [("table_or_metric_view", "main.finance.revenue", "Revenue"), ("snippet", "s-1", "s-1"),
                            ("web", "https://example.com/r", "example.com")],
              "trace_id": "tr-1", "assessment_id": "a-1", "graded_by": "42"}
    answer.update(overrides)
    return answer


def test_accept_answer_keeps_a_right_answer_and_its_citable_sources_and_names_the_rest(rig, monkeypatch):
    seen = []
    monkeypatch.setattr(live, "accepted_answer_for_caller",
                        lambda settings, token, ref, **kw: seen.append(ref) or _answer())
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(needs_facts=True))
    response = _edit(rig, draft, 2, {"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": REF})
    assert response.status_code == 200, response.text
    body = response.json()
    assert seen == [REF]
    (question,) = body["questions"]
    assert question["expected_answer"] == "Net revenue was 3.9 million dollars."
    # A kept source's name is its citation's label.
    # (question_set 1.31): a cited snippet has no lasting ID, so it is dropped and named.
    assert question["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.finance.revenue", "name": "Revenue"}]
    assert (question["graded_by"], question["verdict_trace_id"], question["verdict_assessment_id"]) == ("42", "tr-1", "a-1")
    assert question["needs_facts"] is False
    assert {(d["kind"], d["ref"]) for d in body["dropped_citations"]} == {("web", "https://example.com/r"), ("snippet", "s-1")}
    record = rig.datasets.by_name[_save(rig, draft, 3).json()["question_set_ref"]][0]
    assert record["tags"] == {"origin": "chat", "graded_by": "42", "verdict_trace_id": "tr-1",
                              "verdict_assessment_id": "a-1"}


@pytest.mark.parametrize(("raised", "status"), [(live.LiveAskNotRight, 409), (live.LiveAskNotFound, 404)])
def test_accept_answer_without_a_right_verdict_the_caller_may_see_writes_nothing(rig, monkeypatch, raised, status):
    def refuse(settings, token, ref, **kw):
        raise raised()

    monkeypatch.setattr(live, "accepted_answer_for_caller", refuse)
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    response = _edit(rig, draft, 2, {"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": REF})
    assert response.status_code == status
    assert rig.drafts.rows[draft["draft_id"]]["revision"] == 2


def _obs() -> Observation:
    return Observation(run_id=RUN, question_id="q-net-revenue", repeat=1, identity="eval", status="completed",
                       error=None, asked_at=NOW, completed_at=NOW, error_at=None, polls=1,
                       final_answer="Net revenue was 3.9 million dollars.", run_as="user", persona="base",
                       trace_id="tr-1", citations=[Citation(kind="table_or_metric_view", ref="main.finance.revenue", label="revenue",
                                           url="https://workspace.example.com/explore/data/main/finance/revenue")])


def test_accept_answer_keeps_the_answers_observed_tool_calls_as_its_expected_tools(rig, monkeypatch):
    """A call names its tool, else its MCP server; one naming neither is skipped; each once. An answer
    whose calls weren't observed leaves the question's expected tools as they were."""
    calls = [{"service": "jira", "tool": "search_issues"}, {"service": "jira", "tool": "search_issues"},
             {"service": "slack", "tool": "unrecognised"}, {"service": "unrecognised", "tool": "unrecognised"}]
    answers = iter([_answer(tool_calls=calls), _answer(tool_calls=None)])
    monkeypatch.setattr(live, "accepted_answer_for_caller", lambda settings, token, ref, **kw: next(answers))
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    body = _edit(rig, draft, 2, {"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": REF}).json()
    kept = [{"name": "search_issues", "kind": "tool"}, {"name": "slack", "kind": "mcp"}]
    assert body["questions"][0]["expected_tools"] == kept
    again = _edit(rig, draft, 3, {"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": REF}).json()
    assert again["questions"][0]["expected_tools"] == kept


@pytest.mark.parametrize(("verdict", "outcome"), [("right", "kept"), ("wrong", live.LiveAskNotRight),
                                                  (None, live.LiveAskNotRight)])
def test_the_answer_is_kept_only_on_the_callers_own_right_verdict(verdict, outcome):
    state = type("S", (), {"verdict": verdict, "assessment_id": "a-1" if verdict else None})()
    kwargs = dict(principal="42", run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "42"},
                  observation_of=lambda *a: _obs(), current=lambda **kw: state)
    if outcome == "kept":
        answer = live.accepted_answer(REF, **kwargs)
        assert (answer["final_answer"], answer["graded_by"], answer["assessment_id"]) == (
            "Net revenue was 3.9 million dollars.", "42", "a-1")
        assert answer["citations"] == [("table_or_metric_view", "main.finance.revenue", "revenue")]
        assert answer["tool_calls"] is None  # The join never ran on this answer, so none observed
        observed = _obs().model_copy(update={"genie_one_tool_calls": [ToolCall(
            service="jira", tool="search_issues", latency_ms=None, status="ok")]})
        kept = live.accepted_answer(REF, **{**kwargs, "observation_of": lambda *a: observed})
        assert kept["tool_calls"] == [{"service": "jira", "tool": "search_issues"}]
    else:
        with pytest.raises(outcome):
            live.accepted_answer(REF, **kwargs)


def test_another_persons_live_ask_is_not_found_before_mlflow_is_read():
    def never(**kw):
        raise AssertionError("MLflow read")

    with pytest.raises(live.LiveAskNotFound):
        live.accepted_answer(REF, principal="43", run_config_of=lambda run_id: {"mode": "interactive", "asked_by": "42"},
                             observation_of=lambda *a: _obs(), current=never)


# --- MX-1 gap 4: one key check, every creator (scope, benchmark, draft) --------------------------------------------


def test_gap4_a_benchmark_whose_key_a_draft_holds_is_refused_until_the_draft_lets_go(rig):
    draft = _draft(rig, name="Ops checks")  # its key: ops_checks
    assert rig.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER).status_code == 409
    rig.drafts.rows[draft["draft_id"]]["experiment_key"] = None
    assert rig.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER).status_code == 201


def test_gap4_a_scope_whose_key_a_draft_holds_is_refused_until_the_draft_lets_go(rig):
    """The scope-after-draft case: a draft's key is taken, so no scope may take it, whichever came first."""
    draft = _draft(rig, name="Ops checks")  # its key: ops_checks
    body = {"scope_id": "ops-checks", "definition": {"name": "ops", "domains": [],
                                                     "assets": [{"kind": "metric_view", "ref": "main.ops.mv"}]}}
    assert rig.post("/scopes", json=body, headers=ADMIN).status_code == 409
    rig.drafts.rows[draft["draft_id"]]["experiment_key"] = None
    assert rig.post("/scopes", json=body, headers=ADMIN).status_code == 201


def test_gap4_a_draft_whose_key_a_scope_holds_takes_the_suffixed_key(rig):
    _scope(rig)  # finance-revenue: its key finance_revenue
    draft = _draft(rig, name="Finance revenue")
    key = rig.drafts.rows[draft["draft_id"]]["experiment_key"]
    assert key.startswith("finance_revenue_") and key != "finance_revenue"


def test_gap4_a_draft_whose_key_a_benchmark_holds_takes_the_suffixed_key(rig):
    assert rig.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER).status_code == 201
    draft = _draft(rig, name="Ops checks")
    assert rig.drafts.rows[draft["draft_id"]]["experiment_key"].startswith("ops_checks_")


def _ops_scope(scope_id: str) -> dict:
    return {"scope_id": scope_id, "definition": {"name": "ops", "domains": [],
                                                 "assets": [{"kind": "metric_view", "ref": "main.ops.mv"}]}}


def test_gap4_a_refusal_names_the_scope_or_benchmark_or_draft_that_holds_the_key(rig):
    _scope(rig)  # finance-revenue, key finance_revenue
    refused = rig.post("/benchmarks", json={"name": "finance revenue"}, headers=MEMBER)
    assert refused.status_code == 409 and "scope finance-revenue already holds the key finance_revenue" in refused.text
    draft = _draft(rig, name="Ops checks")  # key ops_checks, held by a draft
    refused = rig.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER)
    assert refused.status_code == 409 and "a draft already holds the key ops_checks" in refused.text
    refused = rig.post("/scopes", json=_ops_scope("ops-checks"), headers=ADMIN)
    assert refused.status_code == 409 and "a draft already holds it" in refused.text
    rig.drafts.rows[draft["draft_id"]]["experiment_key"] = None
    assert rig.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER).status_code == 201


def test_gap4_a_scope_whose_key_another_scope_holds_is_refused_naming_it(rig):
    """Decision 2: "a-b" after "a_b" is refused, because the two would share one experiment."""
    _scope(rig, scope_id="a_b")
    refused = rig.post("/scopes", json=_ops_scope("a-b"), headers=ADMIN)
    assert refused.status_code == 409 and "scope a_b already holds it" in refused.text


def test_gap4_without_lakebase_configured_no_draft_exists_and_the_creators_keep_working(g1e, monkeypatch):
    """Decision 1: not configured means no drafts can exist (drafts never live in memory), so the check sees none."""
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER is in it, as the rig's
    monkeypatch.delenv("LAKEBASE_HOST", raising=False)
    monkeypatch.setattr(lakebase, "_pool", None)
    monkeypatch.setattr(lakebase, "_lakebase_available", False)
    monkeypatch.setattr(drafts, "held_keys", REAL_HELD_KEYS)
    assert asyncio.run(REAL_HELD_KEYS()) == set()
    assert g1e.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER).status_code == 201
    assert g1e.post("/scopes", json=_ops_scope("risk-checks"), headers=ADMIN).status_code == 201


def test_gap4_configured_but_not_connected_is_503_for_the_key_creators(g1e, monkeypatch):
    """Decision 1: Lakebase set but down: the one check can't see the drafts' keys, so creation refuses."""
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    monkeypatch.setenv("LAKEBASE_HOST", "lakebase.example")
    monkeypatch.setattr(lakebase, "_pool", None)
    monkeypatch.setattr(lakebase, "_lakebase_available", False)
    monkeypatch.setattr(drafts, "held_keys", REAL_HELD_KEYS)
    refused = g1e.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER)
    assert refused.status_code == 503 and "Drafts need Lakebase" in refused.text
    assert g1e.post("/scopes", json=_ops_scope("risk-checks"), headers=ADMIN).status_code == 503


def test_gap4_configured_and_failing_is_503_for_the_key_creators(g1e, monkeypatch):
    class _Failing:
        async def experiment_keys(self, except_draft):
            raise RuntimeError("the connection dropped")

    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    monkeypatch.setenv("LAKEBASE_HOST", "lakebase.example")
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: _Failing())
    monkeypatch.setattr(drafts, "held_keys", REAL_HELD_KEYS)
    assert g1e.post("/benchmarks", json={"name": "Ops checks"}, headers=MEMBER).status_code == 503
    assert g1e.post("/scopes", json=_ops_scope("risk-checks"), headers=ADMIN).status_code == 503
