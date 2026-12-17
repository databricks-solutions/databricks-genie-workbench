"""Prepare's run-start contamination check.

Prepare reads each asset's current context as qualify reads it at generate time (leaks_context), and records every
question found in one: runs.config_json.contaminated, {question_id, asset_ref}. A contaminated question is still asked.
A re-run keeps the recorded value (CONTEXT_KEYS) and never recomputes it. The asset of a question is its benchmark
item's golden route (benchmark_items.golden_route_json): an MLflow-pinned question carries no golden route itself.
"""

import json

import pytest

from genie_one_eval import run_keys
from genie_one_eval.contracts.question_set import Question, load_question_set

from ._run_config import run_config
from genie_one_eval.errors import PreflightError
from genie_one_eval.pipeline import run_phase
from genie_one_eval.store.ddl import GENERATE_RUNS

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _question_set, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import FOLDER, fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3g_11_benchmark_prepare import (BENCH, DEMO_CONTEXTS, ITEMS, _generate_run, _item, _run_row, _seed,
                                               _stored)

Q13 = ITEMS[0]  # the item that asks the demo set's q13
TABLE = "main.sales.orders"
OTHER = "main.sales.returns"


def _question(qid, text):
    return Question(id=qid, question=text)


class _Metadata:
    """The app service principal's metadata reader: a table's context text, and a hand-off agent's title and
    description as generate's gate reads them (scorers/context.py). The demo items' own assets read as their
    DEMO_CONTEXTS, which hold no question, unless ``texts`` says otherwise; any other asset reads as None; ``raises``
    makes every read fail."""

    def __init__(self, texts, agents=None, raises=None):
        self.texts, self.agents, self.raises = {**DEMO_CONTEXTS, **texts}, agents or {}, raises
        self.read, self.agent_read = [], []

    def context_text(self, full_name):
        self.read.append(full_name)
        if self.raises is not None:
            raise self.raises
        return self.texts.get(full_name)

    def agent_context_text(self, agent_id):
        self.agent_read.append(agent_id)
        if self.raises is not None:
            raise self.raises
        return self.agents.get(agent_id)


def _run_with_agent_golden(w, item_id, agent):
    """A benchmark run whose item ``item_id`` routes through the hand-off agent ``agent`` (a routing item); the others
    keep their demo routes."""
    config = run_config(question_set_ref=BENCH, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)
    s = _start(w, config=config)
    _stored(w, s, [_item(i, key_strength="routing", agent=agent) if i == item_id else _item(i) for i in ITEMS])
    s.store.insert_new(GENERATE_RUNS, [_generate_run()])
    return s, config


def _golden(item_id, *refs):
    """A benchmark_items row whose golden route reads these assets (its demo SQL kept)."""
    return _item(item_id, assets=refs)


def test_wi_m3g_30_4_a_question_found_in_its_assets_context_is_recorded_with_the_asset_ref():
    q = _question("q13", "How many orders shipped last week?")
    contexts = {TABLE: "Orders table. How many orders shipped last week? is answered here."}

    got = run_keys.contaminated([q], {"q13": (TABLE,)}, contexts)

    assert got == [{"question_id": "q13", "asset_ref": TABLE}]


def test_wi_m3g_30_4_a_question_not_in_its_assets_context_is_not_recorded():
    q = _question("q13", "How many orders shipped last week?")

    assert run_keys.contaminated([q], {"q13": (TABLE,)}, {TABLE: "Orders table, one row per order."}) == []


def test_wi_m3g_30_4_a_question_with_no_text_to_check_stops_the_check_and_is_never_read_as_clean():
    q = _question("q13", " ?! ")

    with pytest.raises(PreflightError, match=r"^benchmark_items context_unreadable$"):  # uc 1.32, named
        run_keys.contaminated([q], {"q13": (TABLE,)}, {TABLE: "anything"})


def test_wi_m3g_30_4_an_asset_whose_context_cannot_be_read_is_refused_by_name_before_any_ask(fake_mlflow):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run_with_golden(w, {Q13: (TABLE,)})
    s.metadata = _Metadata({})  # the table's context is unknown: the read returns None for it

    with pytest.raises(PreflightError, match=r"^benchmark_items context_unreadable$"):
        run_phase("prepare", RUN_1, config, s)

    row = _run_row(w)
    assert row["status"] == "failed"
    assert row["error"] == "prepare: benchmark_items context_unreadable"
    assert w.engine.table("questions").rows == []  # nothing asked
    assert w.engine.table("observations").rows == []


def test_wi_m3g_30_4_a_context_read_that_raises_is_refused_by_name_never_read_as_clean(fake_mlflow):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run_with_golden(w, {Q13: (TABLE,)})
    s.metadata = _Metadata({}, raises=PermissionError("no BROWSE on main.sales.orders"))

    with pytest.raises(PreflightError, match=r"^benchmark_items context_unreadable$"):
        run_phase("prepare", RUN_1, config, s)

    row = _run_row(w)
    assert row["error"] == "prepare: benchmark_items context_unreadable"
    assert w.engine.table("questions").rows == []


AGENT = "7d8e9f0a-1b2c-4d3e-8f4a-5b6c7d8e9f0a"


def test_wi_m3g_30_4_a_hand_off_agents_context_is_checked_like_generates_gate(fake_mlflow):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    text = {q.id: q.question for q in load_question_set(_question_set()).question_set.questions}
    s, config = _run_with_agent_golden(w, Q13, AGENT)
    s.metadata = _Metadata({}, agents={AGENT: f"Sales agent\nAnswers. {text['q13']}"})

    run_phase("prepare", RUN_1, config, s)

    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert json.loads(row["config_json"]).get("contaminated") == [{"question_id": Q13, "asset_ref": AGENT}]
    assert AGENT in s.metadata.agent_read


def test_wi_m3g_30_4_an_unreadable_hand_off_agent_stops_prepare_by_name(fake_mlflow):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run_with_agent_golden(w, Q13, AGENT)
    s.metadata = _Metadata({}, agents={})  # the agent's context is unknown

    with pytest.raises(PreflightError, match=r"^benchmark_items context_unreadable$"):
        run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["error"] == "prepare: benchmark_items context_unreadable"


def test_wi_m3g_30_4_prepare_records_a_question_in_its_asset_context_and_still_asks_it(fake_mlflow):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    text = {q.id: q.question for q in load_question_set(_question_set()).question_set.questions}
    s, config = _run_with_golden(w, {Q13: (TABLE,)})
    s.metadata = _Metadata({TABLE: f"Notes. {text['q13']} Answered in the table."})

    run_phase("prepare", RUN_1, config, s)

    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert json.loads(row["config_json"]).get("contaminated") == [{"question_id": Q13, "asset_ref": TABLE}]
    assert Q13 in {r["question_id"] for r in w.engine.table("questions").rows}  # asked as usual


def test_wi_m3g_30_4_a_rerun_keeps_the_recorded_contamination_and_never_recomputes_it(fake_mlflow):
    f = fake_mlflow()
    _seed(f, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    text = {q.id: q.question for q in load_question_set(_question_set()).question_set.questions}
    s, config = _run_with_golden(w, {Q13: (TABLE,)})
    s.metadata = _Metadata({TABLE: f"Notes. {text['q13']}"})
    run_phase("prepare", RUN_1, config, s)
    recorded = json.loads(_run_row(w)["config_json"]).get("contaminated")
    assert recorded == [{"question_id": Q13, "asset_ref": TABLE}]

    s.metadata = _Metadata({TABLE: "the context no longer holds the question", OTHER: "x"})
    run_phase("prepare", RUN_1, config, s)

    row = _run_row(w)
    assert row["status"] != "failed", row.get("error")
    assert json.loads(row["config_json"]).get("contaminated") == recorded
    assert s.metadata.read == []  # a re-run reads no context: the record is kept, not recomputed


def _run_with_golden(w, routes):
    """A benchmark run whose items' golden routes read these assets ({item_id: assets}); the others keep their demo
    routes."""
    config = run_config(question_set_ref=BENCH, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER)
    s = _start(w, config=config)
    _stored(w, s, [_golden(i, *routes[i]) if i in routes else _item(i) for i in ITEMS])
    s.store.insert_new(GENERATE_RUNS, [_generate_run()])
    return s, config
