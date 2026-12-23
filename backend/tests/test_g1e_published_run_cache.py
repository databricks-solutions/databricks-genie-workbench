"""A published run's scorecard is kept while its run row stands (genie_one_eval_cache, finished runs): a repeat read is
the run row's one statement; any change to the run row reads again; a run that isn't published and a scorecard not
read from the publication are never kept; every read gets its own copy. The report is never kept: each read checks
its file against the committed digest. Synthetic data only."""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_settings import EvalSettings

SETTINGS = EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=None, warehouse_id="w")
RUN = "00000000-0000-4000-8000-000000000001"


class Model:
    """A Scorecard / RunReport stand-in: the fields the cache reads, and a deep model_copy."""

    def __init__(self, **fields):
        self.__dict__.update(fields)

    def model_copy(self, deep=False):
        return Model(**dict(self.__dict__))

    def __eq__(self, other):
        return isinstance(other, Model) and self.__dict__ == other.__dict__


@pytest.fixture
def run(monkeypatch):
    read_cache.clear_all()
    state = {"row": {"run_id": RUN, "status": "succeeded", "publication_id": "pub-1",
                     "finished_at": "2026-12-22T10:00:00Z", "publication_required_version": 2,
                     "publication_meta_json": '{"publication_status": "committed"}'},
             "source": "published", "ready": True, "computed": []}

    monkeypatch.setattr(results.store, "run_row", lambda settings, run_id: dict(state["row"]) if state["row"] else None)

    def scorecard(settings, run_id):
        state["computed"].append("scorecard")
        if state["row"] is None:
            return None  # as results.scorecard answers an unknown run
        return Model(run_id=run_id, ready=state["ready"], publication=Model(source=state["source"]),
                     n=len(state["computed"]))

    monkeypatch.setattr(results, "scorecard", scorecard)
    yield state
    read_cache.clear_all()


def test_a_published_runs_scorecard_is_read_once(run):
    first = results.published_scorecard(SETTINGS, RUN)
    assert results.published_scorecard(SETTINGS, RUN) == first
    assert run["computed"] == ["scorecard"]


def test_every_read_gets_its_own_copy(run):
    one = results.published_scorecard(SETTINGS, RUN)
    one.ready = False
    assert results.published_scorecard(SETTINGS, RUN).ready is True


def test_the_router_serves_the_kept_scorecard_and_reads_the_report_each_time():
    import inspect

    from backend.routers import genie_one_eval as router

    assert "results.published_scorecard" in inspect.getsource(router.get_run_scorecard)
    assert "results.run_report" in inspect.getsource(router.get_run_report)


@pytest.mark.parametrize("field,value", [
    ("publication_id", "pub-2"),  # re-published with other results
    ("finished_at", "2026-12-22T11:00:00Z"),  # a repaired job finished it again
    ("status", "partial"),
    ("publication_required_version", 3),  # a marker the integrity check refuses
    ("publication_meta_json", '{"publication_status": "failed"}'),
    ("cost_json", '{"usd": 1}'),  # any other field of the row
])
def test_a_changed_run_row_reads_again(run, field, value):
    results.published_scorecard(SETTINGS, RUN)
    run["row"][field] = value
    results.published_scorecard(SETTINGS, RUN)
    assert run["computed"] == ["scorecard", "scorecard"]


@pytest.mark.parametrize("row", [
    {"status": "running", "publication_id": None},
    {"status": "succeeded", "publication_id": None},  # finished before publications
    {"status": "succeeded", "publication_id": "  "},
    {"status": "failed", "publication_id": "pub-1"},
])
def test_a_run_that_isnt_published_is_never_kept(run, row):
    run["row"].update(row)
    results.published_scorecard(SETTINGS, RUN)
    results.published_scorecard(SETTINGS, RUN)
    assert run["computed"] == ["scorecard", "scorecard"]


@pytest.mark.parametrize("source,ready", [("unavailable", False), ("legacy", True), ("published", False)])
def test_a_scorecard_not_read_from_the_publication_is_never_kept(run, source, ready):
    run["source"], run["ready"] = source, ready
    results.published_scorecard(SETTINGS, RUN)
    results.published_scorecard(SETTINGS, RUN)
    assert run["computed"] == ["scorecard", "scorecard"]


def test_an_unknown_run_is_none_and_kept_nowhere(run):
    run["row"] = None
    assert results.published_scorecard(SETTINGS, RUN) is None


def test_clear_all_empties_the_finished_runs(run):
    results.published_scorecard(SETTINGS, RUN)
    read_cache.clear_all()
    results.published_scorecard(SETTINGS, RUN)
    assert run["computed"] == ["scorecard", "scorecard"]
