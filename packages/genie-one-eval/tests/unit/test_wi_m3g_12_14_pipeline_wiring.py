"""F-088 to F-090 (WI-M3G-12 to 14): the run's own wiring of the checks and judges grade_question binds.

The rubric judge's prompt is a runner prompt (resolved before any call, mlflow_conventions 1.23), and grading reads
certification tags through one reader scoped to the run's cited assets (one read per grade run, WI-M3G-12 tag
scope): without it source_certified and deprecated_cited would be certification_unknown on every run.
"""

from __future__ import annotations

from genie_one_eval import pipeline
from genie_one_eval.pipeline import RUNNER_PROMPTS
from genie_one_eval.scorers.context import TableTagReader
from genie_one_eval.scorers.rubric import RUBRIC_JUDGE

from . import test_wi_m1_review_r1 as r1
from .test_wi_m1_review_r1 import _reference_recovers_after_ask


def test_wi_m3g_13_the_rubric_judges_prompt_is_a_runner_prompt():
    assert RUBRIC_JUDGE in RUNNER_PROMPTS


def test_wi_m3g_12_the_run_reads_certification_tags_through_one_reader_scoped_to_its_cited_assets():
    from genie_one_eval.pipeline import services_from_workspace

    from .test_s005_wiring import _config, _workspace

    s = services_from_workspace(_workspace(), _config())
    assert s.tags is not None  # grade's factory: one reader per grade run, over the run's cited assets
    reader = s.tags(["main.finance.mv_revenue"])
    assert isinstance(reader, TableTagReader) and reader.executor is s.store.executor


def test_wi_m3g_12_grading_hands_the_runs_tag_reader_to_the_checks(monkeypatch):
    seen: list = []
    real = pipeline.SlotContext

    def capture(**kw):
        seen.append(kw.get("tags"))
        return real(**kw)

    monkeypatch.setattr(pipeline, "SlotContext", capture)
    reader = TableTagReader(None, [])
    built = r1.build_services
    made: list = []  # the factory grade calls: once per grade run, with the run's cited assets

    def factory(assets):
        made.append(list(assets))
        return reader

    def with_tags(*a, **kw):
        services = built(*a, **kw)
        services.tags = factory
        return services

    monkeypatch.setattr(r1, "build_services", with_tags)
    _reference_recovers_after_ask(1, lambda i: f"{i}.23")
    assert seen and all(t is reader for t in seen)
    assert len(made) == 1
