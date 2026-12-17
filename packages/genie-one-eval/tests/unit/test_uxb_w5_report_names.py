"""W5 (the lead's sandbox walk): the report's names say what each figure is.

The Report tab's lead line is a benchmark run's headline, "N of M Certified or Defined right" (the Summary's words), and
the body's Measures table counts every question asked. Both were named "Answer accuracy" with nothing telling them apart.
On a benchmark run the body's row now says what it counts in the Summary's own words (its Answer quality note: "every
question asked, held-out ones included"); a curated run's row, whose figure is its headline, is unchanged. The body names
the scope by its name where the run's scope has one, else its key, labelled. Synthetic rows only.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import genie_one_eval.pipeline as pipeline
from genie_one_eval.report import markdown
from genie_one_eval.rules.answer import answer_check

RUN = "00000000-0000-4000-8000-0000000000e5"
QS = ["q-1", "q-2", "q-3"]
SCORES = [{"run_id": RUN, "question_id": q, "repeat": 0, "check_id": "rows_match", "outcome": o, "grader_kind": "exact",
           "reason": None} for q, o in (("q-1", "pass"), ("q-2", "fail"), ("q-3", "pass"))]
COST = {"schema_version": 1, "genie_calls": 3, "warehouse_statements": 9, "grader_calls": {},
        "actual": {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None}}


class Obs:
    status = "completed"


def render(run: dict, scope_name: str | None = None) -> str:
    return markdown.render(run={"run_id": RUN, "config_json": json.dumps({}), **run}, questions=QS, repeats=1,
                           observations=[Obs()] * len(QS), scores=SCORES, diagnoses=[], recommendations=[], cost=COST,
                           answer_checks={q: answer_check({"reference_sql": "SELECT 1"}) for q in QS},
                           judge_trusted=True, scope_name=scope_name)


def test_w5_a_benchmark_run_s_measure_row_says_it_counts_every_question_asked():
    text = render({"scope": "sbx_synthetic", "scope_id": "sbx_synthetic", "benchmark_version": 2})
    assert "| Answer accuracy, every question asked (held-out ones included) | 67% | 3 of 3 evaluable |" in text
    assert "| Answer accuracy | " not in text


def test_w5_a_curated_run_s_measure_row_is_its_headline_and_keeps_its_name():
    text = render({"scope": "synthetic"})
    assert "| Answer accuracy | 67% | 3 of 3 evaluable |" in text


def test_w5_the_body_names_the_scope_by_its_name_where_the_report_has_it():
    text = render({"scope": "sbx_synthetic", "scope_id": "sbx_synthetic", "benchmark_version": 2},
                  scope_name="Synthetic sales")
    assert "Scope Synthetic sales, 3 questions, 1 repeats each." in text
    assert "sbx_synthetic" not in text.split("\n## ")[0]


def test_w5_without_a_name_the_scope_key_is_labelled_as_its_key():
    text = render({"scope": "sbx_synthetic"})
    assert "Scope key `sbx_synthetic`, 3 questions, 1 repeats each." in text


def test_w5_a_name_the_leak_scan_would_refuse_falls_back_to_the_key_and_the_report_still_writes():
    text = render({"scope": "sbx_synthetic"}, scope_name="Ask someone@corp.example")
    assert "Scope key `sbx_synthetic`" in text


def test_w5_publish_reads_the_scope_s_name_from_the_run_s_scope_version():
    rows = {"scopes": [{"scope_id": "sbx_synthetic", "version": 3, "resolved_assets_json": "null",
                        "definition_json": json.dumps({"name": "Synthetic sales"})}]}
    store = SimpleNamespace(get_run=lambda run_id: {"scope_id": "sbx_synthetic", "scope_version": 3},
                            select=lambda table, **where: rows[table.name])
    assert pipeline._scope_name(RUN, SimpleNamespace(store=store)) == "Synthetic sales"
    curated = SimpleNamespace(get_run=lambda run_id: {"scope": "synthetic"}, select=lambda table, **where: [])
    assert pipeline._scope_name(RUN, SimpleNamespace(store=curated)) is None
