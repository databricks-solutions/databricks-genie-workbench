"""AC-WI-M3G-25.5 (benchmark 1.13): the benchmark version records the verdict the scope had when it was generated.

The generate job copies the scope check's verdict and reason codes from the scopes row its resolve read
(``readiness_json``, scope 1.6) into ``GenerateSummary.scope_verdict``, the summary of the run that wrote the
version. Copied, never recomputed; a row with no check (resolved before scope 1.6) writes no ``scope_verdict``:
the keys before 1.13, plus 1.23's ``carried``. A check off its contract records nothing and never fails the run.
"""

from __future__ import annotations

import json

import pytest
from genie_one_eval.contracts.benchmark import (
    SCOPE_THIN_REASONS,
    SCOPE_VERDICTS,
    GenerateSummary,
)
from genie_one_eval.contracts.scope import NOT_PLANNABLE, THIN_REASONS, VERDICTS
from genie_one_eval.jobs import generate_entry as rg

from .test_wi_m3g_10_entry import (  # noqa: F401 - mlf is a fixture
    FakePhases,
    _main,
    _row,
    _store,
    mlf,
)

THIN = {"verdict": "thin", "refusal": None,
        "forecast": {"questions": 5, "held_out": 1, "certified": 0.0, "defined": 0.0, "inferred": 1.0, "strong": 0.0},
        "reasons": [{"code": "few_questions", "number": 5, "actions": []},
                    {"code": "assets_unread", "number": 1, "actions": [
                        {"action": "request_access", "owner_role": "source_owner", "asset_ref": "main.demo.hidden",
                         "grant": "GRANT BROWSE ON CATALOG `main` TO `<app-sp-application-id>`;"}]}],
        "thresholds": {"questions": 25, "held_out": 5, "strong_share": 0.6, "label": "Proposed"}}
PRE_1_13_KEYS = {"schema_version", "status", "planned", "qualified", "excluded_by_reason", "strength_split",
                 "holdout_count", "retired_count", "holdout_seed", "holdout_share"}


def _readiness(check) -> str:
    return json.dumps({"schema_version": 1, "scope_check": check})


class ScopeRowPhases(FakePhases):
    """FakePhases whose resolve also holds the scopes row, as GeneratePhases.resolve does."""

    def __init__(self, store, readiness_json, **kw):
        super().__init__(store, **kw)
        self.readiness_json = readiness_json

    def resolve(self, run):
        run.scope_row = {"readiness_json": self.readiness_json}
        return super().resolve(run)


def _summary_json(readiness_json) -> dict:
    _, store = _store()
    assert _main(store, ScopeRowPhases(store, readiness_json)) == 0
    return json.loads(_row(store)["summary_json"])


def test_wi_m3g_25_the_benchmark_versions_summary_records_the_scopes_verdict(mlf):  # noqa: F811
    summary = _summary_json(_readiness(THIN))
    assert summary["scope_verdict"] == {"verdict": "thin", "reasons": ["few_questions", "assets_unread"]}
    assert GenerateSummary.model_validate(summary).scope_verdict.verdict == "thin"
    assert "main.demo" not in json.dumps(summary)  # codes only: no asset, grant or number is copied


@pytest.mark.parametrize("verdict, reasons", [("adequate", []), ("not_plannable", [])])
def test_wi_m3g_25_each_verdict_is_recorded_as_the_scope_had_it(mlf, verdict, reasons):  # noqa: F811
    check = {**THIN, "verdict": verdict, "reasons": [],
             "refusal": NOT_PLANNABLE[0] if verdict == "not_plannable" else None}
    assert _summary_json(_readiness(check))["scope_verdict"] == {"verdict": verdict, "reasons": reasons}


@pytest.mark.parametrize("readiness_json", [None, _readiness(None), json.dumps({"schema_version": 1})])
def test_wi_m3g_25_a_scope_with_no_check_writes_the_summary_as_before(mlf, readiness_json):  # noqa: F811
    assert set(_summary_json(readiness_json)) == PRE_1_13_KEYS | {"carried"}  # benchmark 1.23


@pytest.mark.parametrize("check", [{**THIN, "verdict": "great"}, {**THIN, "reasons": [{"code": "new_reason"}]},
                                  {**THIN, "reasons": "few_questions"}, "thin"])
def test_wi_m3g_25_a_check_off_its_contract_records_nothing_and_the_run_succeeds(mlf, check):  # noqa: F811
    _, store = _store()
    assert _main(store, ScopeRowPhases(store, _readiness(check))) == 0
    assert _row(store)["status"] == "succeeded"
    assert "scope_verdict" not in json.loads(_row(store)["summary_json"])


def test_wi_m3g_25_a_run_with_no_scopes_row_records_nothing():
    assert rg._scope_verdict(None) is None and rg._scope_verdict({}) is None
    assert rg._scope_verdict({"readiness_json": "not json"}) is None


def test_wi_m3g_25_the_benchmark_contracts_lists_are_the_scope_checks():
    assert (SCOPE_VERDICTS, SCOPE_THIN_REASONS) == (VERDICTS, THIN_REASONS)
