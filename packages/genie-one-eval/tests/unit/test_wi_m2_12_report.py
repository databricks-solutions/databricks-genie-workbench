"""The run's Markdown report and its cost.

Synthetic rows only. The report's renderer and the cost are pure over rows; publish writes both
(the end-to-end tests run the four phases on the fake workspace).
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import genie_one_eval.pipeline as pipeline
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.recommendation import (
    DraftOutcome,
    Evidence,
    ExpectedEffect,
    Prerequisites,
    Recommendation,
    recommendation_id,
)
from genie_one_eval.report import cost as costs
from genie_one_eval.report import markdown
from genie_one_eval.rules.answer import answer_check
from genie_one_eval.store.sql import SqlError, SqlResult

RUN = "00000000-0000-4000-8000-0000000000d4"
QS = ["q-1", "q-2", "q-3", "q-4"]


def score(qid, check, outcome, repeat=0, kind="exact", reason=None):
    return {"run_id": RUN, "question_id": qid, "repeat": repeat, "check_id": check, "outcome": outcome,
            "grader_kind": kind, "reason": reason}


def diag(qid, category="missing_context", asset="table:main.synthetic.orders", owner="curator", reason=None):
    return Diagnosis(run_id=RUN, question_id=qid, step=2, category=category, owner_role=owner, asset_ref=asset,
                     reason=reason or f"The needed definition for {qid} is missing from context.", confidence="exact",
                     provisional=True, inconsistent=False, secondary=[])


def rec(qids, confidence="Likely", owner_role="curator", owner_ref="finance-curators", drafted=False):
    return Recommendation(
        recommendation_id=recommendation_id(RUN, "page", "table:main.synthetic.orders", "missing_context"), run_id=RUN,
        category="missing_context", lever="page", action="create_page", target_ref="table:main.synthetic.orders",
        owner_role=owner_role, owner_ref=owner_ref, proposed_content="# Definition needed\n",
        evidence=Evidence(category="missing_context", step=2, question_ids=qids, items=[],
                          draft=DraftOutcome(status="drafted" if drafted else "template", reason="drafted" if drafted
                                             else "no_llm_endpoint", prompt="draft_text@1" if drafted else None)),
        expected_effect=ExpectedEffect(question_ids=qids), reach="asset", prerequisites=Prerequisites(items=[]),
        confidence=confidence, verification_status="pending")


class Obs:
    def __init__(self, status="completed"):
        self.status = status


SCORES = [
    score("q-1", "rows_match", "pass"), score("q-2", "rows_match", "fail"), score("q-3", "rows_match", "pass"),
    score("q-1", "citation_match", "pass"), score("q-2", "citation_match", "fail"),
    score("q-1", "consistency", "pass"),
    score("q-4", "correctness", "uncalibrated", kind="ai"),
    score("q-2", "context_sufficiency", "fail", kind="ai"),
    score("q-1", "earlier_conversation", "fail", repeat=1), score("q-1", "earlier_conversation", "pass", repeat=2),
    score("q-2", "earlier_conversation", "fail", repeat=1),
]
COST = {"schema_version": 1, "genie_calls": 8, "warehouse_statements": 42, "grader_calls": {"ai": 2},
        "actual": {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None}}
HISTORY = {"status": "cleared", "reason": None, "deleted": 7, "kept_recent": 0, "guard_at": "2026-11-04T00:00:00Z",
           "principal": "11111111-2222-3333-4444-555555555555", "blocking_run_ids": []}


def report(scores=SCORES, diagnoses=None, recommendations=None, observations=None, cost=COST, history=HISTORY, repeats=2,
           expect_leak=False, retest=None):
    """The rendered report. An exception out of the renderer is a failed check, never an error of the
    test (the report of a valid run must always render), unless the test expects the leak scan to refuse."""
    diagnoses = [diag("q-2")] if diagnoses is None else diagnoses
    recommendations = [rec(["q-2"])] if recommendations is None else recommendations
    config = {"preflight": {"genie_one_history": history}} if history is not None else {}
    if retest is not None:
        config["retest"] = retest
    try:
        # This file's questions are reference-SQL questions, so each answer check uses the rows_match rule.
        checks = {q: answer_check({"reference_sql": "SELECT 1"}) for q in QS}
        return markdown.render(run={"run_id": RUN, "scope": "synthetic", "config_json": json.dumps(config)}, questions=QS,
                               repeats=repeats, observations=observations or [Obs()] * (len(QS) * repeats), scores=scores,
                               diagnoses=diagnoses, recommendations=recommendations, cost=cost, answer_checks=checks,
                               judge_trusted=False)
    except markdown.ReportLeak:
        if expect_leak:
            raise
        raise AssertionError("the report would hold an email, URL, host or token: render refused it") from None
    except Exception as exc:  # noqa: BLE001
        raise AssertionError(f"the report didn't render: {type(exc).__name__}") from None


# Measures, misses by layer, and failing questions


def test_wi_m2_12_the_report_has_the_6_measures_with_n_of_n_evaluable():
    text = report()
    rows = [line for line in text.splitlines() if line.startswith("| ") and not line.startswith("| Measure")
            and "Layer" not in line and "---" not in line and "/" not in line.split("|")[1]]
    labels = [r.split("|")[1].strip() for r in rows][:6]
    assert labels == ["Answer accuracy", "Source quality", "Consistency", "Conversation quality", "Fix confidence",
                      "Context readiness"]
    assert "| Answer accuracy | 67% | 3 of 4 evaluable |" in text
    assert "| Source quality | 50% | 2 of 4 evaluable |" in text
    assert "| Conversation quality | not run | not run |" in text and "| Context readiness | not run | not run |" in text
    assert "| Fix confidence | 100% | 1 of 1 evaluable |" in text


def test_wi_m2_12_misses_by_layer_and_each_failing_question_with_reason_owner_and_label():
    text = report(diagnoses=[diag("q-2"), diag("q-3", "vague_context", owner="source_owner")],
                  recommendations=[rec(["q-2"]), rec(["q-3"], "Possible", "source_owner", "data-owners")])
    assert "| context / comments | 2 |" in text
    assert "- `q-2`: The needed definition for q-2 is missing from context. Owner: curator (finance-curators). Recommendation: Likely." in text
    assert "Owner: source owner (data-owners). Recommendation: Possible." in text


def test_wi_m2_12_a_miss_with_no_recommendation_and_a_failure_with_no_diagnosis_are_said():
    text = report(diagnoses=[diag("q-2")], recommendations=[])
    assert "Recommendation: no recommendation." in text
    no_diag = report(diagnoses=[], recommendations=[])
    assert "- `q-2`: failed; no rule placed it" in no_diag


def test_judge1_the_report_says_nothing_of_calibration():
    # JUDGE-1: an AI verdict counts like any check's, so the report lists no
    # uncalibrated results and says nothing of calibration; an older run's uncalibrated row isn't listed either.
    text = report()
    assert "uncalibrated" not in text.lower() and "calibrat" not in text.lower()
    assert "percentage" not in text.lower()


def test_wi_m2_12_a_measure_with_0_evaluable_shows_no_evaluable_questions_and_no_percentage():
    text = report(scores=[score("q-1", "correctness", "uncalibrated", kind="ai")], diagnoses=[], recommendations=[])
    assert "| Answer accuracy | No evaluable questions | 0 of 4 evaluable |" in text
    assert "| Fix confidence | No evaluable questions | 0 of 0 evaluable |" in text
    measures = text.split("## Measures")[1].split("## Misses")[0]
    assert not re.search(r"\d+%", measures)


def test_wi_m2_12_fix_confidence_is_the_share_of_misses_a_likely_recommendation_lists():
    diagnoses = [diag("q-2"), diag("q-3")]
    text = report(diagnoses=diagnoses, recommendations=[rec(["q-2"], "Likely"), rec(["q-3"], "Possible")])
    assert "| Fix confidence | 50% | 2 of 2 evaluable |" in text  # every miss is evaluable; 1 of them has a Likely fix


def test_wi_m2_12_label_coverage_changes_without_any_retest():
    for label, coverage in [("Possible", "0%"), ("Likely", "100%")]:
        suggestion = rec(["q-2"], label)
        assert suggestion.verification_status == "pending"
        text = report(recommendations=[suggestion])
        assert f"| Fix confidence | {coverage} | 1 of 1 evaluable |" in text
        assert ("Fix confidence: the share of diagnosed questions with a Likely suggestion, "
                "not the probability that a fix will work.") in text
        assert "Answer impact:" not in text


def test_wi_m2_12_retest_reports_this_run_not_causality_or_held_out_improvement():
    from .test_wi_ux2_19_verify import _record

    record = _record()
    text = report(retest=record)
    assert "Answer impact: this retest covers selected questions, not the full benchmark." in text
    assert "Better answers don't prove a particular change worked." in text
    assert "Held-out results show this run only, not improvement." in text
    assert "Open Report in the app for the comparisons you can view." in text
    assert record["fixes"][0]["before_run_id"] not in text and record["recommendation_ids"][0] not in text
    assert text.split("## Measures")[1] == report().split("## Measures")[1]


# Partial runs and provisional status


def test_wi_m2_12_a_partial_run_says_how_many_repeats_errored_and_every_report_says_provisional():
    observations = [Obs("error")] * 3 + [Obs()] * 5
    text = report(observations=observations)
    assert "3 of 8 repeats errored. Measures use the rest." in text and markdown.PROVISIONAL in text
    assert "repeats errored" not in report() and markdown.PROVISIONAL in report()


def test_wi_m2_12_a_repeat_never_asked_counts_as_errored():
    text = report(observations=[Obs()] * 6)
    assert "2 of 8 repeats errored. Measures use the rest." in text


# History and earlier conversations


@pytest.mark.parametrize("history, line", [
    (HISTORY, "History: cleared, 7 earlier conversations deleted."),
    ({"status": "skipped", "reason": "opted_out"}, "History: not cleared, opted out (`clear_history` false)."),
    ({"status": "not_cleared", "reason": "forbidden"}, "History: not cleared, reason `forbidden`."),
    (None, "History: no history record for this run."),
    ({"status": "weird"}, "History: the run's history record isn't in a known form."),
], ids=["cleared", "opted_out", "not_cleared", "none", "unknown"])
def test_wi_m2_12_the_report_states_the_history_record(history, line):
    assert line in report(history=history)


def test_wi_m2_12_the_report_counts_answers_citing_an_earlier_conversation():
    assert "Answers citing an earlier conversation: 2." in report()  # q-1 repeat 1 and q-2 repeat 1


# --- AC-WI-M2-12.5: nothing that identifies a workspace or a person ----------------------------------


def test_wi_m2_12_the_report_holds_no_host_token_or_email():
    text = report(recommendations=[rec(["q-2"], owner_ref="ana@example.com")])
    assert "ana@example.com" not in text and "Owner: curator." in text
    for pattern in markdown._LEAKS:
        assert not pattern[1].search(text)


@pytest.mark.parametrize("leak", ["ana@example.com", "https://dbc-1.cloud.databricks.com/x",
                                  "dbc-1.cloud.databricks.com", "dapi0123456789abcdef0123"],
                         ids=["email", "url", "host", "token"])
def test_wi_m2_12_a_report_that_would_leak_is_never_written(leak):
    """A diagnosis reason is engine text; if one ever carried one of these, the scan refuses the report."""
    with pytest.raises(markdown.ReportLeak):
        report(diagnoses=[diag("q-2", reason=f"See {leak} for the cause.")], expect_leak=True)


def test_wi_m2_12_the_admin_fallback_is_shown_as_its_role():
    text = report(recommendations=[rec(["q-2"], owner_role="platform_admin", owner_ref="platform_admin:no_owner_visible")])
    assert "Owner: platform admin." in text


# --- AC-WI-M2-12.3: the cost ---------------------------------------------------------------------------


PRINCIPAL = "11111111-2222-3333-4444-555555555555"
OTHER_PRINCIPAL = "99999999-2222-3333-4444-555555555555"
T10 = datetime(2026, 11, 4, 10, 20, tzinfo=timezone.utc)  # the run starts in the 10:00 hour
T11 = datetime(2026, 11, 4, 11, 40, tzinfo=timezone.utc)  # and finishes in the 11:00 hour
H10, H11, H12 = (datetime(2026, 11, 4, h, tzinfo=timezone.utc) for h in (10, 11, 12))


class Billing:
    """``SqlBilling``'s stand-in: job rows, and Genie rows by (run_as, start time)."""

    def __init__(self, rows=(), raises=None, genie=(), genie_raises=None):
        self.rows, self.raises, self.calls = list(rows), raises, []
        self.genie, self.genie_raises, self.genie_calls = list(genie), genie_raises, []

    def usage(self, job_run_id):
        self.calls.append(job_run_id)
        if self.raises is not None:
            raise self.raises
        return self.rows

    def genie_usage(self, run_as, window_start, window_end):
        self.genie_calls.append((run_as, window_start, window_end))
        if self.genie_raises is not None:
            raise self.genie_raises
        return [{k: v for k, v in r.items() if k != "run_as"} for r in self.genie
                if r["run_as"] == run_as and window_start <= r["usage_start_time"] < window_end]


def genie_row(at, dbus="0.5", price="0.07", run_as=PRINCIPAL):
    return {"run_as": run_as, "usage_start_time": at, "dbus": dbus, "unit_price": price}


def eval_run(principal=PRINCIPAL, run_id=RUN, started=T10, finished=None, window=(T10, T11), cost=None, **kw):
    """A runs row as the engine reads it: ``window`` is its recorded asking window, the
    hours its Genie usage is read for; ``cost`` overrides parts of its ``cost_json``."""
    config = {"eval_principal": principal} if principal else {}
    asking = {"started_at": window[0].isoformat(), "ended_at": window[1].isoformat()} if window else None
    cost_json = {**COST, **({"asking_window": asking} if asking else {}), **(cost or {})}
    return {"run_id": run_id, "job_run_id": 77, "started_at": started, "finished_at": finished,
            "config_json": json.dumps(config), "cost_json": json.dumps(cost_json), **kw}


def genie(run=None, *, billing=None, asked=(T10, T11), others=(), now=T11):
    return costs.genie_cost(run or eval_run(), asked_at=list(asked), other_runs=lambda: list(others), billing=billing,
                            now=now)


def test_wi_m2_12_cost_adds_publishs_counts_to_the_kept_ones_and_never_reads_scores():
    """The statements and model calls are the counted ones, kept and added; no score row
    is read for them (the old count made 3 ai calls of 2 verdicts and their summary)."""
    run = eval_run(cost={"warehouse_statements": 31, "grader_calls": {"ai": 2}})
    billing = Billing([{"dbus": "1.5", "unit_price": "0.07"}], genie=[genie_row(H10 + timedelta(minutes=5)), genie_row(H11)])
    cost = costs.run_cost(run=run, questions=4, repeats=2, calls={"ai": 1, "draft": 1}, statements=lambda: 4,
                          billing=billing, finished_at=T11, asked_at=[T10, T11], other_runs=lambda: [])
    assert cost["genie_calls"] == 8 and cost["warehouse_statements"] == 35
    assert cost["grader_calls"] == {"ai": 3, "draft": 1}
    assert cost["components"] == {
        "job_compute": {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None},
        "genie": {"status": "joined", "reason": None, "dbus": 1.0, "list_cost_usd": 0.07},
        "warehouse": {"status": "not_evaluable", "reason": "not_attributable", "dbus": None, "list_cost_usd": None},
        "graders": {"status": "not_evaluable", "reason": "not_attributable", "dbus": None, "list_cost_usd": None}}
    assert cost["actual"] == {"status": "pending", "reason": "job_compute:billing_not_landed", "dbus": None,
                              "list_cost_usd": None}
    assert set(cost) == {"schema_version", "genie_calls", "warehouse_statements", "grader_calls", "actual", "components",
                         "asking_window"}
    assert cost["asking_window"] == json.loads(run["cost_json"])["asking_window"]  # carried, never recomputed


def test_wi_m2_12_the_statements_are_taken_after_every_read():
    order = []

    class Read(Billing):
        def usage(self, job_run_id):
            order.append("billing")
            return []

        def genie_usage(self, run_as, window_start, window_end):
            order.append("genie")
            return []

    costs.run_cost(run=eval_run(), questions=1, repeats=1, calls={}, billing=Read(), finished_at=T11, asked_at=[],
                   other_runs=lambda: order.append("runs") or [], statements=lambda: order.append("statements") or 0)
    assert order.count("statements") == 1 and order[-1] == "statements" and {"billing", "genie", "runs"} <= set(order)


def test_wi_m2_12_cost_before_billing_lands_is_pending():
    actual = costs.job_cost(77, Billing([]))
    assert actual == {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None}


@pytest.mark.parametrize("rows", [
    [{"dbus": "0.76", "unit_price": "0.5"}],
    [{"dbus": "0.5", "unit_price": "0.5"}, {"dbus": "0.26", "unit_price": "0.5"}],
    [{"dbus": "1", "unit_price": "0.5"}, {"dbus": "2", "unit_price": None}],
], ids=["e57_earlier_tasks_landed", "several_rows", "a_row_unpriced"])
def test_wi_m2_12_g_shr_06_job_compute_read_at_publish_is_pending_whatever_has_landed(rows):
    """G-SHR-06 (D-JOBCOST, E-57: 0.76 shown joined against 1.05 DBU after a repair): cost is read
    inside the publish task, the run's last, whose own compute can't have landed while it runs. So
    job compute is pending with its reason, never joined and never 0, however many rows are in."""
    billing = Billing(rows)
    actual = costs.job_cost(77, billing)
    assert actual == {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None}
    assert billing.calls == ["77"]  # still read: a refused or unreadable read stays not evaluable


def test_wi_m2_12_cost_with_no_job_run_id_is_not_evaluable():
    for job_run_id in (None, ""):
        assert costs.job_cost(job_run_id, Billing([{"dbus": 1}]))["reason"] == "no_job_run_id"


# --- P1-3, architect's ruling (uc 1.15): the components and actual -------------------------------------

JOINED = {"status": "joined", "reason": None, "dbus": 1.0, "list_cost_usd": 0.5}
NE_NA = {"status": "not_evaluable", "reason": "not_attributable", "dbus": None, "list_cost_usd": None}


def test_wi_m2_12_the_components_are_uc_1_15s():
    assert costs.COMPONENTS == ("job_compute", "genie", "warehouse", "graders")
    assert costs.IN_ACTUAL == ("job_compute", "genie")
    parts = costs.components(eval_run(), billing=Billing(), asked_at=[], other_runs=lambda: [], now=T11)
    assert set(parts) == set(costs.COMPONENTS) and parts["warehouse"] == NE_NA and parts["graders"] == NE_NA


def test_wi_m2_12_genie_joins_the_identitys_rows_in_the_hours_the_run_spans():
    billing = Billing(genie=[genie_row(H10), genie_row(H11 + timedelta(minutes=30), dbus="1.5"),
                             genie_row(H10 - timedelta(minutes=1)), genie_row(H12)])  # the last two outside
    assert genie(billing=billing) == {"status": "joined", "reason": None, "dbus": 2.0, "list_cost_usd": 0.14}
    assert billing.genie_calls == [(PRINCIPAL, H10, H12)]  # from the started_at hour through the finished_at hour


def test_wi_m2_12_genie_never_counts_another_identitys_rows():
    """A second run's rows (another evaluation identity, the same hours) are never counted."""
    billing = Billing(genie=[genie_row(H10), genie_row(H11), genie_row(H10, dbus="9", run_as=OTHER_PRINCIPAL),
                             genie_row(H11, dbus="9", run_as=OTHER_PRINCIPAL)])
    other = eval_run(OTHER_PRINCIPAL, run_id="other-run", started=T10, finished=T11)
    assert genie(billing=billing, others=[other])["dbus"] == 1.0


def test_wi_m2_12_genie_for_a_run_that_asked_as_app_is_shared_with_no_read():
    billing = Billing(genie=[genie_row(H10)])
    assert genie(eval_run(principal=None), billing=billing)["reason"] == "genie_identity_shared"
    assert genie(eval_run(principal=None), billing=billing)["status"] == "not_evaluable" and billing.genie_calls == []


@pytest.mark.parametrize("started, finished", [
    (T10 - timedelta(hours=2), T10 - timedelta(minutes=10)),  # ended at 10:10, in the run's first hour
    (T10 - timedelta(hours=3), None),  # started before the hours and still running: overlaps through now
    (None, None),  # a start that can't be read: can't be ruled out
], ids=["ended_in_the_runs_first_hour", "still_running", "no_start"])
def test_wi_m2_12_genie_shared_with_another_run_of_the_identity_in_one_of_the_hours(started, finished):
    billing = Billing(genie=[genie_row(H10), genie_row(H11)])
    other = eval_run(run_id="other-run", started=started, finished=finished)
    assert genie(billing=billing, others=[other]) == {"status": "not_evaluable", "reason": "genie_usage_shared",
                                                      "dbus": None, "list_cost_usd": None}
    assert billing.genie_calls == []


def test_wi_m2_12_genie_not_shared_with_a_run_outside_the_hours_or_of_app():
    billing = Billing(genie=[genie_row(H10), genie_row(H11)])
    before = eval_run(run_id="before", started=T10 - timedelta(hours=3), finished=H10 - timedelta(minutes=1))
    app = eval_run(principal=None, run_id="app-run", started=T10, finished=T11)
    itself = eval_run()  # the run itself, as the read returns it
    assert genie(billing=billing, others=[before, app, itself])["status"] == "joined"


def test_wi_m2_12_genie_pending_until_each_asked_hour_has_a_row():
    billing = Billing(genie=[genie_row(H10)])  # the 11:00 hour, where an ask was, hasn't landed
    assert genie(billing=billing) == {"status": "pending", "reason": "billing_not_landed", "dbus": None,
                                      "list_cost_usd": None}


@pytest.mark.parametrize("billing, others, reason", [
    (Billing(genie_raises=PermissionError("system.billing.usage")), (), "no_access:app_sp.system_billing.select"),
    (Billing(genie_raises=OSError("system.billing.usage: read incomplete")), (), "billing_read_failed"),
    (None, (), "no_access:app_sp.system_billing.select"),
    (Billing(genie=[{**genie_row(H10), "usage_start_time": "not a time"}, genie_row(H11)]), (), "billing_read_failed"),
    (Billing(genie=[{**genie_row(H10), "dbus": "x"}, genie_row(H11)]), (), "billing_read_failed"),
], ids=["denied", "incomplete", "no_reader", "unreadable_time", "unreadable_dbus"])
def test_wi_m2_12_genie_billing_unreadable_is_not_evaluable(billing, others, reason):
    assert genie(billing=billing, others=others) == {"status": "not_evaluable", "reason": reason, "dbus": None,
                                                     "list_cost_usd": None}


def test_wi_m2_12_genie_with_the_other_runs_unreadable_or_no_window_is_not_evaluable():
    def fail():
        raise OSError("runs: read incomplete")

    billing = Billing(genie=[genie_row(H10), genie_row(H11)])
    assert costs.genie_cost(eval_run(), asked_at=[T10], other_runs=fail, billing=billing,
                            now=T11)["reason"] == "runs_read_failed"
    assert genie(eval_run(window=None), billing=billing)["reason"] == "run_window_unknown"  # ask never recorded one
    bad = {**json.loads(eval_run()["cost_json"]), "asking_window": {"started_at": "x", "ended_at": T11.isoformat()}}
    assert genie({**eval_run(), "cost_json": json.dumps(bad)}, billing=billing)["reason"] == "run_window_unknown"
    backwards = {**json.loads(eval_run()["cost_json"]),
                 "asking_window": {"started_at": T11.isoformat(), "ended_at": T10.isoformat()}}
    assert genie({**eval_run(), "cost_json": json.dumps(backwards)}, billing=billing)["reason"] == "run_window_unknown"
    assert genie({**eval_run(), "config_json": "{not json"}, billing=billing)["reason"] == "run_window_unknown"
    assert billing.genie_calls == []


# --- R2-2: the window is the run's own asking window ---------------------------------------------------

ASKED = datetime(2026, 11, 4, 10, 5, tzinfo=timezone.utc)
ASK_END = datetime(2026, 11, 4, 10, 25, tzinfo=timezone.utc)
REPUBLISHED = datetime(2026, 11, 4, 11, 40, tzinfo=timezone.utc)


def test_wi_m2_12_r2_2_a_republish_never_moves_the_window_the_lead_s_case():
    """The lead's test: a window that ended at 10:25, republished at 11:40 (finished_at cleared, as
    run_phase does), with another run of the identity starting at 11:35: still joined, and billing
    that landed late still lands inside the original window (the 10:00 hour only)."""
    run = eval_run(started=ASKED - timedelta(minutes=10), finished=None, window=(ASKED, ASK_END))
    later = eval_run(run_id="later-run", started=datetime(2026, 11, 4, 11, 35, tzinfo=timezone.utc), finished=None)
    billing = Billing(genie=[genie_row(H10 + timedelta(minutes=0), dbus="1.25"), genie_row(H11, dbus="9")])
    got = genie(run, billing=billing, asked=[ASKED], others=[later], now=REPUBLISHED)
    assert got == {"status": "joined", "reason": None, "dbus": 1.25, "list_cost_usd": 0.0875}
    assert billing.genie_calls == [(PRINCIPAL, H10, H11)]  # the asking window's hour, not 11:40's


def test_wi_m2_12_r2_2_the_window_is_never_the_runs_started_or_finished_at():
    run = eval_run(started=H10 - timedelta(hours=5), finished=REPUBLISHED + timedelta(hours=3), window=(ASKED, ASK_END))
    billing = Billing(genie=[genie_row(H10)])
    genie(run, billing=billing, asked=[ASKED], now=REPUBLISHED)
    assert billing.genie_calls == [(PRINCIPAL, H10, H11)]


def _obs_at(asked, latency_ms=None):
    return SimpleNamespace(asked_at=asked, latency_ms=latency_ms)


def test_wi_m2_12_r2_2_the_asking_window_is_the_first_asks_start_to_the_last_asks_end():
    window = costs.asking_window([_obs_at(ASKED, 60_000), _obs_at(ASKED + timedelta(minutes=10), 600_000)],
                                 phase_end=REPUBLISHED)
    assert window == {"started_at": ASKED.isoformat(), "ended_at": ASK_END.isoformat()}
    # An ask whose end isn't known (it errored) ended by the phase's end at the latest.
    assert costs.asking_window([_obs_at(ASKED, 60_000), _obs_at(ASKED + timedelta(minutes=1))],
                               phase_end=ASK_END)["ended_at"] == ASK_END.isoformat()
    assert costs.asking_window([], phase_end=ASK_END) is None
    assert costs.asking_window([_obs_at("not a time", 1)], phase_end=ASK_END) is None


def test_wi_m2_12_r2_2_only_the_ask_phase_records_the_window():
    store = _Counted(json.dumps({**COST, "asking_window": {"started_at": ASKED.isoformat(), "ended_at": ASK_END.isoformat()}}))
    store.observations = lambda run_id: [_obs_at(ASKED + timedelta(hours=2), 1000)]
    services = SimpleNamespace(statements=store.counter, model_calls=None, store=store, now=lambda: REPUBLISHED)
    for phase in ("grade", "publish", "prepare", None):
        store.counter.execute("SELECT phase")
        pipeline._account(RUN, services, phase)
        assert json.loads(store.run["cost_json"])["asking_window"]["ended_at"] == ASK_END.isoformat(), phase
    store.counter.execute("SELECT phase")
    pipeline._account(RUN, services, "ask")  # a re-ask: new asks really happened, so the window moves
    assert json.loads(store.run["cost_json"])["asking_window"]["started_at"] == (ASKED + timedelta(hours=2)).isoformat()


def test_wi_m2_12_r2_2_an_asking_window_that_cant_be_read_is_recorded_unknown():
    store = _Counted(json.dumps({**COST, "asking_window": {"started_at": ASKED.isoformat(), "ended_at": ASK_END.isoformat()}}))

    def fail(run_id):
        raise OSError("observations: read failed")

    store.observations = fail
    store.counter.execute("SELECT phase")
    services = SimpleNamespace(statements=store.counter, model_calls=None, store=store, now=lambda: REPUBLISHED)
    pipeline._account(RUN, services, "ask")
    assert json.loads(store.run["cost_json"])["asking_window"] is None  # never the stale one


def test_wi_m2_12_actual_is_joined_only_when_job_compute_and_genie_are():
    both = {"job_compute": dict(JOINED), "genie": dict(JOINED), "warehouse": NE_NA, "graders": NE_NA}
    assert costs.actual_cost(both) == {"status": "joined", "reason": None, "dbus": 2.0, "list_cost_usd": 1.0}
    unpriced = {**both, "genie": {**JOINED, "reason": "list_price_missing", "list_cost_usd": None}}
    assert costs.actual_cost(unpriced) == {"status": "joined", "reason": "list_price_missing", "dbus": 2.0,
                                           "list_cost_usd": None}


@pytest.mark.parametrize("part", ["job_compute", "genie"])
@pytest.mark.parametrize("status", ["pending", "not_evaluable"])
def test_wi_m2_12_actual_not_joined_when_either_part_isnt(part, status):
    parts = {"job_compute": dict(JOINED), "genie": dict(JOINED), "warehouse": NE_NA, "graders": NE_NA}
    parts[part] = {"status": status, "reason": "why", "dbus": None, "list_cost_usd": None}
    assert costs.actual_cost(parts) == {"status": status, "reason": f"{part}:why", "dbus": None, "list_cost_usd": None}


def test_wi_m2_12_actual_pending_beside_not_evaluable_is_not_evaluable_and_a_missing_part_too():
    mixed = {"job_compute": {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None},
             "genie": {"status": "not_evaluable", "reason": "genie_usage_shared", "dbus": None, "list_cost_usd": None}}
    assert costs.actual_cost(mixed) == {"status": "not_evaluable", "dbus": None, "list_cost_usd": None,
                                        "reason": "job_compute:billing_not_landed, genie:genie_usage_shared"}
    assert costs.actual_cost({"job_compute": dict(JOINED)})["reason"] == "genie:component_missing"


def test_wi_m2_12_the_other_runs_read_refuses_a_partial_result():
    """A run missed would let shared usage count as this run's: an incomplete read raises."""
    from genie_one_eval.store import Store

    class Executor:
        def __init__(self, incomplete):
            self.incomplete, self.sql = incomplete, []

        def execute(self, sql, params=()):
            self.sql.append((sql, [(p.name, p.value) for p in params]))
            return SqlResult([{"name": "run_id"}, {"name": "config_json"}], [["r-1", "{}"]], incomplete=self.incomplete)

    complete = Executor(None)
    assert Store(complete, "main", "genie_one_eval").eval_sp_runs() == [{"run_id": "r-1", "config_json": "{}"}]
    assert complete.sql[0][1] == [("eval_identity", "eval_sp")] and complete.sql[0][0].startswith("SELECT")
    with pytest.raises(OSError):
        Store(Executor("truncated"), "main", "genie_one_eval").eval_sp_runs()


def test_wi_m2_12_the_genie_read_is_one_read_only_select_on_billing():
    from genie_one_eval import sqlcheck

    class Executor:
        def __init__(self):
            self.statements = []

        def execute(self, sql, params=()):
            self.statements.append((sql, list(params)))
            return SqlResult([{"name": "usage_start_time"}, {"name": "dbus"}, {"name": "unit_price"}], [])

    ex = Executor()
    assert costs.SqlBilling(ex).genie_usage(PRINCIPAL, H10, H12) == []
    sql, params = ex.statements[0]
    assert sqlcheck.is_read_only(sql) and sql.lstrip().upper().startswith("SELECT")
    assert "u.billing_origin_product = 'GENIE'" in sql and "u.identity_metadata.run_as = :run_as" in sql
    assert [(p.name, p.value) for p in params] == [("run_as", PRINCIPAL), ("window_start", H10.isoformat()),
                                                  ("window_end", H12.isoformat())]
    assert sqlcheck.is_read_only(costs._BILLING_SQL)


@pytest.mark.parametrize("billing, reason", [
    (Billing(raises=PermissionError("system.billing.usage")), "no_access:app_sp.system_billing.select"),
    (Billing(raises=OSError("system.billing.usage: read failed")), "billing_read_failed"),
    (Billing(raises=OSError("system.billing.usage: read incomplete")), "billing_read_failed"),
    (None, "no_access:app_sp.system_billing.select"),
    (Billing([{"dbus": "not a number", "unit_price": "1"}]), "billing_read_failed"),
], ids=["denied", "failed", "incomplete", "no_reader", "unreadable_row"])
def test_wi_m2_12_cost_with_billing_unreadable_is_not_evaluable(billing, reason):
    actual = costs.job_cost(77, billing)
    assert (actual["status"], actual["reason"], actual["dbus"], actual["list_cost_usd"]) == (
        "not_evaluable", reason, None, None)


def test_wi_m2_12_cost_with_a_row_unpriced_has_no_list_cost():
    actual = genie(billing=Billing(genie=[genie_row(H10, dbus="1", price="0.5"), genie_row(H11, dbus="2", price=None)]))
    assert actual == {"status": "joined", "reason": "list_price_missing", "dbus": 3.0, "list_cost_usd": None}


@pytest.mark.parametrize("actual, line", [
    ({"status": "pending", "reason": "job_compute:billing_not_landed", "dbus": None, "list_cost_usd": None},
     "- Job compute and Genie One: pending (`job_compute:billing_not_landed`)"),
    ({"status": "not_evaluable", "reason": "genie:genie_usage_shared", "dbus": None, "list_cost_usd": None},
     "- Job compute and Genie One: not evaluable (`genie:genie_usage_shared`)"),
    ({"status": "joined", "reason": None, "dbus": 1.25, "list_cost_usd": 0.0875},
     "- Job compute and Genie One: 1.250 DBUs, 0.09 USD at list price"),
], ids=["pending", "not_evaluable", "joined"])
def test_wi_m2_12_the_report_shows_the_counts_and_the_cost_status_never_a_zero(actual, line):
    text = report(cost={**COST, "actual": actual})  # an older row: no components
    assert line in text and "- Genie calls: 8" in text
    assert "- Warehouse statements: 42; cost not evaluable: can't be tied to one run" in text
    assert ("- Grader calls by kind (model calls sent; a judge call counts once, MLflow's retries inside it; "
            "other retries included): ai 2; cost not evaluable: can't be tied to one run") in text
    assert "Total" not in text and "Actual cost" not in text  # the ux-spec's label, never "Total"
    if actual["status"] != "joined":
        assert not re.search(r"\b0(\.0+)? (DBUs|USD)\b", text)


def test_wi_m2_12_the_report_reads_the_components():
    parts = {"job_compute": {"status": "joined", "reason": None, "dbus": 1.25, "list_cost_usd": 0.0875},
             "genie": {"status": "pending", "reason": "billing_not_landed", "dbus": None, "list_cost_usd": None},
             "warehouse": NE_NA, "graders": NE_NA}
    text = report(cost={**COST, "components": parts, "actual": costs.actual_cost(parts)})
    assert "- Job compute and Genie One: pending (`genie:billing_not_landed`)" in text
    assert "  - Job compute: 1.250 DBUs, 0.09 USD at list price" in text
    assert "  - Genie One: pending (`billing_not_landed`)" in text
    assert "- Warehouse statements: 42; cost not evaluable: can't be tied to one run" in text
    # The only amount is the joined part's, under its own name, never the run's.
    assert re.findall(r"[\d.]+ DBUs", text) == ["1.250 DBUs"]


def test_wi_m2_12_billing_is_read_for_the_runs_job_run_only():
    class Executor:
        def __init__(self):
            self.statements = []

        def execute(self, sql, params=()):
            self.statements.append((sql, list(params)))
            return SqlResult([{"name": "dbus"}, {"name": "unit_price"}], [])

    ex = Executor()
    assert costs.SqlBilling(ex).usage("77") == []
    sql, params = ex.statements[0]
    assert "u.usage_metadata.job_run_id = :job_run_id" in sql and [(p.name, p.value) for p in params] == [("job_run_id", "77")]
    assert "system.billing.list_prices" in sql and "pricing.default" in sql


@pytest.mark.parametrize("exc, want", [(SqlError("PERMISSION_DENIED: no SELECT on system.billing.usage"), PermissionError),
                                      (SqlError("TEMPORARILY_UNAVAILABLE"), OSError)], ids=["denied", "failed"])
def test_wi_m2_12_the_billing_reader_converts_the_executors_errors(exc, want):
    class Executor:
        def execute(self, sql, params=()):
            raise exc

    with pytest.raises(want):
        costs.SqlBilling(Executor()).usage("77")


def test_wi_m2_12_the_billing_reader_refuses_a_partial_read():
    class Executor:
        def execute(self, sql, params=()):
            return SqlResult([{"name": "dbus"}, {"name": "unit_price"}], [["1", "0.5"]], incomplete="truncated")

    with pytest.raises(OSError):
        costs.SqlBilling(Executor()).usage("77")


def test_wi_m2_12_a_malformed_cost_json_restarts_the_count():
    for bad in ("{not json", json.dumps({"schema_version": 2}), json.dumps({**COST, "warehouse_statements": -1}),
                json.dumps({**COST, "grader_calls": {"ai": True}})):
        written = costs.added(bad, 5, {"ai": 1})
        assert (written["warehouse_statements"], written["grader_calls"]) == (5, {"ai": 1})
        assert written["actual"]["status"] == "pending"
    assert costs.added(json.dumps(COST), 5, {"ai": 1, "draft": 2})["warehouse_statements"] == 47
    assert costs.added(json.dumps(COST), 0, {"ai": 1, "draft": 2})["grader_calls"] == {"ai": 3, "draft": 2}


class _Counted:
    """A store on a counter, as build_services makes it: each read and write is one statement."""

    def __init__(self, cost_json=None, write_statements=1):
        self.counter = costs.CountingExecutor(SimpleNamespace(execute=lambda sql, params=(): SqlResult()))
        self.run, self.write_statements = {"cost_json": cost_json}, write_statements

    def get_run(self, run_id):
        self.counter.execute("SELECT")
        return dict(self.run)

    def update_run(self, run_id, **fields):
        for _ in range(self.write_statements):
            self.counter.execute("UPDATE")
        self.run.update(fields)


def test_wi_m2_12_account_counts_its_own_read_and_write_and_leaves_nothing_behind():
    store = _Counted(json.dumps(COST))
    for _ in range(7):
        store.counter.execute("SELECT phase")
    costs.account(store, RUN, store.counter, {"ai": 2})
    cost = json.loads(store.run["cost_json"])
    assert cost["warehouse_statements"] == 42 + 7 + 2 and cost["grader_calls"] == {"ai": 4}
    assert store.counter.count == 0  # the next phase on the same services starts from nothing


def test_wi_m2_12_account_logs_a_write_that_wasnt_one_statement(caplog):
    store = _Counted(json.dumps(COST), write_statements=2)
    costs.account(store, RUN, store.counter, {})
    assert "the cost write ran 2 statements, not 1" in caplog.text and store.counter.count == 0


def test_wi_m2_12_the_counter_counts_every_statement_refused_or_not():
    class Inner:
        def execute(self, sql, params=()):
            if "fail" in sql:
                raise SqlError("boom")
            return SqlResult()

    counter = costs.CountingExecutor(Inner())
    counter.execute("SELECT 1")
    with pytest.raises(SqlError):
        counter.execute("SELECT fail")
    assert counter.take() == 2 and counter.take() == 0


# --- P1-2: model requests counted where they leave the engine -------------------------------------------

YES = '{"verdict": "yes", "rationale": "the context states it"}'


def _reply(content):
    return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content, refusal=None),
                                                    finish_reason="stop")])


class _Client:
    """The Auto-Optimize client's stand-in: ``answer(n)`` gives the n-th request's reply, or raises."""

    def __init__(self, answer):
        self.answer, self.calls = answer, []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.max_retries = 2  # the OpenAI SDK's default; the engine turns it off

    def with_options(self, **options):
        self.max_retries = options.get("max_retries", self.max_retries)
        return self

    def _create(self, **kwargs):
        self.calls.append(kwargs)
        r = self.answer(len(self.calls))
        if isinstance(r, Exception):
            raise r
        return r


@pytest.fixture
def model(monkeypatch):
    """Installs a client; returns a function that makes one from ``answer`` (or a broken factory)."""
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    holder = {}

    def install(answer=None, broken=False):
        holder["c"] = None if broken else _Client(answer)
        return holder["c"]

    def get(w):
        if holder["c"] is None:
            raise RuntimeError("no token")
        return holder["c"]

    monkeypatch.setattr(llm_client, "get_openai_client", get)
    return install


W = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com"))


def _judge(reply, calls):
    """A judge over a stand-in for ``make_judge``: ``reply`` is its Feedback, or what it raises. MLflow retries
    inside a judge call; the count ticks once per call (mlflow_conventions 1.9 ``judges.retries``)."""
    from genie_one_eval.scorers.ai import Judge
    from genie_one_eval.scorers.prompts.registry import fake_registry

    def build(w, endpoint, prompt, text, *, run_id):
        def judge(*, inputs):
            if isinstance(reply, Exception):
                raise reply
            return reply
        return judge

    return Judge(W, "databricks-x", fake_registry(), calls=calls, build=build)


def _grade(judge):
    from genie_one_eval.scorers.ai import GraderError
    from genie_one_eval.scorers.prompts import GROUNDEDNESS

    try:
        return judge.ask(GROUNDEDNESS, {"q": "x"}, run_id=RUN)
    except GraderError:
        return None


def _yes():
    from mlflow.entities import Feedback

    return Feedback(name="groundedness", value="yes", rationale="the context states it")


def test_wi_m2_12_p1_2_a_judge_call_that_answers_is_one_call():
    from genie_one_eval.scorers.ai import ModelCalls

    calls = ModelCalls()
    assert _grade(_judge(_yes(), calls)) is not None
    assert calls.take() == {"ai": 1}


def test_wi_m2_12_p1_2_a_judge_call_that_fails_is_one_call():
    from genie_one_eval.scorers.ai import ModelCalls

    calls = ModelCalls()
    assert _grade(_judge(RuntimeError("503 from the gateway"), calls)) is None  # grader_error: no verdict
    assert calls.take() == {"ai": 1}


def test_wi_m2_12_p1_2_a_judge_whose_route_cant_be_built_sends_nothing(monkeypatch):
    from genie_one_eval.scorers.ai import Judge, ModelCalls
    from genie_one_eval.scorers.prompts.registry import fake_registry

    monkeypatch.setenv("GENIE_LLM_ROUTE", "classic")  # no model name for a judge
    calls = ModelCalls()
    assert _grade(Judge(W, "databricks-x", fake_registry(), calls=calls)) is None and calls.take() == {}


def test_wi_m2_12_p1_2_judges_and_the_drafter_combined_by_kind(model):
    """One tally for the run: two judge calls, a draft refused (one request, no retry: a refusal is
    final), a draft that failed twice."""
    from genie_one_eval.recommend.artifact import Artifact
    from genie_one_eval.recommend.brief import build_draft_brief
    from genie_one_eval.scorers.ai import DraftFailed, LlmDrafter, ModelCalls
    from genie_one_eval.scorers.prompts import DRAFT_TEXT
    from genie_one_eval.scorers.prompts.registry import fake_registry

    script = {1: _reply("I'm sorry, I can't."), 2: RuntimeError("503"), 3: RuntimeError("503")}
    calls, c = ModelCalls(), model(lambda n: script[n])
    judge, drafter = _judge(_yes(), calls), LlmDrafter(W, "databricks-x", fake_registry(), calls=calls)
    brief = build_draft_brief(diag("q-1"), Artifact(lever="page", action="create_page", content="# x\n"),
                              target_kind="table", current_text=None, schema_names=["main.synthetic.orders"],
                              key_terms=["net revenue"])
    assert _grade(judge) is not None and _grade(judge) is not None
    for _ in range(2):
        with pytest.raises(DraftFailed):
            drafter.complete(DRAFT_TEXT, brief, run_id=RUN)
    assert calls.take() == {"ai": 2, "draft": 3} and len(c.calls) == 3 and calls.take() == {}


def test_wi_m2_12_p1_2_a_phases_model_requests_are_persisted_by_kind():
    """At a phase's end the tally goes to the run, added to what earlier phases sent."""
    from genie_one_eval.scorers.ai import ModelCalls

    store = _Counted(json.dumps({**COST, "grader_calls": {"ai": 1}}))
    services = SimpleNamespace(statements=store.counter, model_calls=ModelCalls(), store=store)
    for kind in ("ai", "ai", "draft"):
        services.model_calls.sent(kind)
    pipeline._account(RUN, services)
    assert json.loads(store.run["cost_json"])["grader_calls"] == {"ai": 3, "draft": 1}
    assert services.model_calls.take() == {}


# --- R2-1: the installed OpenAI client over a mock transport; the SDK's own retries off -------------------


def _completion(content):
    import httpx

    return httpx.Response(200, json={"id": "c-1", "object": "chat.completion", "created": 0, "model": "m",
                                     "choices": [{"index": 0, "finish_reason": "stop",
                                                  "message": {"role": "assistant", "content": content}}]})


def _status(code):
    import httpx

    return httpx.Response(code, json={"error": {"message": "synthetic", "type": "error"}})


def _timeout(request):
    import httpx

    raise httpx.ReadTimeout("timed out", request=request)


TRANSPORT_CASES = {
    # case: (the n-th request's answer, the transport attempts it makes)
    "200": (lambda n, req, ok: ok, 1),
    "429_then_200": (lambda n, req, ok: _status(429) if n == 1 else ok, 2),
    "503_exhausted": (lambda n, req, ok: _status(503), 2),
    "timeout": (lambda n, req, ok: _timeout(req), 2),
    "malformed": (lambda n, req, ok: __import__("httpx").Response(200, content=b"{not json",
                                                                   headers={"content-type": "application/json"}), 2),
}


@pytest.fixture
def transport(monkeypatch):
    """The installed OpenAI client, as Auto-Optimize builds it (the SDK's default retries on), over
    ``httpx.MockTransport``: ``sent`` is every HTTP request that reached the transport."""
    import httpx
    import openai
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    holder = {}

    def install(answer):
        sent = []

        def handle(request):
            sent.append(request)
            return answer(len(sent), request)

        holder["c"] = openai.OpenAI(api_key="synthetic", base_url="https://workspace.example.com/serving-endpoints",
                                    http_client=httpx.Client(transport=httpx.MockTransport(handle)))
        assert holder["c"].max_retries > 0  # the control: the SDK would retry on its own
        return sent

    monkeypatch.setattr(llm_client, "get_openai_client", lambda w: holder["c"])
    return install


@pytest.mark.parametrize("case", list(TRANSPORT_CASES))
@pytest.mark.parametrize("kind", ["draft"])  # the judges' requests are MLflow's (1.9 judges.retries)
def test_wi_m2_12_r2_1_transport_attempts_equal_the_persisted_count(transport, kind, case):
    """Review r2 R2-1: what reaches the transport is what the run stores, for each kind and case."""
    from genie_one_eval.recommend.artifact import Artifact
    from genie_one_eval.recommend.brief import build_draft_brief
    from genie_one_eval.scorers.ai import DraftFailed, LlmDrafter, ModelCalls
    from genie_one_eval.scorers.prompts import DRAFT_TEXT
    from genie_one_eval.scorers.prompts.registry import fake_registry

    answer, attempts = TRANSPORT_CASES[case]
    sent = transport(lambda n, req: answer(n, req, _completion("Net revenue is revenue after refunds.")))
    calls = ModelCalls()
    brief = build_draft_brief(diag("q-1"), Artifact(lever="page", action="create_page", content="# x\n"),
                              target_kind="table", current_text=None, schema_names=["main.synthetic.orders"],
                              key_terms=["net revenue"])
    try:
        LlmDrafter(W, "databricks-x", fake_registry(), calls=calls).complete(DRAFT_TEXT, brief, run_id=RUN)
    except DraftFailed:
        pass
    store = _Counted(json.dumps({**COST, "grader_calls": {}}))
    pipeline._account(RUN, SimpleNamespace(statements=store.counter, model_calls=calls, store=store))
    persisted = json.loads(store.run["cost_json"])["grader_calls"]
    assert len(sent) == attempts and persisted == {kind: len(sent)}, (case, len(sent), persisted)


def test_wi_m2_12_r2_1_a_client_still_set_to_retry_is_refused_before_anything_is_sent(model):
    """The guard at run time: a counted-path client whose own retries didn't turn off sends nothing."""
    from genie_one_eval.recommend.artifact import Artifact
    from genie_one_eval.recommend.brief import build_draft_brief
    from genie_one_eval.scorers.ai import DraftFailed, LlmDrafter, ModelCalls
    from genie_one_eval.scorers.prompts import DRAFT_TEXT
    from genie_one_eval.scorers.prompts.registry import fake_registry

    c = model(lambda n: _reply(YES))
    c.with_options = lambda **options: c  # ignores max_retries=0: still 2
    calls = ModelCalls()
    brief = build_draft_brief(diag("q-1"), Artifact(lever="page", action="create_page", content="# x\n"),
                              target_kind="table", current_text=None, schema_names=["main.synthetic.orders"],
                              key_terms=["net revenue"])
    assert c.max_retries == 2
    with pytest.raises(DraftFailed):
        LlmDrafter(W, "databricks-x", fake_registry(), calls=calls).complete(DRAFT_TEXT, brief, run_id=RUN)
    assert c.calls == [] and calls.take() == {}


def test_wi_m2_12_r2_1_every_counted_client_is_built_with_the_sdks_retries_off():
    """The guard in the source: scorers/ai.py builds its client in one place, and only as
    ``get_openai_client.with_options(max_retries=0)``; nothing else in the engine builds one."""
    import ast
    from pathlib import Path

    import genie_one_eval

    root = Path(genie_one_eval.__file__).resolve().parent
    sites = []
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text())
        parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
        for node in ast.walk(tree):
            named = (isinstance(node, ast.Attribute) and node.attr in ("get_openai_client", "OpenAI", "AsyncOpenAI")) or (
                isinstance(node, ast.Name) and node.id in ("get_openai_client", "OpenAI", "AsyncOpenAI"))
            if named:
                sites.append((path.relative_to(root).as_posix(), node, parents))
    assert [s for s, _, _ in sites] == ["scorers/ai.py"], [s for s, _, _ in sites]
    (_, node, parents), = sites
    call = parents[node]
    wrap = parents.get(call)
    assert isinstance(call, ast.Call) and call.func is node
    assert isinstance(wrap, ast.Attribute) and wrap.attr == "with_options"
    options = parents[wrap]
    assert isinstance(options, ast.Call) and not options.args
    assert [(k.arg, k.value.value) for k in options.keywords] == [("max_retries", 0)]


# --- end to end: publish writes the cost and the report --------------------------------------------------


def _run_all():
    from genie_one_eval.api import run_eval

    from .test_wi_m1_08_job_phases import _config, _target, _workspace
    from .test_s004_wiring import RUN_1

    w = _workspace()
    run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1, triggered_by="admin")
    (row,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    return w, row, RUN_1


def test_provisional_line_names_the_steps_still_unevaluated_not_the_milestone():
    # The walk: no rule places step 1 (misunderstood_question) or step 6 (lost_track), so their
    # steps stay unevaluated and the line stays, restated without the milestone name, in the contract's step labels.
    assert "M2" not in markdown.PROVISIONAL
    assert markdown.PROVISIONAL == (
        "Every diagnosis is provisional: steps 1 (Understanding the question) and 6 (Keeping track) "
        "aren't evaluated yet."
    )


def test_wi_m2_12_publish_writes_the_report_to_the_volume_and_the_cost_to_the_run():
    w, row, run_id = _run_all()
    path = f"/Volumes/main/genie_one_eval/raw/{run_id}/report.md"
    assert path in w.fake_files.files, "publish wrote no report to the run's raw volume"
    text = w.fake_files.files[path].decode()
    assert text.startswith(f"# Genie One Eval report: run {run_id}") and markdown.PROVISIONAL in text
    cost = json.loads(row["cost_json"])
    assert costs.parse(row["cost_json"]) is not None and cost["genie_calls"] == 6
    assert cost["actual"]["status"] in ("pending", "not_evaluable") and cost["actual"]["reason"]
    assert f"- Genie calls: {cost['genie_calls']}" in text


PHASE_ORDER = ("prepare", "ask", "grade", "publish")


def _row(w, run_id):
    (row,) = [r for r in w.engine.table("runs").rows if r["run_id"] == run_id]  # read off the engine: no statement
    return row


def _report_count(w, run_id) -> int:
    text = w.fake_files.files[f"/Volumes/main/genie_one_eval/raw/{run_id}/report.md"].decode()
    (n,) = re.findall(r"^- Warehouse statements: (\d+);", text, re.M)
    return int(n)


def _task_by_task(config_kw=None):
    """The job as it runs: each phase a notebook task with fresh services, after the router's start.
    Returns the workspace, the run ID, and the statements the router ran (not the run's)."""
    from genie_one_eval.pipeline import run_phase

    from .test_s004_wiring import RUN_1
    from .test_wi_m1_08_job_phases import _config, _start, _target, _workspace

    w = _workspace()
    _start(w)
    router = len(w.engine.statements)
    counts = []
    for phase in PHASE_ORDER:
        s = pipeline.services_from_workspace(w, _config(**(config_kw or {})), target=_target())
        run_phase(phase, RUN_1, _config(**(config_kw or {})), s)
        stored = costs.parse(_row(w, RUN_1)["cost_json"])  # None (no cost written) is a failed check below
        counts.append((stored and stored["warehouse_statements"], len(w.engine.statements) - router))
    return w, RUN_1, counts


def test_wi_m2_12_p1_1_each_task_counts_every_statement_it_ran_exactly():
    """Review r1 P1-1: fresh services per notebook task; after each phase the stored count is every
    statement the engine ran for the run so far, the accounting's own read and write included."""
    w, run_id, counts = _task_by_task()
    for (stored, executed), phase in zip(counts, PHASE_ORDER):
        assert stored == executed, (phase, stored, executed)
    assert all(b[1] > a[1] for a, b in zip(counts, counts[1:]))  # each phase ran statements


def test_wi_m2_12_p1_1_the_report_and_cost_json_carry_the_same_final_count():
    w, run_id, counts = _task_by_task()
    stored, executed = counts[-1]
    assert _report_count(w, run_id) == stored == executed
    assert _row(w, run_id)["status"] in ("succeeded", "partial")  # written with the cost, in one statement


def test_wi_m2_12_p1_1_in_one_process_too():
    """run_eval's one set of services for all four phases, its own table and run-row setup on them
    too (the first phase's count holds it): every statement the engine ran is counted, once."""
    w, row, run_id = _run_all()
    stored = json.loads(row["cost_json"])["warehouse_statements"]
    assert stored == len(w.engine.statements) and _report_count(w, run_id) == stored


def test_wi_m2_12_p1_1_a_failed_publish_keeps_its_statements_for_the_repair(monkeypatch):
    """The report can't be written: the phase fails, and every statement it ran is still counted."""
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import _config, _target

    w, run_id, counts = _task_by_task()
    before = len(w.engine.statements)
    s = pipeline.services_from_workspace(w, _config(), target=_target())
    monkeypatch.setattr(s.store.files, "write_bytes", lambda path, data: (_ for _ in ()).throw(OSError("refused")))
    with pytest.raises(OSError):
        run_phase("publish", run_id, _config(), s)
    stored = json.loads(_row(w, run_id)["cost_json"])["warehouse_statements"]
    assert stored == counts[-1][0] + len(w.engine.statements) - before


def test_wi_m2_12_p1_2_a_runs_model_requests_are_counted_and_persisted_exactly(model):
    """Review r1 P1-2, end to end: a run with an llm_endpoint, task by task; the drafter goes through
    the shared boundary. ``grader_calls`` is every request the client was sent, by kind, every second
    attempt failing (retried, then answered or not). This run has no MLflow, so no judge runs:
    the judges' count is test_wi_m3g_21's."""
    c = model(lambda n: RuntimeError("503") if n % 2 == 0 else _reply(YES))
    w, run_id, _ = _task_by_task({"llm_endpoint": "databricks-x"})
    cost = json.loads(_row(w, run_id)["cost_json"])
    sent = sum(cost["grader_calls"].values())
    assert sent == len(c.calls), (cost["grader_calls"], len(c.calls))
    assert set(cost["grader_calls"]) <= {"draft"}
    text = w.fake_files.files[f"/Volumes/main/genie_one_eval/raw/{run_id}/report.md"].decode()
    shown = ", ".join(f"{k} {n}" for k, n in cost["grader_calls"].items())
    assert f"other retries included): {shown or 'none'}; cost " in text


def test_wi_m2_12_p1_2_the_judge_and_the_drafter_count_into_the_runs_one_tally():
    from .test_wi_m1_08_job_phases import _config, _target, _workspace

    s = pipeline.services_from_workspace(_workspace(), _config(llm_endpoint="databricks-x",
                                                               experiment_folder="/Users/g1e/folder"), target=_target())
    assert s.judge.calls is s.model_calls and s.drafter.calls is s.model_calls


def test_wi_m2_12_g_shr_06_a_repairs_publish_holds_job_compute_pending_though_billing_landed(monkeypatch):
    """G-SHR-06 end to end, E-57's shape: the earlier tasks' billing has landed by the time a publish
    repair reads it; job compute is still pending, in cost_json and in the report, never an amount."""
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import _config

    w, row, run_id = _run_all()
    for r in w.engine.table("runs").rows:
        if r["run_id"] == run_id:
            r["job_run_id"] = 77
    landed = Billing([{"dbus": "2.0", "unit_price": "0.5"}])
    monkeypatch.setattr(costs, "SqlBilling", lambda executor: landed)
    s = pipeline.services_from_workspace(w, _config())
    run_phase("publish", run_id, _config(), s)
    (row,) = [r for r in w.engine.table("runs").rows if r["run_id"] == run_id]
    # This run asked as its group, so its Genie usage is the group's own and is read (not shared with the app);
    # the billing that landed has no Genie rows, so that component is not landed yet, and actual is not evaluable.
    cost = json.loads(row["cost_json"])
    assert cost["components"]["job_compute"] == {"status": "pending", "reason": "billing_not_landed", "dbus": None,
                                                 "list_cost_usd": None}
    assert cost["actual"] == {"status": "pending",
                              "reason": "job_compute:billing_not_landed, genie:billing_not_landed",
                              "dbus": None, "list_cost_usd": None}
    text = w.fake_files.files[f"/Volumes/main/genie_one_eval/raw/{run_id}/report.md"].decode()
    assert "  - Job compute: pending (`billing_not_landed`)" in text and landed.calls == ["77"]
    assert "2.000 DBUs" not in text
    assert ("- Job compute and Genie One: pending "
            "(`job_compute:billing_not_landed, genie:billing_not_landed`)") in text
    assert [call[0] for call in landed.genie_calls] == ["1001"]  # the group's own Genie usage, read as the group's ID


def test_wi_m2_12_a_publish_joins_the_identitys_genie_hours_and_holds_job_compute_pending(monkeypatch):
    """End to end: a run with an evaluation principal (set on its row as prepare records it), each
    hour holding an ask billed; publish persists every component, Genie joined, job compute pending
    (G-SHR-06), so actual is pending."""
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import _config

    w, row, run_id = _run_all()
    for r in w.engine.table("runs").rows:
        if r["run_id"] == run_id:
            r["job_run_id"] = 77
            r["config_json"] = json.dumps({**json.loads(r["config_json"] or "{}"), "eval_principal": PRINCIPAL})
    s = pipeline.services_from_workspace(w, _config())
    hours = sorted({costs._hour(costs._utc(o.asked_at)) for o in s.store.observations(run_id)})
    landed = Billing([{"dbus": "2.0", "unit_price": "0.5"}], genie=[genie_row(h, dbus="1.0", price="0.25") for h in hours])
    monkeypatch.setattr(costs, "SqlBilling", lambda executor: landed)
    s = pipeline.services_from_workspace(w, _config())
    run_phase("publish", run_id, _config(), s)
    cost = json.loads(_row(w, run_id)["cost_json"])
    parts = cost.get("components") or {}  # absent is a failed check, not an error
    assert hours and parts.get("genie") == {"status": "joined", "reason": None, "dbus": float(len(hours)),
                                            "list_cost_usd": 0.25 * len(hours)}
    assert parts.get("job_compute") == {"status": "pending", "reason": "billing_not_landed", "dbus": None,
                                        "list_cost_usd": None}
    assert cost["actual"] == {"status": "pending", "reason": "job_compute:billing_not_landed", "dbus": None,
                              "list_cost_usd": None}
    assert parts.get("warehouse") == NE_NA and parts.get("graders") == NE_NA
    text = w.fake_files.files[f"/Volumes/main/genie_one_eval/raw/{run_id}/report.md"].decode()
    assert "- Job compute and Genie One: pending (`job_compute:billing_not_landed`)" in text


def test_wi_m2_12_r2_2_grade_and_publish_repairs_keep_the_window_end_to_end(monkeypatch):
    """R2-2 through the pipeline, task by task: ask records the window; a grade-only and then a
    publish-only repair, an hour and 40 minutes after the last ask's hour began, with another run of
    the identity starting 35 minutes after that hour ended, leave the window as ask recorded it, and
    Genie joined from its hours only."""
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import _config, _target

    w, run_id, _ = _task_by_task()
    recorded = (costs.parse(_row(w, run_id)["cost_json"]) or {}).get("asking_window")
    assert recorded, "ask recorded no asking window"
    last_hour = costs._hour(costs._utc(recorded["ended_at"]))
    for r in w.engine.table("runs").rows:
        if r["run_id"] == run_id:
            r["job_run_id"] = 77
            r["config_json"] = json.dumps({**json.loads(r["config_json"] or "{}"), "eval_principal": PRINCIPAL})
            other = {**r, "run_id": "33333333-0000-4000-8000-000000000001", "eval_identity": "eval_sp",
                     "started_at": last_hour + timedelta(hours=1, minutes=35), "finished_at": None}
    w.engine.table("runs").rows.append(other)
    hours = sorted({costs._hour(costs._utc(o.asked_at)) for o in
                    pipeline.services_from_workspace(w, _config(), target=_target()).store.observations(run_id)})
    landed = Billing([{"dbus": "2.0", "unit_price": "0.5"}],
                     genie=[genie_row(h, dbus="1.0", price="0.25") for h in hours]
                     + [genie_row(last_hour + timedelta(hours=1, minutes=40), dbus="9")])  # the other run's
    monkeypatch.setattr(costs, "SqlBilling", lambda executor: landed)
    for phase in ("grade", "publish"):
        s = pipeline.services_from_workspace(w, _config(), target=_target())
        s.now = lambda: last_hour + timedelta(hours=1, minutes=40)
        run_phase(phase, run_id, _config(), s)
    cost = costs.parse(_row(w, run_id)["cost_json"]) or {}
    assert cost.get("asking_window") == recorded
    assert (cost.get("components") or {}).get("genie") == {"status": "joined", "reason": None,
                                                           "dbus": float(len(hours)), "list_cost_usd": 0.25 * len(hours)}
    assert [c[1:] for c in landed.genie_calls] == [(hours[0], last_hour + timedelta(hours=1))]


def test_wi_m2_12_a_report_that_cant_be_written_fails_publish(monkeypatch):
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import _config

    w, _, run_id = _run_all()
    s = pipeline.services_from_workspace(w, _config())

    def refuse(path, data):
        raise OSError("the volume refused the write")

    monkeypatch.setattr(s.store.files, "write_bytes", refuse)
    with pytest.raises(OSError):
        run_phase("publish", run_id, _config(), s)
    (row,) = [r for r in w.engine.table("runs").rows if r["run_id"] == run_id]
    assert row["status"] == "failed" and row["error"].startswith("publish: OSError")


def test_wi_m2_12_a_count_that_cant_be_saved_never_changes_the_phase(monkeypatch):
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import _config

    w, _, run_id = _run_all()
    s = pipeline.services_from_workspace(w, _config())
    tried = []

    def refuse(*a, **k):
        tried.append(1)
        raise RuntimeError("no write")

    monkeypatch.setattr(costs, "account", refuse)
    try:
        run_phase("grade", run_id, _config(), s)
    except Exception as exc:  # noqa: BLE001 -- the phase must succeed; an exception is a failed check
        raise AssertionError(f"grade failed because its count couldn't be saved: {type(exc).__name__}") from None
    (row,) = [r for r in w.engine.table("runs").rows if r["run_id"] == run_id]
    assert tried == [1] and row["error"] is None


def test_wi_m2_12_a_run_with_no_answers_still_gets_a_report():
    text = report(scores=[], diagnoses=[], recommendations=[], observations=[Obs("error")] * 8)
    assert "8 of 8 repeats errored. Measures use the rest." in text and "No placed misses." in text
