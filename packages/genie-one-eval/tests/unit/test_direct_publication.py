"""A frozen prediction, a store round trip and the actual publisher, without a workspace."""

import json
from collections import Counter
from datetime import timedelta
from types import SimpleNamespace

import pytest
from genie_one_eval.attribution.combine import combine
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.recommendation import (
    ExpectedEffect,
    Recommendation,
    recommendation_id,
)
from genie_one_eval.rules.proposal import pair_hash, proposal_hash
from genie_one_eval.store.sql import SqlError
from genie_one_eval.store.writer import StoreWriter
from genie_one_eval.verify.direct_effect import citation_prediction, with_predictions
from genie_one_eval.verify.publish import verify

from . import seeded_defects as sd
from .test_direct_effect import CITED, MISSING, WRONG
from .test_eval_to_fix import ASSETS, CASES, replay
from .test_wi_m1_08_job_phases import RUN_2
from .test_wi_ux2_19_verify import T0, _run, _Store

SALES = CASES["refunds_omitted_in_agent"]["given"]
NET = {**SALES, "result_formula": "net", "result": 4200000, "answer": "Northeast net sales were $4,200,000."}
VERSION = "a" * 64
GROUP = {"group_name": "reviewers", "group_id": "group-1", "source": "chosen"}
APPLIED = T0 + timedelta(days=1)


def _packet(given, run_id=sd.RUN, *, n=1, repeats=1):
    """Use the real cascade. Supply the main-group and MLflow joins absent in the public replay."""
    trial = replay(given, "reference_right")
    config = {"schema_version": 1, "dataset_ref": "synthetic.tests.dataset_demo_airline", "asking_groups": [GROUP],
              "eval_principal": GROUP["group_id"], "eval_principal_name": GROUP["group_name"]}
    at = T0 if run_id == sd.RUN else T0 + timedelta(days=2)
    run = {**_run(run_id, at=at, config=config, repeats=repeats, version=VERSION), "eval_identity": "group"}
    questions, scores, observations = [], [], []
    for i in range(n):
        qid = f"sale-{i}"
        questions.append(trial.case.question.model_copy(update={"id": qid}))
        attempts = []
        for repeat in range(1, repeats + 1):
            key = {"run_id": run_id, "question_id": qid, "repeat": repeat, "persona": "base",
                   "trace_id": f"trace-{run_id}-{qid}-{repeat}"}
            obs = trial.observations[0].model_copy(update={
                **key, "trace_status": "ok", "identity": GROUP["group_id"], "run_as": GROUP["group_name"],
                "asked_at": run["started_at"], "completed_at": at,
            })
            observations.append(obs)
            attempts.extend(s.model_copy(update=key) for s in trial.scores if s.repeat)
        scores.extend(attempts + combine(attempts, observations[-repeats:]))
    return run, questions, scores, observations


def _proposal(questions, *, citation=False):
    proposal, = replay(SALES, "reference_right").proposals
    ids = [q.id for q in questions]
    doc = proposal.model_dump()
    doc["expected_effect"]["question_ids"] = doc["evidence"]["question_ids"] = ids
    if citation:
        # An artificial pre-existing artifact, never issued from a missing citation.
        category = "conflicting_definitions"
        target = f"page:{sd.PAGE}"
        doc.update(category=category, lever="page", action="consolidate_pages", target_ref=target,
                   owner_role="curator", recommendation_id=recommendation_id(sd.RUN, "page", target, category))
        doc["evidence"].update(category=category, step=2, items=[])
    return Recommendation.model_validate(doc)


def _freeze(packet, *, citation=False):
    proposal = _proposal(packet[1], citation=citation)
    old = proposal.to_json()
    assert "prediction" not in json.loads(old)["expected_effect"]
    result, = with_predictions([proposal], *packet)
    assert proposal.to_json() == old
    if citation:
        assert result == proposal
        required = next(s for s in packet[1][0].expected_sources if s.ref == ASSETS["refunds"])
        prediction = citation_prediction(proposal, *packet, required=required)
        assert prediction is not None
        result = proposal.model_copy(update={
            "expected_effect": proposal.expected_effect.model_copy(update={"prediction": prediction})
        })
    return result


class _Published(_Store):
    def __init__(self, before, now, proposal):
        rec = proposal.recommendation_id
        ids = proposal.expected_effect.question_ids
        fix = {"recommendation_id": rec, "before_run_id": before[0]["run_id"], "applied_at": APPLIED.isoformat(),
               "question_ids": ids}
        config = json.loads(now[0]["config_json"])
        config["retest"] = {"schema_version": 1, "recommendation_ids": [rec], "question_ids": ids, "fixes": [fix],
                            "target_version": VERSION, "must_never_break_ref": None}
        runs = [before[0], {**now[0], "config_json": json.dumps(config)}]
        questions, scores, self._obs = {}, {}, {}
        for run, qs, checks, obs in (before, now):
            rid = run["run_id"]
            questions[rid] = [
                {"run_id": rid, "question_id": q.id, "kind": "target", "question": q.question,
                 "expectations_json": json.dumps(q.expectations()), "persona": q.persona} for q in qs
            ]
            scores[rid] = [StoreWriter._score_row(s) for s in checks]
            self._obs[rid] = [Observation.from_json(o.to_json()) for o in obs]
            for i in range(len(ids)):
                # Independent failures for the existing RT-1 control selection.
                key = {"run_id": rid, "question_id": f"control-{i}"}
                questions[rid].append({**questions[rid][0], **key})
                scores[rid].append({**key, "check_id": "rows_match", "outcome": "fail", "repeat": 0})
        super().__init__(runs, questions, scores, [{**fix, "applied_at": APPLIED}])
        self.row = proposal.to_row()
        self.applications[0]["proposal_hash"] = proposal_hash(self.row)
        self.calls = Counter()

    def scores(self, run_id):
        self.calls["scores", run_id] += 1
        return self._scores[run_id]

    def observations(self, run_id):
        self.calls["observations", run_id] += 1
        return self._obs[run_id]

    def recommendations(self, run_id):
        self.calls["recommendations", run_id] += 1
        return [Recommendation.from_row(self.row)] if run_id == sd.RUN else []

    def recommendation_row(self, rec):
        assert rec == self.row["recommendation_id"]
        return Recommendation.from_row(self.row)

    def publish(self):
        assert verify(RUN_2, SimpleNamespace(store=self, now=lambda: T0 + timedelta(days=3)), "succeeded") == 1
        row, = self.written
        assert all(n == 1 for n in self.calls.values())
        detail = json.loads(row["detail_json"])
        direct = detail.get("direct")
        if direct is not None:
            assert detail["pair_hash"] == pair_hash(self.applications[0]["proposal_hash"], APPLIED,
                                                    row["before_run_id"], RUN_2, direct)
        return row["result"], direct


@pytest.mark.parametrize("pin", [None, "d" * 64])
def test_publication_cannot_credit_a_regraded_or_unpinned_proposal(pin):
    before = _packet(SALES, n=6)
    store = _Published(before, _packet(NET, RUN_2, n=6), _freeze(before))
    store.applications[0]["proposal_hash"] = pin
    official, direct = store.publish()
    assert official == "verified"
    assert direct is None


def test_frozen_links_survive_restart_without_copying_answers_or_queries():
    before = _packet(SALES, repeats=2, n=2)
    rec = _freeze(before)
    assert Recommendation.from_row(rec.to_row()) == Recommendation.from_json(rec.to_json()) == rec
    prediction = rec.expected_effect.prediction
    assert prediction.kind == "agent_calculation"
    assert [(link.question_id, link.repeat) for link in prediction.links] == [
        ("sale-0", 1), ("sale-0", 2), ("sale-1", 1), ("sale-1", 2)]
    assert len({link.evidence_hash for link in prediction.links}) == 4
    doc = rec.to_row()["expected_effect_json"]
    assert not any(s in doc for s in ("SELECT", "trace-", "4,500,000", "requirement_hash", "group-1", sd.AGENT))
    before[2].reverse()
    before[3].reverse()
    assert _freeze(before) == rec
    store = _Published(before, _packet(NET, RUN_2, repeats=2, n=2), rec)
    effect = json.loads(store.row["expected_effect_json"])
    effect["prediction"]["links"].reverse()
    store.row["expected_effect_json"] = json.dumps(effect)
    assert store.publish()[1] == {
        "schema_version": 1, "kind": "agent_calculation", "recovered": 2, "still_missing": 0, "excluded": 0,
        "reason": None}


@pytest.mark.parametrize("change", ["holdout", "inferred", "wrong_group", "turn", "trace", "identity", "missing",
                                    "duplicate", "disputed", "unreviewed", "incomplete", "contamination", "unlinked"])
def test_no_prediction_without_exact_reviewed_attempts(change):
    before = _packet(SALES, repeats=2)
    run, questions, checks, observations = before
    review = next(s for s in checks if s.check_id == "reference_wrong" and s.repeat == 1)
    if change in ("holdout", "inferred"):
        questions[0] = questions[0].model_copy(update={"holdout": True} if change == "holdout"
                                                else {"key_strength": "inferred"})
    elif change == "wrong_group":
        observations[0].run_as = "other"
    elif change == "turn":
        review.turn = 1
    elif change == "trace":
        review.trace_id = observations[1].trace_id
    elif change == "identity":
        observations[0].identity = "other"
    elif change == "missing":
        observations.pop()
    elif change == "duplicate":
        checks.append(review)
    elif change == "disputed":
        review.evidence["pick"] = "both_right"
    elif change == "unreviewed":
        checks.remove(review)
    elif change == "incomplete":
        observations[0].result.clear()
    elif change == "contamination":
        run["config_json"] = json.dumps({**json.loads(run["config_json"]),
                                         "contaminated": [{"question_id": questions[0].id, "asset_ref": "table:test"}]})
    else:
        observations[0].handoff.agent_id = "another"
    assert _freeze(before).expected_effect.prediction is None


@pytest.mark.parametrize("after,expected", [
    (NET, (1, 0)), (SALES, (0, 1)), ({**NET, "answer": SALES["answer"]}, (0, 1)),
    ({**NET, "answer": "Northeast net sales were not $4,200,000."}, None),
    ({**NET, "answer": "Northeast net sales were €4,200,000."}, None),
    ({**NET, "answer": "Northeast net sales were $4M."}, None),
    ({**NET, "answer": "Northeast net sales were $4,500,000. Correction: $4,200,000."}, None),
    ({**NET, "answer": "No figure available."}, None), ({**NET, "result_formula": None}, None),
    ({**NET, "handoff": None}, None),
])
def test_recovery_requires_the_linked_calculation_and_stated_result(after, expected):
    before = _packet(SALES)
    _, direct = _Published(before, _packet(after, RUN_2), _freeze(before)).publish()
    if expected is None:
        assert direct["reason"] and direct["excluded"] == 1
        assert direct["recovered"] is direct["still_missing"] is None
    else:
        assert (direct["recovered"], direct["still_missing"]) == expected
        assert direct["reason"] is None and direct["excluded"] == 0


@pytest.mark.parametrize("before,after,official,counts", [
    (MISSING, CITED, "no_effect", (6, 0)),
    (WRONG, MISSING, "verified", (0, 6)),
    (MISSING, {**CITED, "cited": ["refunds"]}, "no_effect", (6, 0)),
    (MISSING, {**CITED, "expected": ["orders"]}, "no_effect", (None, None)),
])
def test_specific_citation_proof_never_changes_the_official_result(before, after, official, counts):
    first = _packet(before, n=6)
    rec = _freeze(first, citation=True)
    result, direct = _Published(first, _packet(after, RUN_2, n=6), rec).publish()
    assert result == official
    assert direct["kind"] == "required_citation"
    assert (direct["recovered"], direct["still_missing"]) == counts
    assert direct["excluded"] == (6 if counts[0] is None else 0)


@pytest.mark.parametrize("change", ["period", "group", "version", "before_trace", "query", "grader", "reused",
                                    "statement", "conflicting_review",
                                    "early", "missing", "combined", "target", "legacy", "unknown"])
def test_partial_or_crossed_evidence_cannot_certify_a_recovery(change):
    before, now = _packet(SALES), _packet(NET, RUN_2)
    store = _Published(before, now, _freeze(before))
    row = next(s for s in store._scores[RUN_2] if s["check_id"] == "rows_match" and s["repeat"])
    if change == "period":
        store._questions[RUN_2][0]["question"] += " Next month?"
    elif change == "group":
        store._obs[RUN_2][0].identity = "crossed"
    elif change == "version":
        store.runs[RUN_2]["question_set_version"] = "b" * 64
    elif change == "before_trace":
        store._obs[sd.RUN][0].trace_id = "replaced"
    elif change == "query":
        store._obs[sd.RUN][0].query_items[0].sql = "SELECT 1"
    elif change == "statement":
        store._obs[RUN_2][0].query_items[0].statement_id = "different-statement"
    elif change == "conflicting_review":
        review = next(s for s in store._scores[RUN_2] if s["check_id"] == "reference_wrong" and s["repeat"])
        review["evidence_json"] = json.dumps({"schema_version": 1, "pick": "reference_wrong"})
    elif change == "grader":
        row["grader_ref"] = "new"
    elif change == "reused":
        row["trace_id"] = store._obs[RUN_2][0].trace_id = store._obs[sd.RUN][0].trace_id
    elif change == "early":
        store.runs[RUN_2]["started_at"] = APPLIED
    elif change == "missing":
        store._obs[RUN_2].clear()
    elif change == "combined":
        store._scores[RUN_2].remove(row)
    elif change == "target":
        store._obs[RUN_2][0].handoff.agent_id = "other"
    else:
        effect = json.loads(store.row["expected_effect_json"])
        if change == "legacy":
            del effect["prediction"]
        else:
            effect["prediction"]["schema_version"] = 2
        store.row["expected_effect_json"] = json.dumps(effect)
    _, direct = store.publish()
    if change in ("unknown", "legacy"):
        assert direct is None and not store.calls["observations", RUN_2]
    else:
        assert direct["reason"] and direct["excluded"] == 1
        assert direct["recovered"] is direct["still_missing"] is None


@pytest.mark.parametrize("change", ["boolean", "extra", "duplicate", "gap", "combined", "mixed_version", "partial",
                                    "explicit_null",
                                    "wrong_requirement"])
def test_unsupported_predictions_do_not_discard_the_legacy_membership(change):
    doc = _freeze(_packet(SALES, n=2, repeats=2)).expected_effect.model_dump()
    prediction = doc["prediction"]
    links = prediction["links"]
    if change == "boolean":
        prediction["schema_version"] = True
    elif change == "extra":
        links[0]["unknown"] = "unreviewed"
    elif change == "duplicate":
        links.append(links[0])
    elif change == "gap":
        links[0]["repeat"] = 4
    elif change == "combined":
        links[0]["repeat"] = 0
    elif change == "mixed_version":
        links[0]["grader_ref"] = "different"
    elif change == "partial":
        links.pop()
    elif change == "explicit_null":
        links[0]["requirement_hash"] = None
    else:
        links[0]["requirement_hash"] = "0" * 64
    assert ExpectedEffect.model_validate(doc).model_dump() == {"schema_version": 1, "question_ids": ["sale-0", "sale-1"]}


@pytest.mark.parametrize("change", ["before", "after", "scope", "bench", "rolling", "access", "trace", "ambiguous"])
def test_unproven_asking_window_scope_or_access_is_not_recovery(change):
    citation = change in ("access", "trace", "ambiguous")
    first = _packet(MISSING if citation else SALES)
    now = _packet(CITED if citation else NET, RUN_2)
    rec = _freeze(first, citation=citation)
    if change == "before":
        first[3][0].completed_at = APPLIED + timedelta(seconds=1)
        assert _freeze(first).expected_effect.prediction is None
        return
    if change == "after":
        now[3][0].asked_at = APPLIED - timedelta(seconds=1)
    elif change == "scope":
        now[0]["scope"] = "other"
    elif change == "bench":
        now[0]["config_json"] = json.dumps({**json.loads(now[0]["config_json"]), "benchmark_key": "changed"})
    elif change == "rolling":
        first[1][0] = first[1][0].model_copy(update={"reference_sql": "SELECT CURRENT_DATE()"})
        assert _freeze(first).expected_effect.prediction is None
        return
    else:
        exists = next(s for s in now[2] if s.check_id == "source_exists" and s.repeat)
        if change == "access":
            exists.outcome = "not_evaluable"
            exists.reason = "no_metadata_access"
        elif change == "trace":
            exists.trace_id = "other-trace"
        else:
            exists.evidence = {}
    _, direct = _Published(first, now, rec).publish()
    assert direct["reason"] and direct["recovered"] is direct["still_missing"] is None


def test_a_partial_retest_excludes_the_whole_unread_question_not_its_neighbor():
    before, now = _packet(SALES, n=2, repeats=2), _packet(NET, RUN_2, n=2, repeats=2)
    now[3].pop()
    _, direct = _Published(before, now, _freeze(before)).publish()
    assert direct == {"schema_version": 1, "kind": "agent_calculation", "recovered": 1,
                      "still_missing": 0, "excluded": 1, "reason": "incomplete"}


@pytest.mark.parametrize("error", [OSError("incomplete"), SqlError(access_denied=True)])
def test_reused_full_run_prediction_and_missing_optional_read_do_not_change_rt1(error):
    before, now = _packet(SALES, n=6), _packet(NET, RUN_2, n=6)
    rec = _freeze(before)
    store = _Published(before, now, rec)
    store.runs[RUN_2] = now[0]  # no explicit retest record; use the awaiting application
    result, direct = store.publish()
    assert result == "verified" and direct["recovered"] == 6 and not store.calls["recommendations", sd.RUN]

    def unavailable(_):
        raise error

    store = _Published(before, now, rec)
    store.observations = unavailable
    result, direct = store.publish()
    assert result == "verified" and direct["recovered"] is None and direct["reason"] == "unavailable"

    store = _Published(before, now, rec)
    store.recommendations = unavailable
    assert store.publish() == ("verified", None)
