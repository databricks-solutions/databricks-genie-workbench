"""Verify after apply, the engine side (uc 1.20, mlflow_conventions 1.12).

A retest asks the fixes' questions from the before run's pinned dataset and every
question of the set's must-never-break dataset, each row with its own kind.
AC-WI-UX2-19.3, 19.4: the verdict's precedence and the one-sided exact sign test.
Publish writes one verifications row per fix.
A full run of the set verifies an applied fix still awaiting a retest.
A record prepare can't match is refused before any clear or ask.
The question sets are synthetic; MLflow is the wi_m2_03 fake.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from types import SimpleNamespace

import pytest
import yaml

from genie_one_eval.contracts.recommendation import Recommendation, recommendation_id
from genie_one_eval.datasets.mlflow_uc import pin_version
from genie_one_eval.pipeline import run_all
from genie_one_eval.verify import retest as retests
from genie_one_eval.verify import verdict as v

from .helpers import load_fixture
from .test_wi_m1_08_job_phases import Q01_SQL, Q13_SQL, QS_PATH, RUN_1, RUN_2, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import FOLDER, YAML_DATASET, FakeDataset, fake_mlflow  # noqa: F401 (fixture)

RUN_3 = "5d6e7f80-9a0b-4c1d-8e2f-3a4b5c6d7e8f"
RUN_4 = "6e7f8091-a0b1-4c2d-9e3f-4a5b6c7d8e9f"
MNB_PATH = "/Volumes/main/genie_one_eval/question_sets/demo-never-break.yaml"
REC = "e" * 64


# ── AC-WI-UX2-19.3, 19.4: the verdict ────────────────────────────────────────


def _ids(n):
    return [f"q{i}" for i in range(n)]


def _controlled(before, now, n=4):
    """RT-1 (uc 1.64): a fix's readings with an unselected control of ``n`` questions, failing before and still failing
    now (the control recovers nothing). Returns (before, now, control ids)."""
    ctl = [f"c{i}" for i in range(n)]
    return {**before, **dict.fromkeys(ctl, "fail")}, {**now, **dict.fromkeys(ctl, "fail")}, ctl


def test_wi_ux2_19_sign_test_4_of_4_is_verified_and_3_of_3_is_not_enough():
    """G-REC-06; the frontend reads the same verdicts in G-REC-11 (`genie-one-eval-v2.test.ts`). RT-1: Verified needs the
    control; 4 of 4 against a control that recovers none is Verified, and the sign test is unchanged."""
    before = {f"q{i}": "fail" for i in range(4)}
    now = {f"q{i}": "pass" for i in range(4)}
    b, n, ctl = _controlled(before, now)
    four = v.decide(list(before), b, n, v.Guard(v.CHECKED), ctl)
    three = v.decide(list(before)[:3], b, n, v.Guard(v.CHECKED), ctl)

    assert (four.p_value, float(four.p_value), four.result) == (Fraction(1, 16), 0.0625, v.VERIFIED)
    assert (three.p_value, float(three.p_value), three.result) == (Fraction(1, 8), 0.125, v.NOT_ENOUGH_EVIDENCE)
    # MIN_READ also blocks three gains. In the opposite direction only the sign
    # test distinguishes 3 regressions (p=1/8) from 4 (p=1/16) with a flat control.
    assert v.decide(_ids(3), n, b, v.Guard(v.CHECKED), ctl).result == v.NOT_ENOUGH_EVIDENCE
    assert v.decide(_ids(4), n, b, v.Guard(v.CHECKED), ctl).result == v.REGRESSED
    assert v.sign_test(0, 0) is None and v.sign_test(5, 6) == Fraction(7, 64)
    # 5 of 6 against a control that recovers none: Fisher's exact p = 1/42, clearly more than the control.
    six = {f"q{i}": "fail" for i in range(5)} | {"q5": "pass"}
    b6, n6, ctl6 = _controlled(six, {f"q{i}": "pass" for i in range(5)} | {"q5": "fail"})
    five_of_six = v.decide(_ids(6), b6, n6, v.Guard(v.CHECKED), ctl6)
    assert (five_of_six.improved, five_of_six.changed, five_of_six.result) == (5, 6, v.VERIFIED)
    assert five_of_six.p_better == Fraction(1, 42)


@pytest.mark.parametrize(("before", "now", "guard", "result"), [
    # a must-never-break break wins whatever the fix did
    ({q: "fail" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.CHECKED, ("g1",)), v.REGRESSED),
    # nothing read in both runs: never "no effect"
    ({}, {q: "pass" for q in _ids(6)}, v.Guard(v.CHECKED), v.NOT_ENOUGH_EVIDENCE),
    ({q: "pass" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.CHECKED), v.NO_EFFECT),
    ({q: "pass" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.NO_SET), v.NO_EFFECT),
    # nothing changed, but a break can't be ruled out: regressed would outrank no effect
    ({q: "pass" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.UNPROVEN, (), ("g1",)), v.NOT_ENOUGH_EVIDENCE),
    ({q: "pass" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.NOT_READ), v.NOT_ENOUGH_EVIDENCE),
    # enough improved, but the must-never-break check can't show they held
    ({q: "fail" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.UNPROVEN, (), ("g1",)), v.NOT_ENOUGH_EVIDENCE),
    ({q: "fail" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.NOT_READ), v.NOT_ENOUGH_EVIDENCE),
    ({q: "fail" for q in _ids(6)}, {q: "pass" for q in _ids(6)}, v.Guard(v.NO_SET), v.VERIFIED),
    # the fix's own questions went wrong more than right: Worse (uc 1.62; the stored word is regressed)
    ({q: "pass" for q in _ids(6)}, {q: "fail" for q in _ids(6)}, v.Guard(v.CHECKED), v.REGRESSED),
])
def test_wi_ux2_19_verdict_precedence(before, now, guard, result):
    """G-REC-05; the frontend reads the same verdicts in G-REC-11 (`genie-one-eval-v2.test.ts`). With the control set."""
    b, n, ctl = _controlled(before, now)
    assert v.decide(_ids(6), b, n, guard, ctl).result == result


def test_wi_ux2_19_questions_not_read_in_either_run_are_left_out():
    before = {"q0": "fail", "q1": "fail", "q2": "fail", "q3": "fail", "q4": "not_evaluable"}
    now = {"q0": "pass", "q1": "pass", "q2": "pass", "q3": "pass", "q5": "fail"}

    b, n, ctl = _controlled(before, now)
    got = v.decide(["q0", "q1", "q2", "q3", "q4", "q5"], b, n, v.Guard(v.CHECKED), ctl)

    assert (got.read_in_both, got.improved, got.changed, got.result) == (4, 4, 4, v.VERIFIED)


@pytest.mark.parametrize(("now", "earlier", "status", "breaks", "unproven"), [
    ({"g1": "fail"}, {"g1": "pass"}, v.CHECKED, ("g1",), ()),
    ({"g1": "fail"}, {}, v.UNPROVEN, (), ("g1",)),            # Wrong, no earlier reading
    ({}, {"g1": "pass"}, v.UNPROVEN, (), ("g1",)),            # right then, not read now: may hide a break
    ({}, {"g1": "fail"}, v.CHECKED, (), ()),                  # wrong then: it can't break
    ({}, {}, v.CHECKED, (), ()),                              # read in neither run
    ({"g1": "pass"}, {}, v.CHECKED, (), ()),
    ({"g1": "fail"}, {"g1": "fail"}, v.CHECKED, (), ()),
])
def test_wi_ux2_19_the_must_never_break_check(now, earlier, status, breaks, unproven):
    got = v.guard(["g1"], now, earlier)

    assert (got.status, got.breaks, got.unproven) == (status, breaks, unproven)


# ── the record ───────────────────────────────────────────────────────────────

def _record(**over):
    record = {"schema_version": 1, "recommendation_ids": [REC], "question_ids": ["q01", "q13"],
              "fixes": [{"recommendation_id": REC, "question_ids": ["q01", "q13"], "before_run_id": RUN_1,
                         "applied_at": "2026-11-10T10:00:00+00:00"}],
              "target_version": "a" * 64, "must_never_break_ref": None}
    record.update(over)
    return record


@pytest.mark.parametrize("bad", [
    {"schema_version": 2}, {"recommendation_ids": [REC.upper()]}, {"question_ids": ["q13", "q01"]},
    {"question_ids": ["q01"]}, {"question_ids": []}, {"fixes": []}, {"target_version": ""},
    {"must_never_break_ref": 5}, {"extra": 1}])
def test_wi_ux2_19_a_record_not_of_the_contracts_shape_is_refused(bad):
    """G-REC-07: an empty question list among them."""
    with pytest.raises(ValueError):
        retests.parse({"retest": _record(**bad)})
    with pytest.raises(retests.RetestRefused, match="^retest record_invalid$"):
        retests.recorded({"retest": _record(**bad)})


def test_wi_ux2_19_no_record_is_no_retest_and_a_good_one_parses():
    assert retests.parse({"schema_version": 1}) is None
    got = retests.parse({"retest": _record()})
    assert (got.question_ids, got.fixes[0].applied_at.tzinfo is not None) == (("q01", "q13"), True)


def _pinned(kind, ids, digest="a" * 64):
    return SimpleNamespace(kind=kind, digest=digest, questions=[SimpleNamespace(id=i) for i in ids])


@pytest.mark.parametrize(("target", "guard", "reason"), [
    (_pinned("must_never_break", ["q01", "q13"]), None, "not_target"),
    (_pinned("target", ["q01", "q13"], digest="b" * 64), None, "version_changed"),
    (_pinned("target", ["q13"]), None, "question_missing"),
    (_pinned("target", ["q01", "q13"]), _pinned("target", ["n1"]), "must_never_break_kind"),
    (_pinned("target", ["q01", "q13"]), _pinned("must_never_break", []), "must_never_break_empty"),
    (_pinned("target", ["q01", "q13"]), _pinned("must_never_break", ["q13"]), "question_in_both"),
])
def test_wi_ux2_19_prepare_refuses_what_it_cant_match(target, guard, reason):
    """G-REC-07: a question not in the set (question_missing) among them."""
    with pytest.raises(retests.RetestRefused, match=f"^retest {reason}$"):
        retests.questions(retests.parse({"retest": _record()}), target, guard)


# ── publish's reads, over an in-memory store ─────────────────────────────────

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
GUARD_DATASET = "main.genie_one_eval.dataset_demo_airline__must_never_break"


class _Store:
    """What verify reads and writes, from plain rows."""

    def __init__(self, runs, questions, scores, applications, verifications=(), effects=None, calibrations=()):
        self.runs = {r["run_id"]: r for r in runs}
        self._questions, self._scores = questions, scores
        self.applications, self._verifications = list(applications), list(verifications)
        self.effects = effects or {}
        self._calibrations = list(calibrations)  # uc 1.34 rows (run_id, judge, status, reason, pairs, kappa); none by default
        self.written: list[dict] = []

    def calibrations(self, run_id):  # the real store's read (store/reader.py): the run's judge rows
        return [dict(c) for c in self._calibrations if c["run_id"] == run_id]

    def diagnoses(self, run_id):  # The held-out line reads a before run's diagnoses; these fixtures place none
        return []

    def get_run(self, run_id):
        return self.runs.get(run_id)

    def select(self, table, **where):  # 5.2: prepare reads a dataset run's zone from its scope (pipeline._run_zone)
        if table.name == "scopes":
            return [{"scope_id": where.get("scope_id"), "version": 1,
                     "definition_json": '{"user_timezone": "America/New_York"}'}]
        return []

    def runs_of_identity(self, identity):
        return sorted((r for r in self.runs.values() if r["eval_identity"] == identity), key=lambda r: r["run_id"])

    def questions(self, run_id):
        return self._questions.get(run_id, [])

    def questions_of_kind(self, kind):
        return [{**q, "run_id": run_id} for run_id, rows in sorted(self._questions.items())
                for q in rows if q["kind"] == kind]

    def scores(self, run_id):
        return [{"question_id": q, "check_id": "rows_match", "repeat": 0, "outcome": o}
                for q, o in self._scores.get(run_id, {}).items()]

    def fix_applications(self, rec):
        return sorted((a for a in self.applications if a["recommendation_id"] == rec), key=lambda a: a["applied_at"])

    def all_fix_applications(self):
        return sorted(self.applications, key=lambda a: (a["recommendation_id"], a["applied_at"]))

    def verifications(self, rec, *, headers):
        assert headers and all(rid == run["run_id"] for rid, run in headers.items())
        # This rule fixture supplies already selected legacy verdicts.
        return [r for r in self._verifications if r["recommendation_id"] == rec]

    def recommendation_row(self, rec):
        ids = self.effects.get(rec)
        return None if ids is None else SimpleNamespace(expected_effect=SimpleNamespace(question_ids=ids))

    def upsert_verifications(self, rows):
        self.written.extend(rows)


def _run(run_id, *, at, config=None, version="v1", repeats=2, status="succeeded"):
    return {"run_id": run_id, "status": status, "eval_identity": "app", "scope": "demo-airline", "repeats": repeats,
            "question_set_version": version, "started_at": at - timedelta(minutes=5), "finished_at": at,
            "config_json": json.dumps(config or {"schema_version": 1})}


def _qs(ids, kind="target", text="Synthetic {}?"):
    # CD2f: these questions are graded by rows_match (their scores are), so each carries reference SQL.
    return [{"question_id": q, "kind": kind, "question": text.format(q),
             "expectations_json": '{"schema_version": 1, "reference_sql": "SELECT 1"}'} for q in ids]


FIX4 = ("q0", "q1", "q2", "q3")
# RT-1 (uc 1.64): the control, four questions that fail in the before run, are not the fix's, and still fail in the
# retest, so the fix recovers clearly more than its control (Fisher's exact p = 1/70).
CTL4 = ("c0", "c1", "c2", "c3")


def _verify_retest(*, before=None, guard_runs=(), now_guard=None, before_version="v1", control_now=None):
    """R1 before (every fix question wrong, the control failing), the guard runs, the fix applied at T0+2d, and RUN_3, a
    retest at T0+3d answering every fix question right, the control still wrong, and the guard questions as ``now_guard``."""
    applied = T0 + timedelta(days=2)
    record = _record(recommendation_ids=[REC], question_ids=list(FIX4), must_never_break_ref=GUARD_DATASET,
                     fixes=[{"recommendation_id": REC, "question_ids": list(FIX4), "before_run_id": RUN_1,
                             "applied_at": applied.isoformat()}])
    now_guard = {"g1": "pass"} if now_guard is None else now_guard
    runs = [before or _run(RUN_1, at=T0, version=before_version), *(r for r, _, _ in guard_runs),
            _run(RUN_3, at=T0 + timedelta(days=3), config={"schema_version": 1, "retest": record})]
    questions = {RUN_1: _qs(FIX4) + _qs(CTL4), RUN_3: _qs(FIX4) + _qs(CTL4) + _qs(now_guard, "must_never_break")}
    scores = {RUN_1: {**dict.fromkeys(FIX4, "fail"), **dict.fromkeys(CTL4, "fail")},
              RUN_3: {**dict.fromkeys(FIX4, "pass"), **(control_now or dict.fromkeys(CTL4, "fail")), **now_guard}}
    for run, asked, read in guard_runs:
        questions[run["run_id"]], scores[run["run_id"]] = asked, read
    store = _Store(runs, questions, scores,
                   [{"recommendation_id": REC, "applied_at": applied, "before_run_id": RUN_1}])
    from genie_one_eval.verify.publish import verify

    assert verify(RUN_3, SimpleNamespace(store=store, now=lambda: T0 + timedelta(days=4)), "succeeded") == 1
    (row,) = store.written
    return row, json.loads(row["must_never_break_breaks"])


def _guard_run(run_id, at, read, text="Synthetic {}?", pinned=True, **kw):
    config = {"schema_version": 1, **({"dataset_ref": GUARD_DATASET} if pinned else {})}
    return (_run(run_id, at=at, config=config, **kw), _qs(read, "must_never_break", text), read)


@pytest.mark.parametrize("pinned", [True, False])  # a run with no experiment folder pins no dataset
def test_wi_ux2_19_a_retest_with_an_earlier_reading_held_is_verified(pinned):
    row, breaks = _verify_retest(guard_runs=[_guard_run(RUN_2, T0 + timedelta(days=1), {"g1": "pass"}, pinned=pinned)])

    assert (row["improved"], row["changed"], row["p_value"], row["result"]) == (4, 4, 0.0625, v.VERIFIED)
    assert breaks == {"schema_version": 1, "question_ids": [], "status": v.CHECKED, "unproven_ids": []}


def _verify_full(*, guard_runs=(), verifications=()):
    """R1 before (every fix question wrong), the guard runs, the fix applied at T0+2d, and RUN_3, a
    full run of the set started after it, answering every fix question right."""
    applied = T0 + timedelta(days=2)
    runs = [_run(RUN_1, at=T0), *(r for r, _, _ in guard_runs), _run(RUN_3, at=T0 + timedelta(days=3))]
    questions = {RUN_1: _qs(FIX4) + _qs(CTL4), RUN_3: _qs(FIX4) + _qs(CTL4)}
    scores = {RUN_1: {**dict.fromkeys(FIX4, "fail"), **dict.fromkeys(CTL4, "fail")},
              RUN_3: {**dict.fromkeys(FIX4, "pass"), **dict.fromkeys(CTL4, "fail")}}
    for run, asked, read in guard_runs:
        questions[run["run_id"]], scores[run["run_id"]] = asked, read
    store = _Store(runs, questions, scores, [{"recommendation_id": REC, "applied_at": applied, "before_run_id": RUN_1}],
                   verifications, effects={REC: FIX4})
    from genie_one_eval.verify.publish import verify

    written = verify(RUN_3, SimpleNamespace(store=store, now=lambda: T0 + timedelta(days=4)), "succeeded")
    return written, store.written


@pytest.mark.parametrize("pinned", [True, False])
def test_wi_ux2_19_a_full_run_of_a_set_with_a_must_never_break_run_never_reads_as_no_set(pinned):
    _, (row,) = _verify_full(guard_runs=[_guard_run(RUN_2, T0 + timedelta(days=1), {"g1": "pass"}, pinned=pinned)])

    assert (json.loads(row["must_never_break_breaks"])["status"], row["result"]) == (v.NOT_READ, v.NOT_ENOUGH_EVIDENCE)


def test_wi_ux2_19_a_full_run_of_a_set_with_none_is_no_set_and_verified():
    _, (row,) = _verify_full()

    assert (json.loads(row["must_never_break_breaks"])["status"], row["result"]) == (v.NO_SET, v.VERIFIED)


def test_wi_ux2_19_a_retest_that_asked_must_never_break_questions_is_no_sets_must_never_break_run():
    retest = {"schema_version": 1, "retest": _record()}
    asked = (_run(RUN_2, at=T0 + timedelta(days=1), config=retest), _qs({"g1"}, "must_never_break"), {"g1": "pass"})

    _, (row,) = _verify_full(guard_runs=[asked])

    assert (json.loads(row["must_never_break_breaks"])["status"], row["result"]) == (v.NO_SET, v.VERIFIED)


def test_wi_ux2_19_a_target_row_of_the_same_question_id_is_no_must_never_break_reading():
    target = (_run(RUN_2, at=T0 + timedelta(days=1)), _qs({"g1"}), {"g1": "pass"})

    row, breaks = _verify_retest(guard_runs=[target], now_guard={"g1": "fail"})

    assert (breaks["status"], breaks["unproven_ids"], row["result"]) == (v.UNPROVEN, ["g1"], v.NOT_ENOUGH_EVIDENCE)


def test_wi_ux2_19_a_full_runs_repaired_publish_rewrites_its_own_verdict_and_skips_another_runs():
    own = {"recommendation_id": REC, "retest_run_id": RUN_3, "verified_at": T0 + timedelta(days=3, hours=1)}
    other = {**own, "retest_run_id": RUN_4}

    assert [r["retest_run_id"] for r in _verify_full(verifications=[own])[1]] == [RUN_3]
    assert _verify_full(verifications=[own, other]) == (0, [])


def test_wi_ux2_19_a_guard_question_right_before_and_wrong_now_regresses():
    row, breaks = _verify_retest(guard_runs=[_guard_run(RUN_2, T0 + timedelta(days=1), {"g1": "pass"})],
                                 now_guard={"g1": "fail"})

    assert (row["result"], breaks["question_ids"]) == (v.REGRESSED, ["g1"])


@pytest.mark.parametrize("guard_run", [
    _guard_run(RUN_2, T0 + timedelta(days=2, hours=1), {"g1": "pass"}),           # finished after the application
    _guard_run(RUN_2, T0 + timedelta(days=1), {"g1": "pass"}, repeats=3),         # another number of repeats
    _guard_run(RUN_2, T0 + timedelta(days=1), {"g1": "pass"}, text="Changed {}?"),  # another question text
    _guard_run(RUN_2, T0 + timedelta(days=1), {"g1": "pass"}, status="failed"),   # not ready
])
def test_wi_ux2_19_an_unlike_earlier_reading_is_no_reading(guard_run):
    row, breaks = _verify_retest(guard_runs=[guard_run], now_guard={"g1": "fail"})

    assert (breaks["status"], breaks["unproven_ids"], row["result"]) == (v.UNPROVEN, ["g1"], v.NOT_ENOUGH_EVIDENCE)


@pytest.mark.parametrize("before", [
    _run(RUN_1, at=T0, version="v0"), _run(RUN_1, at=T0, repeats=3), _run(RUN_1, at=T0, status="failed")])
def test_wi_ux2_19_a_before_run_the_retest_isnt_like_reads_nothing(before):
    row, _ = _verify_retest(before=before, guard_runs=[_guard_run(RUN_2, T0 + timedelta(days=1), {"g1": "pass"})])

    assert (row["changed"], row["result"]) == (0, v.NOT_ENOUGH_EVIDENCE)


# ── end to end: a set, its must-never-break run, a fix and its retest ────────

def _mnb_yaml() -> bytes:
    q13, q01 = load_fixture("q13"), load_fixture("q01")
    return yaml.safe_dump({"schema_version": 1, "scope": "demo-airline", "kind": "must_never_break", "questions": [
        {"id": "n13", "question": q13["question"], "reference_sql": Q13_SQL},
        {"id": "n01", "question": q01["question"], "reference_sql": Q01_SQL}]}).encode()


def _config(ref, **kw):
    from ._run_config import run_config

    return run_config(question_set_ref=ref, catalog="main", warehouse_id="wh-1", experiment_folder=FOLDER, **kw)


def _row(w, table, run_id):
    return [r for r in w.engine.table(table).rows if r["run_id"] == run_id]


def _set_runs(w, guard: bool = True):
    """RUN_1, a target run of the demo YAML; RUN_2 (``guard``), the set's must-never-break run."""
    run_all(RUN_1, _config(QS_PATH), _start(w, run_id=RUN_1, config=_config(QS_PATH)))
    if guard:
        w.fake_files.files[MNB_PATH] = _mnb_yaml()
        run_all(RUN_2, _config(MNB_PATH), _start(w, run_id=RUN_2, config=_config(MNB_PATH)))


def _fix(s, question_ids=("q01", "q13"), table="t100_segment") -> str:
    target, category, lever = f"table:demo_catalog.demo_commercial_gold.{table}", "missing_context", "comment"
    rec = Recommendation.model_validate({
        "recommendation_id": recommendation_id(RUN_1, lever, target, category), "run_id": RUN_1, "theme_id": None,
        "category": category, "lever": lever, "action": "add_comment", "target_ref": target,
        "owner_role": "source_owner", "owner_ref": "synthetic-owners", "proposed_content": "-- synthetic",
        "evidence": {"schema_version": 1, "category": category, "step": 2, "question_ids": list(question_ids), "items": []},
        "expected_effect": {"schema_version": 1, "question_ids": list(question_ids)}, "reach": "asset",
        "prerequisites": {"schema_version": 1, "items": []}, "confidence": "Likely",
        "verification_status": "pending", "rank_score": None})
    s.store.upsert_recommendations([rec])
    return rec.recommendation_id


def _apply(w, rec: str, at: datetime, before: str | None = RUN_1) -> None:
    w.engine.table("fix_applications").rows.append(
        {"recommendation_id": rec, "applied_by": "admin", "applied_at": at.isoformat(), "before_run_id": before})


def _retest(w, rec: str, at: datetime, *, guard_ref: str | None, question_ids=("q01", "q13"), version=None,
            refused: str | None = None):
    record = _record(recommendation_ids=[rec], question_ids=sorted(question_ids), must_never_break_ref=guard_ref,
                     target_version=version or _row(w, "runs", RUN_1)[0]["question_set_version"],
                     fixes=[{"recommendation_id": rec, "question_ids": sorted(question_ids),
                             "before_run_id": RUN_1, "applied_at": at.isoformat()}])
    config = _config(YAML_DATASET)
    s = _start(w, run_id=RUN_3, config=config)
    (row,) = _row(w, "runs", RUN_3)
    row["config_json"] = json.dumps({**json.loads(row["config_json"]), "retest": record}, sort_keys=True)  # keeps the start's asker
    if refused is None:
        try:
            run_all(RUN_3, config, s)
        except retests.RetestRefused as exc:
            raise AssertionError(f"the retest was refused: {exc}") from None
    else:
        with pytest.raises(retests.RetestRefused, match=f"^retest {refused}$"):
            run_all(RUN_3, config, s)
    (row,) = _row(w, "runs", RUN_3)
    return row


def _guard_ref(w) -> str:
    return json.loads(_row(w, "runs", RUN_2)[0]["config_json"])["dataset_ref"]


def _verifications(w):
    return w.engine.table("verifications").rows


def test_wi_ux2_19_a_retest_asks_the_fix_and_guard_questions_and_writes_its_verdict(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    _set_runs(w)
    rec = _fix(_start(w, run_id=RUN_4))
    at = datetime.now(timezone.utc)
    _apply(w, rec, at)

    row = _retest(w, rec, at, guard_ref=_guard_ref(w))

    assert (row["status"], row["error"]) == ("succeeded", None)
    kinds = sorted((q["question_id"], q["kind"]) for q in _row(w, "questions", RUN_3))
    assert kinds == [("n01", "must_never_break"), ("n13", "must_never_break"), ("q01", "target"), ("q13", "target")]
    assert json.loads(row["config_json"])["retest"]["recommendation_ids"] == [rec]  # prepare kept the record
    tags, guard_dataset = f.runs[-1]["tags"], f.datasets[_guard_ref(w)]
    assert (tags["g1e.must_never_break_version"], tags["g1e.must_never_break_dataset_id"]) == (
        pin_version(guard_dataset.rows), guard_dataset.dataset_id)
    assert _guard_ref(w).endswith(f"__v{hashlib.sha256(_mnb_yaml()).hexdigest()[:8]}__must_never_break")
    (verdict,) = _verifications(w)
    breaks = json.loads(verdict["must_never_break_breaks"])
    assert (verdict["recommendation_id"], verdict["retest_run_id"], verdict["before_run_id"]) == (rec, RUN_3, RUN_1)
    assert breaks["status"] == v.CHECKED  # RUN_2 read both, as the same identity and repeats
    # The same answers as before: nothing changed, so no effect.
    assert (int(verdict["changed"]), verdict["p_value"], verdict["result"]) == (0, None, v.NO_EFFECT)


def test_wi_ux2_19_a_retest_passes_prepare_and_writes_its_verdict_when_every_read_moves_the_digest(fake_mlflow, monkeypatch):
    """G-REC-12."""
    # On Databricks get_dataset re-syncs the dataset's table, so MLflow's digest is new on every read
    # (dev, 2026-11-11: 4 runs of one written-once dataset, 4 digests). The version is the records'.
    reads = iter(range(10_000))
    monkeypatch.setattr(FakeDataset, "digest", property(lambda self: f"moved-{next(reads)}"))
    fake_mlflow()
    w = _workspace()
    _set_runs(w)
    rec = _fix(_start(w, run_id=RUN_4))
    at = datetime.now(timezone.utc)
    _apply(w, rec, at)

    row = _retest(w, rec, at, guard_ref=_guard_ref(w))

    assert (row["status"], row["error"]) == ("succeeded", None)
    assert row["question_set_version"] == _row(w, "runs", RUN_1)[0]["question_set_version"]
    (verdict,) = _verifications(w)
    assert (verdict["retest_run_id"], verdict["before_run_id"]) == (RUN_3, RUN_1)
    assert json.loads(verdict["must_never_break_breaks"])["status"] == v.CHECKED


def test_wi_ux2_19_with_no_must_never_break_set_the_verdict_is_the_fixs_questions_alone(fake_mlflow):
    fake_mlflow()
    w = _workspace()
    _set_runs(w, guard=False)
    rec = _fix(_start(w, run_id=RUN_4))
    at = datetime.now(timezone.utc)
    _apply(w, rec, at)

    row = _retest(w, rec, at, guard_ref=None)

    assert row["status"] == "succeeded"
    assert {q["kind"] for q in _row(w, "questions", RUN_3)} == {"target"}
    (verdict,) = _verifications(w)
    assert json.loads(verdict["must_never_break_breaks"])["status"] == v.NO_SET


def test_wi_ux2_19_a_retest_on_another_version_is_refused_before_any_ask(fake_mlflow):
    fake_mlflow()
    w = _workspace()
    _set_runs(w, guard=False)
    rec = _fix(_start(w, run_id=RUN_4))
    at = datetime.now(timezone.utc)
    _apply(w, rec, at)

    row = _retest(w, rec, at, guard_ref=None, version="c" * 64, refused="version_changed")

    assert (row["status"], row["error"]) == ("failed", "prepare: retest version_changed")
    assert _row(w, "questions", RUN_3) == [] and _row(w, "observations", RUN_3) == []
    assert _verifications(w) == []


def test_wi_ux2_19_a_retest_whose_before_run_asked_as_another_identity_is_refused_before_any_ask(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    _set_runs(w, guard=False)
    rec = _fix(_start(w, run_id=RUN_4))
    at = datetime.now(timezone.utc)
    _apply(w, rec, at)
    before = _row(w, "runs", RUN_1)[0]
    before["eval_identity"] = "eval_sp"
    before["config_json"] = json.dumps({**json.loads(before["config_json"]), "eval_principal": "fictional-old-sp"})
    opened = len(f.runs)

    row = _retest(w, rec, at, guard_ref=None, refused="other_identity")

    assert (row["status"], row["error"]) == ("failed", "prepare: retest other_identity")
    assert _row(w, "questions", RUN_3) == [] and _row(w, "observations", RUN_3) == []
    assert len(f.runs) == opened and _verifications(w) == []


def test_wi_ux2_19_a_read_not_shown_complete_is_refused():
    from genie_one_eval.store import Store
    from genie_one_eval.store.ddl import RUNS
    from genie_one_eval.store.sql import SqlResult

    class _Gap:
        def execute(self, sql, params=()):
            return SqlResult([{"name": "run_id"}], [[RUN_1]], incomplete="chunk 1 brought no rows")

    with pytest.raises(OSError, match="^runs: read incomplete$"):
        Store(_Gap(), "main").select(RUNS, eval_identity="app")


def test_wi_ux2_19_questions_of_a_kind_are_read_by_kind_in_one_statement():
    from genie_one_eval.store import Store
    from genie_one_eval.store.sql import SqlResult

    sent = []

    class _Rows:
        def execute(self, sql, params=()):
            sent.append((sql, [(p.name, p.value) for p in params]))
            return SqlResult([{"name": "run_id"}, {"name": "question_id"}], [[RUN_2, "g2"], [RUN_1, "g1"]])

    rows = Store(_Rows(), "main").questions_of_kind("must_never_break")

    assert [(r["run_id"], r["question_id"]) for r in rows] == sorted([(RUN_1, "g1"), (RUN_2, "g2")])
    assert len(sent) == 1 and sent[0][1] == [("kind", "must_never_break")] and "`kind` = :kind" in sent[0][0]


def test_wi_ux2_19_a_fix_marked_applied_again_waits_for_its_own_retest(fake_mlflow):
    fake_mlflow()
    w = _workspace()
    _set_runs(w, guard=False)
    rec = _fix(_start(w, run_id=RUN_4))
    at = datetime.now(timezone.utc)
    _apply(w, rec, at)
    _apply(w, rec, at + timedelta(seconds=1))  # marked again after the retest was planned

    row = _retest(w, rec, at, guard_ref=None)

    assert row["status"] == "succeeded"
    assert _verifications(w) == []


# ── AC-WI-UX2-19.6: a full run verifies a fix still awaiting a retest ────────

def test_wi_ux2_19_a_full_run_verifies_an_awaiting_fix_but_never_as_verified_unread(fake_mlflow):
    fake_mlflow()
    w = _workspace()
    _set_runs(w)
    rec = _fix(_start(w, run_id=RUN_4))
    _apply(w, rec, datetime.now(timezone.utc) - timedelta(seconds=1))

    run_all(RUN_3, _config(QS_PATH), _start(w, run_id=RUN_3, config=_config(QS_PATH)))

    (verdict,) = _verifications(w)
    assert (verdict["retest_run_id"], verdict["before_run_id"]) == (RUN_3, RUN_1)
    assert json.loads(verdict["must_never_break_breaks"])["status"] == v.NOT_READ
    # Nothing changed, but the must-never-break questions weren't asked: never "no effect".
    assert (int(verdict["changed"]), verdict["result"]) == (0, v.NOT_ENOUGH_EVIDENCE)


def test_wi_ux2_19_a_full_run_skips_a_fix_already_verified_or_applied_after_it_started(fake_mlflow):
    fake_mlflow()
    w = _workspace()
    _set_runs(w, guard=False)
    s = _start(w, run_id=RUN_4)
    early, late = _fix(s), _fix(s, question_ids=("q13",), table="other_segment")
    _apply(w, early, datetime.now(timezone.utc) - timedelta(seconds=1))
    _apply(w, late, datetime.now(timezone.utc) + timedelta(days=1))

    run_all(RUN_3, _config(QS_PATH), _start(w, run_id=RUN_3, config=_config(QS_PATH)))
    run_all(RUN_2, _config(QS_PATH), _start(w, run_id=RUN_2, config=_config(QS_PATH)))

    assert [(r["recommendation_id"], r["retest_run_id"]) for r in _verifications(w)] == [(early, RUN_3)]


def test_wi_ux2_19_a_run_with_nothing_applied_writes_no_verdict(fake_mlflow):
    fake_mlflow()
    w = _workspace()
    _set_runs(w)

    assert [r["status"] for r in w.engine.table("runs").rows] == ["succeeded", "succeeded"]
    assert _verifications(w) == []
