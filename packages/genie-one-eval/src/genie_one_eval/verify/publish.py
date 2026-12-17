"""Publish's verdicts (AC-WI-UX2-19.3 to 19.6, uc 1.20 ``verifications``).

A finished run (succeeded or partial) writes one row per fix it verifies:

- a retest, each fix its record names, while that record's application is still the fix's newest
  (a fix marked applied again since waits for its own retest);
- a full target run, each fix still awaiting a retest whose before run is of this set and version,
  with this run's identity and repeats, and that was applied before this run started. It didn't
  ask the must-never-break questions, so its check is ``not_read`` unless the set has none.

Each fix compares with its own before run; one whose identity, repeats or version this run can't
match has nothing read in both, so it is ``not_enough_evidence``. The must-never-break check reads
each question's newest earlier reading (uc 1.20). Reads are bounded: a question without a reading
in the newest runs scanned is unproven, never held. Every read and the write run before
``_finish`` takes publish's statement count, and a read not shown complete fails publish.

A run asked must-never-break questions when it has question rows of that kind, and is the set's
must-never-break run when it also isn't a retest: the router's rule, by the questions asked, never
by the dataset a run pinned (a run with no experiment folder pins none).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping

from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.contracts.run import KIND_GROUP, RunStatus, scope_key
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.answer import answer_verdict, checks_of, judge_trusted
from genie_one_eval.rules.proposal import pair_hash, proposal_hash
from genie_one_eval.rules.publication_proofs import (
    matches_verification,
    matching_proposals,
    published_flags,
    recorded_asker_hash,
    verification_members,
    verification_proof,
)
from genie_one_eval.store.ddl import RECOMMENDATIONS
from genie_one_eval.store.publication import read_committed_publication
from genie_one_eval.store.reader import may_be_retest
from genie_one_eval.store.sql import SqlError
from genie_one_eval.verify import control as retest_control
from genie_one_eval.verify import direct_effect
from genie_one_eval.verify import verdict as v
from genie_one_eval.verify.retest import Fix, parse

log = logging.getLogger("genie_one_eval.verify")

READY = (RunStatus.SUCCEEDED, RunStatus.PARTIAL)
READ_VALUES = ("pass", "fail")
GUARD_KIND = "must_never_break"
SCAN_LIMIT = 10  # earlier runs read for must-never-break readings, newest first
IDENTITIES = ("app", "eval_sp", "group")  # the kinds of asker a run records (group, and earlier app and eval_sp)


def readings(score_rows: list[dict], answer_checks: Mapping[str, str | None], judge_trusted: bool) -> dict[str, str]:
    """question_id -> pass | fail: each question's combined (repeat 0) answer verdict, by the one rule (rules/answer.py
    answer_verdict; CD2f, CD2g). A question with no verdict isn't read."""
    by_question: dict[str, list[dict]] = {}
    for r in score_rows:
        if int(r["repeat"]) == 0:
            by_question.setdefault(r["question_id"], []).append(r)
    readings_by_question: dict[str, str] = {}
    for question_id, rows in by_question.items():
        verdict = answer_verdict(answer_checks.get(question_id), rows, trusted=judge_trusted)
        if verdict is not None:
            readings_by_question[question_id] = verdict
    return readings_by_question


def _legacy_run_readings(store, run_id: str) -> dict[str, str]:
    calibration = next((c for c in store.calibrations(run_id) if c.get("judge") == "correctness"), None)
    return readings([r for r in store.scores(run_id) if (r.get("persona") or "base") == "base"],
                    checks_of(store.questions(run_id)), judge_trusted(calibration))


def run_readings(store, run_id: str) -> dict[str, str]:
    """A run's readings (question_id -> pass | fail) from its committed publication when available
    (uc 1.84), failing closed ({}) when a marked run lacks a valid publication, and falling back to
    legacy base scores only for proven pre-publication runs."""
    pub = read_committed_publication(store, run_id)
    if pub.source == "published":
        return {
            r["question_id"]: r["answer_outcome"]
            for r in pub.question_rows
            if r["asker_ref"] == "base" and r["answer_outcome"] in READ_VALUES
        }
    if pub.source == "unavailable":
        return {}
    return _legacy_run_readings(store, run_id)


def _config(run: dict) -> dict | None:
    try:
        config = json.loads(run.get("config_json") or "{}")
    except ValueError:
        return None
    return config if isinstance(config, dict) else None


def identity_key(run: dict) -> tuple[str, ...] | None:
    """``app``, or ``eval_sp`` with the principal prepare pinned, or ``group`` with the chosen group's ID the run
    records at start; None when it isn't known."""
    kind = run.get("eval_identity")
    if kind == "app":
        return ("app",)
    principal = (_config(run) or {}).get("eval_principal")
    if kind == "eval_sp" and isinstance(principal, str) and principal.strip():
        return ("eval_sp", principal.strip().lower())
    if kind == "group" and isinstance(principal, str) and principal.strip():
        return ("group", principal.strip())
    return None


def _scope(run: dict) -> str | None:
    scope = run.get("scope")
    return scope_key(scope) if isinstance(scope, str) and scope else None


def _like(run: dict, other: dict) -> bool:
    """The same set (scope key), identity and repeats; an unknown identity is like nothing."""
    key = identity_key(run)
    return (key is not None and key == identity_key(other) and _scope(run) is not None
            and _scope(run) == _scope(other) and run.get("repeats") == other.get("repeats"))


class _Reads:
    """One publish's reads, seeded with the current V2 candidate's inputs."""

    def __init__(self, store, run: dict, *, published=None, candidate_inputs=None):
        self.store, self.run, self.published = store, run, published
        self._identity_runs: dict[str, list[dict]] = {}
        self._runs = {run["run_id"]: run}
        self._questions: dict[str, list[dict]] = {}
        self._scores: dict[str, list[dict]] = {}
        self._observations: dict[str, list] = {}
        if candidate_inputs is not None:
            # The direct check must use the same attempt evidence as the candidate, not a later grade.
            rid = run["run_id"]
            self._questions[rid], self._scores[rid], self._observations[rid] = candidate_inputs
        self._diagnoses: dict[str, list] = {}
        self._recommendations: dict[str, dict[str, Recommendation]] = {}
        self._evidence: dict[str, direct_effect.Evidence | None] = {}
        self._bound: dict[str, dict[str, Recommendation]] = {}
        self._comparable: dict[str, set[str]] = {}
        self.populations = {run["run_id"]: published_flags(published)} if published is not None else {}
        self.applied_proposals: dict[str, str | None] = {}
        self._readings: dict[str, dict[str, str]] = {}
        self._guard_questions: dict[str, dict[str, dict]] | None = None

    def get_run(self, run_id: str) -> dict | None:
        if run_id not in self._runs:
            self._runs[run_id] = self.store.get_run(run_id)
        return self._runs[run_id]

    def diagnoses(self, run_id: str) -> list:
        if run_id not in self._diagnoses:
            self._diagnoses[run_id] = self.store.diagnoses(run_id)
        return self._diagnoses[run_id]

    def scores(self, run_id: str) -> list[dict]:
        if run_id not in self._scores:
            self._scores[run_id] = self.store.scores(run_id)
        return self._scores[run_id]

    def calibrations(self, run_id: str) -> list[dict]:
        return self.store.calibrations(run_id)

    def question_evaluation_results(self, run_id: str, publication_id: str | None = None) -> list[dict]:
        return self.store.question_evaluation_results(run_id, publication_id=publication_id)

    def run_evaluation_results(self, run_id: str, publication_id: str | None = None) -> list[dict]:
        return self.store.run_evaluation_results(run_id, publication_id=publication_id)

    def remember(self, rec: Recommendation) -> None:
        self._recommendations.setdefault(rec.run_id, {})[rec.recommendation_id] = rec

    def _members(self, run, publication) -> set[str]:
        rid = run["run_id"]
        if run["eval_identity"] == KIND_GROUP and rid not in self._observations:
            if rid == self.run["run_id"]:
                return set()  # Never substitute a later grade for the current candidate's evidence.
            self._observations[rid] = self.store.all_attempts(rid)
        return verification_members(publication.question_rows, run, self._observations.get(rid, ()))

    def publication_application(self, fix: Fix) -> dict | None:
        """A V2 pair must compare the very proposal and questions that were applied.

        Reject a different before run, even if the set versions are alike: it
        cannot prove this proposal was in that publication.
        """
        before = self.get_run(fix.before_run_id)
        if (not before or before.get("publication_required_version") != 2 or before.get("status") not in READY
                or not _like(self.run, before) or not self.run.get("question_set_version")
                or self.run["question_set_version"] != before.get("question_set_version")
                or recorded_asker_hash(before) != recorded_asker_hash(self.run)
                or not self.run.get("started_at") or fix.applied_at >= self.run["started_at"]):
            return None
        if fix.before_run_id not in self._bound:
            committed = read_committed_publication(self, fix.before_run_id)
            if committed.source != "published" or committed.policy_version != self.published.policy_version:
                self._bound[fix.before_run_id] = {}
                return None
            records = self.store.select(RECOMMENDATIONS, run_id=fix.before_run_id)
            matched = matching_proposals(committed.question_rows, records)
            self._bound[fix.before_run_id] = {r["recommendation_id"]: Recommendation.from_row(r) for r in matched or ()}
            self._readings[fix.before_run_id] = {
                r["question_id"]: r["answer_outcome"] for r in committed.question_rows
                if r["asker_ref"] == "base" and r["answer_outcome"] in READ_VALUES
            }
            self.populations[fix.before_run_id] = published_flags(committed)
            if self.published.run_id not in self._comparable:
                self._comparable[self.published.run_id] = self._members(self.run, self.published)
            paired = self._members(before, committed) & self._comparable[self.published.run_id]
            # A single trace cannot be evidence of two independent asks. Include every
            # persona and scripted turn, even when that turn isn't scored in this pair.
            if self.run["eval_identity"] == KIND_GROUP:
                traces = {o.trace_id for o in self._observations[fix.before_run_id] if o.trace_id}
                if any(o.trace_id in traces for o in self._observations.get(self.published.run_id, ())):
                    paired.clear()
            self._comparable[fix.before_run_id] = {
                q for q in paired if self.populations[fix.before_run_id][q] == self.populations[self.published.run_id][q]
            }
        rec = self._bound[fix.before_run_id].get(fix.recommendation_id)
        if (not rec or rec.lever == "access_removal" or sorted(rec.expected_effect.question_ids) != sorted(fix.question_ids)
                or not set(fix.question_ids) <= self._comparable[fix.before_run_id]):
            return None
        apps = self.store.fix_applications(fix.recommendation_id)
        if (not apps or apps[-1]["applied_at"] != fix.applied_at or apps[-1]["before_run_id"] != fix.before_run_id
                or len(apps) > 1 and apps[-2]["applied_at"] == fix.applied_at
                or apps[-1].get("proposal_hash") != proposal_hash(rec.to_row())):
            return None
        self.remember(rec)
        return apps[-1]

    def verified_since(self, application: dict, row: dict) -> bool:
        if row["verified_at"] <= application["applied_at"] or row["retest_run_id"] == self.run["run_id"]:
            return False
        if self.published is None:
            return True
        before = self.get_run(application["before_run_id"])
        after = self.get_run(row["retest_run_id"])
        return bool(before and after and _like(before, after) and matches_verification(row, application, before, after)
                    and read_committed_publication(self, row["retest_run_id"]).source == "published")

    def direct(self, fix: Fix, target_version: str | None) -> dict | None:
        """Reuse the full run's awaiting recommendations. For retests, one batch per before run."""
        before = self.get_run(fix.before_run_id)
        if not before or before.get("eval_identity") != KIND_GROUP:
            return None
        if fix.before_run_id not in self._recommendations:
            try:
                records = self.store.recommendations(fix.before_run_id)
                by_id = {r.recommendation_id: r for r in records}
                self._recommendations[fix.before_run_id] = by_id if len(by_id) == len(records) else {}
            except (SqlError, OSError, KeyError, TypeError, ValueError):
                self._recommendations[fix.before_run_id] = {}
        rec = self._recommendations[fix.before_run_id].get(fix.recommendation_id)
        if (rec is None or rec.expected_effect.prediction is None
                or self.applied_proposals.get(fix.recommendation_id) != proposal_hash(rec.to_row())):
            return None
        # RT-1 remains authoritative even when the optional evidence can't be read.
        if (before.get("status") not in READY or before.get("question_set_version") != target_version
                or self.run.get("question_set_version") != target_version or not _like(self.run, before)):
            return {**direct_effect.compare(rec, fix, None, None), "reason": "incomparable"}
        return direct_effect.compare(rec, fix, self.evidence(fix.before_run_id), self.evidence(self.run["run_id"]))

    def evidence(self, run_id: str) -> direct_effect.Evidence | None:
        if run_id not in self._evidence:
            if self.published is not None and run_id == self.run["run_id"] and run_id not in self._observations:
                return None
            try:
                questions = []
                for row in self.questions(run_id):
                    if row.get("kind") != "target" or row.get("run_id") != run_id:
                        continue
                    doc = json.loads(row["expectations_json"])
                    if not isinstance(doc, dict) or doc.pop("schema_version", None) != 1:
                        continue
                    questions.append(Question(id=row["question_id"], question=row["question"],
                                              persona=row["persona"] or "default", **doc))
                scores = []
                for row in self.scores(run_id):
                    if row.get("persona") not in (None, "base") or not row.get("evidence_json"):
                        continue
                    doc = json.loads(row["evidence_json"])
                    if not isinstance(doc, dict) or doc.pop("schema_version", None) != 1:
                        continue
                    scores.append(Score.model_validate({**row, "evidence": doc}))
                if run_id not in self._observations:
                    self._observations[run_id] = self.store.observations(run_id)
                self._evidence[run_id] = direct_effect.Evidence(
                    self.get_run(run_id), questions, scores, self._observations[run_id])
            except (SqlError, OSError, KeyError, TypeError, ValueError):
                self._evidence[run_id] = None
        return self._evidence[run_id]

    def guard_questions(self) -> dict[str, dict[str, dict]]:
        """run_id -> question_id -> its must-never-break question row, for every run that asked any."""
        if self._guard_questions is None:
            self._guard_questions = {}
            for row in self.store.questions_of_kind(GUARD_KIND):
                self._guard_questions.setdefault(row["run_id"], {})[row["question_id"]] = row
        return self._guard_questions

    def is_guard_run(self, run: dict) -> bool:
        return not may_be_retest(run) and run["run_id"] in self.guard_questions()

    def runs(self, eval_identity: str) -> list[dict]:
        if eval_identity not in self._identity_runs:
            self._identity_runs[eval_identity] = self.store.runs_of_identity(eval_identity)
        return self._identity_runs[eval_identity]

    def questions(self, run_id: str) -> list[dict]:
        if run_id not in self._questions:
            self._questions[run_id] = self.store.questions(run_id)
        return self._questions[run_id]

    def readings(self, run_id: str) -> dict[str, str]:
        if run_id not in self._readings:
            # The current run reads its candidate's base questions before staging;
            # earlier runs read committed publications only (failing closed if missing/uncommitted);
            # legacy runs without a publication fall back to base scores.
            if run_id == self.run["run_id"] and self.published is not None:
                self._readings[run_id] = {
                    r["question_id"]: r["answer_outcome"]
                    for r in self.published.question_rows
                    if r["asker_ref"] == "base" and r["answer_outcome"] in READ_VALUES
                }
            elif run_id == self.run["run_id"] and not self.run.get("publication_id"):
                self._readings[run_id] = _legacy_run_readings(self, run_id)
            else:
                self._readings[run_id] = run_readings(self, run_id)
        return self._readings[run_id]

    def paired_readings(self, before_id: str) -> dict[str, str]:
        """Keep RT-1's control selection, but count only pairs with every planned ask on both sides."""
        before = self.get_run(before_id)
        if (not before or before.get("status") not in READY or not _like(self.run, before)
                or before.get("question_set_version") != self.run.get("question_set_version")):
            return {}
        readings = self.readings(before_id)
        if self.published is None:
            return readings
        return {q: readings[q] for q in self._comparable[before_id] if q in readings}

    def earlier(self, cutoff, asked: dict[str, tuple]) -> dict[str, str]:
        """Each must-never-break question's newest earlier reading: from runs like this one that
        finished, succeeded or partial, before ``cutoff`` and asked that question with the same
        text and expectations (``asked``: question_id -> (question, expectations_json))."""
        run = self.run
        found: dict[str, str] = {}
        guard_questions = self.guard_questions()
        candidates = sorted(
            (r for r in self.runs(run["eval_identity"])
             if r["run_id"] != run["run_id"] and r.get("status") in READY and r.get("finished_at") is not None
             and r["finished_at"] < cutoff and _like(run, r) and r["run_id"] in guard_questions),
            key=lambda r: (r["finished_at"], r["run_id"]), reverse=True)
        for r in candidates[:SCAN_LIMIT]:
            rows = guard_questions[r["run_id"]]
            wanted = [q for q in asked if q not in found and q in rows]
            if not wanted:
                continue
            verdicts = self.readings(r["run_id"])
            for q in wanted:
                if (rows[q]["question"], rows[q].get("expectations_json")) == asked[q] and q in verdicts:
                    found[q] = verdicts[q]
            if len(found) == len(asked):
                break
        return found


def _row(fix: Fix, run_id: str, verdict: v.Verdict, now, detail: dict | None = None) -> dict:
    guard = verdict.guard
    return {
        "detail_json": json.dumps(detail, sort_keys=True) if detail is not None else None,
        "recommendation_id": fix.recommendation_id, "retest_run_id": run_id,
        "before_run_id": fix.before_run_id, "improved": verdict.improved, "regressed": verdict.regressed,
        "changed": verdict.changed, "p_value": float(verdict.p_value) if verdict.p_value is not None else None,
        "must_never_break_breaks": json.dumps({"schema_version": 1, "question_ids": list(guard.breaks),
                                               "status": guard.status, "unproven_ids": list(guard.unproven)},
                                              sort_keys=True),
        "result": verdict.result, "verified_at": now,
    }


def _still_newest(reads: _Reads, fix: Fix) -> bool:
    applications = reads.store.fix_applications(fix.recommendation_id)
    newest = applications[-1] if applications else None
    if newest:
        reads.applied_proposals[fix.recommendation_id] = newest.get("proposal_hash")
    return (newest is not None and newest["before_run_id"] == fix.before_run_id
            and newest["applied_at"] == fix.applied_at)


def _awaiting(reads: _Reads) -> list[Fix]:
    """The fixes a full run verifies (the module docstring)."""
    store, run = reads.store, reads.run
    newest: dict[str, dict] = {}
    for row in store.all_fix_applications():  # by applied_at within a fix: the last is the newest
        newest[row["recommendation_id"]] = row
    pending = {rec_id: a for rec_id, a in newest.items()
               if a.get("before_run_id") and a["applied_at"] < run["started_at"]}
    if not pending:
        return []
    headers = {r["run_id"]: r for r in reads.runs(run["eval_identity"])}
    befores = {r["run_id"] for r in headers.values()
               if r["run_id"] != run["run_id"] and r.get("status") in READY and _like(run, r)
               and r.get("question_set_version") == run.get("question_set_version") and not may_be_retest(r)}
    fixes: list[Fix] = []
    for rec_id, application in sorted(pending.items()):
        if application["before_run_id"] not in befores:
            continue
        if any(reads.verified_since(application, row) for row in store.verifications(rec_id, headers=headers)):
            continue  # verified since by another run: not awaiting (a repair rewrites its own)
        rec = store.recommendation_row(rec_id)
        if isinstance(rec, Recommendation):
            pin = application.get("proposal_hash")
            if pin is not None and pin != proposal_hash(rec.to_row()):
                continue  # The replacement's members aren't the ones marked applied.
            reads.applied_proposals[rec_id] = pin
            reads.remember(rec)
        question_ids = tuple(sorted(set(rec.expected_effect.question_ids))) if rec is not None else ()
        if question_ids:
            fixes.append(Fix(rec_id, question_ids, application["before_run_id"], application["applied_at"]))
    return fixes


def _set_has_guard(reads: _Reads) -> bool:
    scope = _scope(reads.run)
    return any(_scope(r) == scope and r.get("status") in READY and reads.is_guard_run(r)
               for identity in IDENTITIES for r in reads.runs(identity))


def verify(run_id: str, s, status: str, *, published=None) -> int:
    """Legacy writer. A marked run stages its decisions before writing the matching rows."""
    if published is not None:
        raise ValueError("verification_requires_staged_publication")
    rows, _ = plan_verifications(run_id, s, status)
    if rows:
        s.store.upsert_verifications(rows)
    return len(rows)


def plan_verifications(run_id: str, s, status: str, *, published=None, candidate_inputs=None) -> tuple[list[dict], list[dict]]:
    """Compute RT-1 once without writing. Only a comparable V2 pair can carry a V2 proof."""
    if status not in READY:
        return [], []
    store = s.store
    run = store.get_run(run_id)
    config = _config(run or {})
    if run is None or config is None:
        raise ValueError("verify: the run's config_json can't be read")
    marked = any(run.get(k) is not None for k in ("publication_required_version", "publication_id", "publication_meta_json"))
    if marked and published is None:
        raise ValueError("verification_publication_missing")
    if published is not None and (run.get("publication_required_version") != 2
                                   or published.schema_version != 2 or published.run_id != run_id):
        raise ValueError("verification_publication_mismatch")
    retest = parse(config)
    reads = _Reads(store, run, published=published, candidate_inputs=candidate_inputs)
    if retest is not None:
        if published is not None and retest.target_version != run.get("question_set_version"):
            return [], []
        fixes = [f for f in retest.fixes if _still_newest(reads, f)]
        skipped = len(retest.fixes) - len(fixes)
        if skipped:
            log.warning("verify: %d fix(es) marked applied again since this retest; left for their own", skipped)
    elif run.get("started_at") is not None:
        fixes = _awaiting(reads)  # one read when nothing was ever marked applied
    else:
        fixes = []
    applications = {}
    if published is not None:
        for fix in fixes:
            application = reads.publication_application(fix)
            if application is not None:
                applications[fix.recommendation_id] = application
        fixes = [f for f in fixes if f.recommendation_id in applications]
    if not fixes:
        return [], []
    own = reads.questions(run_id)
    if retest is None and {q.get("kind") for q in own} != {"target"}:
        return [], []  # only a full target run verifies a fix it wasn't started for
    now = reads.readings(run_id)
    guarded = {q["question_id"]: (q["question"], q.get("expectations_json")) for q in own if q.get("kind") == GUARD_KIND}
    full_run_guard = None if retest is not None else v.Guard(v.NOT_READ if _set_has_guard(reads) else v.NO_SET)
    # RT-1 (uc 1.64): each fix's control and held-out questions, recomputed from the before runs (verify/control.py) the
    # same way prepare chose the retest's companions; a full run's own asks hold them all, so nothing is asked again.
    flags = (reads.populations[run_id] if published is not None else
             {q["question_id"]: retest_control.flags(q.get("expectations_json")) for q in own})
    if retest is not None:
        planned, exclude = retest.fixes, set(retest.question_ids) | set(guarded)
    else:
        planned, exclude = fixes, {q for f in fixes for q in f.question_ids}
    companions = retest_control.plan(reads, reads.readings, planned, run.get("question_set_version"), exclude,
                                     pinned=reads.populations)
    rows = []
    proofs = []
    for fix in fixes:
        if full_run_guard is not None:
            guard = full_run_guard
        elif retest.must_never_break_ref is None:
            guard = v.Guard(v.NO_SET)
        elif not guarded:
            guard = v.Guard(v.NOT_READ)
        else:
            guard = v.guard(guarded, now, reads.earlier(fix.applied_at, guarded))
        before_now = reads.paired_readings(fix.before_run_id)
        counted = [q for q in fix.question_ids if not retest_control.inferred(flags.get(q, (None, False))[0])]
        inferred_ids = [q for q in fix.question_ids if q not in counted]
        ctl = companions.control.get(fix.recommendation_id, ())
        held = companions.held_out.get(fix.recommendation_id, ())
        verdict = v.decide(counted, before_now, now, guard, ctl)
        detail = _detail(companions, fix, verdict, before_now, now, ctl, held, inferred_ids)
        direct = reads.direct(fix, retest.target_version if retest else run.get("question_set_version"))
        if direct is not None:
            detail["direct"] = direct
            detail["pair_hash"] = pair_hash(reads.applied_proposals[fix.recommendation_id], fix.applied_at,
                                            fix.before_run_id, run_id, direct)
        row = _row(fix, run_id, verdict, published.published_at if published is not None else s.now(), detail)
        if published is not None:
            before = reads.get_run(fix.before_run_id)
            proofs.append(verification_proof(row, applications[fix.recommendation_id], before["publication_id"]))
        rows.append(row)
    return rows, proofs


def _detail(companions, fix: Fix, verdict: v.Verdict, before: Mapping[str, str], now: Mapping[str, str],
            ctl: tuple[str, ...], held: tuple[str, ...], inferred_ids: list[str]) -> dict:
    """The verdict's parts beside the result (uc 1.64 verifications.detail_json): the control's recovery, the held-out
    line (reported, never decisive), the Inferred questions shown apart, and the control questions whose answer changed
    with nothing changed (repeatability, named as its own cause and never a fix's effect)."""
    drift = [q for q in ctl if before.get(q) in READ_VALUES and now.get(q) in READ_VALUES and before[q] != now[q]]
    held_read = [q for q in held if now.get(q) in READ_VALUES]
    return {
        "schema_version": 1, "rule": companions.rule,
        # The fix's own questions read in both runs, so the screen can name MIN_READ per group.
        "fix": {"read": verdict.read_in_both},
        "worse_reason": verdict.worse_reason,  # Null unless the verdict is Worse
        "control": {"question_ids": list(ctl), "read": verdict.control_read, "recovered": verdict.control_recovered,
                    "not_recovered": verdict.control_read - verdict.control_recovered,
                    "p_value": float(verdict.p_better) if verdict.p_better is not None else None},
        "held_out": {"question_ids": list(held), "read": len(held_read),
                     "now_pass": sum(now[q] == "pass" for q in held_read)},
        "inferred": {"question_ids": inferred_ids, "before": {q: before.get(q) for q in inferred_ids},
                     "now": {q: now.get(q) for q in inferred_ids}},
        "repeatability": {"question_ids": drift},
    }
