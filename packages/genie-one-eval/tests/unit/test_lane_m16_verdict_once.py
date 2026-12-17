"""Lane M16 (review of the verdict path, AC-WI-CH3-01.5: one verdict per person per answer, a change overriding the
earlier one): two verdicts from one person on one answer at once (a double click, two tabs) write one assessment,
never two that both stay valid. MLflow's functions are an in-memory fake whose trace read is slow enough for the two
writes to meet. Synthetic only."""

from __future__ import annotations

import threading
import time
from types import SimpleNamespace

from genie_one_eval.tracing import verdict as verdict_mod


class _SlowMlflow:
    """get_trace answers what was logged so far, after a pause in which another caller can read the same state."""

    def __init__(self):
        self.assessments, self.writes, self.lock = [], [], threading.Lock()

    def get_trace(self, trace_id, **kw):
        with self.lock:
            seen = list(self.assessments)
        time.sleep(0.2)
        return SimpleNamespace(info=SimpleNamespace(assessments=seen))

    def _add(self, kind, kw):
        with self.lock:
            a = SimpleNamespace(assessment_id=f"a-{len(self.writes) + 1}", name=verdict_mod.VERDICT_NAME,
                                value=kw["value"], source=kw["source"], valid=True)
            if kind == "override_feedback":
                for old in self.assessments:
                    if old.assessment_id == kw["assessment_id"]:
                        old.valid = False
            self.writes.append(kind)
            self.assessments.append(a)
            return a

    def log_feedback(self, **kw):
        return self._add("log_feedback", kw)

    def override_feedback(self, **kw):
        return self._add("override_feedback", kw)


def test_two_verdicts_at_once_from_one_person_leave_one_valid_assessment():
    fake = _SlowMlflow()
    errors = []

    def grade():
        try:
            verdict_mod.record_verdict(trace_id="tr-syn-1", verdict="right", source_id="4242", mlflow_api=fake)
        except Exception as exc:  # noqa: BLE001 - reported below
            errors.append(exc)

    threads = [threading.Thread(target=grade) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert errors == []
    valid = [a for a in fake.assessments if a.valid is not False]
    assert len(valid) == 1, fake.writes  # the second click sees the first verdict and writes nothing
