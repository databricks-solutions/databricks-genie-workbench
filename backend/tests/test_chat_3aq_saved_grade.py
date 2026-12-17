"""chat-3aq: a Right verdict kept through the live ask's accept path, then saved, writes its grade on the record.

The verdict is recorded just before the accept, while the trace store doesn't show its assessment yet, so the pending
store holds it. The accept reads it through the live module's own path (accepted_answer, the default current
verdict); the save writes the draft question's grade onto the record's tags. Nothing here is monkeypatched between the
accept and the save but the MLflow and Lakebase seams.
"""

from __future__ import annotations

from types import SimpleNamespace

import mlflow

from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import REF, _add, _draft, _edit, _obs, _save, rig  # noqa: F401 - rig is a fixture
from genie_one_eval.tracing import verdict as verdict_mod

ASKER = "42"


class _Trace:
    """MLflow's trace store for one trace: ``visible`` is what its read shows; a write lands in ``written`` at once
    (the acknowledged write), and reaches ``visible`` only when the store catches up (here: never, in the lag)."""

    def __init__(self):
        self.visible: list = []
        self.written: list = []

    def get_trace(self, trace_id):
        return SimpleNamespace(info=SimpleNamespace(assessments=list(self.visible)))

    def log_feedback(self, *, trace_id, name, value, source, rationale):
        held = SimpleNamespace(name=name, value=value, valid=True, source=source,
                               assessment_id=f"a-{len(self.written) + 1}")
        self.written.append(held)
        return held


def test_chat_3aq_a_right_verdict_still_in_the_pending_store_is_the_grade_the_save_writes(rig, monkeypatch):  # noqa: F811
    api = _Trace()
    pending = verdict_mod.InProcessPendingWrites()  # the one store: every process reads it (Lakebase in the app)
    monkeypatch.setattr(verdict_mod, "_INSTALLED", [pending])  # the installed store the default reader uses, restored after
    monkeypatch.setattr(mlflow, "get_trace", api.get_trace)

    # 1. The person's Right, as the verdict route records it: MLflow acknowledged it, the trace store lags.
    recorded = verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=ASKER, mlflow_api=api,
                                          pending=pending)
    assert (recorded.recorded, recorded.assessment_id) == (True, "a-1")
    assert api.visible == []  # MLflow's read doesn't hold it yet

    # 2. Keep the answer through the live module's accept path: its own current verdict, read with the pending write.
    def accept_as_asker(settings, token, ref, **kw):
        return live.accepted_answer(ref, principal=ASKER, run_config_of=lambda run_id: {"mode": "interactive",
                                                                                         "asked_by": ASKER},
                                    observation_of=lambda *a: _obs())

    monkeypatch.setattr(live, "accepted_answer_for_caller", accept_as_asker)
    draft = _draft(rig)
    _edit(rig, draft, 1, _add(needs_facts=True))
    accepted = _edit(rig, draft, 2, {"op": "accept_answer", "question_id": "q-net-revenue", "observation_ref": REF})
    assert accepted.status_code == 200, accepted.text
    (question,) = accepted.json()["questions"]
    assert (question["graded_by"], question["verdict_trace_id"], question["verdict_assessment_id"]) == (
        ASKER, "tr-1", "a-1")

    # 3. Save: the record the version writes carries the grade, and the items read says it is graded.
    saved = _save(rig, draft, 3)
    assert saved.status_code == 200, saved.text
    (record,) = rig.datasets.by_name[saved.json()["question_set_ref"]]
    assert record["tags"] == {"origin": "chat", "graded_by": ASKER, "verdict_trace_id": "tr-1",
                              "verdict_assessment_id": "a-1"}
    (item,) = rig.get("/benchmarks/finance_checks/versions/1/items", headers=MEMBER).json()
    assert item["graded_by"] == ASKER
