"""(review): a stored observation that doesn't read as its contract is the store's failure, read failed by its
class, on every route that reads an answer; never the verdict routes' 422, which says the caller's body was wrong.
Synthetic only."""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
REF = f"{RUN}:ask-1:1"
ASKER = "123"


def _settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=1, warehouse_id="wh-1")


@pytest.fixture
def unreadable_row(monkeypatch):
    monkeypatch.setattr(live, "principal_id", lambda token: ASKER)
    monkeypatch.setattr(store, "run_config", lambda settings, run_id: '{"mode": "interactive", "asked_by": "123"}')
    monkeypatch.setattr(store, "question_observations", lambda settings, run_id, qid: [
        {"repeat": 1, "persona": "base", "observation": '{"schema_version": 1, "a secret detail": true}'}])


@pytest.mark.parametrize("read", [
    lambda: live.verdict_for_caller(_settings(), "t0ken", REF, verdict="right", note=None),
    lambda: live.read_verdict_for_caller(_settings(), "t0ken", REF),
])
def test_a_stored_observation_that_doesnt_parse_is_read_failed_not_the_callers_mistake(unreadable_row, read):
    with pytest.raises(live.LiveAskReadFailed) as failed:
        read()
    assert failed.value.error_class and "secret detail" not in str(failed.value)
