"""WI-M3-05 and WI-M3-18 at 5.2: a persona's unavailable record, its labels, and the run's pins.

A persona asks as its own asking group (``group_ask.group_for``), never as the evaluation identity. A persona
that can't be asked is recorded as an error with code ``persona_unavailable``. The role-token
routing that these tests used to cover is removed with ADR-118.

Every target here is a fake.
"""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from genie_one_eval import persona_ask, pins
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.errors import PreflightError
from genie_one_eval.jobs.params import JobParamsError, parse_job_params
from genie_one_eval.persona_ask import BASE, PERSONA_UNAVAILABLE, unavailable
from genie_one_eval.scorers.exact import ReferenceResult, row_match

from .test_wi_m2_02_handoffs import _question

NOW = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)


class Recorder:
    """A target that records its asks and answers a completed observation."""

    def __init__(self):
        self.asks: list[str] = []

    def ask(self, question, *, identity, run_id, question_id, repeat, **kw):
        self.asks.append(question_id)
        return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity,
                           status="completed", asked_at=NOW, completed_at=NOW, polls=1)


def test_wi_m3_21_6_every_base_observation_is_labelled_base():
    obs = Recorder().ask("q", identity="eval-id", run_id="r1", question_id="q1", repeat=1)
    labelled = persona_ask.labelled(obs, BASE, None)
    assert (labelled.persona, labelled.run_as) == ("base", None)


def test_wi_m3_05_2_an_unavailable_persona_is_recorded_as_an_error_with_its_code():
    obs = unavailable(run_id="r1", question_id="q1", repeat=2, identity="eval-id", persona="analyst",
                      run_as="g-analyst", now=NOW)
    assert (obs.status, obs.error.code, obs.error.retryable) == ("error", PERSONA_UNAVAILABLE, False)
    assert (obs.persona, obs.run_as, obs.identity, obs.repeat) == ("analyst", "g-analyst", "eval-id", 2)


def test_wi_m3_05_2_grading_reads_an_unavailable_persona_as_not_evaluable_persona_unavailable():
    obs = unavailable(run_id="r1", question_id="q1", repeat=1, identity="eval-id", persona="analyst",
                      run_as="g-analyst", now=NOW)
    score = row_match(obs, _question(), ReferenceResult(columns=["x"], rows=[["1"]]))
    assert (score.outcome, score.reason) == ("not_evaluable", PERSONA_UNAVAILABLE)


def test_wi_m3_18_1_the_run_pins_the_question_sets_zone_or_unset():
    assert pins.run_timezone("Europe/London") == "Europe/London"
    assert pins.run_timezone(None) == "unset"


def test_wi_m3_18_5_a_warehouse_the_evaluation_identity_cannot_use_fails_naming_the_field():
    calls = []
    secret = "wh-denied-detail"

    class Statements:
        def execute_statement(self, **kw):
            calls.append(kw)
            raise PermissionError(f"no CAN USE on {secret}")

    client = SimpleNamespace(statement_execution=Statements())
    with pytest.raises(PreflightError) as err:
        pins.check_warehouse(client, "wh-123")
    assert "warehouse_id" in str(err.value) and secret not in str(err.value)
    assert calls[0]["warehouse_id"] == "wh-123" and calls[0]["statement"] == "SELECT 1"


def test_wi_m3_18_5_a_usable_warehouse_passes_the_check():
    client = SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=lambda **kw: None))
    pins.check_warehouse(client, "wh-123")  # no raise


def test_wi_m3_05_5_there_is_no_persona_mode_to_choose():
    """L15.3: no child job runs and no per-persona job mode exists; persona_mode is withdrawn, not a job parameter."""
    from genie_one_eval.contracts.run import RunConfig

    base = {"run_id": "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", "catalog": "main", "schema": "genie_one_eval",
            "question_set_ref": "/Volumes/main/genie_one_eval/question_sets/finance.yaml", "eval_identity": "app",
            "warehouse_id": "wh-1"}
    assert "persona_mode" not in RunConfig.__dataclass_fields__
    with pytest.raises(JobParamsError):  # not a job parameter, and not a setting either
        parse_job_params({**base, "persona_mode": "per_persona_job"})
