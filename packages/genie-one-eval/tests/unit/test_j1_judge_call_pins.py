"""JR-1 P2-2 (mlflow_conventions judges.build 1.48), as FD-11 (judges.sampling) narrows it: every judge the grade builds
carries the call's timeout, and temperature 0 only where the model accepts it. The judge is built here with MLflow's
make_judge replaced by a recorder; nothing calls a model.
"""

from __future__ import annotations

from types import SimpleNamespace

import mlflow.genai

from genie_one_eval.scorers import ai
from genie_one_eval.scorers.prompts import CONTEXT_SUFFICIENCY


def test_j1_p2_2_a_judge_for_a_model_no_sampling_entry_names_is_made_with_the_timeout_only(monkeypatch):
    # Temperature 0 is sent only where judges.sampling accepts it; nothing is proven accepted, so an unknown model
    # gets the call's timeout and no sampling parameter
    made = []
    monkeypatch.setattr(mlflow.genai, "make_judge", lambda **kw: made.append(kw) or "judge")
    rc = SimpleNamespace(model="gateway-model", url="https://gateway.example/v1", extra_headers={})
    judge = ai._make_judge(CONTEXT_SUFFICIENCY, "text", rc, {"Authorization": "Bearer x"})
    assert judge == "judge"
    (kw,) = made
    assert kw["inference_params"] == {}
    assert kw["model"] == "openai:/gateway-model" and kw["base_url"] == "https://gateway.example/v1"


def test_j1_p2_2_the_inference_parameters_are_a_fresh_copy_per_judge(monkeypatch):
    made = []
    monkeypatch.setattr(mlflow.genai, "make_judge", lambda **kw: made.append(kw))
    rc = SimpleNamespace(model="m", url="https://u", extra_headers={})
    ai._make_judge(CONTEXT_SUFFICIENCY, "t", rc, {})
    made[0]["inference_params"]["timeout"] = 1.0  # a caller's edit never reaches the next judge
    ai._make_judge(CONTEXT_SUFFICIENCY, "t", rc, {})
    assert made[1]["inference_params"] == {} and ai.judge_inference("m") is not made[1]["inference_params"]
