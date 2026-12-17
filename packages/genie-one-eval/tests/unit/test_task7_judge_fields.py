"""Task 7 B+ (M9-4/5): a trial arm's judge is built on the very route and tags the official judges use.

The only difference is the arm's make_judge fields (feedback type, rationale first). Without them the build is the
production one, unchanged. The candidate prompt's ref travels in the gateway tags, so every trial call is priced from
system.ai_gateway.usage by its run and prompt.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from genie_one_eval.contracts.mlflow_conventions import GATEWAY_TAG_HEADER
from genie_one_eval.experiments import structured_judges as sj
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.prompts import CORRECTNESS

WORKSPACE = SimpleNamespace(config=SimpleNamespace(host="https://example.invalid",
                                                   authenticate=lambda: {"Authorization": "Bearer synthetic"}))


def _build(prompt, fields=None):
    return ai._judge(WORKSPACE, "databricks-synthetic", prompt, prompt.text, run_id="synthetic", scope="task7_bplus",
                     fields=fields)


def _tags(judge):
    return json.loads(judge._extra_headers[GATEWAY_TAG_HEADER])


@pytest.mark.parametrize("arm", ["rationale_first", "structured", "both"])
def test_each_arm_uses_its_own_fields_on_the_official_route(arm):
    chosen = {a.name: a for a in sj.trial_arms("correctness")}[arm]
    prompt = CORRECTNESS if arm == "rationale_first" else sj.CORRECTNESS_V5_CANDIDATE
    judge = _build(prompt, chosen.fields)
    official = _build(CORRECTNESS)
    assert judge._generate_rationale_first is chosen.fields["generate_rationale_first"]
    assert judge._feedback_value_type == chosen.fields["feedback_value_type"]
    assert (judge._base_url, judge._extra_headers["Authorization"]) == (official._base_url, "Bearer synthetic")
    assert _tags(judge)["prompt"] == prompt.ref and _tags(judge)["scope"] == "task7_bplus"
    assert _tags(judge)["purpose"] == _tags(official)["purpose"]


def test_without_fields_the_build_is_productions():
    judge = _build(CORRECTNESS)
    assert judge._generate_rationale_first is False
    assert judge._feedback_value_type == ai.judge_fields(CORRECTNESS, CORRECTNESS.text)["feedback_value_type"]
