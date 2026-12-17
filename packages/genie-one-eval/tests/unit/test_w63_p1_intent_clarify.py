"""W63 P1-11 (dev proof, every intent_clarify request): the intent judge's prompt had no {{ inputs }} placeholder, so make_judge refused
its template ("Instructions template must contain at least one variable") and every judged request came back grader_error. The
pin is version 2, with the placeholder the other judges carry (rubric.py, the frame in scorers/prompts)."""

from __future__ import annotations

import mlflow.genai as genai

from genie_one_eval.scorers.special import INTENT_CLARIFY


def test_w63_p1_the_intent_judge_template_has_the_inputs_placeholder_make_judge_requires():
    assert "{{ inputs }}" in INTENT_CLARIFY.text


def test_w63_p1_make_judge_accepts_the_intent_judge_instructions():
    genai.make_judge(name="intent_clarify", instructions=INTENT_CLARIFY.text, model="databricks:/synthetic-endpoint")


def test_w63_p1_the_intent_judge_is_pinned_at_the_version_whose_text_is_registered():
    assert INTENT_CLARIFY.version == 2
