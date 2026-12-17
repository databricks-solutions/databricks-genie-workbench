"""(B19's bounds on the Screens): the frontend caps its draft inputs from one module,
frontend/src/lib/genie-one-eval-bounds.ts, that mirrors backend/models.py's bounds. A bound changed on one side only
fails here, so a field can't take what the drafts core refuses, or refuse what it takes."""

from __future__ import annotations

import re
from pathlib import Path

from backend import models

MIRROR = Path(__file__).parents[2] / "frontend" / "src" / "lib" / "genie-one-eval-bounds.ts"
NAMES = ("QUESTION_MAX_CHARS", "EXPECTED_ANSWER_MAX_CHARS", "FACT_MAX_CHARS", "FACTS_MAX", "DRAFT_QUESTIONS_MAX",
         "BENCHMARK_NAME_MAX_CHARS",
         "CONVERSATION_TURNS_MAX", "GOAL_MAX_CHARS")  # (Chat's request aa): add_conversation's bounds


def _mirrored() -> dict[str, int]:
    text = MIRROR.read_text(encoding="utf-8")
    return {m.group(1): int(m.group(2).replace("_", ""))
            for m in re.finditer(r"^export const ([A-Z_]+) = ([0-9_]+)\s*$", text, re.MULTILINE)}


def test_lane_b19_every_bound_is_mirrored_with_the_backend_value():
    mirrored = _mirrored()
    for name in NAMES:
        assert mirrored.get(name) == getattr(models, name), name


def test_lane_b19_the_name_bound_is_the_one_the_draft_and_benchmark_requests_hold():
    for model in (models.CreateDraftRequest, models.SaveDraftRequest, models.CreateBenchmarkRequest, models.Draft):
        limits = [m.max_length for m in model.model_fields["name"].metadata if hasattr(m, "max_length")]
        assert limits == [models.BENCHMARK_NAME_MAX_CHARS], model.__name__
