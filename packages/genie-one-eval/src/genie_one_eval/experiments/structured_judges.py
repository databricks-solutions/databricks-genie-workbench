"""Task 7 arm B+ (offline only): candidate structured Correctness and Groundedness judges.

A candidate keeps the official prompt's instructions and replaces only its reply line, so it asks for two closed
fields, ``result`` and ``issue``. The trial tests ``generate_rationale_first`` and the structured output separately,
then together. Its reader accepts exactly those two fields with allowed, consistent values and refuses anything
else by name. ``compare`` sets a candidate beside the official verdict; it never replaces it.

Not a production path: the pipeline, scorers, recommendations, reports, the backend and both Chat modes don't import
this package (tests/unit/test_structured_judges.py). A paid trial needs its own approval, and a candidate that
changes a verdict is a scoring decision, not a metadata upgrade.
"""

from __future__ import annotations

import typing
from dataclasses import dataclass
from typing import Any

from genie_one_eval.scorers.ai import Verdict, judge_fields
from genie_one_eval.scorers.prompts import (
    _YES_OR_NO,
    CORRECTNESS_V4,
    GROUNDEDNESS_V3,
    GraderPrompt,
)

OFFICIAL_REPLY_LINE = _YES_OR_NO
RESULTS = ("yes", "no")
FIELDS = frozenset({"result", "issue"})
ISSUES: dict[str, tuple[str, ...]] = {
    "correctness": ("none", "wrong_value", "definition_or_headline_mismatch", "missing_required_detail",
                    "missing_incidental_context", "contradiction", "other"),
    "groundedness": ("none", "unsupported_number", "coverage_or_access_claim", "unsupported_business_claim",
                     "other"),
}


def _reply_line(issues: tuple[str, ...]) -> str:
    named = ", ".join(f'"{issue}"' for issue in issues)
    return (f'Reply with exactly two fields: "result" is "yes" or "no", and "issue" is one of {named}. '
            'Use "none" when, and only when, the result is "yes". Give one sentence naming what decided it.')


def candidate(official: GraderPrompt, version: int) -> GraderPrompt:
    """The official prompt with its reply line replaced: one source for the instructions, never a copy."""
    if official.id not in ISSUES or not official.text.endswith(OFFICIAL_REPLY_LINE):
        raise ValueError(f"{official.ref} doesn't end with the yes-or-no reply line a candidate replaces")
    return GraderPrompt(official.id, version,
                        official.text.removesuffix(OFFICIAL_REPLY_LINE) + _reply_line(ISSUES[official.id]))


CORRECTNESS_V5_CANDIDATE = candidate(CORRECTNESS_V4, 5)
GROUNDEDNESS_V4_CANDIDATE = candidate(GROUNDEDNESS_V3, 4)
CANDIDATES: dict[str, GraderPrompt] = {"correctness": CORRECTNESS_V5_CANDIDATE, "groundedness": GROUNDEDNESS_V4_CANDIDATE}
OFFICIAL: dict[str, GraderPrompt] = {"correctness": CORRECTNESS_V4, "groundedness": GROUNDEDNESS_V3}


@dataclass(frozen=True)
class Arm:
    name: str
    fields: dict[str, Any]  # make_judge's own fields; the trial adds the gateway route's model, URL and headers


def trial_arms(check: str) -> tuple[Arm, Arm, Arm]:
    """The three arms, in order: rationale first on the official prompt, structured output alone, then both."""
    official, structured = OFFICIAL[check], CANDIDATES[check]
    first = {**judge_fields(official, official.text), "name": f"{check}_v{official.version}_rationale_first_candidate",
             "generate_rationale_first": True}

    def dict_arm(name: str, rationale_first: bool) -> dict[str, Any]:
        return {"name": f"{check}_v{structured.version}_{name}_candidate", "instructions": structured.text,
                "feedback_value_type": dict[str, str], "generate_rationale_first": rationale_first}

    return (Arm("rationale_first", first), Arm("structured", dict_arm("structured", False)),
            Arm("both", dict_arm("both", True)))


@dataclass(frozen=True)
class Candidate:
    result: str | None
    issue: str | None
    refusal: str | None  # why the reply was refused; None when it reads


def _refused(code: str) -> Candidate:
    return Candidate(None, None, code)


def read_candidate(check: str, value: Any) -> Candidate:
    """A candidate's reply: exactly ``result`` and ``issue``, closed values, ``none`` exactly when ``yes``."""
    if not isinstance(value, dict):
        return _refused("not_an_object")
    if set(value) != FIELDS:
        return _refused("fields")
    result, issue = value["result"], value["issue"]
    if not isinstance(result, str) or not isinstance(issue, str):
        return _refused("not_text")
    if result not in RESULTS:
        return _refused("unknown_result")
    if issue not in ISSUES[check]:
        return _refused("unknown_issue")
    if (result == "yes") != (issue == "none"):
        return _refused("inconsistent")
    return Candidate(result, issue, None)


Comparison = typing.Literal["agrees", "disagrees", "candidate_invalid", "official_unavailable"]


def compare(official: Verdict | None, cand: Candidate) -> Comparison:
    """Whether the candidate's result agrees with the frozen official verdict. The official verdict stands either way."""
    if official is None:
        return "official_unavailable"
    if cand.refusal is not None:
        return "candidate_invalid"
    return "agrees" if (cand.result == "yes") == official.passed else "disagrees"
