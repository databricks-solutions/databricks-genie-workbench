"""scope_match (package/diagnosis 1.19; ADR-116 section 6).

Per repeat, over the answer inventory's observed agent and read lines (``genie_one_eval.inventory``, the one source),
each in or out of the run's scope (``ctx.scope``: the scope version's resolved refs, read by the pipeline):

- pass: every Genie Agent and Unity Catalog table, view or metric view the answer used is in the scope;
- fail ``out_of_scope_agent``: it handed off to or cited a Genie Agent outside the scope (step 3);
- fail ``out_of_scope_source``: else it cited a table, view or metric view outside the scope (step 2);
- not_evaluable ``no_scope`` with no scope (an ad hoc question set, or a resolution that can't be read), and
  ``repeat_error`` on an errored repeat.

``makes_miss`` false and ``places_when_missed`` true: a fail names the cause only on a question another check made
a miss (attribution/rules.py). Exact code: MLflow has no notion of a scope (ADR-116 section 8).
"""

from __future__ import annotations

from dataclasses import dataclass

from genie_one_eval.contracts.observation import Observation, errored_reason
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.inventory import observed_lines, used_from_observation, with_scope

CHECK_ID = "scope_match"
REF = "exact.scope_match@1"
OUT_OF_SCOPE_AGENT = "out_of_scope_agent"
OUT_OF_SCOPE_SOURCE = "out_of_scope_source"
NO_SCOPE = "no_scope"


@dataclass(frozen=True)
class ScopeRefs:
    """The run's scope: its version, each resolved asset's scope key (``agent:<id>``, ``uc:<name>``) and its domain
    tag keys (a fix's subject)."""

    version: int
    refs: frozenset[str]
    domains: tuple[str, ...] = ()


def _evidence_ref(item: dict) -> str:
    if item["kind"] == "agent":
        return f"agent:{item['ref']}"
    return f"{item['asset_kind'] or 'table'}:{item['ref']}"


def _row(obs: Observation, scope: ScopeRefs | None) -> Score:
    def score(outcome: str, reason: str | None = None, **evidence) -> Score:
        return Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id=CHECK_ID,
                     outcome=outcome, reason=reason, grader_kind="exact", grader_ref=REF, evidence=evidence)

    if obs.status == "error":
        return score("not_evaluable", errored_reason(obs))
    if scope is None:
        return score("not_evaluable", NO_SCOPE)
    lines = with_scope(observed_lines(used_from_observation(obs)), scope)
    out = [x for x in lines if x.get("scope") == "out"]
    if not out:
        return score("pass")
    reason = OUT_OF_SCOPE_AGENT if any(x["kind"] == "agent" for x in out) else OUT_OF_SCOPE_SOURCE
    named = sorted(dict.fromkeys(_evidence_ref(x) for x in out))
    return score("fail", reason, out_of_scope=named, scope_version=scope.version, domains=list(scope.domains))


def scope_match(question: Question, observations: list[Observation], ctx) -> list[Score]:
    """One row per repeat (diagnosis 1.19)."""
    return [_row(obs, ctx.scope) for obs in sorted(observations, key=lambda o: o.repeat)]
