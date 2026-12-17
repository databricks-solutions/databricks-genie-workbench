"""earlier_conversation (package/diagnosis.yaml 1.5).

A flag, per repeat: did the answer cite an earlier Genie One conversation of the asking identity
(a ``conversation`` citation, package/observation.yaml 1.4) rather than this run's own? Step and
measure are null: it feeds no measure, places no diagnosis, and ``attribution.combine`` keeps it
out of the question's inconsistency (``FLAG_CHECKS``), so no other outcome changes with it.

Evidence on every outcome: ``{earlier: [ref], in_run: [ref]}``, the cited conversation refs that
are and aren't a ``conversation_id`` of this run's observations (``ctx.run_observations`` and the
question's own, of this run only; an observation with no ``conversation_id`` matches nothing).
- fail / ``earlier_conversation_cited``: a cited ref is in no observation of this run, whatever
  the repeat's status (diagnosis 1.6): a shown citation fails an errored or unfinished repeat too.
- pass: a ``completed`` repeat whose cited conversations are all this run's, or that cites none.
- not_evaluable: ``repeat_error`` for an errored repeat, ``repeat_not_completed`` for a failed or
  incomplete one with no earlier citation: its citations aren't shown to be all of them.
"""

from __future__ import annotations

from genie_one_eval.attribution.combine import NOT_ANSWERED
from genie_one_eval.contracts.observation import Observation, errored_reason
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import SlotContext

EARLIER_CONVERSATION = "earlier_conversation"
GRADER_REF = "exact.earlier_conversation@1"
EARLIER_CONVERSATION_CITED = "earlier_conversation_cited"
CONVERSATION_KIND = "conversation"


def in_run_conversations(observations: list[Observation], ctx: SlotContext) -> frozenset[str]:
    """The conversation IDs this run's observations recorded."""
    return frozenset(
        o.conversation_id for o in (*ctx.run_observations, *observations)
        if o.run_id == ctx.run_id and isinstance(o.conversation_id, str) and o.conversation_id
    )


def earlier_conversation(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """Per-repeat rows (repeat >= 1); grader_kind exact; in-run IDs from ctx.run_observations."""
    in_run_ids = in_run_conversations(observations, ctx)
    rows: list[Score] = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        refs = list(dict.fromkeys(c.ref for c in obs.citations if c.kind == CONVERSATION_KIND))
        earlier = [r for r in refs if r not in in_run_ids]
        evidence = {"earlier": earlier, "in_run": [r for r in refs if r in in_run_ids]}
        # Demonstrated evidence decides first: a shown earlier citation fails whatever the repeat's
        # status (diagnosis 1.6). Only with none does the status make it not evaluable.
        if earlier:
            outcome, reason = "fail", EARLIER_CONVERSATION_CITED
        elif obs.status == "error":
            outcome, reason = "not_evaluable", errored_reason(obs)
        elif obs.status != "completed":
            outcome, reason = "not_evaluable", NOT_ANSWERED
        else:
            outcome, reason = "pass", None
        rows.append(Score(run_id=obs.run_id, question_id=question.id, repeat=obs.repeat,
                          check_id=EARLIER_CONVERSATION, outcome=outcome, reason=reason,
                          grader_kind="exact", grader_ref=GRADER_REF, evidence=evidence))
    return rows
