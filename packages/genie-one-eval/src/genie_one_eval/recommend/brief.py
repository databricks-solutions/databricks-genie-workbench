"""The closed draft brief: the only thing the AI drafter is shown (package/recommendation.yaml 1.3
``draft_brief``).

A model can't leak what it was never shown. ``DraftBrief`` holds exactly the contract's
``draft_brief.fields``, refuses any other field, and is frozen; ``build_draft_brief`` is the only
function that makes one (a layering test holds every other module to that). It reads the
diagnosis's lever, step and category, the target asset's ref and current text, and the schema
names and key terms its caller read from Unity Catalog and the question set. It never reads the
corpus or carries anything on the contract's ``never`` list: question text, expected facts,
reference SQL or rows, result samples, final answers, the diagnosis reason, evidence detail and
question IDs. Adding a field is a contract change (a version bump), never a code edit.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, Sequence

from pydantic import BaseModel, ConfigDict

from genie_one_eval.contracts.recommendation import LEVERS

if TYPE_CHECKING:
    from genie_one_eval.contracts.diagnosis import Diagnosis
    from genie_one_eval.recommend.artifact import Artifact

# draft_brief.drafted_levers: the levers whose destination allows a draft (test_wi_m2_20_brief).
DRAFTED_LEVERS: tuple[str, ...] = ("comment", "page", "domain")
TargetKind = Literal["table", "column", "metric_view", "page", "domain"]  # draft_brief target_kind enum
TARGET_KINDS: tuple[str, ...] = ("table", "column", "metric_view", "page", "domain")


class NotDrafted(ValueError):
    """This diagnosis's lever (or target) is never drafted: its template ships."""


class DraftBrief(BaseModel):
    """Exactly ``draft_brief.fields``; closed (an extra field is refused) and frozen. A copy with
    other values is refused too: the only way to a brief is ``build_draft_brief``."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    lever: Literal["comment", "page", "domain"]
    action: str
    target_ref: str
    target_kind: TargetKind
    current_text: str | None
    category: str
    step: int
    schema_names: tuple[str, ...]
    key_terms: tuple[str, ...]

    def model_copy(self, *, update=None, deep: bool = False):
        raise TypeError("a DraftBrief is made only by build_draft_brief")

    @classmethod
    def model_construct(cls, _fields_set=None, **values):
        raise TypeError("a DraftBrief is made only by build_draft_brief")


def _texts(values: Sequence[str], name: str) -> tuple[str, ...]:
    if isinstance(values, str):
        raise TypeError(f"{name}: a sequence of names, not one string")
    return tuple(values)


def build_draft_brief(d: Diagnosis, artifact: Artifact, *, target_kind: str, current_text: str | None,
                      schema_names: Sequence[str], key_terms: Sequence[str]) -> DraftBrief:
    """The brief for one drafted lever. Raises ``NotDrafted`` for a lever outside
    ``DRAFTED_LEVERS`` (``benchmark_fix``, ``auto_optimize_seeds`` and ``access`` above all), and for
    a diagnosis with no target asset (its ref would be the question's ID, which the brief never
    carries). Reads from ``d`` only its asset ref, category and step; from ``artifact`` only its
    lever and action: never its content, items or identifiers."""
    if artifact.lever not in DRAFTED_LEVERS:
        raise NotDrafted(f"{artifact.lever}: not a drafted lever")
    if artifact.action not in LEVERS[artifact.lever][2]:
        raise ValueError(f"{artifact.action}: not an action of the {artifact.lever} lever")
    target = d.asset_ref
    if not target or target.partition(":")[0] not in TARGET_KINDS:
        raise NotDrafted("the diagnosis names no target asset a draft can change")
    return DraftBrief(
        lever=artifact.lever,
        action=artifact.action,
        target_ref=target,
        target_kind=target_kind,
        current_text=current_text,
        category=d.category,
        step=d.step,
        schema_names=_texts(schema_names, "schema_names"),
        key_terms=_texts(key_terms, "key_terms"),
    )
