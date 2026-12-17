"""A run's Genie One target as the record and the words name it (uc runs.config_json.target, api).

The record and the sentences live here, in the contracts package, so the backend reads them without importing the
targets (the results module never calls Genie One). The switch decision itself is targets/run_target.RunTargetSwitch.
"""

from __future__ import annotations

from dataclasses import dataclass

from genie_one_eval.contracts.observation import GUARDRAIL_REFUSED, GUARDRAIL_WORDS, TARGETS

MCP, API = "mcp", "api"


@dataclass
class TargetRecord:
    """runs.config_json.target (uc): the run's target. A run from before it reads as initial mcp, no switch."""

    initial: str = MCP
    switched_to: str | None = None
    at: dict | None = None  # {question_id, repeat} of the first refused repeat, when switched
    reason: str | None = None  # GUARDRAIL_REFUSED when switched

    @classmethod
    def from_doc(cls, doc: object) -> "TargetRecord":
        if not isinstance(doc, dict):
            return cls()
        switched = doc.get("switched_to")
        at = doc.get("at") if isinstance(doc.get("at"), dict) else None
        return cls(initial=doc.get("initial") if doc.get("initial") in TARGETS else MCP,
                   switched_to=switched if switched in TARGETS else None, at=at,
                   reason=GUARDRAIL_REFUSED if switched else None)

    def as_doc(self) -> dict:
        return {"initial": self.initial, "switched_to": self.switched_to, "at": self.at, "reason": self.reason}

    def current(self) -> str:
        """The target the run asks through now."""
        return self.switched_to or self.initial


def switched_words(api_asks: int) -> str:
    """The run's words once it switched (the run detail and screen): one place for the sentence."""
    return f"Asked through the Genie One API after the MCP route's policy refused ({int(api_asks)} asks)"


def targets_differ_words() -> str:
    """The compare's note when two runs used different targets: one sentence."""
    return ("These runs used different Genie One targets: one asked through the MCP route, the other through the Genie One "
            "API after the MCP route's policy refused.")


def refused_words() -> str:
    """The run's error words when it refused and didn't switch: the guardrail and its owner."""
    return GUARDRAIL_WORDS
