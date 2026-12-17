"""Persona expectations (contract package/question_set.yaml@1.7 ``personas``, uc personas).

A question's ``personas`` maps a persona_id to what that persona's role should get. ``expect`` has
no default: an entry without it fails loading, never reads as ``answer``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Literal

from pydantic import BaseModel, ConfigDict

PERSONA_EXPECTS = ("answer", "partial", "refusal")
# question_set 1.21: the only ground-truth fields a persona can override.
PERSONA_GROUND_TRUTH = ("expected_answer", "expected_facts", "expected_sources")
# benchmark 1.68: one asset's read access for a persona's asking group, read by the app at
# run start (scopes.get_access's one rule, _data_access): readable, missing (a confirmed missing grant), cant_tell (unknown).
ACCESS_READABLE, ACCESS_MISSING, ACCESS_CANT_TELL = "readable", "missing", "cant_tell"
ACCESS_STATES = (ACCESS_READABLE, ACCESS_MISSING, ACCESS_CANT_TELL)
# uc personas.persona_id: base is reserved for the evaluation identity's own role.
BASE_PERSONA = "base"
PERSONA_ID_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,63}$"  # as benchmark.yaml's run_as persona:<persona_id>

PersonaExpect = Literal[PERSONA_EXPECTS]


def persona_key(persona: str | None) -> str:
    """The persona an observation, score or trace names (mlflow_conventions 1.70): the asker's persona_id, or base.
    A null persona (a row from before 5.2) is base's, as the base asks never carry one."""
    return persona or BASE_PERSONA


class PersonaExpectation(BaseModel):
    """What one persona's answer is graded against (benchmark 1.68): derived per question from its asking group's
    access (scorers.persona.derive), never stored. ``facts`` is checked for partial only. ``outside_access`` is kept for
    the matrix's stated-fact reading and is not set by the derivation."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    expect: PersonaExpect
    facts: list[str] | None = None  # checked only for answer and partial
    outside_access: list[str] | None = None  # facts it must not state; stating one fails with access_leak


# uc 1.81: the run config's keys the app writes at start and prepare keeps as recorded.
PERSONA_ACCESS = "persona_access"
PERSONA_ACCESS_REASON = "persona_access_reason"
# benchmark 1.72: why a persona's access is unknown when the config holds no entry for it, and why an expected
# asset is unknown when the persona's record doesn't list it. Every other code is the app's (uc 1.81), kept as written.
NOT_RECORDED = "not_recorded"
NOT_READ = "not_read"
_CODE = re.compile(r"^[a-z][a-z_]{0,40}(:[A-Za-z][A-Za-z0-9_]{0,80})?$")  # a fixed code, or read_failed:<ErrorClass>


def access_code(value) -> str | None:
    """``value`` when it is a code (uc 1.81: lower_snake, optionally ``:<ErrorClass>``), else None: a message is never
    carried."""
    return value if isinstance(value, str) and _CODE.match(value) else None


@dataclass(frozen=True)
class PersonaAccess:
    """A persona's asking group and its read access per asset ref, as the run's config recorded it at start. A ref
    the read never listed is cant_tell, never readable. PX2 (uc 1.81): ``reason`` says why the group wasn't read (None
    when it was), and ``cant_tell`` gives a code per asset whose access couldn't be told."""

    persona: str
    role_group: str
    assets: Mapping[str, str] = field(default_factory=dict)
    reason: str | None = None
    cant_tell: Mapping[str, str] = field(default_factory=dict)


def persona_access_of(config: Mapping | None) -> dict[str, PersonaAccess]:
    """The run's persona access (``runs.config_json.persona_access``, written by the app at start): persona_id ->
    PersonaAccess. An entry that isn't an object, or names no group and no reason, is left out, and an asset whose state
    is outside ACCESS_STATES is left out; either way that persona or asset reads as unknown access (not evaluable), never
    readable. An entry with a reason (uc 1.81) is kept with the assets it lists (none when the group wasn't read)."""
    raw = config.get(PERSONA_ACCESS) if isinstance(config, Mapping) else None
    if not isinstance(raw, Mapping):
        return {}
    out: dict[str, PersonaAccess] = {}
    for persona, entry in raw.items():
        if not isinstance(entry, Mapping):
            continue
        reason = access_code(entry.get("reason"))
        group = entry.get("role_group") if isinstance(entry.get("role_group"), str) else ""
        assets = entry.get("assets", {} if reason else None)
        if not isinstance(assets, Mapping) or not (group or reason):
            continue
        kept = {ref: state for ref, state in assets.items() if state in ACCESS_STATES}
        told = entry.get("cant_tell") if isinstance(entry.get("cant_tell"), Mapping) else {}
        codes = {ref: code for ref, value in told.items() if (code := access_code(value)) is not None}
        out[persona] = PersonaAccess(persona=persona, role_group=group, assets=kept, reason=reason, cant_tell=codes)
    return out


def persona_access_reason_of(config: Mapping | None) -> str | None:
    """uc 1.81: the start's code when it recorded no persona's access (``persona_access_reason``), else None."""
    return access_code(config.get(PERSONA_ACCESS_REASON)) if isinstance(config, Mapping) else None
