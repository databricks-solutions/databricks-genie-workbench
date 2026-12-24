"""Why a run's answer verdict is Wrong, in one line per requirement it missed (api 1.232, the human, 2026-12-22).

The answer verdict (rules/answer.py) is decided by the answer's check (rows_match, or the facts check and the
Correctness judge) and by the route (diagnosis 1.32). This module names each of those that failed, from the
question's per-repeat scores, before the display rule strips their evidence (``_display_score``): the route and
what the answer reached instead, each named with its type (a Genie Agent, a metric view, a table), the expected
values the answer doesn't state, the reference rows, or the judge.

A judge's own prose is never returned: each line is ours, from the check rows' evidence. Task 4's gate
(2026-12-14) decides whether an AI reviewer note is ever shown, and this module doesn't go around it.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from backend.models import VerdictReason

_SOURCE_KINDS = ("table_or_metric_view", "table", "agent", "genie_agent", "metric_view", "view", "page", "dashboard")
# Each source kind as a person reads it before the name. A trace's table_or_metric_view doesn't say which it is:
# ``kind_of`` resolves it (Unity Catalog's table type), and when it can't, the words say both, never a guess.
_KIND_WORDS = {"agent": "the Genie Agent", "genie_agent": "the Genie Agent", "metric_view": "the metric view",
               "table": "the table", "view": "the view", "table_or_metric_view": "the table or metric view",
               "page": "the Page", "dashboard": "the dashboard"}

KindOf = Callable[[str], str | None]
"""A table_or_metric_view ref's own kind (table, view or metric_view), or None when it can't be read."""


def _first_fail(scores: Iterable[Any], check_id: str) -> Any | None:
    return next((s for s in scores if s.check_id == check_id and s.outcome == "fail"), None)


def _names(expectations: Mapping[str, Any] | None) -> dict[str, str]:
    """Each expected source's ref (lower case) to its kept display name."""
    out: dict[str, str] = {}
    for s in (expectations or {}).get("expected_sources") or []:
        if isinstance(s, Mapping) and isinstance(s.get("ref"), str) and isinstance(s.get("name"), str) and s["name"]:
            out[s["ref"].lower()] = s["name"]
    return out


def _resolved(bare: str, kind_of: KindOf | None) -> str:
    if kind_of is None:
        return "table_or_metric_view"
    try:
        kind = kind_of(bare)
    except Exception:  # noqa: BLE001 - the type is a nicety; the line stands without it
        kind = None
    return kind if kind in ("table", "view", "metric_view") else "table_or_metric_view"


def _shown(ref: str, names: Mapping[str, str], kind_of: KindOf | None) -> str | None:
    """A <kind>:<ref> as a person reads it, its type then its kept name (or the asset's own); None for no source."""
    kind, _, bare = ref.partition(":")
    if kind not in _SOURCE_KINDS or not bare:
        return None
    if kind == "table_or_metric_view":
        kind = _resolved(bare, kind_of)
    return f"{_KIND_WORDS[kind]} {names.get(bare.lower(), bare)}"


def _listed(refs: Iterable[str], names: Mapping[str, str], kind_of: KindOf | None) -> str:
    shown = list(dict.fromkeys(n for r in refs if isinstance(r, str) and (n := _shown(r, names, kind_of))))
    return ", ".join(shown)


def _route_text(score: Any, names: Mapping[str, str], kind_of: KindOf | None) -> str:
    evidence = score.evidence or {}
    if score.reason == "off_route":
        off = evidence.get("off_route") or {}
        cited = _listed(off.get("cited") or [], names, kind_of)
        accepted = _listed(off.get("accepted") or [], names, kind_of)
        return (f"The route differs: the answer came from {cited or 'another source'}, not from "
                f"{accepted or 'the expected source'}.")
    differs = evidence.get("route_differs") or {}
    expected = _listed(differs.get("expected") or [], names, kind_of) or "the expected Genie Agent"
    handed = _listed(differs.get("handed_to") or [], names, kind_of)
    if handed:
        return f"The route differs: the answer went through {handed}, not through {expected}."
    reached = _listed(differs.get("reached") or [], names, kind_of)
    return (f"The route differs: the answer used {reached} directly, not {expected}." if reached
            else f"The route differs: the answer didn't go through {expected}.")


def verdict_reasons(answer_outcome: str | None, repeat_scores: Iterable[Any],
                    expectations: Mapping[str, Any] | None, kind_of: KindOf | None = None) -> list[VerdictReason] | None:
    """The reasons for a Wrong answer; None for any other verdict. ``repeat_scores``: the question's per-repeat
    scores with their evidence, read before the display rule. ``kind_of`` is asked only for a route line's
    table_or_metric_view refs."""
    if answer_outcome != "fail":
        return None
    scores = [s for s in repeat_scores if getattr(s, "repeat", 0) > 0]
    names = _names(expectations)
    reasons: list[VerdictReason] = []
    if (route := _first_fail(scores, "route_match")) is not None:
        reasons.append(VerdictReason(check_id="route_match", reason=route.reason, text=_route_text(route, names, kind_of)))
    if (rows := _first_fail(scores, "rows_match")) is not None:
        reasons.append(VerdictReason(check_id="rows_match", reason=rows.reason,
                                     text="The answer's rows don't match the reference query's."))
    if (facts := _first_fail(scores, "facts_match")) is not None:
        missing = [v for v in (facts.evidence or {}).get("missing_values") or [] if isinstance(v, str)]
        reasons.append(VerdictReason(check_id="facts_match", reason=facts.reason, text=(
            f"The answer doesn't state {', '.join(missing)}." if missing else "The answer doesn't state an expected fact.")))
    judged = next((s for s in scores if s.check_id == "correctness" and (s.evidence or {}).get("verdict") == "fail"), None)
    if judged is not None:
        reasons.append(VerdictReason(check_id="correctness", reason=judged.reason, text=(
            "The AI reviewer found that the answer doesn't say the same as the expected answer and facts.")))
    return reasons
