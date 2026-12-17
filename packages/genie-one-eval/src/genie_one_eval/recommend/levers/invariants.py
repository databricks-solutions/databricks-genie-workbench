"""The action invariants of a Page or domain plan (F-049 review r2 N1, fail-closed).

``shortfall`` checks the text that would ship against what every grouped input requires, derived
here from the diagnoses and the question set, never from the artifact's content or a draft: the
synonyms (every member question's key terms), the target, the related asset, the cited and the
expected sources (of every member), the Page's current text, and the asset, domain, tag key and
value, or the sub-domain's parent and child. The domain and the tag are metadata the lever
selected from its reader (``Artifact.selected``), and the current text is what the reader gave
(``Artifact.current_text``): neither is ever read from text. Each field label of the template
stays exactly once.

An allow-list: an action with no invariants here is a shortfall (``unknown_action``), so a new
action ships its template until it gets one.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.templates import target_ref

NONE_LISTED = "<none listed>"
NO_VALUE = "(no value)"
_LABEL = re.compile(r"\*\*[^*\n]+:\*\*")
_NAMED = ("table", "metric_view", "column", "agent", "domain")


def _terms(members: Sequence[Diagnosis], ctx: LeverContext) -> set[str]:
    out = set()
    for d in members:
        q = ctx.questions.get(d.question_id)
        for t in (q.key_terms if q is not None else []):
            if isinstance(t, str) and t.strip():
                out.add(t.strip())
    return out


def _expected_sources(members: Sequence[Diagnosis], ctx: LeverContext) -> set[str]:
    out = set()
    for d in members:
        q = ctx.questions.get(d.question_id)
        out |= {s.ref for s in (q.expected_sources if q is not None else []) if s.ref}
    return out


def _cited(d: Diagnosis) -> str:
    kind, _, name = target_ref(d).partition(":")
    return name if kind in _NAMED else f"Page {name}" if kind == "page" else "none in scope"


def _field(lines: list[str], label: str) -> list[str]:
    prefix = f"**{label}:** "
    return [line[len(prefix):] for line in lines if line.startswith(prefix)]


def _rows(lines: list[str]) -> list[list[str]]:
    return [[c.strip() for c in line.strip().strip("|").split("|")] for line in lines if line.startswith("|")]


def _synonyms(lines: list[str], terms: set[str]) -> str | None:
    values = _field(lines, "Synonyms")
    if len(values) != 1:
        return "synonyms_field"
    if not terms:
        return None if values[0] == NONE_LISTED else "synonyms_field"
    listed = {t.strip() for t in values[0].split(", ")}
    return None if terms <= listed else "synonym_missing"


def shortfall(artifact: Artifact, text: str, members: Sequence[Diagnosis], ctx: LeverContext) -> str | None:
    """The first required part ``text`` lacks, named; None when it holds every one."""
    if not isinstance(text, str) or not members:
        return "no_text"
    labels = _LABEL.findall(artifact.content)
    if sorted(_LABEL.findall(text)) != sorted(labels):
        return "field_labels"
    lines = text.splitlines()
    d = members[0]
    kind, _, name = target_ref(d).partition(":")
    action = artifact.action
    if action in ("create_page", "update_page", "consolidate_pages"):
        if (missing := _synonyms(lines, _terms(members, ctx))) is not None:
            return missing
        if artifact.current_text is not None and artifact.current_text not in text:
            return "current_text"
    if action == "create_page":
        return None if _field(lines, "Related assets") == [_cited(d)] else "related_asset"
    if action == "update_page":
        return None if kind == "page" and _field(lines, "Page") == [name] else "target"
    if action == "consolidate_pages":
        cells = {c for row in _rows(lines) for c in row}
        cited = {_cited(m) for m in members}
        if not cited <= cells:
            return "cited_source"
        return None if _expected_sources(members, ctx) <= cells else "expected_source"
    if action == "assign_domain":
        selected = dict(artifact.selected)
        if set(selected) != {"domain", "tag_key", "tag_value"} or kind not in ("table", "metric_view"):
            return "selection"
        row = [name, selected["tag_key"], selected["tag_value"] or NO_VALUE]
        if row not in _rows(lines):
            return "asset_tag_row"
        return None if _field(lines, "Domain") == [selected["domain"]] else "domain"
    if action == "create_subdomain":
        selected = dict(artifact.selected)
        schema = name.split(".")[1] if kind in ("table", "metric_view") and name.count(".") == 2 else None
        if schema is None or selected.get("child") != schema or set(selected) != {"parent", "child"}:
            return "selection"
        if f"create sub-domain {selected['parent']}/{schema}" not in lines:
            return "parent_child"
        return None if [name] in _rows(lines) else "asset_row"
    return "unknown_action"
