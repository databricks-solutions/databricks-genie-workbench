"""The answer inventory (ADR-116 section 2): what a right answer uses beside what
one repeat used, the one builder for the grade and the view.

api 1.56 InventoryLine and 1.58 InventoryRow, as plain dicts with the contract's keys: the engine has no pydantic
model of them, and the backend wraps each into its own (``backend/services/genie_one_eval_inventory``). Pure: no
SQL, no model call. Inputs are read by attribute, so an engine Observation (through ``used_from_observation``) and
the backend's ObservationView (through ``used_from_view``) build the same lines.

- ``expected_inventory`` / ``curated_expected``: a generated item's and a curated question's expected lines.
- ``observed_lines``: what one repeat used, each line with ``observed_by`` (api 1.154): citation, sql or handoff.
- ``with_scope``: each observed read and agent line's ``scope`` (in, out, unknown) against the run's scope.
- ``inventory_rows``: the expected and observed lines paired and graded by the check behind each.
- ``CHECKS_BY_KIND`` is the one home of which check grades which line (a test holds api/openapi.yaml's InventoryRow
  description to it).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from genie_one_eval.contracts.score import counted_outcome
from genie_one_eval.rules.citations import TOOL_SOURCE_KINDS
from genie_one_eval.rules.sources import matches_source, ref_key

CHECKS_BY_KIND: dict[str, tuple[str, ...]] = {
    "fact": ("rows_match", "facts_match"),
    "read": ("citation_match", "route_match", "source_certified", "deprecated_cited"),
    "page": ("citation_match", "route_match", "source_certified", "deprecated_cited"),
    "snippet": (),
    "query": ("rows_match",),
    "agent": ("route_match", "relay_match"),
    "behaviour": (),
    # CM-3 (api 1.160): an expected MCP server or skill is graded by the sources check, citation_match.
    "tool": ("citation_match",),
}
# api 1.59: a check with no line of its own is a row of kind check, group overall.
OVERALL_KIND = "check"
GROUP_BY_KIND: dict[str, str] = {
    "fact": "said", "behaviour": "said",
    "read": "looked", "page": "looked", "snippet": "looked",
    "query": "did", "agent": "did", "tool": "did",
    OVERALL_KIND: "overall",
}
GROUPS: tuple[str, ...] = ("said", "looked", "did", "overall")

NO_CHECK = "no_check"  # a line no check graded: not_checked with this reason
SHOWN_ONLY = "shown_only"  # a snippet: shown as returned, never graded as a source

# Paired by order among the same kind, not by ref: a query, a fact and a behaviour have no ref.
_BY_ORDER = frozenset({"query", "fact", "behaviour"})
# An observed fact, behaviour or tool is shown only beside the expected line it grades.
_NEVER_EXTRA = frozenset({"fact", "behaviour", "tool"})
_CITED_KINDS = {"table_or_metric_view": "read", "page": "page", "snippet": "snippet", "dashboard": "page", "agent": "agent"}
_CURATED_KINDS = {"page": "page", "table_or_metric_view": "read", "agent": "agent", "snippet": "snippet",
                  "dashboard": "page", "mcp_server": "tool", "skill": "tool"}
_ASSET_KIND_OF_SOURCE = {"agent": "genie_agent", "dashboard": "dashboard", "mcp_server": "mcp_server", "skill": "skill"}
_SOURCE_OF_LINE = {"read": "table_or_metric_view", "page": "page", "agent": "agent"}
# An observed MCP call's line is a tool line of asset_kind mcp_server, its ref the service (no tool name).
_TOOL_SERVICE_KIND = "mcp_server"
_EMPTY_LINE: dict[str, Any] = {
    "ref": None, "asset_kind": None, "columns": [], "row_count": None, "sql": None, "measure": None,
    "group_by": [], "time_grain": None, "behaviour": None, "values": [], "scope": None, "readable": None,
    "observed_by": None}

# The kinds scope is decided for, and the key a ref is compared by (a Genie Agent's ID, a UC name).
SCOPED_KINDS = frozenset({"read", "agent"})


def line(kind: str, **fields: Any) -> dict[str, Any]:
    return {"kind": kind, **_EMPTY_LINE, **fields}


def scope_key(kind: str, ref: str | None, asset_kind: str | None = None) -> str | None:
    """The key a line's ref is compared with the scope by: ``agent:<id>`` for a Genie Agent, ``uc:<name>`` for a
    table, view or metric view; None for anything else (a dashboard, a Page, a snippet)."""
    if not ref:
        return None
    if kind == "agent" or asset_kind == "genie_agent":
        return f"agent:{ref_key(ref)}"
    if kind == "read" and asset_kind in (None, "table", "view", "metric_view"):
        return f"uc:{ref_key(ref)}"
    return None


# --- what one repeat used -------------------------------------------------------------------


@dataclass(frozen=True)
class Used:
    """What one repeat used, from either side's observation."""

    final_answer: str | None
    results: tuple[tuple[tuple[str, ...], int | None], ...]  # (column names, row count) per result
    citations: tuple[tuple[str, str], ...]  # (citation kind, ref)
    query_sqls: tuple[str, ...]
    handoff_agent: str | None
    # The MCP service of each call Genie One made, one per call (a service repeated is listed each time)
    tool_services: tuple[str, ...] = ()


def used_from_observation(obs) -> Used:
    """An engine Observation's use (contracts/observation.py)."""
    return Used(
        final_answer=obs.final_answer,
        results=tuple((tuple(c.name for c in r.columns), r.row_count) for r in obs.result),
        citations=tuple((c.kind, c.ref) for c in obs.citations),
        query_sqls=tuple(q.sql for q in obs.query_items),
        handoff_agent=obs.handoff.agent_id if obs.handoff is not None else None,
        tool_services=tuple(c.service for c in obs.genie_one_tool_calls or [] if c.service is not None))


def used_from_view(view) -> Used:
    """The backend's ObservationView's use (api 1.58). The view holds no call list; its path's tool_call events carry
    each call as ``<service>:<tool>`` (api 1.17), so the service is the part before the first colon."""
    return Used(
        final_answer=view.final_answer,
        results=tuple((tuple(r.columns), r.row_count) for r in view.query_results or []),
        citations=tuple((c.kind, c.ref) for c in view.citations),
        query_sqls=tuple(q.sql for q in view.query_items),
        handoff_agent=view.handoff.agent_id if view.handoff is not None else None,
        tool_services=tuple(e.ref.partition(":")[0] for e in view.path or [] if e.kind == "tool_call" and e.ref))


# --- expected lines -------------------------------------------------------------------------


def expected_inventory(item) -> list[dict[str, Any]]:
    """api 1.56: a generated item's expected answer inventory, in the contract's order: a fact line
    from its key (absent without one), a read line per accepted source, a query line for a query
    route, an agent line for an agent route, and a behaviour line from its expect."""
    lines: list[dict[str, Any]] = []
    key = item.qualification.key_at_generate
    if key is not None:
        lines.append(line("fact", columns=[column.name for column in key.columns], row_count=key.row_count))
    route = item.golden_route
    if route is not None:
        lines += [line("read", ref=source.ref, asset_kind=source.kind) for source in route.accepted_sources]
        if route.kind != "agent":
            lines.append(line("query", sql=route.sql, measure=route.measure, group_by=list(route.group_by),
                              time_grain=route.time_grain))
        elif route.agent is not None:
            lines.append(line("agent", ref=route.agent.agent_id, asset_kind="genie_agent"))
    lines.append(line("behaviour", behaviour=item.expect))
    return lines


def curated_expected(expectations: dict | None) -> list[dict[str, Any]]:
    """A curated question's expected lines: its expected sources, in order (a Page, a table or metric
    view, an agent, a snippet). No sources, no lines: the inventory is then empty."""
    lines = []
    for source in (expectations or {}).get("expected_sources") or []:
        kind = _CURATED_KINDS.get(source.get("kind"))
        if kind is not None:
            lines.append(line(kind, ref=source.get("ref"), asset_kind=_ASSET_KIND_OF_SOURCE.get(source.get("kind"))))
    return lines


# What the answer's text says, without its links' targets (a Markdown link's (…), an
# autolink's <…>, a bare URL), so a source link's ID never reads as a fact.
_LINK_TARGET = re.compile(r"\[\d+\]|\]\([^)]*\)|<[a-z][a-z0-9+.-]*:[^>]*>|https?://\S+", re.IGNORECASE)
# A figure stands alone: not inside a word or an ID (g-3aeb9…, t_920); a unit may follow it (12.8M), a digit or _
# can't. A citation marker ([1]) isn't a figure.
_STATED_FIGURE = re.compile(r"(?<![\w.\-−])[-+−]?\d+(?:,\d{3})*(?:\.\d+)?%?(?![\d_])")


def figures(text: str | None) -> list[str]:
    """The figures the answer's own text states, each once, in order (never a link target's or an ID's digits)."""
    if not text:
        return []
    return list(dict.fromkeys(_STATED_FIGURE.findall(_LINK_TARGET.sub(" ", text))))


def observed_lines(used: Used) -> list[dict[str, Any]]:
    """What one repeat used: the result's columns and the figures its answer states (fact), the answer
    (behaviour), its cited tables, Pages, snippets and Genie Agents (read, page, snippet, agent), its query items
    (query) and its hand-off (agent). A cited agent and the hand-off to it are one line (the hand-off's)."""
    lines: list[dict[str, Any]] = []
    if used.results or used.final_answer:
        first = used.results[0] if used.results else None
        lines.append(line("fact", columns=list(first[0]) if first else [], row_count=first[1] if first else None,
                          values=figures(used.final_answer)))
    if used.final_answer:
        lines.append(line("behaviour", behaviour="answer"))
    handed = ref_key(used.handoff_agent) if used.handoff_agent else None
    seen: set[tuple[str, str]] = set()
    for kind_of, ref in used.citations:
        kind = _CITED_KINDS.get(kind_of)
        if kind is None or (kind, ref) in seen or (kind == "agent" and ref_key(ref) == handed):
            continue
        seen.add((kind, ref))
        lines.append(line(kind, ref=ref, asset_kind=_ASSET_KIND_OF_SOURCE.get(kind_of), observed_by="citation"))
    lines += [line("query", sql=sql, observed_by="sql") for sql in used.query_sqls]
    if used.handoff_agent is not None:
        lines.append(line("agent", ref=used.handoff_agent, asset_kind="genie_agent", observed_by="handoff"))
    # Each MCP server Genie One called, once, as a tool line. A skill has no observed line (no signal yet).
    services = dict.fromkeys(used.tool_services)
    lines += [line("tool", ref=service, asset_kind=_TOOL_SERVICE_KIND, observed_by="tool_call") for service in services]
    return lines


def with_scope(lines: list[dict[str, Any]], scope) -> list[dict[str, Any]]:
    """Each observed read and agent line's scope (api 1.154): in when its key is one of ``scope.refs``, out when it
    isn't, unknown with no scope (``scope`` None). Other kinds, and expected lines, keep null."""
    out = []
    for item in lines:
        key = scope_key(item["kind"], item["ref"], item["asset_kind"]) if item["kind"] in SCOPED_KINDS else None
        if key is None or item.get("observed_by") in (None, "none"):
            out.append(item)
            continue
        verdict = "unknown" if scope is None else ("in" if key in scope.refs else "out")
        out.append({**item, "scope": verdict})
    return out


def scope_of_evidence(lines: list[dict[str, Any]], out_of_scope: list[str] | None, decided: bool) -> list[dict[str, Any]]:
    """The view's scope from the grade's scope_match row (its one source): a line named in its ``out_of_scope`` is
    out, any other read or agent line in; with no decided row, nothing is said (null)."""
    if not decided:
        return lines
    named = {_evidence_key(ref) for ref in out_of_scope or []}
    out = []
    for item in lines:
        key = scope_key(item["kind"], item["ref"], item["asset_kind"]) if item["kind"] in SCOPED_KINDS else None
        if key is None or item.get("observed_by") in (None, "none"):
            out.append(item)
        else:
            out.append({**item, "scope": "out" if key in named else "in"})
    return out


def _evidence_key(ref: str) -> str:
    """A scope_match evidence ref (``agent:<id>``, ``table:<name>``) as a scope key."""
    kind, _, name = ref.partition(":")
    return f"agent:{ref_key(name)}" if kind == "agent" else f"uc:{ref_key(name)}"


# --- grading --------------------------------------------------------------------------------


def _verdict(check) -> tuple[str | None, bool]:
    """A check's verdict (pass, fail or None), and False: JUDGE-1 (api 1.195) retired the uncalibrated flag, and an older
    run's uncalibrated row reads as its evidence's verdict (score.counted_outcome)."""
    if check is None:
        return None, False
    outcome = counted_outcome(check.check_id, check.outcome, check.evidence or {})
    return (outcome if outcome in ("pass", "fail") else None), False


def _check_for(kind: str, by_check: dict):
    """The check behind a line's grade: the first of its kind's checks that failed, else the first
    that passed, else the first one the repeat holds (not evaluable), else none."""
    present = [by_check[c] for c in CHECKS_BY_KIND[kind] if c in by_check]
    for wanted in ("fail", "pass"):
        for check in present:
            if _verdict(check)[0] == wanted:
                return check
    return present[0] if present else None


def _source_kind(item: dict[str, Any]) -> str | None:
    if item["kind"] == "tool":  # A tool line's source kind is its asset kind (mcp_server or skill)
        return item["asset_kind"] if item["asset_kind"] in TOOL_SOURCE_KINDS else None
    if item["asset_kind"] == "dashboard":
        return "dashboard"
    return _SOURCE_OF_LINE.get(item["kind"])


def _same(expected: dict[str, Any], observed: dict[str, Any]) -> bool:
    """Paired by order (a query, a fact, a behaviour), or by the one sources rule; a snippet pairs by ref."""
    if expected["kind"] in _BY_ORDER:
        return True
    if expected["ref"] is None or observed["ref"] is None:
        return False
    if expected["kind"] == "snippet":
        return ref_key(expected["ref"]) == ref_key(observed["ref"])
    expected_kind, observed_kind = _source_kind(expected), _source_kind(observed)
    return (expected_kind is not None and observed_kind is not None
            and matches_source(observed_kind, observed["ref"], expected_kind, expected["ref"]))


def _pairs(expected: list[dict], observed: list[dict]):
    free = list(observed)
    pairs: list[tuple[dict | None, dict | None]] = []
    for item in expected:
        match = next((o for o in free if o["kind"] == item["kind"] and _same(item, o)), None)
        if match is not None:
            free.remove(match)
        pairs.append((item, match))
    pairs += [(None, o) for o in free if o["kind"] not in _NEVER_EXTRA]
    return pairs


def _listed_missing(entry, expected: dict[str, Any]) -> bool:
    """A sources check's evidence entry ([kind, ref, ...]) names this expected read or page source."""
    return entry[0] == _source_kind(expected) and ref_key(entry[1]) == ref_key(expected["ref"] or "")


def _rule_missing(expected: dict | None, by_check: dict) -> bool | None:
    """Whether the sources rule (the citation_match evidence, the one rule the Sources block reads) lists this
    expected read or page as missing. None when the repeat holds no such list, so the line keeps its own check's grade."""
    if expected is None or expected["kind"] not in ("read", "page"):
        return None
    check = by_check.get("citation_match")
    missing = (check.evidence or {}).get("missing") if check is not None and check.evidence else None
    if missing is None:
        return None
    return any(_listed_missing(entry, expected) for entry in missing)


def _row(expected: dict | None, observed: dict | None, by_check: dict) -> dict[str, Any]:
    kind = (expected or observed)["kind"]
    group = GROUP_BY_KIND[kind]
    if kind == "snippet":
        return {"group": group, "kind": kind, "expected": expected, "observed": observed, "grade": "not_checked",
                "check_id": None, "reason": SHOWN_ONLY, "uncalibrated": False}
    check = _check_for(kind, by_check)
    if kind == "tool":
        return _tool_row(expected, observed, check)
    verdict, uncalibrated = _verdict(check)
    check_id = check.check_id if check else None
    reason = check.reason if check else None
    # An expected source the sources rule lists missing is missing, and one it doesn't list is matched when it is
    # paired and no other check failed it: the same verdict the Sources block shows, whatever check a line picked.
    listed = _rule_missing(expected, by_check)
    if listed is not None:
        rule = by_check["citation_match"]
        if listed:
            return {"group": group, "kind": kind, "expected": expected, "observed": observed, "grade": "missing",
                    "check_id": rule.check_id, "reason": rule.reason, "uncalibrated": False}
        if observed is not None and not (verdict == "fail" and check.check_id != rule.check_id):
            return {"group": group, "kind": kind, "expected": expected, "observed": observed, "grade": "matched",
                    "check_id": rule.check_id, "reason": None, "uncalibrated": False}
    if expected is not None and observed is not None:
        grade = {"pass": "matched", "fail": "missing"}.get(verdict, "not_checked")
        if grade == "not_checked":
            reason = reason or NO_CHECK
    elif expected is not None:
        grade = "missing"
    else:
        grade = "extra"
    return {"group": group, "kind": kind, "expected": expected, "observed": observed, "grade": grade,
            "check_id": check_id, "reason": reason, "uncalibrated": uncalibrated}


def _same_source(entry, item: dict[str, Any]) -> bool:
    """A sources check evidence entry ([kind, ref, ...]) names this tool line's source."""
    return entry[0] == item["asset_kind"] and ref_key(entry[1]) == ref_key(item["ref"] or "")


def _tool_row(expected: dict | None, observed: dict | None, check) -> dict[str, Any]:
    """An expected MCP server or skill, and the observed call that names it. A paired call grades as every line
    does, by the check behind it. An expected source no call names reads its own entry in the sources check's evidence:
    missing when the check lists it missing, else not_checked with the reason it can't be judged (tool_calls_unobserved,
    skill_unobserved), since the check's verdict alone can't say which source it is about."""
    base = {"group": GROUP_BY_KIND["tool"], "kind": "tool", "expected": expected, "observed": observed,
            "check_id": check.check_id if check is not None else None, "uncalibrated": False}
    if observed is not None and expected is not None:
        # a paired call grades as every line does: matched only when the check behind it passed (api 1.58)
        verdict, uncalibrated = _verdict(check)
        grade = {"pass": "matched", "fail": "missing"}.get(verdict, "not_checked")
        reason = None if grade == "matched" else ((check.reason if check is not None else None) or NO_CHECK)
        return {**base, "grade": grade, "reason": reason, "uncalibrated": uncalibrated}
    if observed is not None:
        return {**base, "grade": "extra", "reason": None}
    evidence = (check.evidence or {}) if check is not None else {}
    if expected is not None and any(_same_source(entry, expected) for entry in evidence.get("missing") or []):
        return {**base, "grade": "missing", "reason": check.reason}
    unobserved = next((entry[2] for entry in evidence.get("unobserved") or []
                       if expected is not None and _same_source(entry, expected)), None)
    return {**base, "grade": "not_checked", "reason": unobserved or (check.reason if check is not None else None) or NO_CHECK}


def _overall_row(score) -> dict[str, Any]:
    """api 1.59: a check with no line of its own, one row, graded from its outcome."""
    verdict, uncalibrated = _verdict(score)
    grade = {"pass": "matched", "fail": "missing"}.get(verdict, "not_checked")
    rule = (score.evidence or {}).get("rubric_item")
    values = [rule] if isinstance(rule, str) and rule else []
    return {"group": GROUP_BY_KIND[OVERALL_KIND], "kind": OVERALL_KIND, "expected": None,
            "observed": line(OVERALL_KIND, ref=score.check_id, values=values), "grade": grade,
            "check_id": score.check_id, "reason": None if grade == "matched" else score.reason,
            "uncalibrated": uncalibrated}


def inventory_rows(expected: list[dict], observed: list[dict], scores: list) -> list[dict[str, Any]]:
    """One repeat's graded inventory (api 1.58 to 1.60): ``scores`` are that repeat's scores. A check that grades a
    line appears on those rows; every other check is an overall row, so no check is dropped. With no expected lines
    every check is an overall row from its own outcome (api 1.60)."""
    if not expected:
        return [_overall_row(score) for score in scores]
    by_check = {score.check_id: score for score in scores}
    pairs = _pairs(expected, observed)
    rows: list[dict[str, Any]] = []
    for group in GROUPS:
        rows += [_row(e, o, by_check) for e, o in pairs if GROUP_BY_KIND[(e or o)["kind"]] == group]
    placed = {row["check_id"] for row in rows if row["check_id"] is not None}
    rows += [_overall_row(score) for score in scores if score.check_id not in placed]
    return rows
