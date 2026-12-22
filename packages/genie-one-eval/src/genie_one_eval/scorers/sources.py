"""Source checks (tier 1 and the AI tier).

- ``citation_match`` (exact): any one expected source cited satisfies it. From each
  cited ``table_or_metric_view`` ref is resolved to ``table`` or ``metric_view`` through the
  metadata reader, for the evidence; a lookup that can't look leaves the kind as cited.
- ``defined_term_cited`` (exact): a question with ``key_terms`` whose answer cites
  nothing fails ("no citation for the defined term").
- ``context_sufficiency`` (AI, uncalibrated): is the cited context enough for the expected facts.
- ``groundedness`` (AI, uncalibrated): is the answer supported by the cited table and metric
  view descriptions and the result rows. Pages and snippets have no readable text yet.
- ``route_match``, ``source_certified``, ``deprecated_cited`` (diagnosis 1.7): the
  generated item's route and the cited assets' authority, read from the stored observation and the
  item's golden route. Each fails closed: a check that can't read its inputs is not_evaluable.
"""

from __future__ import annotations

from typing import Iterable, Mapping, Sequence

from genie_one_eval.contracts.benchmark import RouteAsset
from genie_one_eval.contracts.observation import Observation, PathEvent, errored_reason
from genie_one_eval.contracts.question_set import ExpectedRoute, Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.generate.ported import certification
from genie_one_eval.scorers.ai import ai_score
from genie_one_eval.scorers.context import (
    MetadataAccessError,
    MetadataReader,
    SlotContext,
    TagReader,
)
from genie_one_eval.scorers.prompts import CONTEXT_SUFFICIENCY, GROUNDEDNESS
from genie_one_eval.rules.sources import AGENT_KIND, Source, countable, ref_key, source_diff
from genie_one_eval.scorers.slots import NOT_BUILT

CHECK_ID = "citation_match"
GRADER_REF = "exact.citation_match@1"
DEFINED_TERM_REF = "exact.defined_term_cited@1"
SOURCE_TEXT_UNREADABLE = "source_text_unreadable"
NO_CITATIONS = "no_citations"
NO_KEY_TERMS = "no_key_terms"
# A query-result link points at the answer's own rows, not at a source that defines anything.
NOT_A_SOURCE = frozenset({"query_result"})
MAX_ROWS = 20  # result rows handed to a grader per item


_ref = ref_key  # the one ref key (rules/sources.py): Unity Catalog names and hex IDs compare case-insensitively


def _score(obs: Observation, check_id: str, grader_ref: str, outcome: str, reason: str | None = None, **evidence) -> Score:
    return Score(
        run_id=obs.run_id,
        question_id=obs.question_id,
        repeat=obs.repeat,
        check_id=check_id,
        outcome=outcome,
        reason=reason,
        grader_ref=grader_ref,
        evidence=evidence,
    )


def resolve_kinds(obs: Observation, metadata: MetadataReader | None) -> dict[str, str]:
    """Each cited table_or_metric_view ref -> table | metric_view (or as cited, when unknown)."""
    out: dict[str, str] = {}
    for c in obs.citations:
        if c.kind != "table_or_metric_view" or c.ref in out:
            continue
        kind = c.kind
        if metadata is not None:
            try:
                meta = metadata.table(c.ref.replace("`", "").strip())  # Unity Catalog takes the name unquoted
            except MetadataAccessError:
                meta = None
            kind = meta.kind if meta is not None else kind
        out[c.ref] = kind
    return out


def _observed_services(obs: Observation) -> list[str] | None:
    """The services of the MCP calls Genie One made, or None while they aren't read: the rule right_tool uses
    (tracing.build.tool_calls_state), so a pending, refused or partial join is never an empty list (no call made)."""
    from genie_one_eval.tracing.build import tool_calls_state

    if tool_calls_state(obs) != "observed":
        return None
    return [c.service for c in obs.genie_one_tool_calls or [] if c.service is not None]  # 1.32: null names no server


def agent_tables_unknown(expected: Sequence[Source], agent_tables: Mapping[str, frozenset[str]] | None) -> list[str]:
    """The expected Genie Agents the run's record holds no tables for (none, when there is no record at all)."""
    if agent_tables is None:
        return []
    return [e.ref for e in expected if e.kind == AGENT_KIND and ref_key(e.ref) not in agent_tables]


def citation_match(obs: Observation, question: Question, metadata: MetadataReader | None = None,
                   agent_tables: Mapping[str, frozenset[str]] | None = None) -> Score:
    """The sources check: pass only when every expected source is cited. Missing and extra come from the
    one rule (rules/sources.py source_diff); an expected source that names no source is shown, never missing.
    CS-1 (diagnosis 1.29): ``agent_tables`` is the run's record of each Genie Agent's tables, from its scope version's
    resolution; an expected agent is also satisfied by a cited table of its own. A fail names the agents with no record
    in ``agent_tables_unknown`` (only when there is a record of the run's scope; the reason is unchanged)."""
    def score(outcome, reason=None, **evidence):
        return _score(obs, CHECK_ID, GRADER_REF, outcome, reason, **evidence)

    if obs.status == "error":
        return score("not_evaluable", errored_reason(obs))
    expected = [Source(s.kind, s.ref) for s in question.expected_sources]
    if not countable(expected):
        return score("not_evaluable", "no_expected_sources")
    resolved = resolve_kinds(obs, metadata) if metadata is not None else {}
    diff = source_diff(expected, [Source(c.kind, c.ref, c.label) for c in obs.citations], _observed_services(obs),
                       agent_tables)
    cited = sorted({(c.kind, _ref(c.ref)) for c in obs.citations})
    extra = {"resolved": resolved} if resolved else {}
    lists = {
        "expected": [[s.kind, s.ref] for s in expected],
        "missing": [[s.kind, s.ref] for s in diff.missing],
        "extra": [[s.kind, s.ref] for s in diff.extra],
        "unobserved": [[s.kind, s.ref, reason] for s, reason in diff.unobserved],
    }
    first = next((row for row in diff.expected if row.label is not None), None)
    if not diff.missing and diff.unobserved:
        # Nothing is missing, but an MCP server or skill can't be judged yet: not evaluable, never a pass or a fail
        return score("not_evaluable", diff.unobserved[0][1], **lists, **extra)
    if not diff.missing:
        matched = {"kind": first.kind, "ref": first.ref} if first is not None else {}
        if first is not None and first.kind == "table_or_metric_view":
            matched["resolved_kind"] = next((k for r, k in resolved.items() if _ref(r) == _ref(first.ref)), first.kind)
        return score("pass", matched=matched, **lists, **extra)
    unknown = agent_tables_unknown(expected, agent_tables)
    return score(
        "fail",
        "expected_source_not_cited",
        cited=[list(c) for c in cited],
        **lists,
        **extra,
        **({"agent_tables_unknown": unknown} if unknown else {}),
    )


def _sources(obs: Observation) -> list:
    return [c for c in obs.citations if c.kind not in NOT_A_SOURCE]


def defined_term_cited(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    out = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        if obs.status == "error":
            out.append(_score(obs, "defined_term_cited", DEFINED_TERM_REF, "not_evaluable", errored_reason(obs)))
        elif not question.key_terms:
            out.append(_score(obs, "defined_term_cited", DEFINED_TERM_REF, "not_evaluable", NO_KEY_TERMS))
        elif not _sources(obs):
            out.append(_score(obs, "defined_term_cited", DEFINED_TERM_REF, "fail", "no_citation_for_defined_term",
                              key_terms=list(question.key_terms)))
        else:
            out.append(_score(obs, "defined_term_cited", DEFINED_TERM_REF, "pass", cited=len(_sources(obs))))
    return out


def cited_descriptions(obs: Observation, metadata: MetadataReader | None) -> tuple[list[dict], str | None]:
    """The readable text of the cited tables and metric views, and the reason when there is none:
    ``no_citations``, ``no_metadata_access`` or ``source_text_unreadable`` (only Pages, snippets
    or assets without a description were cited)."""
    sources = _sources(obs)
    if not sources:
        return [], NO_CITATIONS
    tables = [c for c in sources if c.kind == "table_or_metric_view"]
    if tables and metadata is None:
        return [], "no_metadata_access"
    out = []
    for c in tables:
        try:
            meta = metadata.table(c.ref.replace("`", "").strip())
        except MetadataAccessError:
            return [], "no_metadata_access"
        if meta is not None and meta.comment:
            out.append({"ref": f"{meta.kind}:{meta.full_name}", "description": meta.comment})
    return out, (None if out else SOURCE_TEXT_UNREADABLE)


def _not_evaluable(obs: Observation, check_id: str, prompt, reason: str) -> Score:
    return Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id=check_id,
                 outcome="not_evaluable", reason=reason, grader_kind="ai", grader_ref=prompt.ref)


def context_sufficiency(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    out = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        if obs.status == "error":
            out.append(_not_evaluable(obs, "context_sufficiency", CONTEXT_SUFFICIENCY, errored_reason(obs)))
            continue
        if not question.expected_facts:
            out.append(_not_evaluable(obs, "context_sufficiency", CONTEXT_SUFFICIENCY, "no_expected_facts"))
            continue
        context, reason = cited_descriptions(obs, ctx.metadata)
        if reason:
            out.append(_not_evaluable(obs, "context_sufficiency", CONTEXT_SUFFICIENCY, reason))
            continue
        # The prompt grades the cited descriptions with their result rows: two answers that return
        # different figures must reach the grader differently.
        fields = {"question": question.question, "context": context, "result_rows": _result_rows(obs),
                  "expected_facts": list(question.expected_facts)}
        out.append(ai_score(obs, "context_sufficiency", CONTEXT_SUFFICIENCY, fields, ctx))
    return out


def _result_rows(obs: Observation) -> list[dict]:
    return [
        {"item_id": r.item_id, "columns": [c.name for c in r.columns], "rows": r.rows_sample[:MAX_ROWS], "row_count": r.row_count}
        for r in obs.result
    ]


def groundedness(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    out = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        if obs.status == "error":
            out.append(_not_evaluable(obs, "groundedness", GROUNDEDNESS, errored_reason(obs)))
            continue
        context, reason = cited_descriptions(obs, ctx.metadata)
        if reason:
            out.append(_not_evaluable(obs, "groundedness", GROUNDEDNESS, reason))
            continue
        fields = {
            "question": question.question,
            "answer": obs.final_answer or "",
            "sources": context,
            "result_rows": _result_rows(obs),
        }
        out.append(ai_score(obs, "groundedness", GROUNDEDNESS, fields, ctx))
    return out


# --- route and source authority (diagnosis 1.7) -------------------------------------

ROUTE_CHECK = "route_match"
ROUTE_REF = "exact.route_match@1"
CERTIFIED_CHECK = "source_certified"
CERTIFIED_REF = "exact.source_certified@1"
DEPRECATED_CHECK = "deprecated_cited"
DEPRECATED_REF = "exact.deprecated_cited@1"
OFF_ROUTE = "off_route"
ROUTE_DIFFERS = "route_differs"  # diagnosis 1.11: a curated expected Genie Agent, and the path went to another
NO_CERTIFIED_SOURCE = "no_certified_source"
CERTIFICATION_UNKNOWN = "certification_unknown"
PATH_UNREAD = "path_unread"  # the observation's path is null: nothing was read, so nothing can pass
UC_CITED = "table_or_metric_view"  # the citation kind a certification tag belongs to
# Path events that name a source, with the kinds they carry: a hand-off names a Genie agent, a lineage row
# or a citation names a table or metric view.
SOURCE_EVENTS = ("citation", "handoff", "sql_table")


def _reached(event: PathEvent) -> tuple[str, str] | None:
    """The (route kind family, ref) of a path event that reached a source, or None."""
    if event.kind not in SOURCE_EVENTS or not event.ref:
        return None
    kind, _, ref = event.ref.partition(":")
    if kind == "agent" and event.kind in ("handoff", "citation"):
        return "genie_agent", _ref(ref)
    if kind in ("table", "table_or_metric_view") and event.kind in ("sql_table", "citation"):
        # Unity Catalog names are unique across a schema's tables, views and metric views, so the name alone
        # identifies the asset whatever kind it was cited as.
        return "uc", _ref(ref)
    return None


def _accepted(asset: RouteAsset) -> tuple[str, str] | None:
    """The key a route's accepted source is reached by; None for a dashboard, which no path event shows."""
    if asset.kind == "genie_agent":
        return "genie_agent", _ref(asset.ref)
    if asset.kind in ("table", "view", "metric_view"):
        return "uc", _ref(asset.ref)
    return None


def route_match(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """Per repeat: pass when the observed path reaches an accepted source of the item's
    golden route; fail, off_route, when it reaches none (a finding, never a miss: diagnosis 1.7). A curated
    question keeps its route check unbuilt (expected_route, not in this work item)."""
    return [_route_row(question, obs) for obs in sorted(observations, key=lambda o: o.repeat)]


def _route_row(question: Question, obs: Observation) -> Score:
    def score(outcome, reason=None, **evidence):
        return _score(obs, ROUTE_CHECK, ROUTE_REF, outcome, reason, **evidence)

    if obs.status == "error":
        return score("not_evaluable", errored_reason(obs))
    route = question.golden_route
    expected = expected_agent_route(question)
    if route is None and (expected is None or expected.kind != "agent"):
        return score("not_evaluable", NOT_BUILT)
    if route is None:
        return _curated_agent_row(expected.ref, obs, score)
    if obs.path is None:
        return score("not_evaluable", PATH_UNREAD)
    if not any(e.kind == "citation" for e in obs.path):
        return score("not_evaluable", NO_CITATIONS)
    reached = {_reached(e) for e in obs.path} - {None}
    if any(key is not None and key in reached for key in (_accepted(a) for a in route.accepted_sources)):
        return score("pass")
    cited = sorted({e.ref for e in obs.path if e.kind in SOURCE_EVENTS and e.ref})
    accepted = [f"{a.kind}:{a.ref}" for a in route.accepted_sources]
    return score("fail", OFF_ROUTE, off_route={"cited": cited, "accepted": accepted})


def expected_agent_route(question: Question) -> ExpectedRoute | None:
    """The route a curated question expects (diagnosis 1.32): its expected_route; else, when exactly one Genie Agent
    is among its expected sources, that agent. A person who keeps an answer that went through an agent expects the
    agent (Chat's Right keeps the agent as an expected source), so the agent is the route on every question that
    names one, however it was written. Two agents name no one route: none is derived."""
    if question.expected_route is not None:
        return question.expected_route
    agents = list(dict.fromkeys(ref_key(s.ref) for s in question.expected_sources if s.kind == AGENT_KIND))
    return ExpectedRoute(kind="agent", ref=agents[0]) if len(agents) == 1 else None


def _curated_agent_row(expected_ref: str, obs: Observation, score) -> Score:
    """A curated question whose expected_route names a Genie Agent (diagnosis 1.11): pass when the path hands off
    to that agent; fail, route_differs, when it hands off to or cites another Genie Agent. diagnosis 1.32 (the human,
    2026-12-22): a path with citations that reaches no Genie Agent also fails route_differs, naming what it reached
    (an answer straight from the agent's own metric view didn't go through the agent). Grade builds the path before
    any check reads it (map/path.py with_events), so a path still null was never read: path_unread, as on a
    generated item."""
    path = obs.path
    if path is None:
        return score("not_evaluable", PATH_UNREAD)
    if not any(e.kind == "citation" for e in path):
        return score("not_evaluable", NO_CITATIONS)
    reached: dict[str, str] = {}  # the agent's key -> the ref as the path shows it
    for e in path:
        key = _reached(e)
        if key is not None and key[0] == "genie_agent":
            reached.setdefault(key[1], e.ref.partition(":")[2])
    if _ref(expected_ref) in reached:
        return score("pass")
    if reached:
        handed_to = sorted(f"genie_agent:{ref}" for ref in reached.values())
        return score("fail", ROUTE_DIFFERS, route_differs={"handed_to": handed_to, "expected": [f"genie_agent:{expected_ref}"]})
    reached_instead = sorted({e.ref for e in path if e.kind in SOURCE_EVENTS and e.ref})
    return score("fail", ROUTE_DIFFERS, route_differs={"handed_to": [], "expected": [f"genie_agent:{expected_ref}"],
                                                       "reached": reached_instead})


def _cited_assets(obs: Observation) -> list[str]:
    """The Unity Catalog assets the answer cited, unquoted, each once, in citation order."""
    seen: dict[str, str] = {}
    for c in obs.citations:
        if c.kind == UC_CITED:
            seen.setdefault(_ref(c.ref), c.ref.replace("`", "").strip())
    return list(seen.values())


def _asset_status(ref: str, tags: TagReader | None) -> str:
    """certified | deprecated | none | unknown for one asset (generate/ported certification, the one reader).
    No tag reader, or tags that can't be read or aren't one value from their lists: unknown, never a verdict."""
    if tags is None:
        return "unknown"
    try:
        rows = [(name, value) for name, value in tags.tag_rows(ref)]
    except Exception:  # noqa: BLE001 -- refused or failed: the tags are unread, so the asset's status is unknown
        return "unknown"
    return certification.status(rows)[0]


asset_status = _asset_status  # api 1.78: the run map's certified and deprecated marks read the same (map/graph.py)


def _status_rows(refs, tags: TagReader | None) -> list[dict]:
    """``{"ref", "status"}`` for each distinct asset of ``refs``, its certification read as ``_asset_status`` reads it."""
    rows: dict[str, dict] = {}
    for ref in refs:
        rows.setdefault(_ref(ref), {"ref": ref.replace("`", "").strip(), "status": _asset_status(ref, tags)})
    return list(rows.values())


def source_certified(obs: Observation, tags: TagReader | None, expected: Sequence[str] = ()) -> Score:
    """Pass when a cited asset is certified; fail, no_certified_source, when none is and every
    cited asset's tags were read; not_evaluable certification_unknown when one can't be read, never a fail. A
    fail makes no miss (diagnosis 1.7, makes_miss false). G1 FD-15 (diagnosis 1.26): the fail carries each cited
    asset's and each expected table or metric view's certification (``cited_status``, ``expected_status``), so the
    attribution rule can place uncertified_source: a cited source less authoritative than an expected one."""
    def score(outcome, reason=None, **evidence):
        return _score(obs, CERTIFIED_CHECK, CERTIFIED_REF, outcome, reason, **evidence)

    if obs.status == "error":
        return score("not_evaluable", errored_reason(obs))
    if not obs.citations:
        return score("not_evaluable", NO_CITATIONS)
    cited = _cited_assets(obs)
    statuses = [_asset_status(ref, tags) for ref in cited]
    if "certified" in statuses:
        return score("pass")
    if "unknown" in statuses:
        return score("not_evaluable", CERTIFICATION_UNKNOWN)
    return score("fail", NO_CERTIFIED_SOURCE, cited_status=_status_rows(cited, tags),
                 expected_status=_status_rows(expected, tags))


def deprecated_cited(obs: Observation, tags: TagReader | None, metadata: MetadataReader | None = None) -> Score:
    """Fail, deprecated_cited, when a cited asset is deprecated (evidence: the <kind>:<ref> assets,
    the kind resolved through the metadata reader or as cited); pass when none is and every cited asset's tags
    were read; not_evaluable certification_unknown otherwise, never a pass."""
    def score(outcome, reason=None, **evidence):
        return _score(obs, DEPRECATED_CHECK, DEPRECATED_REF, outcome, reason, **evidence)

    if obs.status == "error":
        return score("not_evaluable", errored_reason(obs))
    if not obs.citations:
        return score("not_evaluable", NO_CITATIONS)
    refs = _cited_assets(obs)
    statuses = {ref: _asset_status(ref, tags) for ref in refs}
    deprecated = [ref for ref in refs if statuses[ref] == "deprecated"]
    if deprecated:
        kinds = resolve_kinds(obs, metadata)
        assets = sorted(f"{next((k for r, k in kinds.items() if _ref(r) == _ref(ref)), UC_CITED)}:{ref}"
                        for ref in deprecated)
        return score("fail", DEPRECATED_CHECK, deprecated_cited={"assets": assets})
    if "unknown" in statuses.values():
        return score("not_evaluable", CERTIFICATION_UNKNOWN)
    return score("pass")


def certification_assets(observations: Iterable[Observation], map_names: Iterable[str] = ()) -> list[str]:
    """Every asset the run's one tag read covers: the cited Unity Catalog assets of each observation,
    read as ``_cited_assets`` reads them (the checks look up nothing else, so their lookups fall inside it by
    construction), and ``map_names``, the run map's own data assets (``map.graph.data_asset_names``: expected, path
    and missing ones). source_certified and deprecated_cited still judge cited assets only; the others are read for
    the map's marks alone."""
    seen: dict[str, str] = {}
    for obs in observations:
        for ref in _cited_assets(obs):
            seen.setdefault(_ref(ref), ref)
    for name in map_names:
        seen.setdefault(_ref(name), name)
    return sorted(seen.values(), key=_ref)


# --- the slot runs: the source checks over a question's observations, with the context's readers ----


def source_certified_run(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """The slot of ``source_certified``: one row per repeat, its tags read through the context's tag reader."""
    expected = [s.ref for s in question.expected_sources if s.kind == UC_CITED]  # The authority to compare with
    return [source_certified(o, ctx.tags, expected) for o in sorted(observations, key=lambda o: o.repeat)]


def deprecated_cited_run(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """The slot of ``deprecated_cited``: one row per repeat, its tags through the context's tag reader and its
    kinds through the metadata reader."""
    return [deprecated_cited(o, ctx.tags, ctx.metadata) for o in sorted(observations, key=lambda o: o.repeat)]
