"""The sources rule: one place for which citation matches which expected source, and for the diff that follows.

Lane N (Chat MVP, the lead's CD2a to CD2e). Every reader uses this module: the sources check
(scorers/sources.py), the question's sources result (backend question detail, api 1.91), the answer inventory
(backend inventory, CD2e) and the Chat panel. No second formula.

- A citation matches an expected source when its kind names a source (``rules/citations.names_a_source``), its kind
  equals the expected kind, and its ref is equal under ``ref_key`` (case and backticks ignored).
- An expected snippet (amends CD2a: a snippet names a source) is matched by its ref
  and shown, but never counts as missing (``graded_when_missing``) until the human rules what identifies a snippet
  across asks.
- ``missing`` is the countable expected sources no citation matches; ``extra`` is the cited sources no expected source
  matches; ``cited`` is every citation that names a source. A query result, a conversation or an unknown link is
  none of them.
- The answer is checked only when the question has confirmed expected facts (CD2d): an expected answer alone reads
  ``not_checked``. Only facts_match and correctness are answer-optional (CD2c); rows_match keeps its reference SQL.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field

from genie_one_eval.rules.citations import TOOL_SOURCE_KINDS, graded_when_missing, names_a_source

# CS-1 (diagnosis 1.29): an expected Genie Agent is also satisfied by a cited table or metric view its space reads.
AGENT_KIND = "agent"
TABLE_CITED = "table_or_metric_view"  # the citation kind a table or metric view is cited as

# CM-3 (question_set 1.32): an expected MCP server is matched by the service of an observed call; a skill has no signal
# yet (the MLflow audit's section 3.4), so it is never matched and never a fail. Each reason is an open code.
MCP_SERVER = "mcp_server"
SKILL = "skill"
TOOL_CALLS_UNOBSERVED = "tool_calls_unobserved"  # an MCP server's calls aren't read (the gateway join pending or partial)
SKILL_UNOBSERVED = "skill_unobserved"  # a skill: no call names one (no signal)


def ref_key(ref: str) -> str:
    """A ref as it compares: Unity Catalog names and hex IDs are case-insensitive; quoting is dropped."""
    return ref.replace("`", "").strip().casefold()


@dataclass(frozen=True)
class Source:
    kind: str
    ref: str
    label: str | None = None


def matches_source(cited_kind: str, cited_ref: str, expected_kind: str, expected_ref: str,
                   agent_tables: Mapping[str, frozenset[str]] | None = None) -> bool:
    """The one matching rule: the cited kind names a source, equals the expected kind, and the refs are equal. CS-1:
    an expected Genie Agent also matches a cited table or metric view that its space reads (``agent_tables``, the run's
    record, keyed by ``ref_key`` of the agent; see ``agent_tables_of``). None, or no record of that agent: no table matches."""
    if names_a_source(cited_kind) and cited_kind == expected_kind and ref_key(cited_ref) == ref_key(expected_ref):
        return True
    if agent_tables is None or expected_kind != AGENT_KIND or cited_kind != TABLE_CITED:
        return False
    tables = agent_tables.get(ref_key(expected_ref))
    return tables is not None and ref_key(cited_ref) in tables


def agent_tables_of(assets: Iterable) -> dict[str, frozenset[str]]:
    """Each Genie Agent's tables and metric views, as a scope version's resolution recorded them (the scope
    resolve in generate/scope.py): an asset reached ``via: genie_agent`` (the agent's id is the reason's ref) is that
    agent's table; an agent reached ``via: found_from_table`` records the table it was found from. Keyed by ``ref_key``.
    A partial record holds only what the resolve recorded, which is still true of the agent (a sound subset). A row
    that isn't a resolved asset is skipped, never raised."""
    out: dict[str, set[str]] = {}
    for a in assets:
        if not isinstance(a, dict) or not isinstance(a.get("ref"), str):
            continue
        for reason in a.get("included_because") or []:
            if not isinstance(reason, dict) or not isinstance(reason.get("ref"), str):
                continue
            if reason.get("via") == "genie_agent":
                out.setdefault(ref_key(reason["ref"]), set()).add(ref_key(a["ref"]))
            elif reason.get("via") == "found_from_table" and a.get("kind") == "genie_agent":
                out.setdefault(ref_key(a["ref"]), set()).add(ref_key(reason["ref"]))
    return {agent: frozenset(tables) for agent, tables in out.items()}


@dataclass(frozen=True)
class SourceDiff:
    expected: list[Source]  # every expected source; label is the matched citation's label, else None
    cited: list[Source]  # every citation that names a source
    missing: list[Source]  # countable expected sources (kind names a source) that no citation or observed call matches
    extra: list[Source]  # cited sources that no expected source matches
    # An expected MCP server or skill that can't be judged yet, with its reason. Never missing.
    unobserved: list[tuple[Source, str]] = field(default_factory=list)


def unobserved_reason(kind: str, services: Sequence[str] | None) -> str | None:
    """Why an expected tool source can't be judged, or None when it can. A skill never can (no signal yet); an MCP
    server can once its calls are read (``services`` is their services, None while they aren't)."""
    if kind == SKILL:
        return SKILL_UNOBSERVED
    if kind == MCP_SERVER and services is None:
        return TOOL_CALLS_UNOBSERVED
    return None


def source_diff(expected: Sequence[Source], citations: Sequence[Source],
                services: Sequence[str] | None = None,
                agent_tables: Mapping[str, frozenset[str]] | None = None) -> SourceDiff:
    """The one diff. ``services`` is the observed calls' MCP services (None while the calls aren't read): an expected
    MCP server is matched by one of them, never by a citation. ``agent_tables`` is the run's record of each
    Genie Agent's tables; None keeps an agent to its own citation."""
    cited = [c for c in citations if names_a_source(c.kind)]
    expected_rows: list[Source] = []
    missing: list[Source] = []
    unobserved: list[tuple[Source, str]] = []
    for e in expected:
        if e.kind in TOOL_SOURCE_KINDS:
            expected_rows.append(Source(e.kind, e.ref, None))
            reason = unobserved_reason(e.kind, services)
            if reason is not None:
                unobserved.append((e, reason))
            elif not any(ref_key(s) == ref_key(e.ref) for s in services or []):
                missing.append(e)
            continue
        match = next((c for c in cited if matches_source(c.kind, c.ref, e.kind, e.ref, agent_tables)), None)
        expected_rows.append(Source(e.kind, e.ref, match.label if match is not None else None))
        if graded_when_missing(e.kind) and match is None:
            missing.append(e)
    extra = [c for c in cited if not any(matches_source(c.kind, c.ref, e.kind, e.ref, agent_tables) for e in expected)]
    return SourceDiff(expected=expected_rows, cited=cited, missing=missing, extra=extra, unobserved=unobserved)


def countable(expected: Sequence[Source]) -> list[Source]:
    """The expected sources the check counts: a citation can match them, and their match is graded (not a
    snippet's, until it is ruled)."""
    return [e for e in expected if graded_when_missing(e.kind)]


