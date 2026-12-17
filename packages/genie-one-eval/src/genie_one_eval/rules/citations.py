"""Which citation kinds name a source the answer used, and which name a stable asset (parity P1 2).

Two questions with their own answers, kept in one home:
- **Stable**: a citation whose ID names a stable asset, compared across repeats for consistency. Query
  result IDs are new on every ask, nothing shows a snippet ID names a stable source, and a conversation citation
  names an earlier conversation, not an asset, so those three are unstable. `unknown` and `web` are
  compared by URL and count as stable.
- **Names a source**: a citation the view's Cited lists as a source Genie One used. Only an agent, a table or metric
  view, a Page, a web page, a dashboard or a knowledge snippet does. A snippet stays
  unstable, so its match isn't graded yet (``graded_when_missing``). A query result is Genie One's own step; an earlier conversation
  shows as its own flag; and an `unknown` link is one the parser couldn't place (a query-result link with no item
  ID among them), so it isn't claimed as a source. A kind not on the list fails closed.

The frontend's port, `namesASource` in `frontend/src/lib/genie-one-eval.ts`, is proven against `fixture_text()`
(ADR-059 AD-5):
`uv run --frozen python -c 'from genie_one_eval.rules.citations import fixture_text as t; print(t(), end="")' > frontend/src/lib/g1e-citations.fixture.json`.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

# The observation contract's citation kinds (package/observation.yaml), in its order.
CITATION_KINDS = ("agent", "table_or_metric_view", "page", "query_result", "conversation", "snippet", "unknown", "web",
                  "dashboard")
UNSTABLE_CITATION_KINDS = frozenset({"query_result", "snippet", "conversation"})
STABLE_CITATION_KINDS = frozenset(CITATION_KINDS) - UNSTABLE_CITATION_KINDS
# observation 1.18: a Lakeview dashboard names a source, by its ID. observation 1.25 (the human's ruling
# 2026-12-05, amends CD2a): a knowledge snippet Genie One cited names a source too.
SOURCE_CITATION_KINDS = frozenset({"agent", "table_or_metric_view", "page", "web", "dashboard", "snippet"})
# The source kinds whose match across asks isn't ruled yet. A snippet's ID is unstable (above), so an
# expected snippet is matched by its ID when it repeats, but is never counted as missing until the human rules
# what identifies a snippet.
UNGRADED_SOURCE_KINDS = frozenset({"snippet"})
# CM-3 (question_set 1.32): an expected MCP server or skill names a source, but no citation carries its kind. It is
# matched by the observation's tool calls (rules/sources.py), never by a citation, so it is not a citation kind.
TOOL_SOURCE_KINDS = frozenset({"mcp_server", "skill"})


def names_a_source(kind: str) -> bool:
    """True only for a kind on the source list (a citation kind, or an expected MCP server or skill); any other kind,
    known or not, is not a source."""
    return kind in SOURCE_CITATION_KINDS or kind in TOOL_SOURCE_KINDS


def graded_when_missing(kind: str) -> bool:
    """True for a source kind an expected source of which counts as missing when no citation matches it."""
    return names_a_source(kind) and kind not in UNGRADED_SOURCE_KINDS


def stable_citation_set(citations: Iterable[Any]) -> frozenset[tuple[str, str]]:
    """Stable asset citations, case-folded by ref, excluding unstable kinds."""
    return frozenset((c.kind, c.ref.casefold()) for c in citations if c.kind not in UNSTABLE_CITATION_KINDS)


# Lane B27 (the lead's walk W2): the shape of Genie One's real answer on dev, sanitized (synthetic IDs
# and host): a knowledge snippet's block has no type line, and an earlier conversation's block says it is unavailable
# while the answer's own link goes to its thread. The parse and the frontend's footer must read it the same way.
_ANSWER = "6f1c2d3e-0000-4000-8000-00000000a001"
FIXTURE_HOST = "workspace.example.com"
FIXTURE_ANSWERS = {
    "snippet_without_type_line": "\n".join([
        f"Alaska's 2023 on-time arrival rate was **78.1%** [Airline Flight Operations](#source-{_ANSWER}-0-2).",
        "A flight is on time when it arrives less than 15 minutes late; cancelled and diverted flights are "
        f"excluded from the denominator. [Knowledge snippet](#source-{_ANSWER}-0-3)",
        f"It matches the earlier answer [Alaska 2023 on-time arrival rate](https://{FIXTURE_HOST}/one/chat/threads/"
        "01f0c0ffee0000000000000000000005).",
        "",
        f'<a id="source-{_ANSWER}-0-2"></a>',
        "Source 2: Airline Flight Operations",
        "GENIE_SPACE: 0123456789abcdef0123456789abcdef",
        "",
        f'<a id="source-{_ANSWER}-0-3"></a>',
        "Source 3: Knowledge snippet",
        "The DOT on-time definition is `arr_del15 = 0`, meaning the flight arrived less than 15 minutes after its "
        "scheduled time. Note: cancelled and diverted flights are excluded from the denominator.",
        "",
        f'<a id="source-{_ANSWER}-0-5"></a>',
        "Source 5: Alaska 2023 on-time arrival rate",
        "This source is unavailable in this response.",
    ]),
    # Lane Q27i (request ac): a Genie Agent whose name holds a bracketed tag, kept whole.
    "bracketed_agent_name": "\n".join([
        f"Revenue rose [[dev team] Commercial Revenue](#source-{_ANSWER}-0-7).",
        "",
        f'<a id="source-{_ANSWER}-0-7"></a> **Source 7: [dev team] Commercial Revenue**',
        "GENIE_SPACE: 0123456789abcdef0123456789abcdef",
    ]),
}


def fixture_text() -> str:
    """The frontend fixture's exact text: each contract kind, and an unlisted one, with whether it names a source; and
    each fixture answer with the citations the parse reads from it, which the footer must agree with."""
    from genie_one_eval.contracts.observation import parse_citations

    cases = [{"kind": kind, "names_a_source": names_a_source(kind)} for kind in (*CITATION_KINDS, "tool_call")]
    answers = [{"name": name, "host": FIXTURE_HOST, "text": text,
                "citations": [c.model_dump(mode="json") for c in parse_citations(text, FIXTURE_HOST)]}
               for name, text in FIXTURE_ANSWERS.items()]
    return json.dumps({"cases": cases, "answers": answers}, indent=2) + "\n"
