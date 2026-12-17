"""Lane B27 (the lead's walk W2; observation 1.26): Genie One's real block for a knowledge snippet has no type line.

"Source <N>: Knowledge snippet" and then the snippet's text is a snippet, ref = the anchor's id after "source-", so the
answer's "Sources:" line and its kept sources include it. Synthetic text, IDs and host only."""

from __future__ import annotations

import pytest

from genie_one_eval.contracts.observation import parse_citations
from genie_one_eval.rules.citations import FIXTURE_ANSWERS, FIXTURE_HOST, graded_when_missing, names_a_source

HOST = "workspace.example.com"


def _answer(*lines: str, heading: str = "Knowledge snippet") -> str:
    return "\n".join(["Excluded from the denominator. [Knowledge snippet](#source-c4-0-3)", "",
                      '<a id="source-c4-0-3"></a>', f"Source 3: {heading}", *lines])


def test_b27_the_real_answers_snippet_block_is_a_snippet_named_as_a_source_and_never_graded_missing():
    citations = parse_citations(FIXTURE_ANSWERS["snippet_without_type_line"], FIXTURE_HOST)
    by_kind = {c.kind: c for c in citations}
    snippet = by_kind["snippet"]
    assert (snippet.ref, snippet.label) == ("6f1c2d3e-0000-4000-8000-00000000a001-0-3", "Knowledge snippet")
    assert names_a_source(snippet.kind) and not graded_when_missing(snippet.kind)  # B26, SN-1
    # The rest of the answer reads as before: its agent by its type line, its earlier conversation by its link.
    assert by_kind["agent"].ref == "0123456789abcdef0123456789abcdef"
    assert by_kind["conversation"].ref == "01f0c0ffee0000000000000000000005"
    assert [c.kind for c in citations if names_a_source(c.kind)] == ["agent", "snippet"]


@pytest.mark.parametrize("lines", [
    ("The DOT on-time definition is `arr_del15 = 0`.",),
    ("", "Definition: arr_del15", "means on time."),  # a line of the snippet's text shaped like a type line
    ("**Source 3: Knowledge snippet**",),
    (),  # no text at all
])
def test_b27_a_knowledge_snippet_heading_with_no_known_type_line_is_a_snippet(lines):
    (citation,) = parse_citations(_answer(*lines), HOST)
    assert (citation.kind, citation.ref, citation.label) == ("snippet", "c4-0-3", "Knowledge snippet")


def test_b27_the_heading_is_read_with_case_ignored_and_bold():
    answer ='See [it](#source-c4-0-3).\n\n<a id="source-c4-0-3"></a> **Source 3: KNOWLEDGE SNIPPET**\nThe text.'
    assert parse_citations(answer, HOST)[0].kind == "snippet"


def test_b27_a_typed_block_keeps_its_own_rule():
    # B25's snippet type line keeps its ref; a known type off its shape stays unknown, never a guessed snippet.
    (typed,) = parse_citations(_answer("KNOWLEDGE_SNIPPET: snip-01f0"), HOST)
    assert (typed.kind, typed.ref) == ("snippet", "snip-01f0")
    (off_shape,) = parse_citations(_answer("TABLE: not-three-part"), HOST)
    assert off_shape.kind == "unknown"


def test_b27_another_heading_with_no_type_line_stays_unknown():
    (citation,) = parse_citations(_answer("This source is unavailable in this response.", heading="Flight counts"), HOST)
    assert (citation.kind, citation.label) == ("unknown", "Flight counts")
