"""Lane Q11 (observation 1.23; the human's live answer on dev, MVP Chat): real answers write a source block's heading
with markdown escapes, may put other lines before its ``<TYPE>: <ref>`` line, and cite a knowledge page with the inline
directive ``:citation[knowledge_page.<uuid>]``. Synthetic answers in exactly those shapes: every name and ID is made up.
"""

from genie_one_eval.contracts.observation import parse_citations
from genie_one_eval.rules.citations import names_a_source

HOST = "workspace.example.com"
AGENT_ID = "01f1eecd00000000000000000000ab12"
PAGE_ID = "7a1b2c3d-0000-4000-8000-f63af1abb502"
ID2, ID3 = "b7-0-2", "b7-0-3"


def _cites(answer: str):
    return [(c.kind, c.ref, c.label) for c in parse_citations(answer, HOST)]


def test_an_escaped_heading_reads_unescaped_and_its_block_still_names_the_agent():
    answer = (f"Flights were 1,380,086 [Synthetic Flight Operations \\(twin\\)](#source-{ID2}).\n\n"
              f'<a id="source-{ID2}"></a> **Source 2: Synthetic Flight Operations \\(twin\\)**\n'
              f"GENIE_SPACE: {AGENT_ID}\n")
    assert _cites(answer) == [("agent", AGENT_ID, "Synthetic Flight Operations (twin)")]


def test_l3_54_an_entity_in_an_agents_title_reads_as_its_character_so_the_map_stores_plain_text():
    # Walk 3 L3-54: dev run 5bfde345's map read "Airline Maintenance &amp; Engineering". Markdown decodes a
    # character entity (CommonMark 6.2), so the label is plain text and React escapes it once, on the screen.
    answer = (f"Checks were up [Synthetic Maintenance &amp; Engineering](#source-{ID2}).\n\n"
              f'<a id="source-{ID2}"></a> **Source 2: Synthetic Maintenance &amp; Engineering**\n'
              f"GENIE_SPACE: {AGENT_ID}\n")
    assert _cites(answer) == [("agent", AGENT_ID, "Synthetic Maintenance & Engineering")]
    # Its link text alone, with no block, and numeric references, read the same way.
    assert _cites(f"[Ops &#38; Plans &#x26; More](https://{HOST}/genie/rooms/{AGENT_ID})")[0][2] == "Ops & Plans & More"
    # A backslash-escaped ampersand is a literal one: its entity stays as written.
    assert _cites(f"[R\\&amp;D](https://{HOST}/genie/rooms/{AGENT_ID})")[0][2] == "R&amp;D"


def test_l3_36_a_bracketed_name_is_kept_whole_in_its_link_and_its_block():
    # Walk 3 L3-36: an agent named "[dev …] Airline Commercial Revenue". CommonMark lets a link's text hold
    # balanced brackets, so the link is a citation and its label is the whole name; its block names it whole too.
    answer = (f"Revenue rose [[dev team] Commercial Revenue](#source-{ID2}).\n\n"
              f'<a id="source-{ID2}"></a> **Source 2: [dev team] Commercial Revenue**\n'
              f"GENIE_SPACE: {AGENT_ID}\n")
    assert _cites(answer) == [("agent", AGENT_ID, "[dev team] Commercial Revenue")]
    # Escaped as a real answer writes its headings, the same.
    escaped = answer.replace("[dev team]", "\\[dev team\\]")
    assert _cites(escaped) == [("agent", AGENT_ID, "[dev team] Commercial Revenue")]
    # A link to a page named so, with no block, is named whole as well.
    assert _cites(f"[[dev team] Ops](https://{HOST}/genie/rooms/{AGENT_ID})")[0][2] == "[dev team] Ops"


def test_the_type_line_is_found_after_other_lines_and_blank_lines_in_its_block():
    answer = (f"See [Ops](#source-{ID2}) and [Guide](#source-{ID3}).\n\n"
              f'<a id="source-{ID2}"></a>\n**Source 2: Synthetic Ops**\n\nThe space that answered the count.\n\n'
              f"GENIE_SPACE: {AGENT_ID}\n\n"
              f'<a id="source-{ID3}"></a> **Source 3: Synthetic Guide**\nThis source is unavailable in this response.\n')
    got = parse_citations(answer, HOST)
    assert [(c.kind, c.ref) for c in got][0] == ("agent", AGENT_ID)
    assert got[1].kind == "unknown"


def test_a_type_line_of_the_next_block_is_never_read_as_this_ones():
    answer = (f"[Gone](#source-{ID2}) [Ops](#source-{ID3})\n\n"
              f'<a id="source-{ID2}"></a> **Source 2: Gone**\nThis source is unavailable in this response.\n'
              f'<a id="source-{ID3}"></a> **Source 3: Ops**\nGENIE_SPACE: {AGENT_ID}\n')
    assert [k for k, _, _ in _cites(answer)] == ["unknown", "agent"]


def test_a_knowledge_page_directive_is_a_page_citation_that_names_a_source():
    answer = f"Southwest counts each leg :citation[knowledge_page.{PAGE_ID.upper()}] as one flight."
    got = parse_citations(answer, HOST)
    assert [(c.kind, c.ref) for c in got] == [("page", PAGE_ID)]
    assert names_a_source(got[0].kind)
    assert got[0].url == f":citation[knowledge_page.{PAGE_ID.upper()}]"


def test_a_directive_of_another_kind_or_shape_stays_unknown():
    answer = f":citation[notebook.{PAGE_ID}] :citation[knowledge_page.not-a-uuid]"
    got = parse_citations(answer, HOST)
    assert [c.kind for c in got] == ["unknown", "unknown"]
    assert not any(names_a_source(c.kind) for c in got)


def test_a_directive_and_a_link_to_one_page_are_one_citation():
    answer = (f"Leg counts :citation[knowledge_page.{PAGE_ID}] "
              f"[Flight counting](https://{HOST}/one/discover/pages/{PAGE_ID}).")
    assert [(k, r) for k, r, _ in _cites(answer)] == [("page", PAGE_ID)]
