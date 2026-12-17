"""WI-M2-30 AC-WI-M2-30.1: a bare /one/chat/threads/<id> link is kind conversation
(package/observation.yaml 1.4)."""

import re
import typing
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.observation import CitationKind, classify_url, parse_citations
from genie_one_eval.targets.fake import FIXTURE_HOST, observation_from_fixture

from .helpers import OBSERVATION_AHEAD, ahead_of, completed_fixture_names, load_fixture

HOST = "workspace.example.com"
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
THREAD = "0123456789abcdef0123456789abcdef"
OBSERVATION = Path(__file__).resolve().parents[4] / "contracts" / "package" / "observation.yaml"


@pytest.mark.parametrize("url, kind, ref", [
    (f"https://{HOST}/one/chat/threads/{THREAD}", "conversation", THREAD),
    (f"https://{HOST}/one/chat/threads/{THREAD}/", "conversation", THREAD),
    (f"https://{HOST}/one/chat/threads/{THREAD}?o=123&utm_source=genie_chat_mcp", "conversation", THREAD),
    (f"https://{HOST}/one/chat/threads/{THREAD}#other", "conversation", THREAD),
    (f"https://{HOST}/one/chat/threads/{THREAD}#embed-query_ab12cd", "query_result", "ab12cd"),
    (f"https://{HOST}/one/chat/threads/{THREAD}?o=1#embed-query_ab12cd", "query_result", "ab12cd"),
    (f"https://{HOST}/one/chat/threads/{THREAD}#embed-query_", "unknown", None),  # an empty item: neither
    (f"https://{HOST}/one/chat/threads/", "unknown", None),  # an empty id
    (f"https://{HOST}/one/chat/threads/{THREAD}/messages/1", "unknown", None),
    (f"https://elsewhere.example.com/one/chat/threads/{THREAD}", "web", None),
    (f"/one/chat/threads/{THREAD}", "unknown", None),
])
def test_wi_m2_30_thread_links_parse_by_the_1_4_rules(url, kind, ref):
    assert classify_url(url, HOST) == (kind, ref if ref is not None else url)
    (c,) = parse_citations(f"See [x]({url}).", HOST)
    assert (c.kind, c.ref) == (kind, ref if ref is not None else url)


BARE_THREAD = re.compile(r"^/one/chat/threads/([^/]+)/?$")


def test_wi_m2_30_fixture_links_that_parsed_unknown_now_parse_conversation():
    """The recorded answers' bare thread links (unknown before 1.4) are conversation now, with
    the thread ID as ref; nothing else they cite changes kind."""
    flipped = 0
    for name in completed_fixture_names():
        obs = observation_from_fixture(load_fixture(name), run_id=RUN, question_id=name, repeat=1)
        for c in obs.citations:
            parts = urlsplit(c.url)
            m = BARE_THREAD.match(parts.path) if parts.netloc == FIXTURE_HOST else None
            if m and not parts.fragment.startswith("embed-query_"):
                assert (c.kind, c.ref) == ("conversation", m.group(1)), (name, c.url)
                flipped += 1
            else:
                assert c.kind != "conversation", (name, c.url)
    assert flipped > 0  # the recorded answers do cite earlier conversations


def _enum(doc):
    return doc["schema"]["properties"]["citations"]["items"]["properties"]["kind"]["enum"]


def test_wi_m2_30_citation_kinds_are_the_contract_enum():
    """Exact, in order, from 1.4 on; before it, the engine's conversation is set aside."""
    doc = load_yaml(OBSERVATION)
    ahead = ahead_of(doc, OBSERVATION_AHEAD)
    assert [k for k in typing.get_args(CitationKind) if k not in ahead] == _enum(doc)


# The version as the file on disk says, read here, not through helpers (the switch being checked).
OBSERVATION_ON_DISK = tuple(int(p) for p in str(load_yaml(OBSERVATION)["version"]).split("."))


@pytest.mark.xfail(OBSERVATION_ON_DISK < (1, 4), strict=True, reason="observation 1.4 isn't the contract in force yet")
def test_wi_m2_30_the_contract_in_force_lists_conversation():
    """Proves this file's loader read 1.4 or later when it is in force: fails on 1.3, passes on 1.6."""
    assert "conversation" in _enum(load_yaml(OBSERVATION))
