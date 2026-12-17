"""W75 (dev evaluation 20): under ADR-118 the asking group owns a hand-off's conversation in
the Genie Agent, and grade reads it as the app service principal. The Genie API lists another principal's conversations
only with include_all, which "Requires at least CAN MANAGE permission on the space" (the SDK's list_conversations). The
refusal's reason named the retired evaluation identity's grant (eval_sp.genie_agents.can_view), which no Setup row
holds; it now names app_sp.genie_agents.can_manage, from one constant, and a stored row's old reason reads as it.
Synthetic data only."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from genie_one_eval.contracts import observation as contract
from genie_one_eval.scorers import exact
from genie_one_eval.tracing import handoff

NEW = "no_access:app_sp.genie_agents.can_manage"
OLD = "no_access:eval_sp.genie_agents.can_view"


def test_w75_one_reason_names_the_app_service_principals_grant():
    assert contract.HANDOFF_NO_ACCESS == NEW
    assert handoff.NO_ACCESS == NEW and exact.HANDOFF_NO_ACCESS == NEW
    assert contract.HANDOFF_NO_ACCESS_LEGACY == OLD


def test_w75_a_stored_rows_old_reason_reads_as_the_new_one():
    assert contract.handoff_unreadable([OLD]) and contract.handoff_unreadable([NEW])
    assert not contract.handoff_unreadable(["handoff_unread"]) and not contract.handoff_unreadable(None)
    obs = SimpleNamespace(path_reasons=[OLD], handoff=None, citations=[])
    assert exact._handoff_reason(obs) == NEW  # the row check names the row Setup holds


class _Genie:
    def __init__(self):
        self.calls = []

    def list_conversations(self, space_id, *, include_all=None, page_size=None, page_token=None):
        self.calls.append({"space_id": space_id, "include_all": include_all})
        return SimpleNamespace(conversations=[], next_page_token=None)


def test_w75_the_reader_lists_every_principals_conversations_in_the_agent():
    """The hand-off's conversation is the asking group's, never the app's own: include_all."""
    genie = _Genie()
    reader = handoff.SdkConversationReader(SimpleNamespace(genie=genie))
    assert reader.conversations("agent-1", since=datetime(2026, 12, 9, tzinfo=UTC)) == []
    assert genie.calls == [{"space_id": "agent-1", "include_all": True}]


def _obs(agent: str | None, reasons=None, matched: bool = False):
    citations = [SimpleNamespace(kind="agent", ref=agent)] if agent else []
    h = SimpleNamespace(status="matched", agent_id=agent) if matched else None
    return SimpleNamespace(path_reasons=reasons or [], handoff=h, citations=citations)


def test_w75_grade_records_each_agents_hand_off_access_for_setup():
    """The record Setup's row reads (runs.config_json.preflight.handoff_access): one entry per agent a hand-off reached,
    no_access when any read of it was refused, ok when one was read; nothing for a run with no hand-off."""
    record = handoff.handoff_access_record([
        _obs("agent-a", [NEW]), _obs("agent-a", matched=True), _obs("agent-b", matched=True),
        _obs("agent-c", [OLD]), _obs(None)])
    assert record == [{"agent_id": "agent-a", "status": "no_access"}, {"agent_id": "agent-b", "status": "ok"},
                      {"agent_id": "agent-c", "status": "no_access"}]
    assert handoff.handoff_access_record([_obs(None)]) == []
