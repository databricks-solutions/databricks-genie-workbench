"""The Genie Agents Conversation API through the Databricks SDK (``w.genie``), for a hand-off cell's route
(``route.route_agent``). ``workspace_client`` is the asking group's: the child task's own client
(``group_ask.agent_child``, ADR-118 AU-4 decision 2), never the app service principal's.

One ask starts a conversation with the question and waits for the agent's message. Only a ``COMPLETED`` message
naming its conversation and message is an answer (else ``AgentUnanswered``). Its first query attachment is the
agent's SQL; that query's result is the key only when ``handoff.complete_result`` shows it complete, the allow-list
the run's hand-off reads use. SDK errors are raised as they are: the route records their class, never their text.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Callable

from genie_one_eval.contracts.benchmark import Key
from genie_one_eval.generate.route import AgentReply, AgentUnanswered
from genie_one_eval.tracing.handoff import ResultIncomplete, _name, complete_result

ASK_TIMEOUT = timedelta(minutes=10)


def _now() -> datetime:
    return datetime.now(timezone.utc)


class SdkAgentAsker:
    def __init__(self, workspace_client, *, now: Callable[[], datetime] = _now, timeout: timedelta = ASK_TIMEOUT):
        self.w, self.now, self.timeout = workspace_client, now, timeout

    def __call__(self, agent_id: str, question: str) -> AgentReply:
        msg = self.w.genie.start_conversation_and_wait(agent_id, question, timeout=self.timeout)
        conversation_id, message_id = msg.conversation_id, msg.message_id or msg.id
        if _name(msg.status) != "COMPLETED" or not conversation_id or not message_id:
            raise AgentUnanswered()
        query = next((a for a in msg.attachments or [] if a.query is not None and a.query.query), None)
        if query is None:
            return AgentReply(conversation_id, message_id, None, None)
        sql = query.query.query
        if not query.attachment_id:
            return AgentReply(conversation_id, message_id, sql, None)
        resp = self.w.genie.get_message_attachment_query_result(agent_id, conversation_id, message_id,
                                                                query.attachment_id)
        try:
            result = complete_result(resp)
        except ResultIncomplete:
            return AgentReply(conversation_id, message_id, sql, None)
        key = Key.model_validate({
            "columns": [{"name": c.name, "type_text": c.type_text} for c in result.columns],
            "row_count": result.row_count, "rows_hash": result.rows_hash,
            "rows_sample": [list(r) for r in result.rows_sample],
            "executed_at": self.now().astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")})
        return AgentReply(conversation_id, message_id, sql, key)
