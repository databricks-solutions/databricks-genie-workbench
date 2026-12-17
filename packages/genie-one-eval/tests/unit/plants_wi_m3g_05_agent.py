"""F-079 1.6a's planted faults (a hand-off cell's routing key, and the Conversation API adapter):
run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_05_agent_route.py::"
ROUTE = "src/genie_one_eval/generate/route.py"
ASK = "src/genie_one_eval/generate/agent_ask.py"
KEEPS = T + "test_wi_m3g_05_handoff_cell_keeps_the_agents_sql_and_rows_as_routing"

PLANTS = [
    # The route: the cell's agent asked once, as the evaluation identity, its SQL and rows kept as routing.
    Plant("the route runs as the app service principal", ROUTE,
          'AGENT_RUN_AS = "eval_sp"', 'AGENT_RUN_AS = "app_sp"', KEEPS),
    Plant("the agent's IDs not recorded", ROUTE,
          '"conversation_id": reply.conversation_id,', '"conversation_id": "conv-1" if False else "c",', KEEPS),
    Plant("the agent's SQL not kept", ROUTE,
          '"kind": "agent", "asset_refs": own, "sql": reply.sql,', '"kind": "agent", "asset_refs": own, "sql": None,',
          KEEPS),
    Plant("the agent asked twice", ROUTE,
          "        reply = ask(cell.asset_ref, question)\n",
          "        reply = ask(cell.asset_ref, question)\n        reply = ask(cell.asset_ref, question)\n", KEEPS),
    Plant("the question asked unstripped", ROUTE,
          "_ask_agent(cell, question.strip(), ask,", "_ask_agent(cell, question, ask,",
          T + "test_wi_m3g_05_handoff_question_is_asked_stripped"),
    Plant("an exception's text kept as the reason", ROUTE,
          "        reply = ask(cell.asset_ref, question)\n    except Exception as exc:  # noqa: BLE001 -- R-01 error: the "
          "class name only, never the message\n        raise _Stop(_class_name(exc)) from None",
          "        reply = ask(cell.asset_ref, question)\n    except Exception as exc:  # noqa: BLE001 -- R-01 error: the "
          "class name only, never the message\n        raise _Stop(str(exc)) from None",
          T + "test_wi_m3g_05_handoff_ask_that_raises_is_excluded_by_class"),
    Plant("an answer naming no message kept", ROUTE,
          " or not _named(reply.message_id):", ":",
          T + "test_wi_m3g_05_handoff_reply_naming_no_conversation_or_message_is_unanswered"),
    Plant("an answer without SQL kept", ROUTE,
          '    if not _named(reply.sql):\n        raise _Stop("AgentNoSql")\n', "",
          T + "test_wi_m3g_05_handoff_answer_without_sql_is_excluded", expect="TypeError"),
    Plant("the agent's write statement kept", ROUTE,
          "    if not read_only:\n        raise _Stop(\"RouteRefused\", \"agent_sql_not_read_only\")\n", "",
          T + "test_wi_m3g_05_handoff_sql_not_one_read_only_statement_is_refused"),
    Plant("a result not shown complete kept", ROUTE,
          '    if not isinstance(reply.key, Key):\n        raise _Stop("IncompleteResult")\n', "",
          T + "test_wi_m3g_05_handoff_result_not_shown_complete_is_excluded", expect="no key only on a draft"),
    Plant("a cell of another route type asked as a hand-off", ROUTE,
          "    if cell.route_type != AGENT_ROUTE_TYPE:\n        raise ValueError(",
          "    if False:\n        raise ValueError(",
          T + "test_wi_m3g_05_handoff_route_refuses_a_cell_that_isnt_one"),
    Plant("no question asked anyway", ROUTE,
          "    if not isinstance(question, str) or not question.strip():\n        raise ValueError(",
          "    if False:\n        raise ValueError(", T + "test_wi_m3g_05_handoff_route_refuses_no_question"),
    # The adapter: a completed message only; its first query; the result only when shown complete.
    Plant("a message not completed taken as an answer", ASK,
          '_name(msg.status) != "COMPLETED" or ', "",
          T + "test_wi_m3g_05_sdk_asker_message_not_completed_is_unanswered"),
    Plant("a message without its conversation taken as an answer", ASK,
          " or not conversation_id or not message_id:", ":",
          T + "test_wi_m3g_05_sdk_asker_message_without_ids_is_unanswered"),
    Plant("the message id not read from id", ASK,
          "msg.message_id or msg.id", "msg.message_id",
          T + "test_wi_m3g_05_sdk_asker_reads_the_message_id_from_id_when_message_id_is_absent", expect="AgentUnanswered"),
    Plant("a text attachment taken as the query", ASK,
          "if a.query is not None and a.query.query), None)", "), None)",
          T + "test_wi_m3g_05_sdk_asker_keeps_the_first_query_and_its_complete_result", expect="AttributeError"),
    Plant("an incomplete result keyed", ASK,
          "        try:\n            result = complete_result(resp)\n        except ResultIncomplete:\n"
          "            return AgentReply(conversation_id, message_id, sql, None)\n",
          "        from genie_one_eval.contracts.observation import query_result_from_mcp\n"
          "        st = resp.statement_response\n"
          "        result = query_result_from_mcp({\"item_id\": \"h\", \"columns\": [{\"name\": c.name, \"type_text\": "
          "c.type_text} for c in st.manifest.schema.columns], \"rows\": st.result.data_array})\n",
          T + "test_wi_m3g_05_sdk_asker_result_not_shown_complete_has_no_key"),
    Plant("the ask waits without a bound", ASK,
          "start_conversation_and_wait(agent_id, question, timeout=self.timeout)",
          "start_conversation_and_wait(agent_id, question)",
          T + "test_wi_m3g_05_sdk_asker_keeps_the_first_query_and_its_complete_result"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
