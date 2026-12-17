"""WI-M2-20 W-09: the closed draft brief, the AI drafter and the draft trace: planted
faults, run by path (see plantkit). One plant per guarded rule, qa's plant (b) among them."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

TB = "tests/unit/test_wi_m2_20_brief.py::"
TD = "tests/unit/test_wi_m2_20_drafter.py::"
TT = "tests/unit/test_wi_m2_20_draft_trace.py::"
B = "src/genie_one_eval/recommend/brief.py"
A = "src/genie_one_eval/scorers/ai.py"
P = "src/genie_one_eval/scorers/prompts/__init__.py"
D = "src/genie_one_eval/tracing/draft.py"

TYPE_CHECK = "    if type(brief) is not DraftBrief:\n"
GATE_END = '            gate.end(outputs={"passed": gate_reason is None, "reason": gate_reason})\n'
LOG = '        log.warning("draft trace failed: run %s recommendation %s: %s", run_id, recommendation_id, type(exc))\n'
EXHAUSTED = "            raise DraftFailed(DRAFTER_TIMEOUT if _is_timeout(last) else DRAFTER_ERROR) from None\n"

PLANTS = [
    # --- the brief ---------------------------------------------------------------------
    Plant("(b) a corpus field added to the brief", B,
          "    key_terms: tuple[str, ...]\n\n", "    key_terms: tuple[str, ...]\n    question_text: str | None = None\n\n",
          TB + "test_wi_m2_20_brief_fields_are_the_contracts"),
    Plant("(b) the builder carries the diagnosis reason", B,
          "        current_text=current_text,\n", "        current_text=d.reason,\n",
          TB + "test_wi_m2_20_brief_never_carries_the_contracts_never_items"),
    Plant("(b) the builder carries the template's text and evidence", B,
          "        current_text=current_text,\n", "        current_text=artifact.content + repr(artifact.items),\n",
          TB + "test_wi_m2_20_brief_never_carries_the_contracts_never_items"),
    Plant("the brief open to other fields", B,
          'extra="forbid", ', "",
          TB + "test_wi_m2_20_brief_is_closed_to_any_other_field"),
    Plant("the brief not frozen", B,
          "frozen=True, ", "",
          TB + "test_wi_m2_20_brief_is_frozen_and_cant_be_copied_with_other_values"),
    Plant("a brief copied with other values", B,
          '    def model_copy(self, *, update=None, deep: bool = False):\n'
          '        raise TypeError("a DraftBrief is made only by build_draft_brief")\n\n', "",
          TB + "test_wi_m2_20_brief_is_frozen_and_cant_be_copied_with_other_values"),
    Plant("the access lever drafted", B,
          'DRAFTED_LEVERS: tuple[str, ...] = ("comment", "page", "domain")',
          'DRAFTED_LEVERS: tuple[str, ...] = ("comment", "page", "domain", "access")',
          TB + "test_wi_m2_20_brief_drafted_levers_are_the_contracts"),
    Plant("the builder's lever check dropped", B,
          '    if artifact.lever not in DRAFTED_LEVERS:\n        raise NotDrafted(f"{artifact.lever}: not a drafted lever")\n',
          "", "-k test_wi_m2_20_brief_refuses_a_lever_that_isnt_drafted"),
    Plant("a question's ID taken as the target", B,
          '    if not target or target.partition(":")[0] not in TARGET_KINDS:\n', "    if not target:\n",
          "-k test_wi_m2_20_brief_refuses_a_diagnosis_with_no_target_asset"),
    Plant("another module makes a brief", A,
          TYPE_CHECK,
          "    brief = DraftBrief.model_validate(brief.model_dump()) if isinstance(brief, DraftBrief) else brief\n"
          + TYPE_CHECK,
          TB + "test_wi_m2_20_brief_only_the_brief_module_makes_a_brief"),
    # --- draft_text and the drafter (R-31) -------------------------------------------
    Plant("draft_text accepts a dict", A,
          TYPE_CHECK, "    if type(brief) is not DraftBrief and not isinstance(brief, dict):\n",
          "-k test_wi_m2_20_draft_text_takes_only_a_brief"),
    Plant("draft_text reached from tracing/", D,
          "from genie_one_eval.tracing import emit\n",
          "from genie_one_eval.tracing import emit\nfrom genie_one_eval.scorers.ai import draft_text  # noqa: F401\n",
          TD + "test_wi_m2_20_draft_text_is_reached_only_from_recommend"),
    Plant("draft_text sends another prompt", A,
          "        text = drafter.complete(DRAFT_TEXT, brief, run_id=run_id)\n",
          '        text = drafter.complete(GraderPrompt("draft_text", 3, "Write it."), brief, run_id=run_id)\n',
          TD + "test_wi_m2_20_draft_text_sends_the_draft_prompt_and_the_brief"),
    Plant("a cut-off reply accepted", A,
          '    if choice.finish_reason == "length" or choice.message.refusal:\n', "    if choice.message.refusal:\n",
          TD + "test_wi_m2_20_the_drafter_refuses_a_cut_off_reply"),
    Plant("a refusal accepted as the draft", A,
          "    if text.strip().casefold().startswith(REFUSAL_OPENINGS):\n        raise DraftFailed(DRAFTER_REFUSED)\n", "",
          "-k test_wi_m2_20_the_drafter_refuses_an_empty_reply_or_a_refusal"),
    Plant("a refusal retried", A,
          "read=_draft_reply, final=(DraftFailed,), calls=", "read=_draft_reply, calls=",
          TD + "test_wi_m2_20_the_drafter_refuses_a_cut_off_reply"),
    Plant("a timeout recorded as an error", A,
          EXHAUSTED, "            raise DraftFailed(DRAFTER_ERROR) from None\n",
          "-k test_wi_m2_20_a_drafter_timeout_is_drafter_timeout"),
    Plant("only Python's TimeoutError read as a timeout", A,
          '    return isinstance(exc, TimeoutError) or any("Timeout" in str(c).rsplit(".", 1)[-1] for c in inspect.getmro(type(exc)))\n',
          "    return isinstance(exc, TimeoutError)\n",
          "-k test_wi_m2_20_a_drafter_timeout_is_drafter_timeout"),
    Plant("the provider's error kept on the failure", A,
          EXHAUSTED, EXHAUSTED.replace("from None", "from last"),
          TD + "test_wi_m2_20_a_drafter_call_error_is_drafter_error_with_no_provider_text"),
    Plant("the draft prompt's text changed without a version bump", P,
          '"Reply with the artifact\'s text alone: no preamble, no explanation, no code fences.",',
          '"Reply with the artifact\'s text alone.",',
          TD + "test_wi_m2_20_draft_prompt_matches_its_pinned_hash"),
    # --- the draft trace (R-32) -------------------------------------------------------------
    Plant("the gate span outputs the matched entry", D,
          GATE_END, GATE_END.replace('"reason": gate_reason}', '"reason": gate_reason, "entry": draft}'),
          TT + "test_wi_m2_20_the_draft_trace_follows_draft_trace_and_the_gate_span_holds_no_entry"),
    Plant("the gate span keeps 1.1's entry_kind key", D,
          GATE_END, GATE_END.replace('"reason": gate_reason}', '"entry_kind": gate_reason}'),
          TT + "test_wi_m2_20_the_draft_trace_follows_draft_trace_and_the_gate_span_holds_no_entry"),
    Plant("trace_draft re-raises", D,
          LOG, LOG + "        raise\n",
          "-k test_wi_m2_20_trace_draft_never_raises_and_logs_the_class_only"),
    Plant("a tracing failure logged with its message", D,
          LOG, LOG.replace("type(exc))", "exc)"),
          "-k test_wi_m2_20_trace_draft_never_raises_and_logs_the_class_only"),
    Plant("a contract tag left off the trace", D,
          "        Key.PROMPT: prompt_ref,\n", "",
          TT + "test_wi_m2_20_the_draft_trace_follows_draft_trace_and_the_gate_span_holds_no_entry"),
    Plant("the chat span's inputs aren't the whole brief", D,
          'inputs=brief.model_dump(mode="json")', 'inputs={"lever": brief.lever}',
          TT + "test_wi_m2_20_the_draft_trace_follows_draft_trace_and_the_gate_span_holds_no_entry"),
    Plant("R11: a rejected draft's text recorded in the CHAT_MODEL span", D,
          "    if draft is not None and status == \"drafted\":\n", "    if draft is not None:\n",
          "-k test_wi_m2_20_r11_a_rejected_draft_never_lands_in_a_span"),
    Plant("R11: a rejected draft's text recorded beside its reason", D,
          '        return {"rejected": True, "reason": reason}\n',
          '        return {"rejected": True, "reason": reason, "draft": draft}\n',
          "-k test_wi_m2_20_r11_a_rejected_draft_never_lands_in_a_span"),
    Plant("R11: a drafted draft's text redacted too", D,
          "        return {\"text\": draft}\n", "        return {\"rejected\": False}\n",
          TT + "test_wi_m2_20_r11_a_drafted_draft_is_still_recorded"),
    Plant("a failed call's exception class dropped", D,
          "    return {\"error\": error_class or reason}\n", "    return {\"error\": reason}\n",
          TT + "test_wi_m2_20_draft_trace_of_a_failed_call_records_the_exception_class"),
    Plant("a partial trace's root left open", D,
          '            root.end(status="ERROR")\n', "            pass\n",
          TT + "test_wi_m2_20_trace_draft_partial_trace_ends_its_root_as_an_error"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
