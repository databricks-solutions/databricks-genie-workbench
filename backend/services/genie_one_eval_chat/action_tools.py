"""CH5 (Chat 3): an action's button in the agent's message. ``offer_action`` puts Open in Screens, Mark
applied or Retest under what the agent wrote; the user presses it, and it calls the same REST route as the panel's
button, then tells the chat in a note. So there's one action path, with two places to press it. Save and Run are
offered the same way by ``ask_to_save`` and ``ask_to_run`` (draft_tools).

The tool only offers. It checks the run, and the fix's state, through the readers Screens' routes call
(``genie_one_eval_results``, as ``tools`` reads them), so a button the panel wouldn't show is refused with the reason.
A benchmark fix gets none: it's the set author's, as a draft edit.
"""

from __future__ import annotations

from typing import Any

from backend.services.genie_one_eval_chat import tools

ACTIONS = ("open_run", "mark_applied", "retest")
# The fix states whose card offers each button (FixCard's canMark and canRetest); the state counts as proposed when
# unset, as the panel reads it.
_ALLOWED = {
    "mark_applied": frozenset({"proposed", "no_effect", "regressed"}),
    "retest": frozenset({"applied", "not_enough_evidence"}),
}

OFFER_ACTION: dict = {"type": "function", "function": {
    "name": "offer_action",
    "description": "Put a button in your message for the user to press: open_run (Open in Benchmarks, on a run's page), "
                   "mark_applied (Mark applied, for a fix the user has made by hand) or retest (Retest now, for a fix "
                   "marked applied). The user presses it, never you; until a [The panel] line says it happened, it "
                   "hasn't.",
    "parameters": {"type": "object", "properties": {
        "action": {"type": "string", "enum": list(ACTIONS)},
        "run_id": {"type": "string", "description": "The run's run_id (list_runs), or the fix's run."},
        "fix_id": {"type": "string", "description": "For mark_applied and retest: the fix's fix_id, as run_fixes gives it."},
    }, "required": ["action", "run_id"]},
}}

TOOL_DEFINITIONS: list[dict] = [OFFER_ACTION]


def _offer_action(args: dict, viewer) -> dict:
    action = args.get("action")
    if action not in ACTIONS:
        raise tools._Refusal("bad_action", f"action is one of {', '.join(ACTIONS)}. Save and Run are ask_to_save and ask_to_run.")
    run_id = tools._run_id(args.get("run_id"))
    if action == "open_run":
        tools._read("Reading the run", tools.results.run_detail, run_id)
        return {"offered": {"action": action, "run_id": run_id}, "message": _SHOWN}
    fix_id = str(args.get("fix_id") or "").strip()
    if not fix_id:
        raise tools._Refusal("no_fix", "Name the fix by its fix_id, as run_fixes gives it.")
    recs = tools.visible_fixes(run_id, viewer)
    rec = next((r for g in recs.groups for lever in g.levers for r in lever.recommendations
                if r.recommendation_id == fix_id and r.run_id == run_id
                and r.target_ref != tools.redaction.WITHHELD_ARTIFACT), None)
    if rec is None:
        raise tools._Refusal("no_such_fix", "That run has no such fix; read run_fixes for its fix_id.")
    if rec.lever == "benchmark_fix":
        raise tools._Refusal("benchmark_fix", "A benchmark fix is the set author's: offer to change the draft's "
                                              "question or expected answer instead.")
    state = rec.fix_state or "proposed"
    if state not in _ALLOWED[action]:
        raise tools._Refusal("not_now", f"The fix is {state}, so the panel offers no {action} button for it.")
    return {"offered": {"action": action, "run_id": run_id, "fix_id": fix_id}, "message": _SHOWN}


_SHOWN = "Shown to the user as a button under your message; the user presses it, or not."

_TOOLS = {"offer_action": _offer_action}
NAMES = frozenset(_TOOLS)


def run(name: str, args: Any, viewer=None) -> dict:
    """One action tool's result for the LLM; a refusal is ``{"error", "message"}``."""
    tool = _TOOLS.get(name)
    if tool is None:
        return {"error": "unknown_tool", "message": f"There's no tool {name}."}
    try:
        return tool(args if isinstance(args, dict) else {}, viewer)
    except tools._Refusal as refusal:
        return refusal.out
