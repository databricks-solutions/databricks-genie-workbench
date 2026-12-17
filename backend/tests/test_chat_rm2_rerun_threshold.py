"""RM2 ("Re-run threshold at 1"): the re-run from one graded question. The prompt's words follow
the constant, and the panel's constant mirrors the backend's (one line each). The judges' check against the person's
grades was retired by JUDGE-1: the prompt offers none (test_uxb_w8_chat_conversation_turns)."""

import re
from pathlib import Path

from backend.services.genie_one_eval_chat import prompts

_DRAFT_TYPES = Path(__file__).resolve().parents[2] / "frontend/src/components/genie-one-eval/chat/draft-types.ts"


def _frontend_constant(name: str) -> int:
    match = re.search(rf"export const {name} = (\d+)", _DRAFT_TYPES.read_text())
    assert match, f"{name} is not a number in draft-types.ts"
    return int(match.group(1))


def test_rm2_the_threshold_is_one():
    assert prompts.RERUN_MIN_GRADED == 1


def test_rm2_the_panel_mirrors_the_backend_threshold():
    assert _frontend_constant("RERUN_MIN_GRADED") == prompts.RERUN_MIN_GRADED


def test_rm2_the_prompt_says_one_or_more_for_the_re_run():
    prompt = prompts.SYSTEM_PROMPT
    assert "one or more graded questions, the panel offers" in prompt
    assert "five or more" not in prompt  # the re-run's old threshold is gone everywhere in the prompt
