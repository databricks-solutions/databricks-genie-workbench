"""Walk 3, the backend's share: no milestone code (M3-A, …) in what Setup shows."""

from __future__ import annotations

import re

from backend.services import genie_one_eval_grants as grants

CODE = re.compile(r"\(\s*M\d[\w-]*\s*\)|\bM\d[a-zA-Z]?(?:-[A-Z])?\b")


def test_q27g_no_setup_row_names_a_milestone_code():
    found = [f"{spec.id}: {text}" for spec in grants.GRANTS for text in spec.needed_for if CODE.search(text)]
    assert found == []
