"""(the draft question set, api 1.86) planted faults, one at a time, in a throwaway copy.

Not a test module (pytest doesn't collect it). Run from the repo root, one plant per new directory (the runner refuses an
existing one; nothing here removes a directory):

    .venv/bin/python -I backend/tests/plants_wi_l2_drafts.py <new-empty-dir> <python> <plant-index>

The runner is plants_wi_m2_35.py's: a control before and after, the target run on its own with JUnit XML, and a plant
caught only when its target fails on an assertion. The four plants: a stale revision accepted on save; an uncheckable fact
accepted; a draft read by someone other than its owner; a memory fallback with no Lakebase.
"""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

DRAFTS = "backend/services/genie_one_eval_drafts.py"
QS = "backend/services/genie_one_eval_question_sets.py"
T = "backend/tests/test_genie_one_eval_drafts.py"
T_QS = "backend/tests/test_wi_l2_question_sets_1_11.py"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    ("L2: a stale revision accepted on save", DRAFTS,
     '    if revision != row["revision"]:\n        raise StaleRevision()\n',
     '    if False:\n        raise StaleRevision()\n',
     (f"{T}::test_save_on_a_stale_revision_is_409",)),
    ("L2: an uncheckable fact accepted by the validator", QS,
     "                if not checkable_fact(fact):\n",
     "                if False:\n",
     (f"{T_QS}::test_a_1_11_file_refuses_an_uncheckable_fact_naming_the_field",
      f"{T}::test_an_uncheckable_fact_is_refused_naming_the_field_and_nothing_is_written")),
    ("L2: a draft read by someone other than its owner", DRAFTS,
     '    if row is None or not same_person(row["owner"], caller):\n',
     '    if row is None:\n',
     (f"{T}::test_only_the_owner_reads_a_draft_anyone_else_is_404_even_an_admin",)),
    ("L2: a memory fallback with no Lakebase", DRAFTS,
     "    if pool is None:\n        raise DraftsUnavailable()\n",
     "    if pool is None:\n"
     "        class _PlantMemory:\n"
     "            rows = {}\n"
     "            async def insert(self, row):\n"
     "                _PlantMemory.rows[row['draft_id']] = dict(row)\n"
     "            async def get(self, draft_id):\n"
     "                return _PlantMemory.rows.get(draft_id)\n"
     "            async def replace(self, draft_id, expected_revision, questions, updated_at):\n"
     "                return False\n"
     "        return _PlantMemory()\n",
     (f"{T}::test_no_lakebase_refuses_every_draft_route_and_keeps_nothing",)),
    # retired the volume save (a save writes its benchmark's MLflow version), so its plant went with it.
]

if __name__ == "__main__":
    # argv[3]: the plant's index, so each plant runs in its own new directory.
    selected = [PLANTS[int(sys.argv[3])]] if len(sys.argv) > 3 else PLANTS
    sys.argv = [sys.argv[0], sys.argv[1], os.path.abspath(sys.argv[2] if len(sys.argv) > 2 else sys.executable)]
    sys.exit(runner.main(selected, (T, T_QS)))
