"""Planted faults in prepare's run-start contamination check (run_keys.py,
pipeline.py), run by path (see plantkit). Each breaks one rule and a named wi_m3g_30 test must fail on its own
assertion. The scorecard's exclusion is planted in backend/tests/plants_wi_m3g_30_scorecard.py.

    .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_m3g_30.py --scratch <new-empty-dir>
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

K = "src/genie_one_eval/run_keys.py"
B = "src/genie_one_eval/pipeline.py"
T = "tests/unit/test_wi_m3g_30_contamination.py::"

PLANTS = [
    # Prepare checks each asset's current context at run start, and records what it finds
    Plant("contamination not rechecked at run start", B,
          "            contaminated = _contamination(asked, rows, benchmark, s)",
          "            contaminated = []",
          T + "test_wi_m3g_30_4_prepare_records_a_question_in_its_asset_context_and_still_asks_it"),
    Plant("the contamination rule never records a hit", K,
          '                found.append({"question_id": q.id, "asset_ref": ref})',
          "                pass",
          T + "test_wi_m3g_30_4_a_question_found_in_its_assets_context_is_recorded_with_the_asset_ref"),
    # uc 1.32: a context that can't be read, or a check that can't decide, is refused by name, never read as clean
    Plant("a context whose read raises is read as clean", B,
          "        except Exception:  # noqa: BLE001 -- a refused or failed read: the context is unknown, the class is never shown\n"
          "            text = None",
          "        except Exception:  # noqa: BLE001 -- a refused or failed read: the context is unknown, the class is never shown\n"
          "            text = \"\"",
          T + "test_wi_m3g_30_4_a_context_read_that_raises_is_refused_by_name_never_read_as_clean"),
    Plant("an undecidable check is read as clean", K,
          '            elif check.outcome != "pass":  # undecidable: never read as clean (uc 1.32)\n'
          '                raise PreflightError("benchmark_items context_unreadable")',
          "            elif False:\n                raise PreflightError(\"benchmark_items context_unreadable\")",
          T + "test_wi_m3g_30_4_a_question_with_no_text_to_check_stops_the_check_and_is_never_read_as_clean"),
    Plant("a hand-off agent's context read as clean", B,
          '            text = (s.metadata.agent_context_text(ref) if kinds[ref] == "genie_agent"',
          '            text = ("" if kinds[ref] == "genie_agent"',
          T + "test_wi_m3g_30_4_an_unreadable_hand_off_agent_stops_prepare_by_name"),
    # Kept as recorded on a re-run, never recomputed (the prepared branch reads CONTEXT_KEYS)
    Plant("a re-run drops the recorded contamination", B,
          "    context = {k: recorded_before[k] for k in CONTEXT_KEYS if k in recorded_before}",
          "    context = {k: recorded_before[k] for k in CONTEXT_KEYS if k in recorded_before}\n"
          "    context.pop(CONTAMINATED, None)",
          T + "test_wi_m3g_30_4_a_rerun_keeps_the_recorded_contamination_and_never_recomputes_it"),
]

if __name__ == "__main__":
    raise SystemExit(run(PLANTS, sys.argv[1:]))
