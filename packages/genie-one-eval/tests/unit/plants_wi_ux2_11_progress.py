"""1.7j's planted faults (benchmark 1.16 GenerateProgress). Qualify: a candidate told final while
its repair is to come, a listener's error that escapes, a rewrite that gave nothing never told. The job: a phase
start not written, a write every candidate, the time left per second not per candidate, the error's text as the
stop reason, a finished run counted without the summary, a failed write that fails the run. Run by path (see
plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_ux2_11_progress.py::"
QUAL = "src/genie_one_eval/generate/qualify.py"
GEN = "src/genie_one_eval/jobs/generate_entry.py"
PROG = "src/genie_one_eval/jobs/generate_progress.py"

PLANTS = [
    Plant("a candidate told final while its repair is to come", QUAL,
          "            to_come = not last and repair is not None and repairable(checks)",
          "            to_come = False",
          T + "test_wi_ux2_11_qualify_tells_each_candidates_final_state_once_and_none_while_a_repair_is_to_come"),
    Plant("a listener's error escapes qualify", QUAL,
          "            except Exception:  # noqa: BLE001 - progress is told, never asked\n",
          "            except ImportError:\n",
          T + "test_wi_ux2_11_qualify_returns_the_same_with_or_without_a_listener_even_one_that_raises",
          expect=r"RuntimeError: listener"),
    Plant("a rewrite that gave nothing never told", QUAL,
          "            tell(c, checks, last=True)  # still failing: its first pass is what ships\n",
          "            pass\n",
          T + "test_wi_ux2_11_qualify_tells_each_candidates_final_state_once_and_none_while_a_repair_is_to_come"),
    Plant("a phase start not written", GEN,
          "            run.progress.phase(phase)\n",
          "",
          T + "test_wi_ux2_11_the_job_writes_progress_at_each_phase_and_when_it_finishes"),
    Plant("a write for every candidate", PROG,
          "        return self._last is None or self.clock() - self._last >= EVERY_S\n",
          "        return True\n",
          T + "test_wi_ux2_11_during_qualify_it_writes_at_most_every_10_seconds_with_the_time_left"),
    Plant("the time left per second, not per candidate told", GEN,
          "        return round((self.writer.clock() - self.qualify_started) / self.told * left)\n",
          "        return round((self.writer.clock() - self.qualify_started) * left)\n",
          T + "test_wi_ux2_11_during_qualify_it_writes_at_most_every_10_seconds_with_the_time_left"),
    Plant("the error's whole text as the stop reason", GEN,
          '    return (error.partition(": ")[2].split(" ", 1)[0] or None) if error else None\n',
          "    return error\n",
          T + "test_wi_ux2_11_a_stopped_run_writes_its_reason_code"),
    Plant("a finished run counted without its summary", GEN,
          "                ready, set_aside = finished.qualified, planned - finished.qualified\n",
          "                pass\n",
          T + "test_wi_ux2_11_a_finished_runs_progress_is_its_summarys_with_over_target_items_set_aside"),
    Plant("a failed write fails the run", PROG,
          "        except Exception:  # noqa: BLE001 - progress never changes the run\n",
          "        except ImportError:\n",
          T + "test_wi_ux2_11_progress_writes_that_fail_never_change_the_run",
          expect=r"RuntimeError: progress table unwritable"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
