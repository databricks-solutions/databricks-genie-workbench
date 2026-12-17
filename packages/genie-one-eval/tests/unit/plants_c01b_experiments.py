"""PL-SHR-07, C01B NO-DEFAULT-EXPERIMENTS's planted faults (G-SHR-10; mlflow_conventions 1.14
experiment.active and experiment.no_folder): an MLflow call moved before the experiment is set, and a no-folder
task that calls MLflow. Run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_03_no_default_experiment.py::"
TD = "tests/unit/test_wi_m2_03_datasets_and_experiment.py::"
PIPE = "src/genie_one_eval/pipeline.py"
EXP = "src/genie_one_eval/tracing/experiment.py"
GEN = "src/genie_one_eval/jobs/generate_entry.py"

PLANTS = [
    # Before any other MLflow call: prepare, the later phases, a re-run of a bound snapshot.
    Plant("prepare's dataset calls run before its experiment is set", PIPE,
          "        activate(experiment_id)  # before the dataset's", "        # before the dataset's",
          T + "test_wi_m2_03_g_shr_10_each_phase_sets_the_runs_experiment_before_any_other_mlflow_call"),
    Plant("ask, grade and publish never set the run's experiment", PIPE,
          "            run = _activate_recorded(run_id, services)  # before", "            run = {}  # before",
          T + "test_wi_m2_03_g_shr_10_each_phase_sets_the_runs_experiment_before_any_other_mlflow_call"),
    Plant("a bound snapshot's re-run syncs prompts with no experiment set", PIPE,
          "            _activate_recorded(run_id, s)  # a bound snapshot", "            pass  # a bound snapshot",
          TD + "test_wi_m2_03_a_bound_prepared_snapshot_is_reused_with_a_folder"),
    Plant("a later phase with no recorded experiment goes on to call MLflow", PIPE,
          "        raise PreflightError(f\"{MLFLOW_UNAVAILABLE}:run {UNREGISTERED_SNAPSHOT}\")\n    from genie_one_eval",
          "        return {}\n    from genie_one_eval",
          T + "test_wi_m2_03_g_shr_10_a_later_phase_of_a_folder_run_with_no_experiment_stops_before_any_mlflow_call"),
    # A failed set_experiment never falls back.
    Plant("MLFLOW_EXPERIMENT_ID set after set_experiment (a failure leaves it unset)", EXP,
          '    os.environ["MLFLOW_EXPERIMENT_ID"] = experiment_id\n    mlflow.set_experiment(experiment_id=experiment_id)\n',
          '    mlflow.set_experiment(experiment_id=experiment_id)\n    os.environ["MLFLOW_EXPERIMENT_ID"] = experiment_id\n',
          T + "test_wi_m2_03_g_shr_10_a_failed_activation_still_never_falls_back_to_the_default"),
    # No folder: no MLflow call at all.
    Plant("the graders and their prompts built with no folder", PIPE,
          "    with_ai = bool(config.llm_endpoint and config.experiment_folder)\n",
          "    with_ai = bool(config.llm_endpoint)\n",
          T + "test_wi_m2_03_g_shr_10_a_no_folder_run_with_an_llm_endpoint_makes_no_mlflow_call"),
    Plant("the drafter built with no folder", PIPE,
          "    services.tags = lambda assets: TableTagReader(services.store.executor, assets)\n    if with_ai:\n",
          "    services.tags = lambda assets: TableTagReader(services.store.executor, assets)\n    if config.llm_endpoint:\n",
          T + "test_wi_m2_03_g_shr_10_no_folder_builds_no_registry_judge_or_drafter_even_with_an_llm_endpoint"),
    # The generate task.
    Plant("generate with no folder syncs prompts and fails only at store", GEN,
          '    if not p.experiment_folder:\n        raise GenerateFailed("resolve", "no_experiment_folder")',
          '    if False:\n        raise GenerateFailed("resolve", "no_experiment_folder")',
          T + "test_wi_m3g_10_g_shr_10_generate_without_a_folder_fails_resolve_before_any_mlflow_call"),
    Plant("generate's prompt sync runs with no experiment set", GEN,
          "    experiment.activate(run.experiment_id)\n", "",
          T + "test_wi_m3g_10_g_shr_10_generate_sets_the_scopes_experiment_before_its_prompt_sync"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
