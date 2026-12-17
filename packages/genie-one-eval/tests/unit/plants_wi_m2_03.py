"""F-073's planted faults (AC-WI-M2-03.6 to 03.8) and F-053's:
run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T03 = "tests/unit/test_wi_m2_03_datasets_and_experiment.py::"
T24 = "tests/unit/test_wi_m2_24_log_input.py::"
T27 = "tests/unit/test_wi_m2_27_mlflow_allowlist.py::"
PIPE = "src/genie_one_eval/pipeline.py"
CONTRACT = "../../contracts/package/mlflow_conventions.yaml"

# ADR-118 puts clearing in the asking run. Move it ahead of prepare's snapshot on the test target's in-memory API.
SNAPSHOT = "        mlflow_errors, context = _snapshot_with_mlflow(run_id, config, s)\n"
EARLY_CLEAR = (
    "        from genie_one_eval.history import clear_as_group\n"
    "        clear_as_group(s.target.history_api(), run_id, s.now())\n"
    + SNAPSHOT
)
HISTORY_FAILURE = r"AssertionError: history accessed before MLflow completed"

PLANTS = [
    # AC-03.8: "a plant that moves an MLflow step after the history clear ... fails a test"
    Plant("history cleared before the MLflow steps", PIPE, SNAPSHOT, EARLY_CLEAR,
          T03 + "test_wi_m2_03_a_planted_mlflow_failure_stops_a_yaml_run_before_the_clear", HISTORY_FAILURE),
    Plant("history cleared before the MLflow steps (dataset set)", PIPE, SNAPSHOT, EARLY_CLEAR,
          T03 + "test_wi_m2_03_a_planted_mlflow_failure_stops_a_dataset_run_before_the_clear", HISTORY_FAILURE),
    # AC-03.8: "... or catches the failure and continues, fails a test"
    Plant("an MLflow failure falls back to the YAML (AC-03.4's old path)", PIPE,
          '        raise PreflightError(f"{MLFLOW_UNAVAILABLE}:{step} {type(exc).__name__}") from None',
          '        if loaded is None:\n'
          '            raise PreflightError(f"{MLFLOW_UNAVAILABLE}:{step} {type(exc).__name__}") from None\n'
          '        _snapshot_yaml(run_id, loaded, s)\n'
          '        return [f"prepare.{step}: {type(exc).__name__}"], {}',
          "-k test_wi_m2_03_a_planted_mlflow_failure_stops_a_yaml_run_before_the_clear"),
    Plant("a pin failure is caught and the run continues on the YAML", PIPE,
          '        raise PreflightError(f"{MLFLOW_UNAVAILABLE}:{step} {type(exc).__name__}") from None',
          '        if step != "dataset_pin":\n'
          '            raise PreflightError(f"{MLFLOW_UNAVAILABLE}:{step} {type(exc).__name__}") from None\n'
          '        _snapshot_yaml(run_id, loaded, s)\n'
          '        return [], {}',
          T03 + "test_wi_m2_03_a_pin_failure_stops_a_yaml_run_before_the_clear"),
    # AC-03.6: the class only, never the message, URL or stack text; and the named step
    Plant("the exception's message in runs.error", PIPE,
          '        raise PreflightError(f"{MLFLOW_UNAVAILABLE}:{step} {type(exc).__name__}") from None',
          '        raise PreflightError(f"{MLFLOW_UNAVAILABLE}:{step} {type(exc).__name__}: {exc}") from None',
          "-k test_wi_m2_03_a_planted_mlflow_failure_stops_a_yaml_run_before_the_clear"),
    Plant("dataset_import reported as experiment", PIPE,
          '            step = "dataset_import"\n',
          "",
          "-k test_wi_m2_03_a_planted_mlflow_failure_stops_a_yaml_run_before_the_clear"),
    Plant("an empty pin accepted", PIPE,
          '        if not pinned.questions:\n            raise ValueError("the pinned dataset has no records")  # nothing to ask\n',
          "",
          T03 + "test_wi_m2_03_empty_pin_stops_prepare"),
    Plant("a deleted experiment reused", "src/genie_one_eval/tracing/experiment.py",
          '    if found.lifecycle_stage != "active" or not found.experiment_id:',
          "    if not found.experiment_id:",
          T03 + "test_wi_m2_03_a_deleted_experiment_is_an_experiment_failure"),
    # F-073 review r1 P1: a prepared snapshot with a folder set needs its MLflow binding.
    Plant("a prepared snapshot reused with no MLflow binding (A-10's grandfathering)", PIPE,
          '    return _is_id(run.get("mlflow_experiment_id")) and _is_id(run.get("mlflow_run_id"))',
          "    return True",
          "-k test_wi_m2_03_a_prepared_snapshot_without_its_mlflow_binding_stops_before_the_clear"),
    Plant("a legacy YAML fallback silently re-pinned", PIPE,
          '            raise PreflightError(f"{MLFLOW_UNAVAILABLE}:run {UNREGISTERED_SNAPSHOT}")',
          "            mlflow_errors, context = _snapshot_with_mlflow(run_id, config, s)",
          "-k test_wi_m2_03_a_prepared_snapshot_without_its_mlflow_binding_stops_before_the_clear and yaml_fallback_at_experiment"),
    Plant("only the experiment ID required", PIPE,
          '_is_id(run.get("mlflow_experiment_id")) and _is_id(run.get("mlflow_run_id"))',
          '_is_id(run.get("mlflow_experiment_id"))',
          "-k test_wi_m2_03_a_prepared_snapshot_without_its_mlflow_binding_stops_before_the_clear and experiment_id_without_a_run_id"),
    Plant("only the run ID required", PIPE,
          '_is_id(run.get("mlflow_experiment_id")) and _is_id(run.get("mlflow_run_id"))',
          '_is_id(run.get("mlflow_run_id"))',
          "-k test_wi_m2_03_a_prepared_snapshot_without_its_mlflow_binding_stops_before_the_clear and run_id_without_an_experiment_id"),
    Plant("a blank MLflow ID read as a binding", PIPE,
          '    return isinstance(value, str) and value.strip() != ""',
          "    return isinstance(value, str)",
          "-k test_wi_m2_03_a_prepared_snapshot_without_its_mlflow_binding_stops_before_the_clear and blank_ids"),
    # AC-24.6: the pinned dataset is the run's input, right after open
    Plant("log_input dropped", "src/genie_one_eval/scorers/run.py",
          "        mlflow.log_input(dataset, context=conventions.RUN_INPUT_CONTEXT)\n",
          "",
          T03 + "test_wi_m2_24_open_run_logs_the_pinned_dataset"),
    Plant("log_input dropped (real 3.11.1 store)", "src/genie_one_eval/scorers/run.py",
          "        mlflow.log_input(dataset, context=conventions.RUN_INPUT_CONTEXT)\n",
          "",
          T24 + "test_wi_m2_24_open_run_lists_the_pinned_dataset_as_the_runs_input"),
    Plant("log_input with another context", "src/genie_one_eval/scorers/run.py",
          "        mlflow.log_input(dataset, context=conventions.RUN_INPUT_CONTEXT)\n",
          '        mlflow.log_input(dataset, context="training")\n',
          T24 + "test_wi_m2_24_open_run_lists_the_pinned_dataset_as_the_runs_input"),
    Plant("the mirror's run.input context drifts", "src/genie_one_eval/contracts/mlflow_conventions.py",
          'RUN_INPUT_CONTEXT = "evaluation"',
          'RUN_INPUT_CONTEXT = "eval"',
          "tests/unit/test_wi_m2_34_mirror.py::test_wi_m2_34_conventions_mirror_the_contracts_single_values"),
    # AC-24.7: log_input allowed in scorers/run.py only (the guard reads its rows from the contract)
    Plant("log_input allowed from datasets/", CONTRACT,
          '"datasets/": [genai.create_dataset,',
          '"datasets/": [log_input, genai.create_dataset,',
          "-k test_wi_m2_27_a_call_outside_its_modules_row_fails"),
    Plant("log_input allowed from tracing/", CONTRACT,
          '"tracing/": [get_trace,',
          '"tracing/": [log_input, get_trace,',
          "-k test_wi_m2_27_a_call_outside_its_modules_row_fails"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
