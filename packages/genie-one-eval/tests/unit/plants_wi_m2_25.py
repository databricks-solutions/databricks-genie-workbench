"""The snapshot's error code (qa's live request): planted faults, run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_25_error_codes.py::"
PIPE = "src/genie_one_eval/pipeline.py"
CONV = "src/genie_one_eval/contracts/mlflow_conventions.py"

D = "tests/unit/test_wi_m2_25_diagnostics.py::"
DIAG = "src/genie_one_eval/diagnostics.py"
P1_LINE = "    canonical = _CANONICAL_CODES.get(code) if type(code) is str else None\n"
P1_RETURN = '    return type(exc).__name__ if canonical is None else f"{type(exc).__name__} {canonical}"'

PLANTS_R1 = [
    # Review r2: withheld at the source, nothing else hidden.
    Plant("not installed at engine start", PIPE,
          "diagnostics.install()\n\n", "\n\n",
          "-k test_wi_m2_25_a_diagnostic_refusal_reaches_no_handler_or_stream"),
    Plant("not installed again at a phase's start", PIPE,
          "    diagnostics.install()  # the filter on MLflow and SDK loggers created since the engine started\n", "",
          D + "test_wi_m2_25_a_phase_puts_the_filter_on_tree_loggers_created_since"),
    Plant("no record factory: a tree logger created after start leaks", DIAG,
          "        logging.setLogRecordFactory(factory)\n", "",
          D + "test_wi_m2_25_a_tree_logger_created_after_start_is_withheld"),
    Plant("no filter on the existing loggers: a record made outside the factory leaks", DIAG,
          "            if FILTER not in lg.filters:\n                lg.addFilter(FILTER)\n",
          "            pass\n",
          D + "test_wi_m2_25_a_record_made_outside_the_factory_is_withheld_by_the_loggers_filter"),
    Plant("the factory doesn't put the filter on a logger created since", DIAG,
          "                _filter_on(record.name)  # a logger created since: its later records are filtered too\n",
          "",
          D + "test_wi_m2_25_a_logger_created_after_start_keeps_the_filter_after_its_first_record"),
    Plant("the traceback kept", DIAG, "    record.exc_info = None\n    record.exc_text = None\n", "",
          D + "test_wi_m2_25_the_artifact_fallbacks_traceback_reaches_no_handler"),
    Plant("the args kept", DIAG, "    record.args = ()\n", "",
          "-k test_wi_m2_25_prepares_mlflow_steps_leave_nothing_in_handlers"),
    Plant("the stack kept", DIAG, "    record.stack_info = None\n", "",
          D + "test_wi_m2_25_a_tree_logger_created_after_start_is_withheld"),
    Plant("the SDK's tree left out", DIAG, 'TREES = ("mlflow", "databricks", "requests", "urllib3", "openai", "httpx", "httpcore")',
          'TREES = ("mlflow", "requests", "urllib3", "openai", "httpx", "httpcore")',
          D + "test_wi_m2_25_basic_config_inside_a_step_gets_no_diagnostic_and_stays_usable"),
    Plant("a name prefix without the dot (other libraries withheld too)", DIAG,
          'name == tree or name.startswith(tree + ".")', "name.startswith(tree)",
          "-k test_wi_m2_25_records_outside_the_trees_are_untouched"),
    Plant("records dropped, not withheld (nothing shows a diagnostic happened)", DIAG,
          "            withhold(record)\n        return True\n", "            return False\n        return True\n",
          "-k test_wi_m2_25_a_diagnostic_refusal_reaches_no_handler_or_stream"),
    Plant("a name that isn't a string crashes the factory (makeLogRecord)", DIAG,
          "    return isinstance(name, str) and any(", "    return any(",
          D + "test_wi_m2_25_a_record_made_outside_the_factory_is_withheld_by_the_loggers_filter"),
    Plant("stderr replaced (crash tracebacks hidden)", DIAG,
          "        logging.setLogRecordFactory(factory)\n",
          "        logging.setLogRecordFactory(factory)\n        import io, sys\n        sys.stderr = io.StringIO()\n",
          D + "test_wi_m2_25_crashes_engine_records_and_stream_aliases_stay_visible_on_real_pipes"),
    Plant("warnings suppressed", DIAG,
          "        logging.setLogRecordFactory(factory)\n",
          "        logging.setLogRecordFactory(factory)\n        import warnings\n"
          "        warnings.showwarning = lambda *a, **k: None\n",
          D + "test_wi_m2_25_crashes_engine_records_and_stream_aliases_stay_visible_on_real_pipes"),
    # Review r1 P1: the allow-list's own string, built-in str only.
    Plant("a str subclass looked up (isinstance)", PIPE, P1_LINE,
          "    canonical = _CANONICAL_CODES.get(code) if isinstance(code, str) else None\n",
          "-k test_wi_m2_25_a_str_enum_code_through_prepare_records_the_class_only"),
    # Formatting the object read alone is an equivalent mutant: only a built-in str equal to a listed
    # name gets this far, so the text is the same (replay 2026-11-03, MISSED). With the type check
    # loosened too, a str subclass's own __format__ reaches the stored text:
    Plant("the object read is formatted (a str subclass with its own __format__)", PIPE,
          P1_LINE + P1_RETURN,
          "    canonical = _CANONICAL_CODES.get(code) if isinstance(code, str) else None\n"
          '    return type(exc).__name__ if canonical is None else f"{type(exc).__name__} {code}"',
          "-k test_wi_m2_25_a_str_subclass_equal_to_a_listed_code_is_left_out"),
    Plant("a code that can't be read raises out of error_text", PIPE,
          "    except Exception:  # not an MLflow error, or a code that can't be read: the class says what it is\n",
          "    except AttributeError:  # not an MLflow error\n",
          D + "test_wi_m2_25_a_code_that_cant_be_read_is_left_out"),
]

PLANTS = [
    Plant("the exception's message stored with the class", PIPE,
          '        return context, f"prepare.snapshot: {error_text(exc)}"',
          '        return context, f"prepare.snapshot: {error_text(exc)}: {exc}"',
          T + "test_wi_m2_25_prepare_records_the_code_and_nothing_else"),
    Plant("the exception's message stored (the snapshot step alone)", PIPE,
          '        return context, f"prepare.snapshot: {error_text(exc)}"',
          '        return context, f"prepare.snapshot: {error_text(exc)} {exc}"',
          T + "test_wi_m2_25_a_refused_write_records_its_error_code"),
    Plant("the code left out (the class only, as before)", PIPE,
          '        return context, f"prepare.snapshot: {error_text(exc)}"',
          '        return context, f"prepare.snapshot: {type(exc).__name__}"',
          T + "test_wi_m2_25_a_refused_listing_records_its_error_code"),
    Plant("any error_code stored, listed or not", PIPE, P1_LINE,
          "    canonical = code if type(code) is str else None\n",
          T + "test_wi_m2_25_a_code_that_isnt_an_mlflow_error_code_is_left_out"),
    Plant("the listed check made case-blind", PIPE, P1_LINE,
          "    canonical = _CANONICAL_CODES.get(code.upper()) if type(code) is str else None\n",
          T + "test_wi_m2_25_a_code_that_isnt_an_mlflow_error_code_is_left_out"),
    Plant("the server's own error_code read from the response", PIPE,
          "        code = exc.error_code\n",
          '        code = exc.json["error_code"] if isinstance(exc.__dict__.get("json"), dict) else exc.error_code\n',
          T + "test_wi_m2_25_a_code_mlflow_doesnt_know_is_recorded_as_its_internal_error"),
    Plant("a code missing from the copy of MLflow's enum", CONV,
          '"INTERNAL_ERROR", "TEMPORARILY_UNAVAILABLE",', '"TEMPORARILY_UNAVAILABLE",',
          T + "test_wi_m2_25_error_codes_are_mlflows_own"),
    Plant("a code in the copy that MLflow hasn't", CONV,
          '"PROVIDER_SHARE_NOT_ACCESSIBLE",', '"PROVIDER_SHARE_NOT_ACCESSIBLE", "SECRET",',
          T + "test_wi_m2_25_error_codes_are_mlflows_own"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS + PLANTS_R1))
