"""WI-M3a-02 the Prompt Registry: planted faults, run by path (see plantkit). One plant per fail-closed
decision of scorers/prompts/registry.py (which version is the pin's, when its text is refused, what an error is) and
of prepare's sync in pipeline.py (batch 7 review r1 P1-4)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

R = "src/genie_one_eval/scorers/prompts/registry.py"
P = "src/genie_one_eval/pipeline.py"
T = "tests/unit/test_wi_m3a_02_prompt_registry.py::test_wi_m3a_02_"
MISMATCH = T + "a_prompt_mismatch_is_recorded_once_and_prepare_goes_on"
RECORD_ONCE = "        return (mlflow_errors if entry in mlflow_errors else [*mlflow_errors, entry]), {}\n"

PLANTS = [
    # --- which version is the pin's ---------------------------------------------------------------
    Plant("the highest duplicate taken", R,
          "            number = min(v.version for v in same_version)\n",
          "            number = max(v.version for v in same_version)\n",
          T + "a_registered_pin_is_loaded_never_registered_again"),
    Plant("the registry not listed again after a register (two jobs name two versions)", R,
          "                same_version = [*self._same_version(name, pin), Stored(added, pin.text, _tags(pin))]\n",
          "                same_version = [Stored(added, pin.text, _tags(pin))]\n",
          T + "a_pin_another_job_registered_at_once_is_its_lower_version"),
    Plant("a pin registered again beside its own version", R,
          "            if not same_version:\n                added = self.backend.add(name, pin.text, _tags(pin))\n",
          "            if True:\n                added = self.backend.add(name, pin.text, _tags(pin))\n",
          T + "a_registered_pin_is_loaded_never_registered_again"),
    # --- when the registry's text is refused --------------------------------------------------------
    Plant("the pin's version registered with other text accepted", R,
          "        if any(v.tags.get(conventions.PROMPT_SHA256_TAG) != pin.sha256 for v in same_version):\n"
          "            raise PromptRegistryError(PROMPT_MISMATCH)  # this version was registered with other text\n",
          "",
          "-k the_pins_version_registered_with_other_text_is_a_mismatch"),
    Plant("a loaded template not hashed", R,
          "        if _sha256(stored.template) != pin.sha256 or stored.tags.get(conventions.PROMPT_SHA256_TAG) != pin.sha256:\n",
          "        if stored.tags.get(conventions.PROMPT_SHA256_TAG) != pin.sha256:\n",
          "-k a_loaded_version_that_isnt_the_pin_is_a_mismatch"),
    Plant("a loaded version's hash tag not checked", R,
          "        if _sha256(stored.template) != pin.sha256 or stored.tags.get(conventions.PROMPT_SHA256_TAG) != pin.sha256:\n",
          "        if _sha256(stored.template) != pin.sha256:\n",
          "-k a_loaded_version_that_isnt_the_pin_is_a_mismatch"),
    # --- what an error is ---------------------------------------------------------------------------
    Plant("a refused read taken as a prompt that doesn't exist", R,
          "                if _not_found(exc):\n                    return []\n                raise\n",
          "                return []\n",
          T + "a_prompt_that_doesnt_exist_has_no_versions_and_any_other_error_raises", r"Failed: DID NOT RAISE"),
    Plant("a version loaded linked to the active model", R,
          "        v = mlflow.genai.load_prompt(name, version=version, link_to_model=False)\n",
          "        v = mlflow.genai.load_prompt(name, version=version, link_to_model=True)\n",
          T + "add_registers_with_the_pins_tags_and_load_reads_by_number_unlinked"),
    Plant("one lock held across every pin's registry calls", R,
          "        with pin_lock:  # one pin's registry calls never queue another pin's\n",
          "        with self._lock:\n",
          T + "a_pin_waiting_on_the_registry_never_holds_up_another_pin"),
    # --- prepare's sync ----------------------------------------------------------------------
    Plant("the drafter's prompt left out of prepare's sync", P,
          "RUNNER_PROMPTS = (*JUDGE_PROMPTS, DRAFT_TEXT, RUBRIC_JUDGE)", "RUNNER_PROMPTS = (*JUDGE_PROMPTS, RUBRIC_JUDGE)",
          T + "prepare_registers_every_runner_prompt_once"),
    Plant("prepare's sync skipped", P,
          "        synced = s.prompts.sync(RUNNER_PROMPTS)\n", "        synced = {}\n",
          T + "prepare_registers_every_runner_prompt_once"),
    # A registry that is off is not an error. Only a pin mismatch reaches this handler.
    Plant("a prompt mismatch fails prepare", P,
          '    except PromptRegistryError as exc:\n        entry = f"{PROMPTS_STEP}: {exc.code}"\n' + RECORD_ONCE,
          "    except PromptRegistryError:\n        raise\n",
          MISMATCH, r"AssertionError: prepare stopped on prompt_mismatch"),
    Plant("a prompt mismatch swallowed, not recorded", P, RECORD_ONCE,
          "        return mlflow_errors, {}\n",
          MISMATCH, r"AssertionError: prepare recorded prompt_mismatch 0 times"),
    Plant("a prompt mismatch recorded again on a repaired prepare", P, RECORD_ONCE,
          "        return [*mlflow_errors, entry], {}\n",
          MISMATCH, r"AssertionError: prepare recorded prompt_mismatch 2 times"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
