"""The Prompt Registry refuses with FEATURE_DISABLED when the workspace's MLflow Prompt Registry preview is
off. The engine reads that code from the error's error_code only (never its message) and keeps it as
prompt_registry_feature_disabled; every other refusal stays prompt_registry_unavailable. Since PR-1 neither code stops a
run: the registry is off, the pin's own text is sent, and the status says off (mlflow_conventions prompts.registry).
Synthetic fakes that raise, no MLflow call."""

from __future__ import annotations

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.scorers.prompts import GROUNDEDNESS_V3
from genie_one_eval.scorers.prompts.registry import PromptRegistry


class Refused(Exception):
    """A registry refusal shaped like MLflow's RestException: an error_code and a message."""

    def __init__(self, error_code: str | None, message: str = "synthetic refusal"):
        super().__init__(message)
        if error_code is not None:
            self.error_code = error_code


class RefusingBackend:
    """Every call raises ``exc``, at the step named."""

    def __init__(self, exc: BaseException, step: str = "versions"):
        self.exc, self.step = exc, step

    def versions(self, name):
        if self.step == "versions":
            raise self.exc
        return []

    def add(self, name, template, tags):
        if self.step == "add":
            raise self.exc
        return 1

    def load(self, name, version):
        raise self.exc


def _off(backend) -> tuple[str, str | None]:
    """The status and the reason a registry refusal gives, when the pin's text is what resolve returns."""
    resolved = PromptRegistry("syn_catalog", "syn_schema", backend=backend).resolve(GROUNDEDNESS_V3)
    assert resolved.status == c.PROMPT_REGISTRY_OFF
    assert resolved.text == GROUNDEDNESS_V3.text  # the pin's own text: never a refusal
    assert resolved.uri is None and resolved.version is None
    return resolved.status, resolved.reason


def test_feature_disabled_is_its_own_code_at_the_read():
    assert _off(RefusingBackend(Refused("FEATURE_DISABLED", "Prompt registry is not enabled for organization 1"))) == (
        "off", "prompt_registry_feature_disabled")


def test_feature_disabled_is_its_own_code_at_the_register_and_the_load():
    assert _off(RefusingBackend(Refused("FEATURE_DISABLED"), step="add")) == ("off", "prompt_registry_feature_disabled")
    assert _off(RefusingBackend(Refused("FEATURE_DISABLED"), step="load")) == ("off", "prompt_registry_feature_disabled")


def test_other_refusals_stay_unavailable():
    assert _off(RefusingBackend(Refused("PERMISSION_DENIED"))) == ("off", "prompt_registry_unavailable")
    assert _off(RefusingBackend(OSError("connection reset"))) == ("off", "prompt_registry_unavailable")


def test_the_code_is_read_from_error_code_and_never_from_the_message():
    # The words say FEATURE_DISABLED, but no error code does: unavailable, the text is never read.
    assert _off(RefusingBackend(Refused(None, "FEATURE_DISABLED: Prompt registry is not enabled"))) == (
        "off", "prompt_registry_unavailable")
    # A code that isn't a string is not the feature code either.
    assert _off(RefusingBackend(Refused(404))) == ("off", "prompt_registry_unavailable")


def test_the_codes_are_in_the_contracts_the_engine_mirrors():
    assert c.PROMPT_REGISTRY_FEATURE_DISABLED == "prompt_registry_feature_disabled"
    assert c.PROMPT_REGISTRY_FEATURE_DISABLED in c.PROMPT_ERRORS
    # Neither registry code is a generate error any more; a mismatch still is
    assert not [code for phase, code in bm.GENERATE_ERRORS if code.startswith("prompt_registry")]
    assert ("resolve", "prompt_mismatch") in bm.GENERATE_ERRORS
