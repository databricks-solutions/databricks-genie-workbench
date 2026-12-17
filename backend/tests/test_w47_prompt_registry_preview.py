"""The Setup row for the Prompt Registry probes the service too. A
FEATURE_DISABLED refusal (the workspace's preview is off) is missing with its words, and the row is optional: no
generate start is refused for it (PR-1 removes FX-14's refusal). Any other refusal is unknown. Fakes raise errors shaped
like the registry's; the code is read, never the message."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_live_ask as live_ask
from backend.services.genie_one_eval_grants import EvalSettings, ProbeContext
from backend.tests._g1e_fakes import g1e  # noqa: F401 - the rig's fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture

SETTINGS = EvalSettings(enabled=True, group="", catalog="syn_catalog", schema="syn_schema", job_id=None, warehouse_id=None)


class Refused(Exception):
    def __init__(self, error_code=None, message="synthetic refusal"):
        super().__init__(message)
        if error_code is not None:
            self.error_code = error_code


def _service(monkeypatch, exc: BaseException | None):
    """MlflowClient.search_prompt_versions raises ``exc`` (or answers, when None); the app's binding is a no-op."""
    import mlflow

    class Client:
        def search_prompt_versions(self, name, max_results=None, page_token=None):
            assert name == "syn_catalog.syn_schema.context_sufficiency" and max_results == 1  # one cheap read
            if exc is not None:
                raise exc
            return []

    monkeypatch.setattr(mlflow, "MlflowClient", Client)
    monkeypatch.setattr(live_ask, "_app_mlflow", lambda settings=None: None)


def test_feature_disabled_is_not_configured_with_its_reason(monkeypatch):
    """api 1.191: the preview off is optional and blocks nothing, so
    it reads not_configured ('Not turned on (optional)' on Setup), never missing, which reads as a problem."""
    _service(monkeypatch, Refused("FEATURE_DISABLED", "Prompt registry is not enabled for organization 1"))
    assert grants.prompt_service_check(SETTINGS) == (grants.NOT_CONFIGURED, grants.PROMPT_REGISTRY_FEATURE_DISABLED)


def test_the_message_never_decides_the_code(monkeypatch):
    _service(monkeypatch, Refused(None, "FEATURE_DISABLED: Prompt registry is not enabled"))
    assert grants.prompt_service_check(SETTINGS) == (grants.UNKNOWN, None)


def test_any_other_refusal_is_unknown_never_missing(monkeypatch):
    _service(monkeypatch, Refused("PERMISSION_DENIED"))
    assert grants.prompt_service_check(SETTINGS) == (grants.UNKNOWN, None)
    _service(monkeypatch, OSError("connection reset"))
    assert grants.prompt_service_check(SETTINGS) == (grants.UNKNOWN, None)


def test_the_service_answering_is_ok_and_so_is_an_absent_prompt(monkeypatch):
    _service(monkeypatch, None)
    assert grants.prompt_service_check(SETTINGS) == (grants.OK, None)
    _service(monkeypatch, Refused("RESOURCE_DOES_NOT_EXIST"))
    assert grants.prompt_service_check(SETTINGS) == (grants.OK, None)


def test_no_engine_schema_is_unknown_and_nothing_is_called(monkeypatch):
    _service(monkeypatch, Refused("FEATURE_DISABLED"))
    bare = EvalSettings(enabled=True, group="", catalog=None, schema=None, job_id=None, warehouse_id=None)
    assert grants.prompt_service_check(bare) == (grants.UNKNOWN, None)


def _probe(monkeypatch, privileges: str, exc: BaseException | None):
    monkeypatch.setattr(grants, "_probe_schema_privileges", lambda wanted: (lambda ctx: privileges))
    _service(monkeypatch, exc)
    ctx = ProbeContext(settings=SETTINGS, ws=None, app_id="app-sp")
    return grants._probe_prompt_registry(ctx)


def test_the_row_is_not_configured_with_its_reason_when_the_privileges_are_held_and_the_preview_is_off(monkeypatch):
    result = _probe(monkeypatch, grants.OK, Refused("FEATURE_DISABLED"))
    assert result.status == grants.NOT_CONFIGURED and result.reason == grants.PROMPT_REGISTRY_FEATURE_DISABLED


def test_the_checklist_row_for_the_preview_off_reads_not_turned_on_with_the_pr1_words(monkeypatch):
    """Through the checklist: not_configured, the PR-1 words in place of a GRANT, and still never required."""
    monkeypatch.setattr(grants, "get_service_principal_client", lambda: SimpleNamespace())
    monkeypatch.setattr(grants, "app_sp_application_id", lambda ws: "app-sp")
    monkeypatch.setattr(grants, "m2_installed", lambda ctx: True)
    [spec] = [s for s in grants.GRANTS if s.id == grants.PROMPT_REGISTRY_ROW]
    import dataclasses

    off = dataclasses.replace(spec, probe=lambda ctx: grants.Recorded(
        grants.NOT_CONFIGURED, reason=grants.PROMPT_REGISTRY_FEATURE_DISABLED))
    monkeypatch.setattr(grants, "GRANTS", (off,))
    monkeypatch.setattr(grants, "shown_specs", lambda settings, installed: [off])
    [row] = grants.probe_with_install_state(SETTINGS)[0]
    assert (row.status, row.reason, row.required) == ("not_configured", grants.PROMPT_REGISTRY_FEATURE_DISABLED, False)
    assert row.grant_sql == grants.PROMPT_REGISTRY_OFF_WORDS


def test_the_row_is_ok_when_the_privileges_and_the_service_are(monkeypatch):
    assert _probe(monkeypatch, grants.OK, None).status == grants.OK


def test_missing_privileges_stay_the_privileges_answer_without_a_service_call(monkeypatch):
    assert _probe(monkeypatch, grants.MISSING, Refused("FEATURE_DISABLED")) == grants.MISSING


def test_a_service_refusal_other_than_the_preview_is_unknown_for_the_row(monkeypatch):
    with pytest.raises(grants.Undecided):
        _probe(monkeypatch, grants.OK, Refused("PERMISSION_DENIED"))


def test_the_words_say_the_row_is_optional_and_where_the_prompts_run_from():
    # The Setup row's words for the preview being off
    assert grants.PROMPT_REGISTRY_OFF_WORDS == (
        "Prompt Registry: off (optional). Prompts run from the app's pinned versions; turn the preview on to see them in "
        "MLflow.")


def test_the_row_is_optional_and_never_a_required_grant():
    (row,) = [spec for spec in grants.GRANTS if spec.id == grants.PROMPT_REGISTRY_ROW]
    assert row.required is False
    assert "seeing the app's prompts in MLflow" in row.needed_for


def test_the_refusal_helper_is_gone():
    # Nothing refuses a start for the registry; FX-14's helper is removed with its refusal
    assert not hasattr(grants, "prompt_registry_refusal")


def test_a_generate_start_with_the_preview_off_is_not_refused_for_it(rig, monkeypatch):  # noqa: F811
    rig.saved_plan()
    off = SimpleNamespace(id=grants.PROMPT_REGISTRY_ROW, status=grants.MISSING, reason=grants.PROMPT_REGISTRY_FEATURE_DISABLED)
    monkeypatch.setattr(grants, "check_grants", lambda settings, **kw: [off])
    response = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert grants.PROMPT_REGISTRY_OFF_WORDS not in response.text  # never the refusal's words
    assert response.status_code != 409 or response.json().get("detail") != grants.PROMPT_REGISTRY_OFF_WORDS


def test_with_the_preview_on_the_generate_start_is_not_refused_for_it(rig, monkeypatch):  # noqa: F811
    rig.saved_plan()
    on = SimpleNamespace(id=grants.PROMPT_REGISTRY_ROW, status=grants.OK, reason=None)
    monkeypatch.setattr(grants, "check_grants", lambda settings, **kw: [on])
    response = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert response.status_code != 409 or response.json().get("detail") != grants.PROMPT_REGISTRY_OFF_WORDS
