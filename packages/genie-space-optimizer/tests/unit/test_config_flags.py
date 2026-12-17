"""Active model-endpoint configuration tests."""
from __future__ import annotations


def test_llm_endpoint_default_is_the_workbench_default(monkeypatch):
    """With nothing set, GSO calls the workbench's one default model (backend llm_utils.DEFAULT_LLM_MODEL)."""
    monkeypatch.delenv("LLM_MODEL", raising=False)
    monkeypatch.delenv("GSO_LLM_ENDPOINT", raising=False)
    from backend.services.llm_utils import DEFAULT_LLM_MODEL
    from genie_space_optimizer.common.config import get_llm_endpoint

    assert get_llm_endpoint() == DEFAULT_LLM_MODEL


def test_llm_endpoint_uses_app_model(monkeypatch):
    monkeypatch.delenv("GSO_LLM_ENDPOINT", raising=False)
    monkeypatch.setenv("LLM_MODEL", "custom-model")
    from genie_space_optimizer.common.config import get_llm_endpoint

    assert get_llm_endpoint() == "custom-model"


def test_llm_endpoint_gso_override_wins(monkeypatch):
    monkeypatch.setenv("LLM_MODEL", "app-model")
    monkeypatch.setenv("GSO_LLM_ENDPOINT", "gso-override")
    from genie_space_optimizer.common.config import get_llm_endpoint

    assert get_llm_endpoint() == "gso-override"
