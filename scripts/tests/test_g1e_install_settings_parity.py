"""ADR-056/057 and ADR-118: both install paths carry the writer-model setting and print the same grant text.

- The writer and judge model is `GENIE_G1E_LLM_ENDPOINT` on the terminal path (deploy-config.sh, read by deploy.sh)
  and the `g1e_llm_endpoint` widget on the notebook path. Both fill app.yaml's `G1E_LLM_ENDPOINT` from
  `scripts/deploy_lib/install.py`'s `g1e_replacements`, so the placeholder has one name on both paths.
- The optional BROWSE and READ METADATA lines the installer prints are the grant rows' own SQL from
  `backend/services/genie_one_eval_grants.py` (GRANTS), not a second copy. The printed list has its own heading.
"""

from __future__ import annotations

import sys
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from backend.services.genie_one_eval_grants import GRANTS  # noqa: E402
from scripts.deploy_lib import config  # noqa: E402
from scripts.deploy_lib.config import InstallConfig  # noqa: E402
from scripts.deploy_lib.install import g1e_replacements  # noqa: E402
from scripts.deploy_lib.uc import (  # noqa: E402
    OPTIONAL_SCOPE_CATALOG_GRANT_IDS,
    genie_one_eval_m2_person_sql,
)

SETTING = "G1E_LLM_ENDPOINT"
PLACEHOLDER = "__G1E_LLM_ENDPOINT__"
APP_SP = "11111111-2222-3333-4444-555555555555"


def _text(*parts: str) -> str:
    return REPO.joinpath(*parts).read_text()


def _grant(grant_id: str):
    return next(row for row in GRANTS if row.id == grant_id)


def test_terminal_path_reads_the_setting_and_renders_it() -> None:
    assert "GENIE_G1E_LLM_ENDPOINT" in _text("scripts", "deploy-config.sh")
    assert "g1e-llm-endpoint" in _text("scripts", "deploy-config.sh")
    assert f'"{SETTING}=$G1E_LLM_ENDPOINT"' in _text("scripts", "deploy.sh")


def test_notebook_path_has_the_widget_and_renders_it() -> None:
    notebook = _text("notebooks", "install.py")
    assert 'dbutils.widgets.text("g1e_llm_endpoint", "")' in notebook
    assert 'g1e_llm_endpoint=dbutils.widgets.get("g1e_llm_endpoint").strip()' in notebook
    assert SETTING in g1e_replacements(InstallConfig(app_name="a", catalog="c", warehouse_id="w").normalized())


def test_setting_names_match_the_widget_and_the_terminal_variable() -> None:
    assert "GENIE_G1E_LLM_ENDPOINT" in config.G1E_LLM_ENDPOINT_SETTING
    assert "g1e_llm_endpoint" in config.G1E_LLM_ENDPOINT_SETTING


def test_app_yaml_value_is_empty_or_the_placeholder_both_installers_fill() -> None:
    env = {e["name"]: e.get("value") for e in yaml.safe_load(_text("app.yaml"))["env"]}
    value = env[SETTING]
    assert value in ("", PLACEHOLDER), f"app.yaml {SETTING} is {value!r}"
    if value == PLACEHOLDER:
        # The placeholder must have a replacement on both paths: the notebook and terminal share g1e_replacements.
        key = PLACEHOLDER.strip("_")
        assert key in g1e_replacements(InstallConfig(app_name="a", catalog="c", warehouse_id="w").normalized())


def test_printed_optional_grants_are_the_grant_rows_own_sql() -> None:
    printed = genie_one_eval_m2_person_sql(APP_SP)
    for grant_id in OPTIONAL_SCOPE_CATALOG_GRANT_IDS:
        expected = _grant(grant_id).grant_sql(None, APP_SP)
        assert expected in printed, grant_id
    assert set(OPTIONAL_SCOPE_CATALOG_GRANT_IDS) == {
        "app_sp.scope_catalog.browse",
        "app_sp.effective_permissions.read_metadata",
    }


def test_every_terminal_setting_is_listed_in_the_template_and_kept_by_install_sh() -> None:
    """Gap 4: each Genie One Eval setting in config.G1E_TERMINAL_SETTINGS has a commented line in
    .env.deploy.template, and install.sh keeps its lines with a prefix that covers the setting."""
    template = _text(".env.deploy.template")
    install = _text("scripts", "install.sh")
    prefixes = ("GENIE_ONE_EVAL_", "GENIE_G1E_")
    assert f"grep -E '^({'|'.join(prefixes)})'" in install
    for name in config.G1E_TERMINAL_SETTINGS:
        assert f"# {name}=" in template, f"{name} is not in .env.deploy.template"
        assert name.startswith(prefixes), name
