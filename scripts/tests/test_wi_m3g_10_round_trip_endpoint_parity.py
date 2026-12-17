"""Both install paths give the app the same round-trip model route, `G1E_ROUND_TRIP_ENDPOINT`.

The app sends this setting as the generate job's `round_trip_endpoint` (job_params 1.5). The route is
`databricks-gpt-6-1-sol`, a different family from the default phraser. `app.yaml` carries the setting's
placeholder, which the app reads as unset when no installer filled it, so no generated item qualifies.
Both installers fill it from one constant, `scripts/deploy_lib/config.py`'s `G1E_ROUND_TRIP_ENDPOINT`:
the notebook installer (`scripts/deploy_lib/install.py`) imports it, and the terminal installer
(`scripts/deploy.sh`) prints it with config.py's CLI.

If none of the four files names the setting, the case fails with RoundTripSettingAbsent; if some name
it and others don't, an assertion names the file that doesn't.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path
from unittest import mock

import yaml
from genie_one_eval.jobs.generate_entry import model_family

from backend.services import genie_one_eval_settings
from scripts.deploy_lib import config
from scripts.deploy_lib.config import (
    PLACEHOLDER_RE,
    InstallConfig,
    render_app_yaml_text,
)

REPO = Path(__file__).resolve().parents[2]
SETTING = "G1E_ROUND_TRIP_ENDPOINT"
ROUTE = "databricks-gpt-6-1-sol"


class RoundTripSettingAbsent(Exception):
    """None of the four install files names the setting: the described change isn't applied."""


def _text(*parts: str) -> str:
    return REPO.joinpath(*parts).read_text()


def _env(app_yaml: str) -> dict[str, str | None]:
    return {e["name"]: e.get("value") for e in yaml.safe_load(app_yaml)["env"]}


def _present_anywhere() -> bool:
    return any((
        SETTING in _env(_text("app.yaml")),
        SETTING in _text("scripts", "deploy.sh"),
        SETTING in _text("scripts", "deploy_lib", "install.py"),
        hasattr(config, SETTING),
    ))


def _rendered(value: str) -> str | None:
    """The setting in app.yaml as an installer renders it with this value (every other placeholder filled)."""
    template = _text("app.yaml")
    others = {m.group(1): "x" for m in PLACEHOLDER_RE.finditer(template)}
    return _env(render_app_yaml_text(template, {**others, SETTING: value})).get(SETTING)


def _assert_rendered_the_same_way() -> None:
    # 1. One constant route of a different family from the installers' default phraser.
    route = getattr(config, SETTING, None)
    assert route == ROUTE, f"config.py: {SETTING} is {route!r}"
    phraser = InstallConfig(app_name="a", catalog="c", warehouse_id="w").normalized().llm_model
    assert model_family(route) is not None and model_family(phraser) is not None, (route, phraser)
    assert model_family(route) != model_family(phraser), f"{route} and {phraser} are one family"

    # 2. app.yaml carries the placeholder both installers fill, and the app reads it unfilled as unset.
    placeholder = f"__{SETTING}__"
    assert _env(_text("app.yaml")).get(SETTING) == placeholder, f"app.yaml: no {SETTING} placeholder"
    with mock.patch.dict(os.environ, {SETTING: placeholder}):
        assert genie_one_eval_settings._setting(SETTING) is None

    # 3. The terminal installer: config.py's CLI prints the constant; deploy.sh stops without it and renders it.
    cli = subprocess.run([sys.executable, str(REPO / "scripts" / "deploy_lib" / "config.py"), "g1e-round-trip-endpoint"],
                         capture_output=True, text=True, timeout=60, check=False)
    assert (cli.returncode, cli.stdout.strip()) == (0, route), cli.stderr
    deploy_sh = _text("scripts", "deploy.sh")
    resolve = re.search(rf'\nif ! {SETTING}=\$\(_g1e_config g1e-round-trip-endpoint\)[^\n]*; then\n(.*?)\nfi\n',
                        deploy_sh, re.DOTALL)
    assert resolve and re.search(r"^\s*exit 1$", resolve.group(1), re.MULTILINE), f"deploy.sh doesn't stop without {SETTING}"
    values = re.search(r"\n_APP_YAML_VALUES=\(\n(.*?)\n\)\n", deploy_sh, re.DOTALL)
    assert values and f'"{SETTING}=${SETTING}"' in values.group(1).split(), f"deploy.sh doesn't render {SETTING}"
    assert resolve.start() < values.start(), f"deploy.sh renders {SETTING} before resolving it"

    # 4. The notebook installer imports the same constant and renders it.
    install_py = _text("scripts", "deploy_lib", "install.py")
    imports = re.search(r"\nfrom \.config import \((.*?)\)", install_py, re.DOTALL)
    assert imports and SETTING in imports.group(1).replace(",", " ").split(), f"install.py doesn't import {SETTING}"
    assert f'"{SETTING}": {SETTING},' in install_py, f"install.py doesn't render {SETTING}"

    # 5. Both paths render the same value.
    assert _rendered(cli.stdout.strip()) == _rendered(route) == ROUTE


def test_wi_m3g_10_round_trip_endpoint_rendered_the_same_way_by_both_installers():
    if not _present_anywhere():
        raise RoundTripSettingAbsent(SETTING)
    _assert_rendered_the_same_way()
