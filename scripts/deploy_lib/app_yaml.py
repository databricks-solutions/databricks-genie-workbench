"""Render the app.yaml template used by Databricks Apps deployments."""

from __future__ import annotations

from pathlib import Path
from typing import Mapping

from .config import PLACEHOLDER_RE, render_app_yaml_text
from .workspace_source import write_workspace_file

__all__ = ["PLACEHOLDER_RE", "render_app_yaml", "render_text"]


def render_text(template: str, replacements: Mapping[str, str | None]) -> str:
    # The renderer both installers use: one pass, so an inserted value
    # is never scanned for placeholders again; each "__NAME__" value is quoted for
    # YAML; a template placeholder that no replacement names is refused. The
    # terminal path calls the same function through config.py's CLI.
    return render_app_yaml_text(template, dict(replacements))


def render_app_yaml(
    *,
    template_path: str | Path,
    output_workspace_path: str,
    replacements: Mapping[str, str | None],
    workspace_client,
) -> str:
    rendered = render_text(Path(template_path).read_text(encoding="utf-8"), replacements)
    write_workspace_file(workspace_client, output_workspace_path, rendered.encode("utf-8"))
    return rendered
