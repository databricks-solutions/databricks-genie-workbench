"""Generate the curated workspace source folder used by notebook installs."""

from __future__ import annotations

import base64
import errno
from pathlib import Path
import re
import shutil
from typing import Iterable

from .config import InstallConfig


EXCLUDE_NAMES = {
    ".DS_Store",
    ".databricks",
    ".env",
    ".env.deploy",
    ".env.deploy.template",
    ".git",
    ".gitignore",
    ".gitleaksignore",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    ".vscode",
    "CLAUDE.md",
    "CODEOWNERS.txt",
    "LICENSE.md",
    "NOTICE.md",
    "README.md",
    "SECURITY.md",
    "__pycache__",
    "databricks.yml",
    "deploy-config.sh",
    "deploy.sh",
    "mlflow.db",
    "node_modules",
    "requirements.txt",
    "venv",
}

EXCLUDE_DIRS = {
    ".build",
    ".cursor",
    ".databricks",
    ".git",
    ".idea",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    ".vscode",
    "__pycache__",
    "mlruns",
    "node_modules",
    "notebooks",
    "output",
    "scratch",
    "scripts",
    "sql",
    "tests",
    "TODO",
    "venv",
}

EXCLUDE_SUFFIXES = {".pyc", ".pyo"}

# Any Databricks-internal package registry: the ``<name>-proxy`` hosts under
# databricks.com (PyPI, PyTorch, NVIDIA, npm, Maven, on any environment
# subdomain) and JFrog. Matched by shape rather than a fixed host list because
# the proxy hosts already moved once (``.dev`` -> ``.cloud``), and a lockfile
# resolved through any of them is unreachable from the Databricks Apps platform
# and from external users. ``scripts/preflight.sh`` carries the same pattern;
# ``test_deploy_lib.py`` keeps the two identical.
PRIVATE_REGISTRY_URL_PATTERN = r"[a-z0-9-]+-proxy\.[a-z0-9.-]*databricks\.com|jfrog\.io"
_PRIVATE_REGISTRY_URL_RE = re.compile(PRIVATE_REGISTRY_URL_PATTERN, re.IGNORECASE)


def contains_private_registry_url(text: str) -> bool:
    """True when ``text`` references an internal registry proxy or JFrog."""
    return _PRIVATE_REGISTRY_URL_RE.search(text) is not None

PYTHON_DEPENDENCY_FILENAMES = {
    "pyproject.toml",
    "uv.lock",
    "uv.toml",
}


def default_source_path(deployer_user: str, app_name: str) -> str:
    return f"/Workspace/Users/{deployer_user}/.genie-workbench-deploy/{app_name}/app"


def default_gso_path(deployer_user: str, app_name: str) -> str:
    return f"/Workspace/Users/{deployer_user}/.genie-workbench-deploy/{app_name}/gso"


def default_g1e_path(deployer_user: str, app_name: str) -> str:
    return f"/Workspace/Users/{deployer_user}/.genie-workbench-deploy/{app_name}/g1e"


def source_path_for(cfg: InstallConfig, deployer_user: str) -> str:
    """Workspace folder the app source is generated into."""
    return cfg.deploy_workspace_path or default_source_path(deployer_user, cfg.app_name)


def read_workspace_text(w, workspace_path: str) -> str | None:
    """A workspace file's text, or None when it is missing or unreadable."""
    try:
        data = w.workspace.download(workspace_api_path(workspace_path)).read()
    except Exception:  # noqa: BLE001 - callers treat unreadable as missing
        return None
    if isinstance(data, bytes):
        return data.decode("utf-8", errors="replace")
    return str(data)


def should_copy(path: Path, repo_root: Path) -> bool:
    rel = path.relative_to(repo_root).as_posix()
    parts = rel.split("/")
    name = path.name

    if rel == "backend/references/schema.md":
        return True
    # The contracts are read by the tests only; nothing at runtime reads them.
    if parts[0] == "contracts":
        return False
    if name == ".env" or name.startswith(".env."):
        return False
    if name in EXCLUDE_NAMES:
        return False
    if path.suffix in EXCLUDE_SUFFIXES:
        return False
    if path.suffix == ".md":
        return False
    if any(part in EXCLUDE_DIRS for part in parts):
        return False
    if rel.startswith("frontend/node_modules/"):
        return False
    if rel.startswith("packages/genie-space-optimizer/node_modules/"):
        return False
    if rel.startswith("packages/genie-space-optimizer/tests/"):
        return False
    if rel.startswith("packages/genie-space-optimizer/.build/"):
        return False
    # Genie One Eval: the app installs the package from source
    # (requirements.txt `-e ./packages/genie-one-eval`), so src/ and
    # pyproject.toml ship; tests and their recorded fixtures never do.
    if rel.startswith("packages/genie-one-eval/tests/"):
        return False
    if rel.startswith("packages/genie-one-eval/.build/"):
        return False
    return True


def iter_runtime_files(repo_root: Path) -> Iterable[Path]:
    for path in repo_root.rglob("*"):
        try:
            is_file = path.is_file()
        except OSError as exc:
            if exc.errno not in (errno.ENOTSUP, errno.EPERM):
                raise
            continue
        if is_file and should_copy(path, repo_root):
            yield path


def validate_python_dependency_sources(repo_root: Path) -> None:
    """Reject deployable dependency metadata tied to private registries."""
    offenders: list[str] = []
    for path in iter_runtime_files(repo_root):
        if path.name not in PYTHON_DEPENDENCY_FILENAMES:
            continue
        try:
            content = path.read_text(errors="ignore")
        except OSError as exc:
            if exc.errno not in (errno.ENOTSUP, errno.EPERM):
                raise
            continue
        if contains_private_registry_url(content):
            offenders.append(path.relative_to(repo_root).as_posix())

    if offenders:
        files = ", ".join(sorted(offenders))
        raise ValueError(
            "Deployable Python dependency files contain a private Databricks "
            f"registry URL: {files}. uv.lock must resolve against "
            "https://pypi.org/simple: the Apps platform and external users cannot "
            "reach internal registry proxies. A user-level proxy index (e.g. "
            "~/.config/uv/uv.toml) rewrites every source URL on `uv lock`; restore "
            "the committed files with `git checkout -- <file>` before installing."
        )


def _can_use_local_path(path: str) -> bool:
    return False


def _api_do(w, method: str, path: str, body: dict | None = None) -> dict:
    return w.api_client.do(method=method, path=path, body=body)


def workspace_api_path(path: str) -> str:
    """Convert /Workspace paths to Workspace API object paths."""
    if path == "/Workspace":
        return "/"
    if path.startswith("/Workspace/"):
        return path[len("/Workspace") :]
    return path


def mkdirs(w, workspace_path: str) -> None:
    if _can_use_local_path(workspace_path):
        Path(workspace_path).mkdir(parents=True, exist_ok=True)
        return
    _api_do(w, "POST", "/api/2.0/workspace/mkdirs", {"path": workspace_api_path(workspace_path)})


def delete_workspace_path(w, workspace_path: str) -> None:
    if _can_use_local_path(workspace_path):
        shutil.rmtree(workspace_path, ignore_errors=True)
    try:
        _api_do(
            w,
            "POST",
            "/api/2.0/workspace/delete",
            {"path": workspace_api_path(workspace_path), "recursive": True},
        )
    except Exception:
        # Deleting a missing generated folder should be idempotent.
        pass


def write_workspace_file(w, workspace_path: str, content: bytes) -> None:
    if _can_use_local_path(workspace_path):
        dst = Path(workspace_path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(content)
        return

    if hasattr(w, "files"):
        from io import BytesIO

        try:
            parent = str(Path(workspace_path).parent)
            if parent:
                w.files.create_directory(parent)
            w.files.upload(workspace_path, BytesIO(content), overwrite=True)
            return
        except Exception:
            pass

    mkdirs(w, str(Path(workspace_path).parent))
    _api_do(
        w,
        "POST",
        "/api/2.0/workspace/import",
        {
            "path": workspace_api_path(workspace_path),
            "format": "AUTO",
            "overwrite": True,
            "content": base64.b64encode(content).decode("ascii"),
        },
    )


def upload_source_notebook(w, src_path: Path, workspace_path_without_ext: str) -> None:
    mkdirs(w, str(Path(workspace_path_without_ext).parent))
    _api_do(
        w,
        "POST",
        "/api/2.0/workspace/import",
        {
            "path": workspace_api_path(workspace_path_without_ext),
            "format": "SOURCE",
            "language": "PYTHON",
            "overwrite": True,
            "content": base64.b64encode(src_path.read_bytes()).decode("ascii"),
        },
    )


def prepare_workspace_source(w, cfg: InstallConfig, deployer_user: str) -> str:
    repo_root = Path(cfg.repo_root or "").resolve()
    source_path = source_path_for(cfg, deployer_user)

    validate_python_dependency_sources(repo_root)

    delete_workspace_path(w, source_path)
    mkdirs(w, source_path)

    for src in iter_runtime_files(repo_root):
        rel = src.relative_to(repo_root).as_posix()
        try:
            content = src.read_bytes()
        except OSError as exc:
            if exc.errno not in (errno.ENOTSUP, errno.EPERM):
                raise
            continue
        write_workspace_file(w, f"{source_path}/{rel}", content)

    return source_path
