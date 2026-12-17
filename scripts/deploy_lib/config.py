"""Configuration models for the notebook installer."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import importlib
import json
from pathlib import Path
import re
import sys
from typing import Any, Literal
import unicodedata


def engine_app_settings():
    """TS-1 (uc 1.74): the engine's genie_one_eval.app_settings, the one home of the trace table setting's rule and of
    the filtered view's template, shared by the installer and the app. Standard library only. The notebook installer
    puts the repo root on its path but installs no engine, so the engine's source directory is added when it isn't
    importable yet."""
    try:
        return importlib.import_module("genie_one_eval.app_settings")
    except ModuleNotFoundError:
        src = Path(__file__).resolve().parents[2] / "packages" / "genie-one-eval" / "src"
        if str(src) not in sys.path:
            sys.path.insert(0, str(src))
        return importlib.import_module("genie_one_eval.app_settings")


LakebaseMode = Literal["create", "existing", "skip"]
LLM_ROUTES = ("gateway", "classic")
RELEASE_CHECK_CHOICES = ("auto", "yes", "no")

APP_NAME_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
APP_NAME_ERROR = (
    "app_name must be lowercase letters, numbers, and hyphens, "
    "1-63 chars, and cannot start or end with a hyphen"
)
GSO_JOB_BASENAME = "gso-optimization-job"
G1E_JOB_BASENAME = "genie-one-eval-runner"
# app.yaml sets G1E_SCHEMA to this and neither installer patches it, so the
# installers provision only this schema (validate rejects anything else).
G1E_SCHEMA = "genie_one_eval"
# The one Genie One Eval setup label both installers print and show in grant_permissions.py
# headers and the notebook path's warning.
G1E_SETUP_LABEL = "Genie One Eval (ADR-118: the asking group asks, the app grades)"
# The round-trip model route (different family from the phraser's).

# Both installers render this one value into app.yaml's G1E_ROUND_TRIP_ENDPOINT; deployed without an installer,
# the placeholder reads as unset and no generated item qualifies.
G1E_ROUND_TRIP_ENDPOINT = "databricks-gpt-6-1-sol"
# The default asking group the installer creates when it's missing, the name of the filtered
# trace view it creates over the trace table, and the settings' names for messages.
G1E_DEFAULT_ASK_GROUP_DEFAULT = "Genie One Eval tester"
G1E_TRACE_VIEW = engine_app_settings().TRACE_VIEW  # The view's name has one home
G1E_DEFAULT_ASK_GROUP_SETTING = "GENIE_G1E_DEFAULT_ASK_GROUP (widget g1e_default_ask_group)"
G1E_ACCOUNT_ID_SETTING = "GENIE_G1E_ACCOUNT_ID (widget g1e_account_id)"
# The writer and judge model (G1E_LLM_ENDPOINT). Empty keeps the app on LLM_MODEL.
G1E_LLM_ENDPOINT_SETTING = "GENIE_G1E_LLM_ENDPOINT (widget g1e_llm_endpoint)"
G1E_TRACE_TABLE_SETTING = "GENIE_G1E_TRACE_TABLE (widget g1e_trace_table)"
# A Databricks account ID is a UUID; the rule-set names are built from it, so nothing else is accepted.
G1E_ACCOUNT_ID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
# One part of a three-part Unity Catalog name, without quotes or dots.
G1E_TRACE_PART_RE = re.compile(r"^[A-Za-z0-9_-]{1,255}$")

# Genie One Eval's install-time settings. One set of rules for both
# paths: the notebook installer applies them through InstallConfig, the
# terminal path through this module's CLI (deploy-config.sh, deploy.sh).
# Gap 4: the Genie One Eval settings a terminal admin keeps in .env.deploy. install.sh keeps their lines
# when it rewrites the file, and .env.deploy.template lists each one as a commented line. The parity test pins both.
G1E_TERMINAL_SETTINGS = (
    "GENIE_ONE_EVAL_ENABLED",
    "GENIE_ONE_EVAL_GROUP",
    "GENIE_G1E_EXPERIMENT_FOLDER",
    "GENIE_G1E_DEFAULT_ASK_GROUP",
    "GENIE_G1E_ACCOUNT_ID",
    "GENIE_G1E_TRACE_TABLE",
    "GENIE_G1E_LLM_ENDPOINT",
)
G1E_ENABLED_SETTING = "GENIE_ONE_EVAL_ENABLED (widget genie_one_eval_enabled)"
G1E_GROUP_SETTING = "GENIE_ONE_EVAL_GROUP (widget genie_one_eval_group)"
# Trimmed from both ends: the shell's whitespace and no more, so a control
# character at either end is refused, not stripped.
_G1E_TRIM = " \t\n\r\v\f"
G1E_KEEP_ON_TERMINAL = "set GENIE_ONE_EVAL_ENABLED=true in .env.deploy (or the environment)"
G1E_KEEP_ON_NOTEBOOK = "set the genie_one_eval_enabled widget to true"


def parse_g1e_enabled(value: object) -> bool:
    """The Genie One Eval flag: True or False, or a string that is "true" or
    "false" once trimmed and lower-cased. Unset or empty is true: Genie One Eval is
    on unless an install turns it off. Anything else raises ValueError naming the
    setting and the value."""
    if isinstance(value, bool):
        return value
    text = "" if value is None else str(value)
    flag = text.strip(_G1E_TRIM).lower()
    if flag in ("", "true"):
        return True
    if flag == "false":
        return False
    raise ValueError(f"{G1E_ENABLED_SETTING} must be 'true' or 'false' (got {text!r})")


def canonical_g1e_group(value: object) -> str:
    """The Genie One Eval access group, trimmed, otherwise exactly as typed.
    Both installers render app.yaml with substitute_placeholders, which quotes
    the value for YAML, so only two things are refused: control characters, which
    no group name holds and a terminal can't show, and placeholder-shaped text,
    which the leftover-placeholder check would trip on after provisioning. Raises
    ValueError naming the setting and what it refuses."""
    text = "" if value is None else str(value)
    group = text.strip(_G1E_TRIM)
    refused = sorted({c for c in group if unicodedata.category(c) == "Cc"})
    if refused:
        raise ValueError(
            f"{G1E_GROUP_SETTING} can't contain control characters "
            f"({', '.join(repr(c) for c in refused)}) (got {text!r})"
        )
    if PLACEHOLDER_RE.search(group):
        raise ValueError(
            f"{G1E_GROUP_SETTING} can't contain placeholder-shaped text such as __NAME__ (got {text!r})"
        )
    return group


def deployed_g1e_enabled(app_yaml_text: str) -> bool | None:
    """Whether a deployed app.yaml turns Genie One Eval on, read as the app reads
    it (on only for "true", trimmed, any case). None when the text isn't an
    app.yaml with the setting."""
    import yaml

    try:
        env = yaml.safe_load(app_yaml_text)["env"]
        values = {e["name"]: e.get("value") for e in env if isinstance(e, dict) and "name" in e}
    except Exception:  # noqa: BLE001 - unreadable means "say nothing"
        return None
    if "GENIE_ONE_EVAL_ENABLED" not in values:
        return None
    value = values["GENIE_ONE_EVAL_ENABLED"]
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() == "true"


def g1e_redeploy_warning(deployed_app_yaml: str | None, new_enabled: bool, keep_on: str) -> str | None:
    """The one warning an installer prints when this deploy switches Genie One
    Eval off on an app that has it on; None otherwise, and when the deployed
    app.yaml couldn't be read."""
    if new_enabled is True or deployed_app_yaml is None:
        return None
    if deployed_g1e_enabled(deployed_app_yaml) is not True:
        return None
    return (
        'WARNING: GENIE_ONE_EVAL_ENABLED is "true" in the deployed app.yaml, and this deploy '
        'sets it to "false": Genie One Eval will be switched off. '
        f"To keep it on, {keep_on} and deploy again."
    )


G1E_UPDATE_KEEPS_OFF = (
    "Genie One Eval stays off on --update: this app was installed before it, and --update doesn't run its setup "
    "steps. Run a full install (./scripts/deploy.sh) to set it up and turn it on."
)


def g1e_update_enabled(setting: object, deployed_app_yaml: str | None) -> tuple[bool, str | None]:
    """The flag a --update deploys, and the note to print. A setting that is given wins. Unset, the deployed app's
    value is kept, and an app whose app.yaml has no Genie One Eval setting (installed before it) stays off, since
    --update runs none of the full install's setup steps. A deployed app.yaml that couldn't be read keeps the default."""
    if str(setting or "").strip(_G1E_TRIM):
        return parse_g1e_enabled(setting), None
    if deployed_app_yaml is None:
        return parse_g1e_enabled(""), None
    deployed = deployed_g1e_enabled(deployed_app_yaml)
    if deployed is None:
        return False, G1E_UPDATE_KEEPS_OFF
    return deployed, None


def default_gso_job_name(app_name: str) -> str:
    app_name = (app_name or "").strip()
    if not app_name:
        return GSO_JOB_BASENAME
    return f"{app_name}-{GSO_JOB_BASENAME}"


def default_g1e_job_name(app_name: str) -> str:
    app_name = (app_name or "").strip()
    if not app_name:
        return G1E_JOB_BASENAME
    return f"{app_name}-{G1E_JOB_BASENAME}"


# What a Genie One Eval experiment folder may contain: letters, digits, ".",
# "_", "-", "/", a space, and "@" and "+" (a user's home folder is their email
# address). Anything else is refused before anything is provisioned, so no
# value can be shell, sed or YAML syntax on either install path.
G1E_FOLDER_CHARS_RE = re.compile(r"^[A-Za-z0-9._@+ /-]+$")
# An app.yaml placeholder. A value shaped like one could be expanded again, or
# trip the leftover-placeholder check after provisioning, so both
# validators refuse it.
PLACEHOLDER_RE = re.compile(r"__([A-Z0-9_]+)__")


def _refuse_placeholder_shape(name: str, value: str) -> None:
    if PLACEHOLDER_RE.search(value):
        raise ValueError(f"{name} must not contain an app.yaml placeholder such as __NAME__ (got {value!r})")


# A placeholder that is a whole double-quoted YAML value ("__NAME__"), or a
# bare one. Every placeholder in app.yaml is the first kind.
_QUOTED_OR_BARE_PLACEHOLDER_RE = re.compile(r'"__([A-Z0-9_]+)__"|__([A-Z0-9_]+)__')


def substitute_placeholders(text: str, replacements: dict[str, str | None]) -> str:
    """Replace each __NAME__ in `text` whose NAME is in `replacements`, in one
    pass: an inserted value is never scanned again. A placeholder
    that is a whole double-quoted value is written as a YAML double-quoted
    string of the value (JSON's escaping, which YAML accepts), so a value with
    `"`, `\\`, `|`, `&`, `$` or `/` renders exactly as given. Both installers
    render app.yaml with this: the notebook path through
    render_app_yaml_text, the terminal path through this module's CLI. Other
    placeholders are left as they are."""
    def _one(match: re.Match[str]) -> str:
        quoted, bare = match.group(1), match.group(2)
        name = quoted or bare
        if name not in replacements:
            return match.group(0)
        value = replacements[name] or ""
        return json.dumps(value, ensure_ascii=False) if quoted else value

    return _QUOTED_OR_BARE_PLACEHOLDER_RE.sub(_one, text)


def render_app_yaml_text(template: str, replacements: dict[str, str | None]) -> str:
    """The rendered app.yaml: every placeholder of the template replaced in one
    pass by substitute_placeholders. Raises ValueError naming any placeholder of
    the template that no replacement names, so a half-configured app.yaml is
    never written."""
    unresolved = sorted(
        m.group(0) for m in PLACEHOLDER_RE.finditer(template) if m.group(1) not in replacements
    )
    if unresolved:
        raise ValueError(f"Unresolved app.yaml placeholders: {', '.join(sorted(set(unresolved)))}")
    return substitute_placeholders(template, replacements)


def canonical_g1e_llm_endpoint(value: object) -> str:
    """The writer and judge model's serving endpoint name, trimmed ("" means the app's LLM_MODEL), or ValueError.
    Refused: control characters, quotes or backslashes (the value is written into app.yaml), and placeholder-shaped text."""
    text = "" if value is None else str(value)
    name = text.strip(_G1E_TRIM)
    refused = sorted({c for c in name if unicodedata.category(c) == "Cc"})
    if refused:
        raise ValueError(
            f"{G1E_LLM_ENDPOINT_SETTING} can't contain control characters "
            f"({', '.join(repr(c) for c in refused)}) (got {text!r})"
        )
    if '"' in name or "\\" in name:
        raise ValueError(f"{G1E_LLM_ENDPOINT_SETTING} can't contain a quote or a backslash (got {text!r})")
    _refuse_placeholder_shape(G1E_LLM_ENDPOINT_SETTING, name)
    return name


def canonical_default_ask_group(value: object) -> str:
    """The default asking group's display name, trimmed ("" means none), or ValueError. Refused: control
    characters, placeholder-shaped text, and quotes or backslashes (the rule-set and SCIM filters are built from it)."""
    text = "" if value is None else str(value)
    name = text.strip(_G1E_TRIM)
    refused = sorted({c for c in name if unicodedata.category(c) == "Cc"})
    if refused:
        raise ValueError(
            f"{G1E_DEFAULT_ASK_GROUP_SETTING} can't contain control characters "
            f"({', '.join(repr(c) for c in refused)}) (got {text!r})"
        )
    if '"' in name or "\\" in name:
        raise ValueError(f"{G1E_DEFAULT_ASK_GROUP_SETTING} can't contain a quote or a backslash (got {text!r})")
    _refuse_placeholder_shape(G1E_DEFAULT_ASK_GROUP_SETTING, name)
    return name


def canonical_g1e_account_id(value: object) -> str:
    """The account ID (a UUID), trimmed ("" when unset), or ValueError. Empty fails closed in the app: no Act-as read."""
    text = "" if value is None else str(value)
    account = text.strip(_G1E_TRIM)
    if account and not G1E_ACCOUNT_ID_RE.match(account):
        raise ValueError(f"{G1E_ACCOUNT_ID_SETTING} must be the account's ID, a UUID (got {text!r})")
    return account


def canonical_g1e_trace_table(value: object) -> str:
    """The unified trace table's three-part name (catalog.schema.table), trimmed ("" means off), or ValueError.
    It may name the table or a view over it."""
    text = "" if value is None else str(value)
    trace = text.strip(_G1E_TRIM)
    if not trace:
        return ""
    parts = trace.split(".")
    if len(parts) != 3 or not all(G1E_TRACE_PART_RE.match(part) for part in parts):
        raise ValueError(
            f"{G1E_TRACE_TABLE_SETTING} must be a three-part Unity Catalog name, catalog.schema.table (got {text!r})"
        )
    return trace


def trace_view_name(catalog: str) -> str:
    """The filtered view the installer creates over the trace table, in the engine schema."""
    return f"{catalog}.{G1E_SCHEMA}.{G1E_TRACE_VIEW}"


def resolve_trace_app_value(setting: str, catalog: str, *, is_view: bool = False) -> str:
    """What app.yaml's G1E_TRACE_TABLE takes: "" when off; the setting as given when it names a view (a full install
    found one); otherwise the filtered view's name. --update can't detect the kind, so it takes the view's name."""
    trace = (setting or "").strip()
    if not trace:
        return ""
    if is_view:
        return trace
    return trace_view_name(catalog)


def canonical_g1e_experiment_folder(folder: str) -> str:
    """The one validated form of a Genie One Eval experiment folder ("" when
    unset: the default applies), or ValueError.

    Both install paths call this (the terminal path through this module's CLI),
    so they provision and render the same value. Only G1E_FOLDER_CHARS_RE's
    characters are allowed. Aliases are refused, not rewritten: no empty, "."
    or ".." segment, so /Users/x/../../Shared and /Workspace//Shared can't slip
    past the /Shared check (permissions.md §3).
    """
    folder = (folder or "").strip()
    if not folder:
        return ""
    if not G1E_FOLDER_CHARS_RE.match(folder):
        raise ValueError(
            "g1e_experiment_folder may contain only letters, digits, '.', '_', '-', '/', '@', '+' "
            f"and spaces (got {folder!r})"
        )
    _refuse_placeholder_shape("g1e_experiment_folder", folder)
    if not folder.startswith("/"):
        raise ValueError(f"g1e_experiment_folder must be an absolute workspace path (got {folder!r})")
    trimmed = folder.rstrip("/")
    segments = trimmed.split("/")[1:]
    if not segments or any(s in ("", ".", "..") for s in segments):
        raise ValueError(
            f"g1e_experiment_folder must be a canonical workspace path, with no empty, '.' or '..' "
            f"segment (got {folder!r})"
        )
    # One spelling for the API, the CLI and the app: the workspace object path,
    # without the /Workspace prefix the file system view adds. At most one
    # prefix: /Workspace/Workspace/... is ambiguous, and a helper that strips
    # another one would provision a different folder.
    if segments[0] == "Workspace":
        segments = segments[1:]
        if segments[:1] == ["Workspace"]:
            raise ValueError(f"g1e_experiment_folder has a repeated /Workspace prefix (got {folder!r})")
    # The /Shared rule on the final object path, the one that's provisioned.
    if not segments or segments[0] == "Shared":
        raise ValueError(f"g1e_experiment_folder must not be under /Shared (got {folder!r})")
    return "/" + "/".join(segments)


def g1e_experiment_folder_error(folder: str) -> str | None:
    """Why a Genie One Eval experiment folder is refused, or None."""
    try:
        canonical_g1e_experiment_folder(folder)
    except ValueError as exc:
        return str(exc)
    return None


def resolve_g1e_experiment_folder(folder: str, app_sp_client_id: str) -> str:
    """The folder both installers provision and render into app.yaml: the
    validated configured one, else /Users/<app-sp-application-id>/genie-one-eval
    (the job's run_as home)."""
    return canonical_g1e_experiment_folder(folder) or f"/Users/{app_sp_client_id}/genie-one-eval"


@dataclass(frozen=True)
class LakebaseInfo:
    project_name: str
    branch_resource: str
    database_resource: str | None
    endpoint_resource: str | None
    grants_applied: bool


@dataclass(frozen=True)
class GsoJobInfo:
    job_id: int
    job_name: str
    notebooks_path: str
    wheel_path: str
    run_as_bound: bool = True


@dataclass(frozen=True)
class G1eJobInfo:
    job_id: int
    job_name: str
    notebooks_path: str
    wheel_path: str
    run_as_bound: bool = True


@dataclass(frozen=True)
class InstallConfig:
    app_name: str
    catalog: str
    warehouse_id: str
    llm_model: str = "databricks-claude-opus-5-5"
    llm_route: str = "gateway"
    byok_enabled: bool = False
    mlflow_experiment_id: str | None = None
    lakebase_mode: LakebaseMode = "create"
    lakebase_instance: str | None = None
    gso_schema: str = "genie_space_optimizer"
    repo_root: str | None = None
    deploy_workspace_path: str | None = None
    grant_genie_spaces: bool = False
    update_only: bool = False
    gso_job_name: str = ""
    gso_wheel_path: str | None = None
    g1e_schema: str = G1E_SCHEMA
    g1e_job_name: str = ""
    g1e_wheel_path: str | None = None
    g1e_enabled: bool = True
    g1e_group: str = ""
    # Empty folder means the default under the app service principal's home.
    g1e_experiment_folder: str = ""
    # Empty string means none; the default is G1E_DEFAULT_ASK_GROUP_DEFAULT. The confirmation is
    # the notebook's widget; the terminal asks on the terminal. Both default to yes.
    g1e_default_ask_group: str = ""
    g1e_account_id: str = ""
    g1e_trace_table: str = ""
    g1e_llm_endpoint: str = ""
    g1e_confirm_default_ask_group: bool = True
    # The installing admin joins the default asking group on this second yes (also the default).
    g1e_confirm_ask_group_member: bool = True
    release_check: str = "auto"

    def normalized(self) -> "InstallConfig":
        app_name = self.app_name.strip()
        lakebase_instance = (self.lakebase_instance or "").strip() or None
        if self.lakebase_mode == "create" and not lakebase_instance:
            lakebase_instance = f"{app_name}-lakebase"
        if self.lakebase_mode == "skip":
            lakebase_instance = None
        gso_job_name = (self.gso_job_name or "").strip() or default_gso_job_name(app_name)
        g1e_job_name = (self.g1e_job_name or "").strip() or default_g1e_job_name(app_name)
        # An invalid flag or group is kept as given, for validate() to refuse.
        try:
            g1e_enabled = parse_g1e_enabled(self.g1e_enabled)
        except ValueError:
            g1e_enabled = self.g1e_enabled
        g1e_group = (self.g1e_group or "").strip(_G1E_TRIM)
        return InstallConfig(
            app_name=app_name,
            catalog=self.catalog.strip(),
            warehouse_id=self.warehouse_id.strip(),
            llm_model=(self.llm_model or "databricks-claude-opus-5-5").strip(),
            llm_route=(self.llm_route or "gateway").strip().lower(),
            byok_enabled=bool(self.byok_enabled),
            mlflow_experiment_id=(self.mlflow_experiment_id or "").strip() or None,
            lakebase_mode=self.lakebase_mode,
            lakebase_instance=lakebase_instance,
            gso_schema=(self.gso_schema or "genie_space_optimizer").strip(),
            repo_root=(self.repo_root or "").strip() or None,
            deploy_workspace_path=(self.deploy_workspace_path or "").strip() or None,
            grant_genie_spaces=bool(self.grant_genie_spaces),
            update_only=bool(self.update_only),
            gso_job_name=gso_job_name,
            gso_wheel_path=(self.gso_wheel_path or "").strip() or None,
            g1e_schema=(self.g1e_schema or G1E_SCHEMA).strip(),
            g1e_job_name=g1e_job_name,
            g1e_wheel_path=(self.g1e_wheel_path or "").strip() or None,
            g1e_enabled=g1e_enabled,
            g1e_group=g1e_group,
            g1e_experiment_folder=(self.g1e_experiment_folder or "").strip(),
            g1e_default_ask_group=(self.g1e_default_ask_group or "").strip(_G1E_TRIM),
            g1e_account_id=(self.g1e_account_id or "").strip(_G1E_TRIM),
            g1e_trace_table=(self.g1e_trace_table or "").strip(_G1E_TRIM),
            g1e_llm_endpoint=(self.g1e_llm_endpoint or "").strip(_G1E_TRIM),
            g1e_confirm_default_ask_group=bool(self.g1e_confirm_default_ask_group),
            g1e_confirm_ask_group_member=bool(self.g1e_confirm_ask_group_member),
            release_check=(self.release_check or "auto").strip().lower(),
        )

    def validate(self) -> None:
        cfg = self.normalized()
        errors: list[str] = []
        if not APP_NAME_RE.match(cfg.app_name):
            errors.append(APP_NAME_ERROR)
        if not cfg.catalog:
            errors.append("catalog is required")
        if not cfg.warehouse_id:
            errors.append("warehouse_id is required")
        if cfg.llm_route not in LLM_ROUTES:
            errors.append("llm_route must be one of: gateway, classic")
        if cfg.lakebase_mode not in ("create", "existing", "skip"):
            errors.append("lakebase_mode must be one of: create, existing, skip")
        if cfg.lakebase_mode == "existing" and not cfg.lakebase_instance:
            errors.append("lakebase_instance is required when lakebase_mode is existing")
        if not cfg.repo_root:
            errors.append("repo_root is required")
        if cfg.g1e_schema != G1E_SCHEMA:
            errors.append(
                f"g1e_schema must be {G1E_SCHEMA}: app.yaml sets G1E_SCHEMA to it and the "
                "installers don't patch it"
            )
        for check, value in (
            (parse_g1e_enabled, self.g1e_enabled),
            (canonical_g1e_group, self.g1e_group),
            (canonical_default_ask_group, self.g1e_default_ask_group),
            (canonical_g1e_account_id, self.g1e_account_id),
            (canonical_g1e_trace_table, self.g1e_trace_table),
            (canonical_g1e_llm_endpoint, self.g1e_llm_endpoint),
        ):
            try:
                check(value)
            except ValueError as exc:
                errors.append(str(exc))
        folder_error = g1e_experiment_folder_error(cfg.g1e_experiment_folder)
        if folder_error:
            errors.append(folder_error)
        if cfg.release_check not in RELEASE_CHECK_CHOICES:
            errors.append("release_check must be one of: auto, yes, no")
        if errors:
            raise ValueError("; ".join(errors))


@dataclass(frozen=True)
class InstallResult:
    app_name: str
    app_url: str | None
    source_path: str
    service_principal_client_id: str
    gso_job: GsoJobInfo
    lakebase: LakebaseInfo | None
    genie_spaces_granted: int
    deployment: dict[str, Any]
    verification: dict[str, Any]
    g1e_job: G1eJobInfo | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def render_app_yaml_file(template_path: str, output_path: str, replacements: dict[str, str]) -> None:
    """Render an app.yaml template file into another file with
    render_app_yaml_text: the terminal path's renderer, the notebook path's code."""
    from pathlib import Path

    rendered = render_app_yaml_text(Path(template_path).read_text(encoding="utf-8"), replacements)
    Path(output_path).write_text(rendered, encoding="utf-8")


_USAGE = """usage:
  config.py g1e-enabled <value>
  config.py g1e-group <value>
  config.py g1e-update-enabled <deployed-app-yaml-file> <setting>
  config.py g1e-redeploy-warning <deployed-app-yaml-file> <true|false>
  config.py g1e-experiment-folder <folder> [<app-sp-application-id>]
  config.py g1e-round-trip-endpoint
  config.py g1e-default-ask-group <name>
  config.py g1e-account-id <uuid>
  config.py g1e-trace-table <catalog.schema.table>
  config.py g1e-llm-endpoint <name>
  config.py g1e-trace-app-value <trace-setting> <catalog>
  config.py render-app-yaml <template> <output> NAME=VALUE [NAME=VALUE ...]"""


def _main(argv: list[str]) -> int:
    """For the terminal path (deploy-config.sh, deploy.sh), so it checks,
    resolves, warns and renders with the same code as the notebook installer:

    - g1e-enabled: prints true or false.
    - g1e-group: prints the trimmed group.
    - g1e-redeploy-warning: prints the warning, or nothing; a file that can't
      be read prints nothing.
    - g1e-experiment-folder: with a principal, prints the resolved folder;
      without one, only validates.
    - g1e-round-trip-endpoint: prints the round-trip model route.
    - render-app-yaml: renders the template into the output file, every
      placeholder in one pass, each value quoted for YAML; refuses a template
      placeholder that no NAME=VALUE names.

    Exit 2 with the reason on stderr when a value is refused.
    """
    import sys

    try:
        if len(argv) in (2, 3) and argv[0] == "g1e-experiment-folder":
            print(
                resolve_g1e_experiment_folder(argv[1], argv[2]) if len(argv) == 3
                else canonical_g1e_experiment_folder(argv[1])
            )
        elif argv == ["g1e-round-trip-endpoint"]:
            print(G1E_ROUND_TRIP_ENDPOINT)
        elif len(argv) == 2 and argv[0] == "g1e-default-ask-group":
            print(canonical_default_ask_group(argv[1]))
        elif len(argv) == 2 and argv[0] == "g1e-account-id":
            print(canonical_g1e_account_id(argv[1]))
        elif len(argv) == 2 and argv[0] == "g1e-llm-endpoint":
            print(canonical_g1e_llm_endpoint(argv[1]))
        elif len(argv) == 2 and argv[0] == "g1e-trace-table":
            print(canonical_g1e_trace_table(argv[1]))
        elif len(argv) == 3 and argv[0] == "g1e-trace-app-value":
            print(resolve_trace_app_value(argv[1], argv[2]))
        elif len(argv) >= 3 and argv[0] == "render-app-yaml" and all("=" in a for a in argv[3:]):
            render_app_yaml_file(argv[1], argv[2], dict(a.split("=", 1) for a in argv[3:]))
        elif len(argv) == 2 and argv[0] == "g1e-enabled":
            print("true" if parse_g1e_enabled(argv[1]) else "false")
        elif len(argv) == 2 and argv[0] == "g1e-group":
            print(canonical_g1e_group(argv[1]))
        elif len(argv) == 3 and argv[0] == "g1e-update-enabled":
            try:
                with open(argv[1], encoding="utf-8") as fh:
                    deployed = fh.read()
            except (OSError, UnicodeDecodeError):
                deployed = None
            enabled, note = g1e_update_enabled(argv[2], deployed)
            if note:
                print(f"  ⚠ {note}", file=sys.stderr)
            print("true" if enabled else "false")
        elif len(argv) == 3 and argv[0] == "g1e-redeploy-warning":
            try:
                with open(argv[1], encoding="utf-8") as fh:
                    deployed = fh.read()
            except (OSError, UnicodeDecodeError):
                deployed = None
            warning = g1e_redeploy_warning(deployed, parse_g1e_enabled(argv[2]), G1E_KEEP_ON_TERMINAL)
            if warning:
                print(f"  ⚠ {warning}")
        else:
            print(_USAGE, file=sys.stderr)
            return 2
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    import sys

    raise SystemExit(_main(sys.argv[1:]))
