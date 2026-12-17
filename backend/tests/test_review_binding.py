"""Inspect a dedicated Advisor using the real SDK, with only the HTTP boundary intercepted."""

import builtins
import http.client
import io
import json
import logging
import socket
from dataclasses import replace
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from databricks.sdk import WorkspaceClient
from genie_one_eval import diagnostics
from genie_one_eval.advisor.definition import build_advisor_definition, definition_hash
from genie_one_eval.advisor.knowledge import (
    MANIFEST_FILENAME,
    build_knowledge_bundle,
    validate_knowledge_volume,
)
from genie_one_eval.advisor.managed import serialized_advisor_space
from genie_one_eval.store.advisor_views import build_advisor_view_ddls
from genie_one_eval.targets.eval_advisor import EvalAdvisorConfig

from backend.services.genie_one_eval_chat.review_binding import (
    check_guide_before_attachment,
    inspect_advisor_binding,
)
from backend.tests.test_eval_advisor_containment import _block_network

HOST = "https://advisor-test.invalid"
VOLUME = "/Volumes/demo/serving/guide"
PRIVATE = "UPSTREAM_PRIVATE_CONFIGURATION"
COORDINATE = "/api/2.0/fs/create-download-url"


@pytest.fixture
def diagnostics_off(monkeypatch):
    """Undo pipeline's process-wide filters, even when another test imported it first."""
    monkeypatch.setitem(diagnostics._installed, "factory", None)
    monkeypatch.setattr(logging, "_logRecordFactory", logging.LogRecord)
    monkeypatch.setattr(http.client, "print", builtins.print, raising=False)
    for logger in diagnostics._tree_loggers():
        monkeypatch.setattr(logger, "filters", [f for f in logger.filters if f is not diagnostics.FILTER])
    assert not diagnostics.installed()


@pytest.fixture
def inspection(monkeypatch):
    _block_network(monkeypatch)
    monkeypatch.setattr(socket.socket, "connect", lambda *_: pytest.fail("unexpected network"))
    for key in ("HOST", "TOKEN", "CLIENT_ID", "CLIENT_SECRET", "CONFIG_PROFILE"):
        monkeypatch.delenv("DATABRICKS_" + key, raising=False)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", "/dev/null")
    definition = build_advisor_definition(
        serving_catalog="demo", serving_schema="serving", knowledge_volume_path=VOLUME,
    )
    files, manifest = build_knowledge_bundle(
        Path(__file__).resolve().parents[2] / "docs/docs/platform/genie-one-eval/guide", source_revision="fixture",
    )
    config = EvalAdvisorConfig(HOST, "a" * 32, "b" * 16, definition_hash(definition), manifest["manifest_sha256"])
    entitlement = "demo.policy.current_access"
    views = build_advisor_view_ddls(
        engine_catalog="demo", engine_schema="genie_one_eval", serving_catalog="demo",
        serving_schema="serving", entitlement_table=entitlement, access_group="readers",
    )
    meta = {
        "agent": {"space_id": config.agent_id, "warehouse_id": config.warehouse_id, "etag": "revision-a",
                  "title": definition["title"], "description": definition["description"],
                  "serialized_space": serialized_advisor_space(definition)},
        "volume": {"full_name": "demo.serving.guide", "volume_id": "volume-a", "volume_type": "MANAGED"},
        "tables": {t["identifier"]: {
            "full_name": t["identifier"], "table_id": f"table-{i}", "table_type": "VIEW",
            "columns": [{"name": name} for name in t["columns"]],
            "view_definition": views[t["identifier"].split(".")[-1]].split(" AS\n", 1)[1],
        } for i, t in enumerate(definition["data_sources"]["tables"])},
        "entries": [{"path": f"{VOLUME}/{name}", "name": name, "is_directory": False,
                     "file_size": len(data), "last_modified": 1} for name, data in files.items()],
        "files": dict(files),
    }
    calls = []

    def send(adapter, request, **kwargs):
        url = urlsplit(request.url)
        path, args = url.path, parse_qs(url.query)
        calls.append(path)
        storage = url.netloc == "storage.invalid" and path.startswith("/guide/")
        if not storage and url.netloc != "advisor-test.invalid":
            pytest.fail("unexpected SDK destination")
        if request.method != ("POST" if path == COORDINATE else "GET"):
            pytest.fail("unexpected SDK method")
        logging.getLogger("databricks.sdk").debug("SDK canary %s", PRIVATE)
        if meta.get("denied"):
            raise PermissionError(PRIVATE)
        status = 200
        if path == COORDINATE:
            name = args["path"][0].split("/")[-1]
            if name not in files or args["path"] != [f"{VOLUME}/{name}"]:
                pytest.fail("unexpected download source")
            if meta.get("fallback"):
                status, data = 400, {"error_code": "INVALID_PARAMETER_VALUE", "message": PRIVATE}
            else:
                data = {"url": f"https://storage.invalid/guide/{name}?test={PRIVATE}"}
        elif storage:
            assert args == {"test": [PRIVATE]}
            data = meta["files"][path.split("/")[-1]]
        elif path == "/.well-known/databricks-config":
            data = {}
        elif path == "/api/2.0/genie/spaces/" + config.agent_id:
            assert args["include_serialized_space"][0].lower() == "true"
            data = meta["agent"]
        elif path == "/api/2.1/unity-catalog/volumes/demo.serving.guide":
            data = meta["volume"]
        elif path.startswith("/api/2.1/unity-catalog/tables/"):
            data = meta["tables"][path.split("/")[-1]]
        elif path == "/api/2.0/fs/directories" + VOLUME:
            data = ({"contents": meta["entries"][2:]} if args.get("page_token") == ["second"]
                    else {"contents": meta["entries"][:2], "next_page_token": "second"})
        elif path.startswith("/api/2.0/fs/files" + VOLUME + "/"):
            if not meta.get("fallback"):
                pytest.fail("unexpected Files API fallback")
            data = meta["files"][path.split("/")[-1]]
        else:
            pytest.fail(f"unexpected SDK request {path}")
        content = data if isinstance(data, bytes) else json.dumps(data).encode()
        resp = requests.Response()
        resp.status_code, resp.url, resp.request = status, request.url, request
        resp.headers["Content-Type"] = "application/octet-stream" if isinstance(data, bytes) else "application/json"
        resp.headers["Content-Length"] = str(len(content))
        resp.raw = io.BytesIO(content)
        return resp

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    ws = WorkspaceClient(host=HOST, token="synthetic-only", auth_type="pat")
    calls.clear()
    return meta, calls, {
        "workspace": ws, "config": config, "definition": definition, "guide_files": files,
        "engine_catalog": "demo", "entitlement_table": entitlement, "access_group": "readers",
    }


@pytest.mark.parametrize("fallback", [False, True])
@pytest.mark.usefixtures("diagnostics_off")
def test_readback_requires_every_page_all_views_and_the_pinned_agent(inspection, caplog, capsys, fallback):
    meta, calls, args = inspection
    meta["fallback"] = fallback
    caplog.set_level(logging.DEBUG)
    caplog.set_level(logging.DEBUG, logger="databricks.sdk")
    logging.getLogger("databricks.sdk").debug("capture control")
    assert "capture control" in caplog.text
    caplog.clear()
    first = inspect_advisor_binding(**args)
    assert first is not None and first.config == args["config"]
    assert {path.split("/")[-1] for path in calls if "/tables/" in path} == set(meta["tables"])
    assert calls.count(COORDINATE) == len(meta["files"])
    prefix = "/api/2.0/fs/files" + VOLUME + "/" if fallback else "/guide/"
    assert sorted(path for path in calls if path.startswith(prefix)) == sorted(prefix + name for name in meta["files"])
    assert first == inspect_advisor_binding(**args)
    meta["agent"]["etag"] = "revision-b"
    second = inspect_advisor_binding(**args)
    assert second is not None and second.revision != first.revision
    meta["denied"] = True
    assert inspect_advisor_binding(**args) is None
    assert PRIVATE not in caplog.text + "".join(capsys.readouterr())
    logging.getLogger("databricks.sdk").debug("capture control")
    assert "capture control" in caplog.text


def _before(args):
    return {
        "workspace": args["workspace"], "definition": args["definition"], "guide_files": args["guide_files"],
        "workspace_host": HOST, "manifest_hash": args["config"].manifest_hash,
        "expected_definition_hash": args["config"].definition_hash,
    }


@pytest.mark.usefixtures("diagnostics_off")
def test_guide_before_attachment_never_needs_an_existing_agent(inspection, caplog, capsys):
    meta, calls, args = inspection
    caplog.set_level(logging.DEBUG, logger="databricks.sdk")
    logging.getLogger("databricks.sdk").debug("capture control")
    assert "capture control" in caplog.text
    assert check_guide_before_attachment(**_before(args)) is True
    meta["entries"].append(meta["entries"][0] | {"path": VOLUME + "/other.md", "name": "other.md"})
    assert check_guide_before_attachment(**_before(args)) is False
    assert all("/fs/" in path or "/volumes/" in path or path.startswith("/guide/") for path in calls)
    assert PRIVATE not in caplog.text + "".join(capsys.readouterr())


@pytest.mark.parametrize("field", [b'"source_revision"', b'"section_id"'])
def test_ambiguous_manifest_does_not_match_independent_pins(inspection, field):
    meta, calls, args = inspection
    original = args["guide_files"][MANIFEST_FILENAME]
    ambiguous = original.replace(field, field + b': "other", ' + field, 1)
    assert json.loads(ambiguous) == json.loads(original)
    args["guide_files"][MANIFEST_FILENAME] = meta["files"][MANIFEST_FILENAME] = ambiguous
    next(e for e in meta["entries"] if e["name"] == MANIFEST_FILENAME)["file_size"] = len(ambiguous)
    assert not check_guide_before_attachment(**_before(args))
    assert inspect_advisor_binding(**args) is None
    assert not calls
    assert not validate_knowledge_volume(args["guide_files"])[0]


@pytest.mark.parametrize(("target", "field", "value"), [
    ("agent", "etag", True), ("agent", "etag", "  "), ("volume", "volume_id", 1),
    ("volume", "volume_id", " "), ("tables", "table_id", ["id"]), ("tables", "table_id", " "),
    ("tables", "table_id", "repeated"),
])
def test_managed_identities_must_be_unambiguous(inspection, target, field, value):
    meta, _, args = inspection
    if target == "tables":
        for table in meta[target].values():
            table[field] = value
    else:
        meta[target][field] = value
    assert inspect_advisor_binding(**args) is None
    if target == "volume":
        assert not check_guide_before_attachment(**_before(args))


@pytest.mark.parametrize("change", [
    "host", "warehouse_id", "space_id", "etag", "description", "serialized_space", "external", "wrong_volume",
    "extra_on_page_two", "subfolder", "duplicate", "missing", "corrupt", "longer", "table", "raw_column",
    "changed_policy", "no_entitlement", "wrong_definition", "wrong_manifest",
])
def test_no_readback_on_unverified_or_changed_source(inspection, change):
    meta, calls, args = inspection
    table = next(iter(meta["tables"].values()))
    entries = meta["entries"]
    if change in ("warehouse_id", "space_id", "description", "serialized_space", "etag"):
        meta["agent"][change] = "" if change == "etag" else PRIVATE
    elif change == "host":
        args["config"] = replace(args["config"], workspace_host="https://other.invalid")
    elif change == "external":
        meta["volume"]["volume_type"] = "EXTERNAL"
    elif change == "wrong_volume":
        meta["volume"]["full_name"] = "demo.serving.other"
    elif change == "extra_on_page_two":
        entries.append(entries[0] | {"path": VOLUME + "/report.md", "name": "report.md"})
    elif change == "subfolder":
        entries[-1]["is_directory"] = True
    elif change == "duplicate":
        entries.append(entries[0])
    elif change == "missing":
        entries.pop()
    elif change in ("corrupt", "longer"):
        name = entries[0]["name"]
        data = meta["files"][name]
        meta["files"][name] = b"?" + data[1:] if change == "corrupt" else data + b"!"
    elif change == "table":
        table["table_type"] = "MANAGED"
    elif change == "raw_column":
        table["columns"].append({"name": "raw_ref"})
    elif change == "changed_policy":
        table["view_definition"] = "SELECT 1"
    elif change == "no_entitlement":
        args["entitlement_table"] = None
    elif change == "wrong_definition":
        args["config"] = replace(args["config"], definition_hash="c" * 64)
    elif change == "wrong_manifest":
        args["config"] = replace(args["config"], manifest_hash="d" * 64)
    assert inspect_advisor_binding(**args) is None
    if change in {"host", "wrong_definition", "wrong_manifest", "no_entitlement"}:
        assert not calls
    if change in {"extra_on_page_two", "subfolder", "duplicate", "missing"}:
        assert COORDINATE not in calls
