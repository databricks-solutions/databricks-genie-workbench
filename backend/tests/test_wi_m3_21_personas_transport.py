""": no persona text, tag, role group or upstream message gets out
through any logger or stream, below the transport, on the probe and the warehouse paths.

A real WorkspaceClient and the real requests / urllib3 / http.client stack, with socket
creation and DNS refused and only the socket replaced in memory (the removed probe's pattern): the
server answers SCIM, Unity Catalog effective permissions and SQL statement execution from
the request it reads, the statement by its parsed JSON body. The real ``store.execute`` and
the real ``probe_client`` run. Root logs at DEBUG and http.client's debuglevel is on. Every
record any logger hands to its handlers is captured at Logger.callHandlers (late-created and
non-propagating loggers included), a capturing handler is on root and on every existing
logger, and both streams are captured at the file descriptors. Each case runs the three
persona routes, with every upstream answering and with each kind refusing.

the same in deployed mode, where the access check itself goes through the
SDK on a cold identity cache (SCIM Me as the caller, then the directory as the app service
principal), for admins let in, callers refused, and both lookups unreadable.
"""

from __future__ import annotations

import http.client
import io
import json
import logging
import socket
import traceback
from urllib.parse import parse_qsl, urlsplit

import pytest
import urllib3
from databricks.sdk import WorkspaceClient

from backend import models
from backend.routers import genie_one_eval as eval_router
from backend.services import genie_one_eval_access as access
from backend.services import genie_one_eval_diagnostics as diagnostics
from backend.services import genie_one_eval_identity as identity
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import ADMIN, g1e  # noqa: F401 - g1e is a fixture

REAL_EXECUTE = store.execute  # taken at import, before the rig replaces it
HOST = "dbc-f098-synthetic.cloud.databricks.com"
TOKEN = "dapi-f098-sp-synthetic"
SCOPE = "finance-revenue"
TABLE = "main.gold_finance.revenue_daily"
# Sentinels: each must never reach a log record or a stream.
SECRET_TAG = "ledger_secret_tag"
SECRET_NAME = "Priya Raman's private desk"
SECRET_GROUP = "genie-eval-kestrel-desk"
SECRET_ERROR = "permission denied for kestrel.vanmeer on main.gold_finance"
# The caller's identity: their address, display name and groups.
CALLER_TOKEN = "dapi-f098-caller-synthetic"
EMAIL = "quill.marsh@example.com"
SECRET_PERSON = "Quill Marsh-Orrery"
SECRET_IDENTITY_GROUP = "orrery-ledger-desk"
IDENTITY_ONLY = "orrery"  # in the identity answers only, nowhere else in a run
SECRETS = (SECRET_TAG, SECRET_NAME, SECRET_GROUP, SECRET_ERROR, "kestrel", "Priya",
           "quill.marsh", "quill%2emarsh", "Quill Marsh", IDENTITY_ONLY)

DEFINITION = {
    "schema_version": 1, "scope_id": SCOPE, "version": 1, "name": "Finance revenue",
    "domains": [{"domain_id": None, "tag_key": SECRET_TAG, "name": SECRET_NAME}],
    "assets": [], "personas": [], "owners": [], "rubric_items": [], "user_timezone": None,
    "asset_cap": 500, "cost_cap": {"asks": None, "model_calls": None},
    "created_by": ADMIN["X-Forwarded-Email"], "created_at": "2026-11-05T10:00:00Z"}
RESOLUTION = {
    "schema_version": 1, "scope_id": SCOPE, "scope_version": 1,
    "resolved_at": "2026-11-05T10:00:00Z",
    "assets": [{"ref": TABLE, "kind": "table",
                "included_because": [{"via": "domain", "ref": SECRET_TAG}],
                "certification": {"status": "none", "source": None}, "has_comment": None,
                "use_30d": None, "status": "ok", "read_as": "app_sp"}],
    "excluded": [], "error": None}
_PERSONA_COLUMNS = [c.strip() for c in personas._PERSONA_COLUMNS.split(",")]


def _refused(target: str) -> tuple[int, dict]:
    return 403, {"error_code": "PERMISSION_DENIED", "message": f"{SECRET_ERROR} {target}"}


_FAILED = {"statement_id": "s1", "status": {"state": "FAILED", "error": {
    "error_code": "PERMISSION_DENIED", "message": f"{SECRET_ERROR} {SECRET_TAG}"}}}


ME, USERS = "/api/2.0/preview/scim/v2/Me", "/api/2.0/preview/scim/v2/Users"
DOMAINS = "/api/2.0/domains"


class Server:
    """SCIM, effective permissions, the Domains list and statements. Each upstream named in
    ``fail`` refuses with SECRET_ERROR in its message: "scim", "grants" and "domains" (api
    1.74: the Domains list) with a 403, "statements" (every statement) with state FAILED.

    The caller's identity: ``me_groups`` answers SCIM Me for the caller's
    token, ``directory_groups`` the app service principal's Users lookup; None refuses with
    a 403 carrying SECRET_ERROR. Either names the caller and their groups.

    api 1.79: the role group's SCIM ``meta.resourceType`` is ``group_type`` ("Group", an
    account group, unless named), returned only when the read asks for the meta attribute."""

    def __init__(self, fail=frozenset(), me_groups=None, directory_groups=None, group_type="Group"):
        self.fail = frozenset(fail)
        self.group_type = group_type
        self.me_groups, self.directory_groups = me_groups, directory_groups
        self.paths: list[str] = []
        self.statements: list[str] = []
        self.row: dict | None = None
        self.during: list = []

    def _user(self, groups) -> dict:
        return {"id": "u1", "userName": EMAIL, "displayName": SECRET_PERSON,
                "groups": [{"display": g, "value": str(i)} for i, g in enumerate(groups)]}

    def answer(self, method: str, target: str, body: bytes, token: str = "") -> tuple[int, dict]:
        split = urlsplit(target)
        self.paths.append(split.path)
        for hook in self.during:
            hook()
        query = dict(parse_qsl(split.query))
        if split.path == ME:
            if token != CALLER_TOKEN or self.me_groups is None:
                return _refused(target)
            return 200, self._user(self.me_groups)
        if split.path == USERS:
            if token != TOKEN or self.directory_groups is None:
                return _refused(target)
            if int(query.get("startIndex", 1)) > 1:
                return 200, {"totalResults": 1, "Resources": []}
            return 200, {"totalResults": 1, "Resources": [self._user(self.directory_groups)]}
        if split.path.startswith("/api/2.0/sql/statements"):
            return 200, self._statement(json.loads(body or b"{}"))
        if split.path == DOMAINS:
            if "domains" in self.fail:
                return _refused(target)
            return 200, {"domains": [{"domain_id": "d-001", "tag_key": SECRET_TAG, "name": SECRET_NAME,
                                      "parent_domain_id": None}]}
        if split.path == personas.SCIM_GROUPS:
            if "scim" in self.fail:
                return _refused(target)
            group = {"id": "1", "displayName": SECRET_GROUP, "members": []}
            if "meta" in query.get("attributes", "").split(","):
                group["meta"] = {"resourceType": self.group_type}
            return 200, {"totalResults": 1, "startIndex": 1, "itemsPerPage": 1, "Resources": [group]}
        if split.path.startswith(personas.EFFECTIVE + "/"):
            if "grants" in self.fail:
                return _refused(target)
            return 200, {"privilege_assignments": [{"principal": query.get("principal"), "privileges": [
                {"privilege": p} for p in ("USE_CATALOG", "USE_SCHEMA", "SELECT")]}]}
        return 404, {"error_code": "NOT_FOUND", "message": f"no route {split.path}"}

    def _statement(self, body: dict) -> dict:
        sql = body.get("statement", "")
        self.statements.append(sql.split()[0])
        params = {p["name"]: p.get("value") for p in body.get("parameters") or []}
        if "statements" in self.fail:
            return _FAILED
        if sql.startswith("SELECT definition_json"):
            return _rows(["definition_json", "resolved_assets_json"],
                         [[json.dumps(DEFINITION), json.dumps(RESOLUTION)]])
        if sql.startswith("MERGE INTO"):
            self.row = {**params, "created_by": (self.row or params)["created_by"]}
            return _rows([], [])
        if sql.startswith("UPDATE"):
            if self.row:
                self.row["setup_status_json"] = params["setup_status_json"]
            return _rows([], [])
        if sql.startswith("SELECT scope_id, persona_id"):
            rows = [[self.row.get(c) for c in _PERSONA_COLUMNS]] if self.row else []
            return _rows(_PERSONA_COLUMNS, rows)
        if sql.startswith("SELECT persona_id FROM"):  # scope 1.49: a save reads the scope's registered persona IDs
            return _rows(["persona_id"], [[self.row["persona_id"]]] if self.row else [])
        if sql.startswith("SELECT scope_id, version"):  # scope 1.49: a new persona marks the saved plan; none is saved here
            return _rows(["plan_json"], [[None]])
        raise AssertionError(f"an unexpected statement: {sql.split()[0]}")


def _rows(columns: list[str], data: list[list]) -> dict:
    return {"statement_id": "s1", "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": [{"name": c, "type_name": "STRING"} for c in columns]}},
            "result": {"data_array": data}}


class FakeSocket:
    """What http.client writes and reads: each request in, one HTTP/1.1 response out."""

    def __init__(self, server: Server):
        self.server, self.sent, self.read_to = server, b"", 0

    def sendall(self, data):
        self.sent += bytes(data)

    def makefile(self, mode="rb", *args, **kwargs):
        request = self.sent[self.read_to:]
        self.read_to = len(self.sent)
        head, _, body = request.partition(b"\r\n\r\n")
        lines = head.decode().split("\r\n")
        method, target, _ = lines[0].split(" ", 2)
        headers = dict(line.split(": ", 1) for line in lines[1:] if ": " in line)
        token = headers.get("Authorization", "").removeprefix("Bearer ")
        status, answer = self.server.answer(method, target, body, token)
        payload = json.dumps(answer).encode()
        reply = (f"HTTP/1.1 {status} {http.client.responses.get(status, 'X')}\r\n"
                 f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\n"
                 "Connection: close\r\n\r\n").encode()
        return io.BytesIO(reply + payload)

    def settimeout(self, value):
        pass

    def setsockopt(self, *args):
        pass

    def close(self):
        pass


def _set_aside_other_containment(mp) -> None:
    """Another containment left on for the process (the engine's diagnostics.install(),
    once any earlier test calls it) would withhold for this module and hide whether its own
    boundary works: its record factory, its filters and its http.client print are set aside
    for the test and put back after it."""
    mp.setattr(logging, "_logRecordFactory", logging.LogRecord)
    mp.delattr(http.client, "print", raising=False)
    for lg in [logging.getLogger(), *logging.Logger.manager.loggerDict.values()]:
        if isinstance(lg, logging.Logger) and lg.filters:
            mp.setattr(lg, "filters", [f for f in lg.filters if f is diagnostics.CONTAINMENT])


def _wire(rig, server: Server):
    """The real SDK over ``server``; returns the app service principal's client."""
    mp = rig.monkeypatch
    _set_aside_other_containment(mp)

    def refused(*args, **kwargs):
        raise AssertionError("a real socket or DNS lookup was attempted")

    mp.setattr(socket, "getaddrinfo", refused)
    mp.setattr(socket, "create_connection", refused)
    mp.setattr(socket.socket, "connect", refused)

    def connect(self):
        self.sock = FakeSocket(server)
        self.is_verified = True

    mp.setattr(urllib3.connection.HTTPSConnection, "connect", connect)
    mp.setattr(urllib3.connection.HTTPConnection, "connect", connect)
    mp.setattr(http.client.HTTPConnection, "debuglevel", 1)
    for key in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_CLIENT_ID",
                "DATABRICKS_CLIENT_SECRET", "DATABRICKS_CONFIG_PROFILE"):
        mp.delenv(key, raising=False)
    mp.setenv("DATABRICKS_CONFIG_FILE", "/dev/null")
    sp = WorkspaceClient(host=f"https://{HOST}", token=TOKEN, auth_type="pat")
    mp.setattr(store, "execute", REAL_EXECUTE)
    mp.setattr(store, "get_service_principal_client", lambda: sp)
    mp.setattr(personas, "get_service_principal_client", lambda: sp)
    return sp


def _deployed(rig, sp) -> None:
    """Databricks Apps (X-Forwarded-Groups ignored), a cold identity cache, and the real
    identity lookups: the caller's own client, built per lookup inside the request (its
    construction in the boundary too), then the app service principal's directory."""
    mp = rig.monkeypatch
    mp.setenv("DATABRICKS_APP_NAME", "genie-workbench-synthetic")
    mp.setattr(identity, "get_workspace_client",
               lambda: WorkspaceClient(host=f"https://{HOST}", token=CALLER_TOKEN, auth_type="pat"))
    mp.setattr(identity, "get_service_principal_client", lambda: sp)
    identity.clear_cache()


@pytest.fixture
def root_at_debug():
    """Root at DEBUG through setLevel, which clears every logger's level cache; put back after."""
    root = logging.getLogger()
    before = root.level
    root.setLevel(logging.DEBUG)
    yield root
    root.setLevel(before)


def _texts(record: logging.LogRecord) -> list[str]:
    out = [str(record.msg), repr(record.args), str(record.exc_text or ""),
           str(record.stack_info or "")]
    try:
        out.append(record.getMessage())
    except Exception:  # noqa: BLE001 - a message that can't render still has its parts above
        pass
    if record.exc_info:
        out.append("".join(traceback.format_exception(*record.exc_info)))
    return out


class Everything(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append((record.name, _texts(record)))


PUT_BODY = {"json": {"name": SECRET_NAME, "role_group": SECRET_GROUP, "description": SECRET_NAME,
                     "domains": [SECRET_TAG], "expect_defaults": {}}}


def _run_routes(rig, server: Server, capfd, headers=ADMIN,
                put=PUT_BODY) -> tuple[list, list, str, list]:
    """(records seen at callHandlers, records handled, both streams, the responses). The
    identity cache is cleared before each request, so each one looks the caller up."""
    base = f"/api/genie-one-eval/scopes/{SCOPE}"

    def cold(call):
        def run():
            identity.clear_cache()
            return call()
        return run

    return _captured(server, capfd, [
        cold(lambda: rig.client.get(f"{base}/persona-suggestions", headers=headers)),
        cold(lambda: rig.client.put(f"{base}/personas/desk", **{"headers": headers, **put})),
        cold(lambda: rig.client.get(f"{base}/personas", headers=headers))])


def _captured(server: Server, capfd, calls) -> tuple[list, list, str, list]:
    """Each of ``calls`` run under the capture: (records seen at callHandlers, records
    handled, both streams, what each call returned or the exception it raised)."""
    seen: list = []
    original = logging.Logger.callHandlers

    def call_handlers(self, record):
        seen.append((record.name, _texts(record)))
        return original(self, record)

    handler, late = Everything(), Everything()
    attached = [logging.getLogger(), *(lg for lg in logging.Logger.manager.loggerDict.values()
                                       if isinstance(lg, logging.Logger))]

    def during():  # inside a read: a late handler, and records outside the trees
        logging.getLogger("urllib3.connectionpool").addHandler(late)
        logging.getLogger("backend.f098_check").info("app record %s", "visible")
        logging.getLogger("thirdparty_lib.client").info("unrelated record %s", "visible")

    server.during.append(during)
    patch = pytest.MonkeyPatch()
    patch.setattr(logging.Logger, "callHandlers", call_handlers)
    for lg in attached:
        lg.addHandler(handler)
    try:
        results = []
        for call in calls:
            try:
                results.append(call())
            except Exception as exc:  # noqa: BLE001 - a direct call's failure is its result
                results.append(exc)
    finally:
        patch.undo()
        for lg in attached:
            lg.removeHandler(handler)
        logging.getLogger("urllib3.connectionpool").removeHandler(late)
    out, err = capfd.readouterr()
    return seen, handler.records + late.records, out + err, results


def _leaks(seen, handled, streams, responses) -> list:
    received = seen + handled
    found = sorted({(name, s) for name, texts in received for t in texts for s in SECRETS
                    if s.lower() in t.lower()})
    found += [("stream", s) for s in SECRETS if s.lower() in streams.lower()]
    # A response may hold what the caller sent (the persona); never the upstream's words.
    found += [("response", s) for r in responses for s in (SECRET_ERROR, "kestrel.vanmeer")
              if s in getattr(r, "text", "")]
    return found


# (what fails, the three routes' statuses, the PUT's group and data_grant steps or None)
CASES = {
    "upstream-answers": ((), [200, 200, 200], ("ok", "ok")),
    "probe-errors": (("grants", "domains"), [200, 200, 200], ("ok", "unknown")),
    # An undecided group no longer leaves the data grant unchecked
    "scim-error": (("scim",), [200, 200, 200], ("unknown", "ok")),
    "warehouse-error": (("statements",), [502, 502, 502], None),
}


@pytest.mark.parametrize("case", list(CASES))
def test_wi_m3_21_nothing_leaks_through_any_logger_or_stream(g1e, root_at_debug, capfd, case):
    fail, codes, steps = CASES[case]
    server = Server(fail)
    _wire(g1e, server)
    seen, handled, streams, responses = _run_routes(g1e, server, capfd)
    assert [r.status_code for r in responses] == codes, [r.text[:200] for r in responses]
    # The real paths ran: every upstream this case reaches went through the transport.
    assert any(p.startswith("/api/2.0/sql/statements") for p in server.paths)
    if steps is not None:
        got = responses[1].json()["setup"]["steps"]
        assert (got[0]["status"], got[2]["status"]) == steps
        assert personas.SCIM_GROUPS in server.paths
        assert {"SELECT", "MERGE", "UPDATE"} <= set(server.statements)
    if steps is not None and steps[0] == "ok":
        assert any(p.startswith(personas.EFFECTIVE) for p in server.paths)
    if "domains" in fail:
        assert responses[0].json()["reason"] == "domains_unreadable"
    elif "statements" not in fail:  # api 1.74: the Domains list's one domain, read through the SDK
        assert DOMAINS in server.paths
        assert [s["kind"] for s in responses[0].json()["suggestions"]] == ["domain", "exec", "outsider"]
    assert seen, "no logger handled a record: root at DEBUG must log the transport"
    shown = {t for _, texts in seen for t in texts}
    assert {"app record visible", "unrelated record visible"} <= shown, "a record outside the trees was hidden"
    assert _leaks(seen, handled, streams, responses) == []


def test_wi_m3_21_a_workspace_local_group_through_the_transport(g1e, root_at_debug, capfd):
    """api 1.79, through the real SDK and transport: the group read asks for meta, and a
    workspace-local group (meta.resourceType WorkspaceGroup) is missing workspace_local with
    no SQL; its data grant isn't probed. Nothing leaks."""
    server = Server(group_type="WorkspaceGroup")
    _wire(g1e, server)
    seen, handled, streams, responses = _run_routes(g1e, server, capfd)
    assert [r.status_code for r in responses] == [200, 200, 200], [r.text[:200] for r in responses]
    for setup in (responses[1].json()["setup"], responses[2].json()["personas"][0]["setup"]):
        assert setup["status"] == "missing"
        assert setup["steps"][0] == {"step": "group", "status": "missing", "sql": None,
                                     "reason": "workspace_local"}
        assert setup["steps"][2]["status"] == "missing"
    assert personas.SCIM_GROUPS in server.paths
    assert not any(p.startswith(personas.EFFECTIVE) for p in server.paths)
    assert _leaks(seen, handled, streams, responses) == []


def assert_transport_withheld(seen, responses):
    """Only the local TestClient's exact post-response lines are outside route containment."""
    trees = [(name, texts) for name, texts in seen if diagnostics._in_trees(name)]
    assert {n.split(".")[0] for n, _ in trees} >= {"databricks", "urllib3"}, "root at DEBUG must log the transport"
    assert all(r.request.url.host == "testserver" for r in responses)
    outside = [(name, texts[-1]) for name, texts in trees if texts[0] != diagnostics.WITHHELD]
    assert outside == [
        ("httpx", f'HTTP Request: {r.request.method} {r.request.url} "HTTP/1.1 {r.status_code} {r.reason_phrase}"')
        for r in responses
    ]


def test_wi_m3_21_transport_records_are_there_withheld_and_only_during_the_call(
        g1e, root_at_debug, capfd):
    """The control: the SDK and urllib3 did log and http.client did print (so the check
    above isn't vacuous), each as the fixed notice; and afterwards nothing is left in place."""
    server = Server()
    _wire(g1e, server)
    factory = logging.getLogRecordFactory()
    seen, _, streams, responses = _run_routes(g1e, server, capfd)
    assert [r.status_code for r in responses] == [200, 200, 200]
    assert_transport_withheld(seen, responses)
    assert diagnostics.HTTP_CLIENT_WITHHELD in streams
    assert diagnostics.CONTAINMENT.active == 0
    assert logging.getLogRecordFactory() is factory
    assert "print" not in vars(http.client)
    assert all(diagnostics.CONTAINMENT not in lg.filters
               for lg in logging.Logger.manager.loggerDict.values() if isinstance(lg, logging.Logger))


def test_wi_m3_21_without_the_boundary_the_transport_would_leak(g1e, root_at_debug, capfd):
    """The same run with both boundaries (the route's and the service's) switched off
    leaks the sentinels: the capture can see what the boundary withholds."""
    server = Server(("grants", "domains"))
    _wire(g1e, server)
    g1e.monkeypatch.setattr(personas, "contained", _no_boundary)
    g1e.monkeypatch.setattr(access, "contained", _no_boundary)
    seen, handled, streams, responses = _run_routes(g1e, server, capfd)
    assert _leaks(seen, handled, streams, responses) != []


# ── the access check, in deployed mode, inside the boundary ──────
# Databricks Apps: X-Forwarded-Groups is ignored (a forged "admins" is sent anyway), the
# identity cache is cold before every request, and the caller is looked up through the real
# SDK: SCIM Me with the caller's token, then the directory as the app service principal.
# (Me's groups or None for a 403, the directory's, the three statuses, the reads expected)
DEPLOYED = {
    "obo-admin": (["admins", SECRET_IDENTITY_GROUP], None, [200, 200, 200], {ME}),
    "directory-fallback-admin": (None, ["admins", SECRET_IDENTITY_GROUP], [200, 200, 200],
                                 {ME, USERS}),
    "obo-non-admin-refused": ([SECRET_IDENTITY_GROUP], None, [403, 403, 403], {ME}),
    "directory-non-admin-refused": (None, [SECRET_IDENTITY_GROUP], [403, 403, 403], {ME, USERS}),
    "both-unreadable-refused": (None, None, [403, 403, 403], {ME, USERS}),
}
FORGED = {"X-Forwarded-Email": EMAIL, "X-Forwarded-Groups": "admins"}
MALFORMED = {"content": b'{"name": "' + SECRET_NAME.encode() + b'", not json',
             "headers": {**FORGED, "Content-Type": "application/json"}}


@pytest.mark.parametrize("case", list(DEPLOYED))
def test_wi_m3_21_the_access_check_leaks_nothing_in_deployed_mode(g1e, root_at_debug, capfd, case):
    me, directory, codes, reads = DEPLOYED[case]
    server = Server(me_groups=me, directory_groups=directory)
    _deployed(g1e, _wire(g1e, server))
    refused = codes[0] == 403
    # A refused caller sends a malformed body: still a 403, never a 422 (the body unread).
    put = MALFORMED if refused else PUT_BODY
    seen, handled, streams, responses = _run_routes(g1e, server, capfd, headers=FORGED, put=put)
    assert [r.status_code for r in responses] == codes, [r.text[:200] for r in responses]
    assert {p for p in server.paths if p in (ME, USERS)} == reads  # the real lookups ran
    assert server.paths.count(ME) == 3  # cold for each request
    if refused:
        # Nothing past the access check: no statement, no probe, the body never parsed. (The
        # SDK reads the host's config as the caller's client is built.)
        assert set(server.paths) <= {ME, USERS, "/.well-known/databricks-config"}, sorted(
            set(server.paths))
        assert server.statements == []
        assert [r.json()["detail"] for r in responses] == [
            eval_router.FORBIDDEN_DETAIL] * 3
    else:
        assert any(p.startswith("/api/2.0/sql/statements") for p in server.paths)
    assert seen, "no logger handled a record: root at DEBUG must log the transport"
    assert _leaks(seen, handled, streams, responses) == []
    assert not [r for r in responses if SECRET_IDENTITY_GROUP in r.text or SECRET_PERSON in r.text]


def test_wi_m3_21_without_the_boundary_the_access_check_would_leak(g1e, root_at_debug, capfd):
    """The control for the case above: with both boundaries off, the identity lookup's own
    records carry the caller's groups, which nothing else in the run holds."""
    server = Server(directory_groups=["admins", SECRET_IDENTITY_GROUP])
    _deployed(g1e, _wire(g1e, server))
    g1e.monkeypatch.setattr(personas, "contained", _no_boundary)
    g1e.monkeypatch.setattr(access, "contained", _no_boundary)
    seen, handled, streams, responses = _run_routes(g1e, server, capfd, headers=FORGED)
    assert [r.status_code for r in responses] == [200, 200, 200]
    assert IDENTITY_ONLY in {s for _, s in _leaks(seen, handled, streams, responses)}


def test_wi_m3_21_the_routes_that_read_protected_text_are_the_persona_and_scope_routes():
    """Every route runs contained (G-SHR-11, test_wi_m1_13_upstream_transport.py). Of them, the
    ones that read protected text of their own are exactly the three persona operations and,
    since, the filled scope routes (test_wi_m3g_19_reads.py), by path template."""
    # the run as the person reads no protected text of its own, so it's named apart.
    # api 1.212: the brief proposal's two read nothing in the request (its thread runs a contained function).
    names = {route.endpoint.__name__ for route in eval_router.router.routes
             if route.path in eval_router.CONTAINED_PATHS - eval_router.SCOPE_PATHS - eval_router.RUN_GRANTS_PATHS
             - eval_router.BRIEF_PROPOSAL_PATHS}
    assert names == {"list_scope_personas", "upsert_scope_persona", "list_persona_suggestions"}
    assert {route.path for route in eval_router.router.routes} >= eval_router.CONTAINED_PATHS


ENTRY_POINTS = {
    "suggestions": lambda settings: personas.suggestions(settings, SCOPE),
    "upsert_persona": lambda settings: personas.upsert_persona(
        settings, personas.probe_client, SCOPE, "desk",
        models.PersonaUpsertRequest(**PUT_BODY["json"]), EMAIL),
    "list_personas": lambda settings: personas.list_personas(
        settings, personas.probe_client, SCOPE),
}


@pytest.mark.parametrize("entry", list(ENTRY_POINTS))
def test_wi_m3_21_each_entry_point_is_contained_on_its_own(g1e, root_at_debug, capfd, entry):
    """Each service entry point holds its own boundary, for a caller other than the routes:
    called directly, outside any route, over the real SDK, nothing leaks. A persona is
    stored first, so the registry read probes it (its role group in the SCIM request)."""
    server = Server()
    server.row = {"scope_id": SCOPE, "persona_id": "desk", "name": SECRET_NAME,
                  "role_group": SECRET_GROUP, "description": SECRET_NAME, "domains_json": "[]",
                  "expect_defaults_json": "{}", "setup_status_json": None, "created_by": EMAIL,
                  "updated_at": "2026-11-05T10:00:00+00:00"}
    _wire(g1e, server)
    settings = load_settings()
    seen, handled, streams, (result,) = _captured(
        server, capfd, [lambda: ENTRY_POINTS[entry](settings)])
    assert not isinstance(result, Exception), repr(result)
    assert any(p.startswith("/api/2.0/sql/statements") for p in server.paths)
    if entry != "suggestions":
        assert personas.SCIM_GROUPS in server.paths  # the stored or saved persona was probed
    assert seen, "no logger handled a record: root at DEBUG must log the transport"
    assert _leaks(seen, handled, streams, []) == []


class _NoBoundary:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _no_boundary():
    return _NoBoundary()


def _record(name: str) -> logging.LogRecord:
    try:
        return logging.getLogRecordFactory()(name, logging.DEBUG, __file__, 1, SECRET_NAME, (), None)
    except RecursionError:
        raise AssertionError("the log-record factory chain is a cycle") from None


def test_wi_m3_21_the_engine_installing_inside_a_block_makes_no_cycle(monkeypatch):
    """The engine's diagnostics.install() inside a block wraps this module's factory, which the
    block's exit then can't take out. Every later block, on its first record and after it: a
    record is made (no recursion), a tree's record is withheld and another logger's is not, and a
    tree logger created mid-block is withheld through the factory, the filters aside."""
    from genie_one_eval import diagnostics as engine

    _set_aside_other_containment(monkeypatch)
    monkeypatch.setitem(engine._installed, "factory", None)
    for lg in logging.Logger.manager.loggerDict.values():
        if isinstance(lg, logging.Logger):
            monkeypatch.setattr(lg, "filters", list(lg.filters))
    with diagnostics.contained():
        assert _record("databricks.sdk.first").msg == diagnostics.WITHHELD
        engine.install()
    for _ in range(3):
        with diagnostics.contained():
            tree = _record(f"databricks.sdk.late_{_}")
            other = _record("backend.app")
        assert SECRET_NAME not in tree.getMessage()
        assert other.getMessage() == SECRET_NAME
        assert diagnostics.CONTAINMENT.active == 0
    assert _record("backend.app").getMessage() == SECRET_NAME
    assert SECRET_NAME not in _record("databricks.sdk").getMessage()  # the engine's, kept for the process
