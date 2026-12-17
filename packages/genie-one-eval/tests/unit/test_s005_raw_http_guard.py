"""Raw HTTP is a protected capability (W-08 part 2, qa's W-4 replay 863687fd):
data for the shared guard kit (tests/unit/guardkit.py).

qa's survivor: a function appended to pipeline.py that calls
``w.api_client.do("POST", "/api/2.0/mlflow/traces/delete-traces", ...)`` passed every test, because
the guards matched only MLflow's own names. So, by construction, as for F-065's deleter and
replace_trace:
- **raw HTTP only at listed sites**: the engine sends raw HTTP only from the two httpx transports
  (the Genie One API client's and the MCP target's). Importing an HTTP module (httpx, requests,
  urllib3, aiohttp, http, urllib.request, socket, ssl, the SDK's core with its ApiClient) in any
  import form anywhere else is refused, and so is naming the SDK's raw call (``api_client``,
  ``_api``, ``ApiClient``, ``do``) or urllib's (``urlopen`` and friends) in any form: call,
  attribute, alias, keyword, a string (getattr with a literal), a partial;
- **no raw path names MLflow**: a string with an ``/mlflow/`` path is refused everywhere,
  the listed sites included, and the two transports refuse such a URL at run time
  (``targets/genie_one_mcp.refuse_mlflow_path``). A trace is deleted only by
  tracing/build.py replace_trace, after its owner check.

Scope: a lint against drift and accidental reach, not a runtime security boundary (guardkit's note),
beyond the transports' run-time refusal.
"""

import re
from pathlib import Path

import pytest

import genie_one_eval

from . import guardkit as kit

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
API_SITE = ("targets/genie_one_api.py", "HttpxApiTransport.__init__")
MCP_SITE = ("targets/genie_one_mcp.py", "HttpxTransport.__init__")
RAW_HTTP_SITES = frozenset({API_SITE, MCP_SITE})
RAW_HTTP_MODULES = frozenset({"httpx", "requests", "urllib3", "aiohttp", "http", "urllib.request", "socket", "ssl",
                              "databricks.sdk.core"})
RAW_CALL_NAMES = frozenset({"api_client", "_api", "ApiClient", "do", "urlopen", "build_opener", "install_opener",
                            "urlretrieve"})
MLFLOW_PATH = re.compile(r"(?i)/mlflow(/|\?|#|$)|^mlflow/")
# F-048 review r1 P1: diagnostics.py imports http.client at module level only to shadow the module's
# print (its debug output path) with a fixed notice. It sends nothing: there, every other HTTP module
# and every HTTP client class or request name stays refused (the two rules after this one).
DIAGNOSTICS = "diagnostics.py"
DIAGNOSTICS_SITE = (DIAGNOSTICS, "<module>")
DIAGNOSTICS_REFUSED_MODULES = (RAW_HTTP_MODULES - {"http"}) | {"http.server", "http.cookiejar", "http.cookies"}
HTTP_CLIENT_NAMES = frozenset({"HTTPConnection", "HTTPSConnection", "HTTPResponse", "request", "getresponse",
                               "putrequest", "putheader", "endheaders", "connect", "send"})

RULES = (
    kit.ProtectedImports(label="raw HTTP import", modules=RAW_HTTP_MODULES,
                         approved=RAW_HTTP_SITES | {DIAGNOSTICS_SITE}, required=RAW_HTTP_SITES),
    kit.ProtectedImports(label="raw HTTP import in diagnostics", modules=DIAGNOSTICS_REFUSED_MODULES,
                         in_modules=frozenset({DIAGNOSTICS})),
    kit.ProtectedNames(label="HTTP client call in diagnostics", names=HTTP_CLIENT_NAMES,
                       in_modules=frozenset({DIAGNOSTICS})),
    kit.ProtectedNames(label="raw workspace call", names=RAW_CALL_NAMES),
    kit.ProtectedStrings(label="MLflow REST path", patterns=(MLFLOW_PATH,)),
)


def scan(root: Path) -> list[str]:
    return kit.scan(root, RULES)


def test_s005_the_engine_makes_raw_http_only_at_the_listed_sites():
    assert scan(PACKAGE) == []


# --- negative fixtures: qa's plant, and each reference form ------------------------------------------

R_REST_DELETE = (  # qa's R-rest-delete, appended to pipeline.py
    "def _purge_traces(w, trace_ids):\n"
    "    return w.api_client.do(\"POST\", \"/api/2.0/mlflow/traces/delete-traces\", body={\"request_ids\": trace_ids})\n"
)


@pytest.mark.parametrize("source, label", [
    ("import requests\n", "raw HTTP import in diagnostics"),
    ("import urllib3\n", "raw HTTP import in diagnostics"),
    ("from http import server\n", "raw HTTP import in diagnostics"),
    ("import http.client\nhttp.client.HTTPSConnection('h').request('GET', '/x')\n", "HTTP client call in diagnostics"),
    ("import http.client\ndef f():\n    import http.client\n", "raw HTTP import"),  # only at module level
], ids=["requests", "urllib3", "http.server", "a request", "inside a function"])
def test_s005_diagnostics_may_only_import_http_client_to_shadow_its_print(source, label):
    found = kit.module_scan(DIAGNOSTICS, source, RULES)
    assert any(f"{label}:" in f or label in f for f in found), found


def test_s005_diagnostics_shadowing_http_clients_print_is_allowed():
    source = "import http.client\n\ndef install():\n    http.client.print = print\n"
    assert kit.module_scan(DIAGNOSTICS, source, RULES) == []


def test_s005_qas_rest_delete_plant_is_refused():
    found = kit.module_scan("pipeline.py", R_REST_DELETE, RULES)
    assert any("raw workspace call" in f for f in found) and any("MLflow REST path" in f for f in found), found


def test_s005_an_mlflow_path_at_an_allowed_site_is_refused():
    source = ("class HttpxApiTransport:\n"
              "    def __init__(self, client=None):\n"
              "        import httpx\n"
              "        self._client = client or httpx.Client()\n"
              "        self._client.request(\"POST\", \"https://h/api/2.0/mlflow/traces/delete-traces\")\n")
    found = kit.module_scan("targets/genie_one_api.py", source, RULES)
    assert [f for f in found if "MLflow REST path" in f] and not [f for f in found if "raw HTTP import" in f], found


RAW_FORMS = [
    ("pipeline.py", "import httpx\n", "raw HTTP import"),
    ("pipeline.py", "import httpx as h\n", "raw HTTP import"),
    ("pipeline.py", "from httpx import Client\n", "raw HTTP import"),
    ("pipeline.py", "import requests\n", "raw HTTP import"),
    ("pipeline.py", "import urllib.request\n", "raw HTTP import"),
    ("pipeline.py", "from urllib import request\n", "raw HTTP import"),
    ("pipeline.py", "from urllib.request import Request\n", "raw HTTP import"),
    ("pipeline.py", "import http.client\n", "raw HTTP import"),
    ("pipeline.py", "from http import client\n", "raw HTTP import"),
    ("pipeline.py", "import urllib3\n", "raw HTTP import"),
    ("pipeline.py", "import socket\n", "raw HTTP import"),
    ("pipeline.py", "from databricks.sdk.core import ApiClient\n", "raw HTTP import"),
    ("targets/genie_one_api.py", "def f():\n    import httpx\n", "raw HTTP import"),  # the right module, another site
    ("targets/genie_one_mcp.py", "class HttpxTransport:\n    def post(self):\n        import httpx\n", "raw HTTP import"),
    ("pipeline.py", "def f(w):\n    return w.api_client.do('GET', '/api/2.0/x')\n", "raw workspace call"),
    ("pipeline.py", "def f(w):\n    return w.genie._api.do('GET', '/api/2.0/x')\n", "raw workspace call"),
    ("pipeline.py", "import functools\ndef f(w):\n    return functools.partial(w.api_client.do, 'POST')\n",
     "raw workspace call"),
    ("pipeline.py", "def f(w):\n    send = w.api_client\n    return send\n", "raw workspace call"),
    ("pipeline.py", "def f(w, g):\n    return g(w, 'api_client')\n", "raw workspace call"),  # a literal, as getattr takes it
    ("tracing/build.py", "def f(c):\n    return c.urlopen('x')\n", "raw workspace call"),
    ("pipeline.py", "PATH = '/api/2.0/mlflow/experiments/delete'\n", "MLflow REST path"),
    ("pipeline.py", "def f(h):\n    return f'{h}/api/2.0/MLflow/traces'\n", "MLflow REST path"),
    ("pipeline.py", "PATH = 'mlflow/traces/delete-traces'\n", "MLflow REST path"),
]


@pytest.mark.parametrize("module,source,label", RAW_FORMS, ids=[f[1][:40] for f in RAW_FORMS])
def test_s005_each_raw_http_form_outside_its_site_is_refused(module, source, label):
    assert any(label in f for f in kit.module_scan(module, source, RULES)), source


@pytest.mark.parametrize("module,source", [
    ("contracts/observation.py", "from urllib.parse import unquote, urlsplit\n"),  # parsing, no request
    ("targets/fake.py", "class F:\n    def __init__(self):\n        self.requests = []\n"),  # an attribute named requests
    ("targets/genie_one_api.py", "class HttpxApiTransport:\n    def __init__(self, client=None):\n        import httpx\n"),
    ("contracts/mlflow_conventions.py", "DOC = 'package/mlflow_conventions.yaml'\n"),  # not an /mlflow/ path
    ("targets/genie_one_mcp.py", "MLFLOW_SEGMENT = 'mlflow'\n"),
])
def test_s005_parsing_fakes_and_the_listed_sites_are_not_findings(module, source):
    assert kit.module_scan(module, source, RULES) == []


# --- the run-time refusal at the listed sites -------------------------------------------------------


class _Recording:
    def __init__(self):
        self.sent = []

    def request(self, method, url, **kw):
        self.sent.append(url)
        raise AssertionError("sent")

    def post(self, url, **kw):
        self.sent.append(url)
        raise AssertionError("sent")


@pytest.mark.parametrize("url", ["https://workspace.example.com/api/2.0/mlflow/traces/delete-traces",
                                 "https://workspace.example.com/API/2.0/MLflow/experiments/delete",
                                 "https://workspace.example.com/ajax-api/2.0/mlflow/traces"])
def test_s005_the_transports_never_send_a_path_that_names_mlflow(url):
    from genie_one_eval.targets.genie_one_api import HttpxApiTransport
    from genie_one_eval.targets.genie_one_mcp import HttpxTransport, RawPathRefused

    api, mcp = _Recording(), _Recording()
    with pytest.raises(RawPathRefused):
        HttpxApiTransport(client=api).request("POST", url, {}, 1.0)
    with pytest.raises(RawPathRefused):
        HttpxTransport(client=mcp).post(url, {}, b"{}", 1.0)
    assert api.sent == [] and mcp.sent == []


# qa's W-4 rerun S-1 (6032bf7b): spellings a server reads as /mlflow/, compared on the normalised path.
SPELLINGS = {
    "pct-m": "/api/2.0/%6Dlflow/traces/delete-traces",
    "pct-lower": "/api/2.0/ml%66low/traces/delete-traces",
    "pct-slash": "/api/2.0/mlflow%2Ftraces%2Fdelete-traces",
    "path-param": "/api/2.0/mlflow;v=1/traces/delete-traces",
    "pct-twice": "/api/2.0/%256Dlflow/traces/delete-traces",
    "pct-param": "/api/2.0/mlflow%3Bv=1/traces",
    "upper": "/API/2.0/MLFLOW/traces/delete-traces",
    "double-slash": "/api/2.0//mlflow/traces/delete-traces",
    "dot-segment": "/api/2.0/./mlflow/traces/delete-traces",
    "dot-dot": "/api/2.0/x/../mlflow/traces/delete-traces",
    "pct-dot-dot": "/api/2.0/x/%2E%2E/mlflow/traces",
    "trailing": "/api/2.0/mlflow",
}
NO_STABLE_FORM = {
    "deep": "/api/2.0/" + "%25" * 8 + "6Dlflow/traces",  # still decoding after DECODE_ROUNDS
    "bad-escape": "/api/2.0/%zzlflow/traces",  # % left after decoding
    "literal-percent": "/api/2.0/genie/one/conversations/a%25b",  # decodes to a lone %
}


def _refused_by_both(path):
    from genie_one_eval.targets.genie_one_api import HttpxApiTransport
    from genie_one_eval.targets.genie_one_mcp import HttpxTransport, RawPathRefused

    api, mcp = _Recording(), _Recording()
    with pytest.raises(RawPathRefused):
        HttpxApiTransport(client=api).request("POST", "https://workspace.example.com" + path, {}, 1.0)
    with pytest.raises(RawPathRefused):
        HttpxTransport(client=mcp).post("https://workspace.example.com" + path, {}, b"{}", 1.0)
    assert api.sent == [] and mcp.sent == []


@pytest.mark.parametrize("how", sorted(SPELLINGS))
def test_s005_a_spelling_of_mlflow_is_refused_by_both_transports(how):
    _refused_by_both(SPELLINGS[how])


@pytest.mark.parametrize("how", sorted(NO_STABLE_FORM))
def test_s005_a_path_with_no_stable_form_is_refused_by_both_transports(how):
    from genie_one_eval.targets.genie_one_mcp import normalised_path

    assert normalised_path("https://workspace.example.com" + NO_STABLE_FORM[how]) is None
    _refused_by_both(NO_STABLE_FORM[how])


def test_s005_the_normalised_path_is_what_a_server_reads():
    from genie_one_eval.targets.genie_one_mcp import normalised_path

    assert normalised_path("https://h/API/2.0/x/..//%6Dlflow;v=1/./Traces%2Fdelete?q=1#f") == "/api/2.0/mlflow/traces/delete"
    assert normalised_path("https://h/../../mlflow") == "/mlflow"  # nothing above the root to pop


def test_s005_the_transports_send_their_own_paths():  # the normaliser's control: real paths still go
    from genie_one_eval.targets.genie_one_api import CONVERSATIONS_PATH, HttpxApiTransport, conversation_path
    from genie_one_eval.targets.genie_one_mcp import GATEWAY_PATH, HttpxTransport

    api, mcp = _Recording(), _Recording()
    host = "https://workspace.example.com"
    urls = (f"{host}{CONVERSATIONS_PATH}?page_size=100&page_token=abc%3D%3D",
            f"{host}{CONVERSATIONS_PATH}?page_token=a%2Fmlflow%2Fb",  # only the path is compared, never the query
            f"{host}{CONVERSATIONS_PATH}/01ef%2D00c1",  # an encoded path that isn't MLflow decodes and goes
            host + conversation_path("01ef00000000000000000000000000c1"))
    for url in urls:
        with pytest.raises(AssertionError, match="sent"):
            HttpxApiTransport(client=api).request("GET", url, {}, 1.0)
    with pytest.raises(AssertionError, match="sent"):
        HttpxTransport(client=mcp).post(host + GATEWAY_PATH, {}, b"{}", 1.0)
    assert api.sent == list(urls) and len(mcp.sent) == 1


def test_s005_the_transports_send_other_paths():  # the refusal's control
    from genie_one_eval.targets.genie_one_api import HttpxApiTransport
    from genie_one_eval.targets.genie_one_mcp import HttpxTransport

    api, mcp = _Recording(), _Recording()
    url = "https://workspace.example.com/api/2.0/genie/conversations?mlflow=1"
    with pytest.raises(AssertionError, match="sent"):
        HttpxApiTransport(client=api).request("GET", url, {}, 1.0)
    with pytest.raises(AssertionError, match="sent"):
        HttpxTransport(client=mcp).post("https://workspace.example.com/api/2.0/mcp/genie", {}, b"{}", 1.0)
    assert api.sent == [url] and len(mcp.sent) == 1
