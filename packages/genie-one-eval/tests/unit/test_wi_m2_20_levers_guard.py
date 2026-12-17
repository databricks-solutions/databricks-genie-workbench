"""WI-M2-20 AC-29 guard, rebuilt fail-closed for F-049 review r1 R10 (PRD-NFR-1): nothing under
``recommend/`` applies anything. Data for the shared guard kit (tests/unit/guardkit.py).

The old guard listed the write calls it knew and missed a write reached through a binding
(``run = w.statement_execution.execute_statement``) or an SDK write method it didn't name
(``w.tables.update``). This one is an allow-list: in every module under ``recommend/`` it refuses,
in any form the kit reads (call, attribute, binding, alias import, keyword, string literal, partial,
a getattr with a literal), outside the approved uses below:

- **every write method of the installed Databricks SDK's workspace services**, enumerated here by
  introspection (``sdk_surface``): the public functions of each service class a ``WorkspaceClient``
  property returns (``databricks.sdk.service.*`` and ``databricks.sdk.mixins.*``), less the reads.
  A read is a name that starts with ``get``, ``list``, ``read``, ``search``, ``export``, ``wait`` or
  ``describe`` (as a word: ``get``, ``get_permissions``), or one of ``current``, ``me``, ``exists``
  (the current metastore assignment, the calling user, a path test). Everything else is protected,
  ``query*`` (a model or index invocation) and ``batch_get`` included: when in doubt, protected;
- **every SDK service** (``tables``, ``statement_execution``, ``files``, ``permissions``, ``genie``...,
  the same enumeration) as an attribute, import, keyword or string; a bare local name such as
  ``tokens`` reaches no service, so that form alone is ignored. So ``w.tables.update`` is refused
  twice, and a service is reached only at owners.py's two reads;
- **the executor's** ``execute`` and ``execute_statement`` (and ``executemany``, ``sql``, ``submit``),
  **the store's writers** (``upsert_*``, ``replace_*``, ``update_run``, ``write_bytes``, ``write_raw``,
  ``merge``) and **file and MLflow writes** (``open``, ``write``, ``write_text``, ``log_artifact``...);
- **imports** (absolute or relative) of ``targets``, ``store.writer``, Auto-Optimize
  (``genie_space_optimizer``) and of the SDK beyond its error classes and service data types. Raw
  HTTP (httpx, requests, urllib3, the SDK's core) is test_s005_raw_http_guard's rule, composed here
  (``RULES`` includes its rules), not repeated.

Approved, each ``required`` (a moved or deleted site fails the guard), each one (site, name, form):

- ``levers/readers.py`` ``SqlDomainReader.table_tags``: ``execute`` as an attribute, called directly,
  on a module constant that starts with ``SELECT`` and is one read-only statement (``sql_findings``);
- ``owners.py`` ``SdkTableOwners.owner``: ``tables``, only as ``.tables.get``;
  ``SdkAgentManagers.managers``: ``permissions``, only as ``.permissions.get``, and the string
  ``"genie"`` (the object type it reads); ``Owners._table``: the attribute ``tables`` of the
  ``Owners`` record (a reader protocol, not the SDK service).

Ordinary Python that shares a write method's name is exempt in that one form only (``ORDINARY``):
the builtin ``set`` and the locals ``start`` as bare names, ``update`` as pydantic's
``model_copy(update=...)`` keyword and parameter. No attribute is exempt by name (review r2 N2):
Python's own ``add``, ``replace`` and ``validate`` (which SDK services also have:
``InstanceProfilesAPI.add``, ``IpAccessListsAPI.replace``, ``StorageCredentialsAPI.validate``) are
allowed only called directly on a literal receiver or at a listed (module, site, receiver)
(``APPROVED_ORDINARY``, every one required), and ``validate`` defined only as levers.validate
(``ordinary_findings``). Service imports are allow-listed data symbols (``SERVICE_DATA``); any
``*API`` class, module or star import is refused (``service_import_findings``).

Scope (guardkit's note): a lint against accidental reach, not a sandbox. Reflection is refused by
the kit's rule (run here on recommend/ too); a computed name is out of scope.
"""

from __future__ import annotations

import ast
import inspect
import re
from pathlib import Path

import pytest

import genie_one_eval
from genie_one_eval import sqlcheck

from . import guardkit as kit
from . import test_s005_raw_http_guard as raw_http
from .test_wi_m2_27_mlflow_allowlist import NON_MLFLOW_ALLOW

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
SCOPE = ("recommend/",)
READERS = "recommend/levers/readers.py"
OWNERS = "recommend/owners.py"
READER_SITE = (READERS, "SqlDomainReader.table_tags")
TABLE_OWNER_SITE = (OWNERS, "SdkTableOwners.owner")
AGENT_MANAGER_SITE = (OWNERS, "SdkAgentManagers.managers")
OWNERS_RECORD_SITE = (OWNERS, "Owners._table")
# The one SDK read each owner site makes: (site) -> (service, method).
OWNER_READS = {TABLE_OWNER_SITE: ("tables", "get"), AGENT_MANAGER_SITE: ("permissions", "get")}

# --- the installed SDK's surface, by introspection ---------------------------------------------

READ = re.compile(r"^(get|list|read|search|export|wait|describe)(_|$)")
READ_NAMES = frozenset({"current", "me", "exists"})
SDK_MODULES = ("databricks.sdk.service", "databricks.sdk.mixins")


def sdk_surface() -> tuple[dict[str, type], frozenset[str], frozenset[str]]:
    """(service name -> class, write methods, read methods) of the installed SDK's WorkspaceClient."""
    from databricks.sdk import WorkspaceClient

    services: dict[str, type] = {}
    for name, prop in inspect.getmembers(WorkspaceClient):
        if name.startswith("_") or not isinstance(prop, property):
            continue
        cls = inspect.signature(prop.fget).return_annotation
        if inspect.isclass(cls) and cls.__module__.startswith(SDK_MODULES):
            services[name] = cls
    methods = {m for cls in services.values() for m, _ in inspect.getmembers(cls, inspect.isfunction)
               if not m.startswith("_")}
    reads = frozenset(m for m in methods if READ.match(m) or m in READ_NAMES)
    return services, frozenset(methods - reads), reads


SDK_SERVICES, SDK_WRITES, SDK_READS = sdk_surface()

EXECUTOR = frozenset({"execute", "execute_statement", "executemany", "executescript", "sql", "submit"})
STORE_WRITERS = frozenset({"update_run", "write_bytes", "write_raw", "merge"})
STORE_WRITER_PATTERNS = (re.compile(r"upsert_\w+"), re.compile(r"replace_\w+"))
FILE_AND_MLFLOW_WRITES = frozenset({"open", "write", "write_text", "writelines", "mkdir", "makedirs", "unlink",
                                    "rmdir", "rmtree", "touch", "send", "send_raw", "post", "log_artifact",
                                    "log_text", "log_dict", "set_tag", "set_tags", "commit", "grant", "revoke"})
WRITE_NAMES = SDK_WRITES | EXECUTOR | STORE_WRITERS | FILE_AND_MLFLOW_WRITES

# (name, form): ordinary Python sharing a write method's name, in the one form it takes here. None
# is an attribute: no method name is exempt by name (review r2 N2).
ORDINARY = frozenset({
    ("set", "name"),  # the builtin set(...)
    ("start", "name"),  # a local offset (firewall)
    ("update", "keyword"), ("update", "name"),  # pydantic's model_copy(update=...), and brief.py's override of it
    ("sql", "ImportFrom.module"),  # a part of the module path genie_one_eval.store.sql (its executor's types)
})

# --- review r2 N2: Python's own add, replace and validate, allow-listed by site ----------------------
# SDK services have methods of these names (InstanceProfilesAPI.add, IpAccessListsAPI.replace,
# StorageCredentialsAPI.validate...). Each is refused in every form (``ordinary_findings``) except:
# called directly as ``<receiver>.<name>(...)`` where the receiver is a literal (a str, f-string,
# set or dict display), or at one of the uses listed here, each (module, site, receiver as written,
# name), every one required to exist. ``validate`` is defined only as levers.validate.
ORDINARY_NAMES = frozenset({"add", "replace", "validate"})
LITERAL_RECEIVERS = (ast.Constant, ast.JoinedStr, ast.Set, ast.SetComp, ast.Dict, ast.DictComp)
APPROVED_ORDINARY = frozenset({
    # set.add, on sets the function builds (corpus.py _Builder.__init__, readers.py, invariants.py)
    ("recommend/corpus.py", "_Builder.text", "self.texts", "add"),
    ("recommend/corpus.py", "_Builder.text", "self.seen[kind]", "add"),
    ("recommend/corpus.py", "_Builder.number", "self.numbers", "add"),
    ("recommend/corpus.py", "_Builder.number", "self.seen[kind]", "add"),
    ("recommend/levers/readers.py", "names_from_pages", "clash", "add"),
    ("recommend/levers/readers.py", "names_from_pages", "seen", "add"),
    ("recommend/levers/invariants.py", "_terms", "out", "add"),
    # str.replace, on str values (typed str parameters, or a str method's result)
    ("recommend/firewall.py", "canonical_number", "text.strip()", "replace"),
    ("recommend/firewall.py", "canonical_number", "text.strip().replace(',', '')", "replace"),
    ("recommend/firewall.py", "_representations", "current_text", "replace"),
    ("recommend/firewall.py", "_representations", "current_text.replace('\\\\', '\\\\\\\\')", "replace"),
    ("recommend/leak_check.py", "_sql_trigrams", "text", "replace"),
    ("recommend/levers/refs.py", "sql_name", "p", "replace"),
    ("recommend/levers/refs.py", "quoted_principal", "principal", "replace"),
    ("recommend/levers/refs.py", "sql_string", "text", "replace"),
    ("recommend/levers/refs.py", "sql_string", "text.replace('\\\\', '\\\\\\\\')", "replace"),
    ("recommend/levers/grant_sql.py", "principal", "name", "replace"),  # FX-1: a back-quoted principal, as refs.py's
    ("recommend/templates.py", "_CONSOLIDATE_NONE", "_CONSOLIDATE", "replace"),
    ("recommend/templates.py", "_expand", "form", "replace"),
    ("recommend/templates.py", "FORMS", "_CONSOLIDATE", "replace"),
    ("recommend/templates.py", "Template.identifier_spans", "literal", "replace"),
    ("recommend/templates.py", "Template.identifier_spans", "literal.replace('{{', '{')", "replace"),
    ("recommend/templates.py", "_why", "form", "replace"),
    ("recommend/templates.py", "template", "_CONSOLIDATE", "replace"),
    # the lever text check, called by its module
    ("recommend/__init__.py", "_drafted_or_template", "levers", "validate"),
})
APPROVED_ORDINARY_DEFINITIONS = frozenset({("recommend/levers/__init__.py", "validate", "validate")})


def ordinary_findings(module: str, tree: ast.AST) -> list[str]:
    """Every use of ``add``, ``replace`` or ``validate`` in a scoped module outside the approved
    sites and forms, in any form the kit reads (attribute, name, keyword, string, import, partial,
    a binding: any attribute not called directly is refused)."""
    if not module.startswith(SCOPE):
        return []
    out: list[str] = []
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    for node, where in kit.sites(tree):
        for form, name in sorted({(f, n) for f, n in kit.identifiers(node) if n in ORDINARY_NAMES}):
            if form == "attribute" and isinstance(node, ast.Attribute) and node.attr == name:
                call = parents.get(node)
                direct = isinstance(call, ast.Call) and call.func is node
                if direct and (isinstance(node.value, LITERAL_RECEIVERS)
                               or (module, where, ast.unparse(node.value), name) in APPROVED_ORDINARY):
                    continue
            if form == "definition" and (module, where, name) in APPROVED_ORDINARY_DEFINITIONS:
                continue
            out.append(f"{module}:{getattr(node, 'lineno', 0)}: write: {name} ({form}) in {where}")
    return out


def approved_ordinary_seen(root: Path) -> set[tuple[str, str, str, str]]:
    """The approved uses the package actually makes (each listed use must be one)."""
    seen = set()
    for path in sorted((root / "recommend").rglob("*.py")):
        module = path.relative_to(root).as_posix()
        tree = ast.parse(path.read_text())
        parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
        for node, where in kit.sites(tree):
            if isinstance(node, ast.Attribute) and node.attr in ORDINARY_NAMES:
                call = parents.get(node)
                if isinstance(call, ast.Call) and call.func is node:
                    seen.add((module, where, ast.unparse(node.value), node.attr))
    return seen


# --- review r2 N2: service imports, data symbols only ---------------------------------------------
# ``databricks.sdk.service`` is imported only as these (module, symbol) pairs: data types, never a
# service class. Any ``*API`` symbol, a module import or a star import is refused.
SERVICE_DATA = frozenset({("databricks.sdk.service.iam", "PermissionLevel")})
SERVICE_PACKAGE = "databricks.sdk.service"


def service_import_findings(module: str, tree: ast.AST) -> list[str]:
    if not module.startswith(SCOPE):
        return []
    out: list[str] = []
    for node, where in kit.sites(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.name == SERVICE_PACKAGE or a.name.startswith(SERVICE_PACKAGE + "."):
                    out.append(f"{module}:{node.lineno}: service import: module {a.name} in {where}")
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module and (
                node.module == SERVICE_PACKAGE or node.module.startswith(SERVICE_PACKAGE + ".")):
            for a in node.names:
                if a.name.endswith("API"):
                    out.append(f"{module}:{node.lineno}: service import: API class {a.name} in {where}")
                elif (node.module, a.name) not in SERVICE_DATA:
                    out.append(f"{module}:{node.lineno}: service import: {node.module}.{a.name} not a listed "
                               f"data symbol in {where}")
    return out

EXECUTE_USE = (*READER_SITE, "execute", "attribute")
SERVICE_USES = frozenset({
    (*TABLE_OWNER_SITE, "tables", "attribute"),
    (*AGENT_MANAGER_SITE, "permissions", "attribute"),
    (*AGENT_MANAGER_SITE, "genie", "string"),
    (*OWNERS_RECORD_SITE, "tables", "attribute"),
})

APPLY_IMPORTS = frozenset({"genie_one_eval.targets", "genie_one_eval.store.writer", "genie_space_optimizer",
                           "databricks.sdk"})
SDK_DATA = frozenset({"databricks.sdk.errors", "databricks.sdk.service"})

OWN_RULES = (
    kit.ProtectedNames(
        label="write", names=WRITE_NAMES - ORDINARY_NAMES, patterns=STORE_WRITER_PATTERNS, exempt=ORDINARY, in_prefixes=SCOPE,
        approved_uses=frozenset({EXECUTE_USE}), required=frozenset({READER_SITE})),
    kit.ProtectedNames(
        label="SDK service", names=frozenset(SDK_SERVICES) | {"WorkspaceClient", "AccountClient"},
        ignore_forms=frozenset({"name"}), in_prefixes=SCOPE, approved_uses=SERVICE_USES,
        required=frozenset((m, s) for m, s, _, _ in SERVICE_USES)),
    kit.ProtectedImports(
        label="apply import", modules=APPLY_IMPORTS, except_modules=SDK_DATA, package="genie_one_eval",
        in_prefixes=SCOPE),
)
RULES = (*OWN_RULES, *raw_http.RULES)


def _constants(tree: ast.AST) -> dict[str, ast.AST]:
    return {t.id: n.value for n in getattr(tree, "body", []) if isinstance(n, ast.Assign)
            for t in n.targets if isinstance(t, ast.Name)}


def _resolve(node: ast.AST, consts: dict[str, ast.AST]) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name) and node.id in consts:
        return _resolve(consts[node.id], consts)
    if isinstance(node, ast.JoinedStr):
        out = []
        for v in node.values:
            piece = _resolve(v.value if isinstance(v, ast.FormattedValue) else v, consts)
            if piece is None:
                return None
            out.append(piece)
        return "".join(out)
    return None


def sql_findings(module: str, tree: ast.AST) -> list[str]:
    """At the approved reads: ``execute`` only called directly on one read-only SELECT literal, and each
    owner site's service only as ``.<service>.<its one read>``."""
    out: list[str] = []
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    consts = _constants(tree)
    for node, where in kit.sites(tree):
        if not isinstance(node, ast.Attribute):
            continue
        line = f"{module}:{node.lineno}"
        if (module, where) == READER_SITE and node.attr == "execute":
            call = parents.get(node)
            if not (isinstance(call, ast.Call) and call.func is node and call.args):
                out.append(f"{line}: execute at {where} not called directly with its statement")
                continue
            sql = _resolve(call.args[0], consts)
            if sql is None or not sql.lstrip().upper().startswith("SELECT") or not sqlcheck.is_read_only(sql):
                out.append(f"{line}: the statement at {where} isn't one read-only SELECT literal")
        read = OWNER_READS.get((module, where))
        if read and node.attr == read[0]:
            parent = parents.get(node)
            if not (isinstance(parent, ast.Attribute) and parent.value is node and parent.attr == read[1]):
                out.append(f"{line}: {read[0]} at {where} used other than as .{read[0]}.{read[1]}")
    return out


def extra(module: str, tree: ast.AST) -> list[str]:
    if not module.startswith(SCOPE):
        return []
    return (kit.reflection_findings(module, tree, NON_MLFLOW_ALLOW.get(module, frozenset())) + sql_findings(module, tree)
            + ordinary_findings(module, tree) + service_import_findings(module, tree))


def scan(root: Path) -> list[str]:
    return kit.scan(root, RULES, extra)


def module_findings(module: str, source: str) -> list[str]:
    """One module's findings, in memory (the fixtures)."""
    tree = ast.parse(source)
    return kit.module_findings(module, tree, RULES, set()) + extra(module, tree)


def _source(module: str) -> str:
    return (PACKAGE / module).read_text()


# --- the package -------------------------------------------------------------------------------


def test_wi_m2_20_r10_the_package_passes():
    assert any((PACKAGE / m).is_file() for m, _ in (READER_SITE, TABLE_OWNER_SITE))  # the scan reaches them
    assert scan(PACKAGE) == []


def test_wi_m2_20_levers_nothing_under_recommend_runs_writes_or_imports_targets():
    """The AC-29 name plants_wi_m2_20_levers.py runs: the same scan."""
    assert scan(PACKAGE) == []


# --- the protected list is the installed SDK's ------------------------------------------------


def test_wi_m2_20_r10_sdk_write_methods_are_derived_from_the_installed_sdk():
    from databricks.sdk.service.catalog import TablesAPI
    from databricks.sdk.service.files import FilesAPI
    from databricks.sdk.service.iam import PermissionsAPI
    from databricks.sdk.service.sql import StatementExecutionAPI

    assert len(SDK_SERVICES) > 100 and len(SDK_WRITES) > 200, (len(SDK_SERVICES), len(SDK_WRITES))
    for service, cls in {"tables": TablesAPI, "statement_execution": StatementExecutionAPI,
                         "permissions": PermissionsAPI, "files": FilesAPI}.items():
        assert issubclass(SDK_SERVICES[service], cls)  # files is the SDK's FilesExt mixin
    named = {"update", "execute_statement", "set", "upload", "delete", "create", "trash_space", "update_space",
             "create_message", "start_conversation", "permanent_delete", "upsert_data"}
    assert named <= SDK_WRITES, named - SDK_WRITES
    for service, method in [("tables", "update"), ("statement_execution", "execute_statement"), ("permissions", "set"),
                            ("permissions", "update"), ("files", "upload"), ("files", "delete"), ("grants", "update")]:
        assert method in dict(inspect.getmembers(SDK_SERVICES[service], inspect.isfunction)), (service, method)
    genie = {m for m, _ in inspect.getmembers(SDK_SERVICES["genie"], inspect.isfunction) if not m.startswith("_")}
    assert {"create_space", "update_space", "trash_space", "create_message"} <= genie & SDK_WRITES
    # Every SDK write and service is in the rules, and nothing ordinary is exempt but the listed forms.
    write, service, imports = OWN_RULES
    # add, replace and validate are SDK writes held by ordinary_findings, the stricter rule (N2).
    assert ORDINARY_NAMES <= SDK_WRITES and not ORDINARY_NAMES & write.names
    assert SDK_WRITES - ORDINARY_NAMES <= write.names and EXECUTOR <= write.names and STORE_WRITERS <= write.names
    assert set(SDK_SERVICES) <= service.names
    assert {"genie_one_eval.targets", "genie_one_eval.store.writer"} <= imports.modules
    assert write.exempt == ORDINARY and not write.approved and not write.approved_modules
    assert not service.approved and not service.approved_modules and service.ignore_forms == {"name"}


def test_wi_m2_20_r10_the_owner_reads_exist_in_the_installed_sdk():
    for service, method in OWNER_READS.values():
        cls = SDK_SERVICES[service]
        assert method in dict(inspect.getmembers(cls, inspect.isfunction)), (service, method)
        assert method in SDK_READS and method not in SDK_WRITES


def test_wi_m2_20_r10_raw_http_is_the_package_wide_rule_composed_here():
    rule = raw_http.RULES[0]
    assert {"httpx", "requests", "urllib3"} <= rule.modules and rule.in_modules is None
    assert all(r in RULES for r in raw_http.RULES)


# --- negative fixtures: each form of each protected name ---------------------------------------

LEVER = "recommend/levers/comment.py"
FORMS = {
    "tables.update": {
        "call": "def f(w, n):\n    w.tables.update(n, comment='x')\n",
        "binding": "def f(w):\n    u = w.tables.update\n    return u\n",
        "alias import": "from databricks.sdk.service.catalog.TablesAPI import update as u\n",
        "keyword": "def f(g, w):\n    return g(tables=w)\n",  # update= is pydantic's keyword (ORDINARY)
        "string": "NAME = 'update'\n",
        "getattr literal": "def f(w):\n    return getattr(w.tables, 'update')\n",
        "partial": "import functools\n\ndef f(w):\n    return functools.partial(w.tables.update, 'a.b.c')\n",
    },
    "statement_execution.execute_statement": {
        "call": "def f(w):\n    w.statement_execution.execute_statement(statement='x', warehouse_id='w')\n",
        "binding": "def f(w):\n    run = w.statement_execution.execute_statement\n    return run\n",
        "alias import": "from databricks.sdk.service.sql import execute_statement as run\n",
        "keyword": "def f(g):\n    return g(execute_statement=1)\n",
        "string": "NAME = 'execute_statement'\n",
        "getattr literal": "def f(s):\n    return getattr(s, 'execute_statement')\n",
        "partial": "import functools\n\ndef f(s):\n    return functools.partial(s.execute_statement, 'x')\n",
    },
    "execute": {
        "call": "def f(ex):\n    ex.execute(\"COMMENT ON TABLE a.b.c IS 'x'\", [])\n",
        "binding": "def f(ex):\n    run = ex.execute\n    return run\n",
        "alias import": "from genie_one_eval.store.sql import execute as run\n",
        "keyword": "def f(g):\n    return g(execute=1)\n",
        "string": "NAME = 'execute'\n",
        "getattr literal": "def f(ex):\n    return getattr(ex, 'execute')\n",
        "partial": "import functools\n\ndef f(ex):\n    return functools.partial(ex.execute, 'x')\n",
    },
    "files.upload": {
        "call": "def f(w):\n    w.files.upload('/Volumes/a/b/c/x', b'')\n",
        "binding": "def f(f2):\n    up = f2.upload\n    return up\n",
        "alias import": "from databricks.sdk.service.files import upload as up\n",
        "keyword": "def f(g):\n    return g(upload=1)\n",
        "string": "NAME = 'upload'\n",
        "getattr literal": "def f(w):\n    return getattr(w.files, 'upload')\n",
        "partial": "import functools\n\ndef f(w):\n    return functools.partial(w.files.upload, '/x')\n",
    },
    "update_run": {
        "call": "def f(s):\n    s.update_run('r', status='x')\n",
        "binding": "def f(s):\n    u = s.update_run\n    return u\n",
        "alias import": "from genie_one_eval.store.writer import update_run as u\n",
        "keyword": "def f(g):\n    return g(update_run=1)\n",
        "string": "NAME = 'update_run'\n",
        "getattr literal": "def f(s):\n    return getattr(s, 'update_run')\n",
        "partial": "import functools\n\ndef f(s):\n    return functools.partial(s.update_run, 'r')\n",
    },
}
FIXTURES = [(target, form, src) for target, forms in FORMS.items() for form, src in forms.items()]


@pytest.mark.parametrize("target,form,source", FIXTURES, ids=[f"{t}-{f}" for t, f, _ in FIXTURES])
def test_wi_m2_20_r10_refuses_each_form(target, form, source):
    found = module_findings(LEVER, source)
    names = target.split(".")
    assert any(f"{n} (" in f for f in found for n in names), found


def test_wi_m2_20_r10_reviewer_probe_bound_execute_statement_called_later():
    """Probe (i): the statement method bound in a lever module and called later."""
    source = _source("recommend/levers/domain.py") + (
        "\n\ndef _plan(w, sql):\n    run = w.statement_execution.execute_statement\n"
        "    return run(statement=sql, warehouse_id='w')\n")
    found = module_findings("recommend/levers/domain.py", source)
    assert any("execute_statement (attribute) in _plan" in f for f in found), found
    assert any("statement_execution (attribute) in _plan" in f for f in found), found


def test_wi_m2_20_r10_reviewer_probe_tables_update_in_the_comment_lever():
    """Probe (ii): ``w.tables.update(full_name, comment=...)`` in recommend/levers/comment.py."""
    source = _source(LEVER) + "\n\ndef _apply(w, full_name, text):\n    w.tables.update(full_name, comment=text)\n"
    found = module_findings(LEVER, source)
    assert any("write: update (attribute) in _apply" in f for f in found), found
    assert any("SDK service: tables (attribute) in _apply" in f for f in found), found


@pytest.mark.parametrize("module", ["recommend/levers/page.py", "recommend/levers/comment.py", "recommend/__init__.py"])
def test_wi_m2_20_r10_reviewer_exact_probe_ex_execute_bound_and_called_later(module):
    """Review r1 R10, the reviewer's exact probe (i): an executor's ``ex.execute`` bound to a name and
    called later, in a module outside the one approved reader site."""
    source = _source(module) + (
        "\n\ndef _apply(ex, sql):\n    run = ex.execute\n    rows = []\n    rows.append(run(sql, []))\n    return rows\n")
    found = module_findings(module, source)
    assert any("execute (attribute) in _apply" in f for f in found), found


@pytest.mark.parametrize("module", ["recommend/levers/comment.py", "recommend/levers/domain.py", "recommend/owners.py"])
def test_wi_m2_20_r10_reviewer_exact_probe_client_tables_update(module):
    """Review r1 R10, the reviewer's exact probe (ii): ``client.tables.update(...)``, including in
    owners.py, where ``tables`` is approved only as ``.tables.get``."""
    source = _source(module) + "\n\ndef _apply(client, name, text):\n    client.tables.update(name, comment=text)\n"
    found = module_findings(module, source)
    assert any("update (attribute) in _apply" in f for f in found), found


def test_wi_m2_20_r10_store_writer_patterns_and_imports():
    for source, expected in [
        ("def f(s, r):\n    s.upsert_recommendations(r)\n", "upsert_recommendations"),
        ("def f(s, r):\n    s.replace_rows(r)\n", "replace_rows"),
        ("def f(p):\n    p.write_bytes(b'')\n", "write_bytes"),
        ("def f(p):\n    open(p, 'w')\n", "open (name)"),
        ("from genie_one_eval.targets import fake\n", "import of genie_one_eval.targets"),
        ("from ...targets import genie_one_api\n", "import of genie_one_eval.targets"),
        ("from ... import targets\n", "import of genie_one_eval.targets"),
        ("from ...store import writer\n", "import of genie_one_eval.store.writer"),
        ("import genie_space_optimizer\n", "import of genie_space_optimizer"),
        ("from databricks.sdk import WorkspaceClient\n", "import of databricks.sdk"),
        ("import httpx\n", "raw HTTP import"),
    ]:
        assert any(expected in f for f in module_findings(LEVER, source)), (source, expected)
    assert module_findings(LEVER, "from databricks.sdk.errors import NotFound\n") == []


# --- the approved sites: the control and its other half ---------------------------------------

READER_CALL = "self.executor.execute(TAGS_SQL, [])"


def test_wi_m2_20_r10_the_approved_reader_passes_and_the_same_call_elsewhere_fails():
    source = _source(READERS)
    assert READER_CALL in source
    assert module_findings(READERS, source) == []  # the control
    moved = source + f"\n\nclass _Other:\n    def tags(self):\n        return {READER_CALL}\n"
    assert any("execute (attribute) in _Other.tags" in f for f in module_findings(READERS, moved))
    other = source + f"\n\ndef _other(self):\n    return {READER_CALL}\n"
    assert any("execute (attribute) in _other" in f for f in module_findings(READERS, other))


@pytest.mark.parametrize("old,new,expected", [
    ('TAGS_SQL = f"SELECT ', 'TAGS_SQL = f"UPDATE {TABLE_TAGS} SET tag_value = 1 -- ', "isn't one read-only SELECT"),
    ('TAGS_SQL = f"SELECT ', 'TAGS_SQL = f"WITH t AS (SELECT 1) SELECT ', "isn't one read-only SELECT"),
    (READER_CALL, "self.executor.execute(self.sql, [])", "isn't one read-only SELECT"),
    ("result = " + READER_CALL, "run = self.executor.execute\n            result = run(TAGS_SQL, [])",
     "not called directly"),
])
def test_wi_m2_20_r10_the_reader_runs_one_select_literal(old, new, expected):
    source = _source(READERS)
    assert old in source
    assert any(expected in f for f in module_findings(READERS, source.replace(old, new, 1)))


def test_wi_m2_20_r10_owners_reads_only_get():
    source = _source(OWNERS)
    assert module_findings(OWNERS, source) == []  # the control
    for old, new, expected in [
        ("self.w.tables.get(", "self.w.tables.update(", "update (attribute) in SdkTableOwners.owner"),
        ("self.w.tables.get(", "self.w.tables.list(", "tables at SdkTableOwners.owner used other than"),
        ('self.w.permissions.get("genie"', 'self.w.permissions.set("genie"', "set (attribute) in SdkAgentManagers"),
        ("self.w.tables.get(", "self.w.jobs.get(", "jobs (attribute) in SdkTableOwners.owner"),
    ]:
        assert old in source, old
        assert any(expected in f for f in module_findings(OWNERS, source.replace(old, new, 1))), (new, expected)


def test_wi_m2_20_r10_a_site_moved_away_fails_as_unseen(tmp_path):
    import shutil

    dest = tmp_path / "genie_one_eval"
    shutil.copytree(PACKAGE, dest, ignore=shutil.ignore_patterns("__pycache__"))
    assert scan(dest) == []  # the control before
    readers = dest / READERS
    readers.write_text(readers.read_text().replace("def table_tags(self)", "def all_tags(self)", 1))
    assert any("the approved site SqlDomainReader.table_tags wasn't seen" in f for f in scan(dest))


# --- review r2 N2: no exemption by attribute name ------------------------------------------------

# The reviewer's nine collision cases: an injected service's add, replace and validate, each direct,
# bound and through functools.partial.
COLLISIONS = {
    (name, how): src
    for name in ("add", "replace", "validate")
    for how, src in {
        "direct": f"def _apply(svc, x):\n    svc.{name}(x)\n",
        "bound": f"def _apply(svc, x):\n    run = svc.{name}\n    return run(x)\n",
        "partial": f"import functools\n\n\ndef _apply(svc, x):\n    return functools.partial(svc.{name}, x)\n",
    }.items()
}


@pytest.mark.parametrize("name, how", list(COLLISIONS), ids=[f"{n}-{h}" for n, h in COLLISIONS])
@pytest.mark.parametrize("module", ["recommend/levers/comment.py", "recommend/__init__.py"])
def test_wi_m2_20_n2_reviewer_collision_cases_are_refused(module, name, how):
    source = _source(module) + "\n\n" + COLLISIONS[(name, how)]
    assert any(f"write: {name} (attribute) in _apply" in f for f in ordinary_findings(module, ast.parse(source)))
    assert any(f"write: {name} (attribute) in _apply" in f for f in module_findings(module, source))


@pytest.mark.parametrize("module_path, cls, name, call", [
    ("compute", "InstanceProfilesAPI", "add", "p.add('arn')"),
    ("compute", "InstanceProfilesAPI", "add", "run = p.add\n    run('arn')"),
    ("catalog", "StorageCredentialsAPI", "validate", "p.validate(url='s3://x')"),
    ("settings", "IpAccessListsAPI", "replace", "p.replace('id', 'label', [])"),
], ids=["instance_profiles_add", "instance_profiles_add_bound", "storage_credentials_validate", "ip_access_lists_replace"])
def test_wi_m2_20_n2_typed_sdk_services_are_refused_by_this_rule(module_path, cls, name, call):
    """The reviewer's typed cases. Each is caught by the name rule itself (ordinary_findings, not an
    incidental settings or service rule) and by the import allow-list (an API class)."""
    import importlib

    assert name in dict(inspect.getmembers(getattr(importlib.import_module(f"databricks.sdk.service.{module_path}"), cls),
                                           inspect.isfunction))
    source = (f"from databricks.sdk.service.{module_path} import {cls}\n\n\n"
              f"def _apply(p: {cls}):\n    {call}\n")
    tree = ast.parse(source)
    assert any(f"write: {name} (attribute) in _apply" in f for f in ordinary_findings(LEVER, tree))
    assert any(f"API class {cls}" in f for f in service_import_findings(LEVER, tree))
    assert any(f"write: {name} (attribute) in _apply" in f for f in module_findings(LEVER, source))


@pytest.mark.parametrize("source, expected", [
    ("NAME = 'replace'\n", "write: replace (string)"),
    ("def f(g):\n    return g(add=1)\n", "write: add (keyword)"),
    ("def f(s):\n    return getattr(s, 'validate')\n", "write: validate (string)"),
    ("from genie_one_eval.store import add as _a\n", "write: add (import)"),
    ("def add(x):\n    return x\n", "write: add (definition)"),
    ("def validate(x):\n    return x\n", "write: validate (definition)"),
    ("def f(add):\n    return add\n", "write: add (name)"),
], ids=["string", "keyword", "getattr", "import", "def_add", "def_validate", "parameter"])
def test_wi_m2_20_n2_every_other_form_is_refused(source, expected):
    assert any(expected in f for f in module_findings(LEVER, source)), module_findings(LEVER, source)


@pytest.mark.parametrize("source", [
    "X = 'a-b'.replace('-', '')\n", "def f(x):\n    return f'{x}'.replace('a', 'b')\n",
    "def f():\n    s = {1}\n    {2}.add(3)\n    return s\n",
])
def test_wi_m2_20_n2_a_literal_receiver_passes(source):
    assert ordinary_findings(LEVER, ast.parse(source)) == []


def test_wi_m2_20_n2_an_approved_use_is_bound_to_its_site_and_receiver():
    source = _source("recommend/levers/refs.py")
    assert ordinary_findings("recommend/levers/refs.py", ast.parse(source)) == []  # the control
    other_site = source + "\n\ndef _other(p):\n    return p.replace('`', '``')\n"
    assert any("replace (attribute) in _other" in f for f in ordinary_findings("recommend/levers/refs.py",
                                                                                 ast.parse(other_site)))
    other_receiver = source.replace('principal.replace("`", "``")', 'svc.replace("`", "``")', 1)
    assert other_receiver != source
    assert any("replace (attribute) in quoted_principal" in f
               for f in ordinary_findings("recommend/levers/refs.py", ast.parse(other_receiver)))
    bound = source.replace('principal.replace("`", "``")', '(r := principal.replace)("`", "``")', 1)
    assert any("replace (attribute) in quoted_principal" in f
               for f in ordinary_findings("recommend/levers/refs.py", ast.parse(bound)))


def test_wi_m2_20_n2_every_approved_ordinary_use_exists():
    """Required, as the approved sites are: the list is exactly the package's uses."""
    assert approved_ordinary_seen(PACKAGE) == APPROVED_ORDINARY
    assert all(m.startswith(SCOPE) for m, *_ in APPROVED_ORDINARY | APPROVED_ORDINARY_DEFINITIONS)


@pytest.mark.parametrize("source, expected", [
    ("from databricks.sdk.service.catalog import TablesAPI\n", "API class TablesAPI"),
    ("from databricks.sdk.service.catalog import TableInfo\n", "not a listed data symbol"),
    ("from databricks.sdk.service.iam import PermissionLevel, PermissionsAPI\n", "API class PermissionsAPI"),
    ("from databricks.sdk.service.iam import *\n", "not a listed data symbol"),
    ("import databricks.sdk.service.iam\n", "service import: module databricks.sdk.service.iam"),
    ("import databricks.sdk.service.iam as iam\n", "service import: module databricks.sdk.service.iam"),
    ("from databricks.sdk.service import iam\n", "not a listed data symbol"),
], ids=["api", "unlisted", "api_beside_data", "star", "module", "module_alias", "submodule"])
def test_wi_m2_20_n2_service_imports_are_data_symbols_only(source, expected):
    assert any(expected in f for f in module_findings(LEVER, source)), module_findings(LEVER, source)


def test_wi_m2_20_n2_the_listed_service_symbols_are_data():
    import enum
    import importlib

    assert module_findings(LEVER, "from databricks.sdk.service.iam import PermissionLevel\n") == []  # the control
    services = tuple(SDK_SERVICES.values())
    for module, symbol in SERVICE_DATA:
        obj = getattr(importlib.import_module(module), symbol)
        assert not symbol.endswith("API") and not (inspect.isclass(obj) and issubclass(obj, services))
        assert isinstance(obj, type) and issubclass(obj, enum.Enum), (module, symbol)
