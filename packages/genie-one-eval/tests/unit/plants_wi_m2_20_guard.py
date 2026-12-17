"""WI-M2-20 R10, the no-application guard (test_wi_m2_20_levers_guard): planted faults, run by path
(see plantkit). Each src plant appends one forbidden form to a real recommend/ module; each test
plant weakens the guard itself (a wider approved site, an emptied protected list)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_20_levers_guard.py"
R = "src/genie_one_eval/recommend/"
L = R + "levers/"
HEAD = "from __future__ import annotations\n"


def _append(name: str, module: str, code: str) -> Plant:
    """``code`` added right after the module's ``__future__`` import."""
    return Plant(name, module, HEAD, f"{HEAD}\n\n{code}\n", T)


PLANTS = [
    # the reviewer's two probes
    _append("probe (ii): w.tables.update(full_name, comment=...) in the comment lever", L + "comment.py",
            "def _apply(w, full_name, text):\n    w.tables.update(full_name, comment=text)\n"),
    _append("probe (i): execute_statement bound in a lever and called later", L + "domain.py",
            "def _plan(w, sql):\n    run = w.statement_execution.execute_statement\n"
            "    return run(statement=sql, warehouse_id='w')\n"),
    # the reviewer's exact forms (review-slice-006-f049.md R10)
    _append("exact probe (i): ex.execute bound and called later, in the page lever", L + "page.py",
            "def _apply(ex, sql):\n    run = ex.execute\n    rows = []\n    rows.append(run(sql, []))\n    return rows\n"),
    _append("exact probe (ii): client.tables.update(...) in the domain lever", L + "domain.py",
            "def _apply(client, name, text):\n    client.tables.update(name, comment=text)\n"),
    # one forbidden form each
    _append("alias import of a store writer", L + "page.py", "from genie_one_eval.store.writer import update_run as _record"),
    _append("keyword of the statement method", L + "access.py",
            "def _k(g):\n    return g(execute_statement='SELECT 1')\n"),
    _append("string naming an SDK write", R + "owners.py", "_OP = 'upload'\n"),
    _append("getattr with a literal", R + "brief.py", "def _g(w):\n    return getattr(w.files, 'upload')\n"),
    _append("partial of the executor", R + "firewall.py",
            "import functools\n\n\ndef _p(ex):\n    return functools.partial(ex.execute, 'UPDATE t SET a = 1')\n"),
    _append("the executor in another function of readers.py", L + "readers.py",
            "def _other(ex):\n    return ex.execute('SELECT 1', [])\n"),
    _append("files.upload called", R + "templates.py", "def _u(w):\n    w.files.upload('/Volumes/a/b/c/x', b'')\n"),
    _append("a store writer by pattern", R + "corpus.py", "def _w(s, r):\n    return s.upsert_recommendations(r)\n"),
    _append("write_bytes", R + "leak_check.py", "def _wb(p):\n    p.write_bytes(b'')\n"),
    _append("a relative import of targets", L + "refs.py", "from ...targets import fake as _fake"),
    _append("an httpx import (the raw-HTTP rule, composed)", L + "auto_optimize_seeds.py", "import httpx"),
    _append("the SDK client imported", L + "__init__.py", "from databricks.sdk import WorkspaceClient"),
    # the approved sites, misused
    Plant("the reader's statement isn't a SELECT", L + "readers.py", 'TAGS_SQL = f"SELECT ',
          'TAGS_SQL = f"UPDATE {TABLE_TAGS} SET tag_value = 1 -- ', T),
    Plant("the reader's site renamed (required, unseen)", L + "readers.py",
          "    def table_tags(self) -> list[dict]:\n        try:\n            result = self.executor.execute(",
          "    def all_tags(self) -> list[dict]:\n        try:\n            result = self.executor.execute(", T),
    Plant("owners writes the table", R + "owners.py", "self.w.tables.get(", "self.w.tables.update(", T),
    Plant("owners reads another method", R + "owners.py", "self.w.tables.get(", "self.w.tables.list(", T),
    Plant("owners sets the agent's permissions", R + "owners.py", 'self.w.permissions.get("genie"',
          'self.w.permissions.set("genie"', T),
    # The reviewer's nine collision cases (an injected service's add, replace, validate;
    # direct, bound, partial), each in a real module, and the typed IpAccessListsAPI.replace
    *[_append(f"N2 collision: svc.{name} {how}", module, code) for (name, how), module, code in [
        (("add", "direct"), L + "comment.py", "def _apply(svc, x):\n    svc.add(x)\n"),
        (("add", "bound"), L + "page.py", "def _apply(svc, x):\n    run = svc.add\n    return run(x)\n"),
        (("add", "partial"), L + "domain.py",
         "import functools\n\n\ndef _apply(svc, x):\n    return functools.partial(svc.add, x)\n"),
        (("replace", "direct"), R + "firewall.py", "def _apply(svc, x):\n    svc.replace(x)\n"),
        (("replace", "bound"), R + "templates.py", "def _apply(svc, x):\n    run = svc.replace\n    return run(x)\n"),
        (("replace", "partial"), L + "refs.py",
         "import functools\n\n\ndef _apply(svc, x):\n    return functools.partial(svc.replace, x)\n"),
        (("validate", "direct"), R + "brief.py", "def _apply(svc, x):\n    svc.validate(x)\n"),
        (("validate", "bound"), L + "access.py", "def _apply(svc, x):\n    run = svc.validate\n    return run(x)\n"),
        (("validate", "partial"), R + "corpus.py",
         "import functools\n\n\ndef _apply(svc, x):\n    return functools.partial(svc.validate, x)\n"),
    ]],
    _append("N2: IpAccessListsAPI.replace, typed", L + "invariants.py",
            "from databricks.sdk.service.settings import IpAccessListsAPI\n\n\n"
            "def _apply(acl: IpAccessListsAPI, x):\n    acl.replace(x, 'label', [])\n"),
    _append("N2: a service API class imported", R + "owners.py", "from databricks.sdk.service.catalog import TablesAPI"),
    _append("N2: an unlisted service symbol imported", R + "owners.py",
            "from databricks.sdk.service.catalog import TableInfo"),
    _append("N2: an approved receiver used at another site", L + "readers.py",
            "def _other(seen, x):\n    seen.add(x)\n"),
    # The new rules weakened
    Plant("N2: any receiver counted a literal", T,
          "LITERAL_RECEIVERS = (ast.Constant, ast.JoinedStr, ast.Set, ast.SetComp, ast.Dict, ast.DictComp)",
          "LITERAL_RECEIVERS = (ast.Constant, ast.JoinedStr, ast.Set, ast.SetComp, ast.Dict, ast.DictComp, ast.Name)",
          "-k test_wi_m2_20_n2_reviewer_collision_cases_are_refused"),
    Plant("N2: a bound or partial use allowed (not only a direct call)", T,
          "                direct = isinstance(call, ast.Call) and call.func is node\n",
          "                direct = True\n", "-k test_wi_m2_20_n2_an_approved_use_is_bound_to_its_site_and_receiver"),
    Plant("N2: approved by site alone, any receiver", T,
          "                               or (module, where, ast.unparse(node.value), name) in APPROVED_ORDINARY):\n",
          "                               or any((module, where, name) == (m, s, n) for m, s, _, n in APPROVED_ORDINARY)):\n",
          "-k test_wi_m2_20_n2_an_approved_use_is_bound_to_its_site_and_receiver"),
    Plant("N2: the ordinary-name rule not run", T,
          "            + ordinary_findings(module, tree) + service_import_findings(module, tree))",
          "            + service_import_findings(module, tree))",
          "-k test_wi_m2_20_n2_typed_sdk_services_are_refused_by_this_rule"),
    Plant("N2: API classes allowed among service imports", T,
          '                if a.name.endswith("API"):\n', "                if False:\n",
          "-k test_wi_m2_20_n2_service_imports_are_data_symbols_only"),
    Plant("N2: every service symbol counted data", T,
          "                elif (node.module, a.name) not in SERVICE_DATA:\n", "                elif False:\n",
          "-k test_wi_m2_20_n2_service_imports_are_data_symbols_only"),
    # the guard itself weakened
    Plant("the approved site widened to the whole readers.py module", T,
          "approved_uses=frozenset({EXECUTE_USE}), required=frozenset({READER_SITE})),",
          "approved_modules=frozenset({READERS}), required=frozenset({READER_SITE})),", T),
    Plant("the protected write list emptied", T, 'label="write", names=WRITE_NAMES - ORDINARY_NAMES,', 'label="write", names=frozenset(),', T),
    Plant("the protected service list emptied", T,
          'label="SDK service", names=frozenset(SDK_SERVICES) | {"WorkspaceClient", "AccountClient"},',
          'label="SDK service", names=frozenset(),', T),
    Plant("every SDK method counted a read", T, 'READ = re.compile(r"^(get|list|read|search|export|wait|describe)(_|$)")',
          'READ = re.compile(r"")', T),
    Plant("update exempt as an attribute", T, '    ("set", "name"),  # the builtin set(...)\n',
          '    ("set", "name"), ("update", "attribute"),\n', T),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
