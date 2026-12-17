"""The shared guard kit: one implementation of every allow-list rule the engine's guards use
(trace review r1 #3 #4; fail-closed-checks). A guard test declares only data (protected names,
protected strings, literal-free positions, approved sites) and runs ``scan``.

Rules, each over the AST of every module, each an allow-list:
- ``reflection_findings``: no reflection anywhere: getattr/setattr/delattr/hasattr, vars,
  globals, locals, eval/exec/compile, importlib, builtins, ``__import__``, attrgetter,
  methodcaller, ``sys.modules``, ``string.Formatter``, every dunder (attribute, name, format field,
  match pattern) and ``__getattr__``/``__getattribute__`` definitions, in any form, except the exact
  shapes a guard grants a module. With no reflection, a name is reached only by being written.
- ``ProtectedNames``: any reference to a protected name, in any form (an attribute load, a bare
  name, a keyword argument, a string naming it, an import or alias of it, a definition, a match
  pattern, a global...), called or not, outside an approved site. The forms aren't a list of node
  types: ``identifiers`` reads every text field of every node. ``patterns`` protects every name of a shape (deletion,
  qa's W-4 rerun S-3); ``not_names`` lists the values of that shape that name nothing (a reason
  code), each a declared, checked exception.
- ``ProtectedStrings``: any string literal (or an f-string's literal part) that equals, starts with
  or contains a protected value, outside an approved site.
- ``ProtectedImports``: any import of a protected module or its submodules, in any import form,
  outside an approved site (raw HTTP, test_s005_raw_http_guard).

Options added for WI-M2-20 R10 (test_wi_m2_20_levers_guard), each empty by default: ``in_prefixes``
scopes a rule to a subpackage; ``approved_uses`` approves one (module, site, name, form) instead of a
whole site; ``exempt`` and ``ignore_forms`` declare (name, form) pairs that reach no protected thing
(the builtin ``set`` as a bare name); ``ProtectedImports.package`` resolves relative imports and
``except_modules`` keeps a protected module's listed submodules (the SDK's error classes) allowed.

No rule judges what an expression holds (trace review r2, decided past the cap): one more binding
always gets past such a rule. What a value must be is a type the code checks at run time (span
names and tag keys: the mirror's enums, checked in tracing/emit.py); the kit only keeps the calls
that take it to their one approved site.

Scope: a lint against drift from the contracts and against accidental reach (a capability used
where it isn't granted), not a runtime security boundary. Deliberate evasion (string arithmetic of
non-matching fragments, reaching a name through data) is out of scope, beyond what the run-time
checks refuse (the mirror's types in tracing/emit.py, a raw request naming MLflow in the transports).

A site is ``(module, enclosing)``: ``Class.method`` for a method, the outermost function for
code inside one (nested functions too), the target name of a module-level assignment, else
``<module>``. ``required`` approved sites must be seen, so emptying one fails as well.
"""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

# --- sites -----------------------------------------------------------------------------------


def sites(tree: ast.AST):
    """(node, enclosing) for every node of the tree."""

    def walk(node, where, cls):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                yield child, where
                yield from walk(child, where, child.name)
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                name = f"{cls}.{child.name}" if cls and where == "<module>" else (where if where != "<module>" else child.name)
                yield child, name
                yield from walk(child, name, None)
            elif isinstance(child, (ast.Assign, ast.AnnAssign)) and where == "<module>" and cls is None:
                targets = child.targets if isinstance(child, ast.Assign) else [child.target]
                name = ",".join(t.id for t in targets if isinstance(t, ast.Name)) or "<module>"
                yield child, name
                yield from walk(child, name, None)
            else:
                yield child, where
                yield from walk(child, where, cls)

    yield from walk(tree, "<module>", None)


def imports_package(tree: ast.AST, package: str) -> bool:
    for n in ast.walk(tree):
        if isinstance(n, ast.Import) and any(a.name.split(".")[0] == package for a in n.names):
            return True
        if isinstance(n, ast.ImportFrom) and (n.module or "").split(".")[0] == package:
            return True
    return False


def _strings(tree: ast.AST):
    """(node, text) for every string constant, f-string literal parts included."""
    for n in ast.walk(tree):
        if isinstance(n, ast.Constant) and isinstance(n.value, str):
            yield n, n.value


# --- reflection (the rule from ed71a20d, moved here) -----------------------------------------------

BANNED_NAMES = frozenset({
    "importlib", "builtins", "__import__", "__builtins__", "getattr", "setattr", "delattr", "hasattr", "vars",
    "globals", "locals", "eval", "exec", "compile", "attrgetter", "methodcaller", "import_module",
})
# As attributes, only these are reflection (``re.compile`` or a frame's ``.eval`` are ordinary
# methods); dunder attributes are covered on their own.
BANNED_ATTRIBUTES = frozenset({"import_module", "attrgetter", "methodcaller", "getattr", "setattr", "delattr", "hasattr"})
REFLECTION_MODULES = ("importlib", "builtins")
DUNDER = re.compile(r"^__\w+__$")
REFLECTIVE_MEMBERS = {"sys": frozenset({"modules"}), "string": frozenset({"Formatter"})}
FORMAT_DUNDER = re.compile(r"\{[^{}]*__\w+__[^{}]*\}")
SPECIAL_LOOKUP = frozenset({"__getattr__", "__getattribute__"})


def allowed_dunder(node: ast.AST, parent: ast.AST | None, shapes: frozenset[str]) -> bool:
    """A dunder use in one of the exact shapes a guard grants the module."""
    if isinstance(node, ast.Attribute):
        value = node.value
        if node.attr == "__name__" and "type_name" in shapes:
            return (isinstance(value, ast.Call) and isinstance(value.func, ast.Name) and value.func.id == "type"
                    and len(value.args) == 1 and not value.keywords)
        if node.attr == "__init__" and "super_init" in shapes:
            return (isinstance(value, ast.Call) and isinstance(value.func, ast.Name) and value.func.id == "super"
                    and not value.args and not value.keywords
                    and isinstance(parent, ast.Call) and parent.func is node)
        return False
    if isinstance(node, ast.Name):
        if node.id == "__version__" and "version" in shapes:
            return isinstance(node.ctx, (ast.Load, ast.Store))
        if node.id == "__all__" and "export" in shapes:
            return isinstance(node.ctx, ast.Store)
    return False


def lazy_exports(node: ast.AST, parent: ast.AST | None, shapes: frozenset[str], engine: str) -> bool:
    """The package's lazy-exports ``__getattr__``, in exactly the granted shape."""
    if "lazy_exports" not in shapes or not isinstance(node, ast.FunctionDef) or node.name != "__getattr__":
        return False
    args = node.args
    if (not isinstance(parent, ast.Module) or node.decorator_list or [a.arg for a in args.args] != ["name"]
            or args.posonlyargs or args.kwonlyargs or args.vararg or args.kwarg or args.defaults or node.returns):
        return False
    *branches, last = node.body

    def is_name(n: ast.AST, ident: str) -> bool:
        return isinstance(n, ast.Name) and n.id == ident

    if not (isinstance(last, ast.Raise) and last.cause is None and isinstance(last.exc, ast.Call)
            and is_name(last.exc.func, "AttributeError") and len(last.exc.args) == 1
            and is_name(last.exc.args[0], "name") and not last.exc.keywords):
        return False
    for b in branches:
        test = b.test if isinstance(b, ast.If) else None
        if not (isinstance(test, ast.Compare) and is_name(test.left, "name") and len(test.ops) == 1
                and isinstance(test.ops[0], ast.Eq) and isinstance(test.comparators[0], ast.Constant)
                and isinstance(test.comparators[0].value, str) and not b.orelse and len(b.body) == 2):
            return False
        imp, ret = b.body
        if not (isinstance(imp, ast.ImportFrom) and not imp.level and (imp.module or "").startswith(f"{engine}.")
                and len(imp.names) == 1 and imp.names[0].asname is None and imp.names[0].name != "*"
                and isinstance(ret, ast.Return) and is_name(ret.value, imp.names[0].name)):
            return False
    return True


def reflection_findings(rel: str, tree: ast.AST, shapes: frozenset[str] = frozenset(),
                        engine: str = "genie_one_eval") -> list[str]:
    """Every reflective form in one module, as ``<rel>:<line>: reflection: ...``."""
    out: list[str] = []

    def bad(node: ast.AST, what: str) -> None:
        out.append(f"{rel}:{getattr(node, 'lineno', 0)}: reflection: {what}")

    reflective: dict[str, str] = {"sys": "sys"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.name in REFLECTIVE_MEMBERS:
                    reflective[a.asname or a.name] = a.name
                if a.name.split(".")[0] in REFLECTION_MODULES:
                    bad(node, f"import {a.name}")
                if a.asname in BANNED_NAMES:
                    bad(node, f"import as {a.asname}")
        elif isinstance(node, ast.ImportFrom) and not node.level:
            if (node.module or "").split(".")[0] in REFLECTION_MODULES:
                bad(node, f"from {node.module} import ...")
            for a in node.names:
                if a.name in BANNED_NAMES or (a.asname or "") in BANNED_NAMES:
                    bad(node, f"from {node.module} import {a.name}")
                if a.name in REFLECTIVE_MEMBERS.get(node.module or "", ()) or (
                        node.module in REFLECTIVE_MEMBERS and a.name == "*"):
                    bad(node, f"from {node.module} import {a.name}")
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    for node in ast.walk(tree):
        if (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in SPECIAL_LOOKUP
                and not lazy_exports(node, parents.get(node), shapes, engine)):
            bad(node, f"def {node.name}")
        if isinstance(node, ast.MatchClass):
            for attr in node.kwd_attrs:
                if DUNDER.match(attr) or attr in BANNED_ATTRIBUTES:
                    bad(node, f"match pattern on .{attr}")
        if isinstance(node, ast.MatchMapping):
            for key in node.keys:
                if isinstance(key, ast.Constant) and isinstance(key.value, str) and DUNDER.match(key.value):
                    bad(node, f"match pattern on the key {key.value!r}")
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and FORMAT_DUNDER.search(node.value):
            bad(node, "a format field reaching a dunder")
        if not isinstance(node, (ast.Name, ast.Attribute)):
            continue
        parent = parents.get(node)
        if isinstance(node, ast.Attribute):
            owner = node.value.id if isinstance(node.value, ast.Name) else (
                node.value.attr if isinstance(node.value, ast.Attribute) else None)
            module = reflective.get(owner) if isinstance(node.value, ast.Name) else owner
            if module in REFLECTIVE_MEMBERS and node.attr in REFLECTIVE_MEMBERS[module]:
                bad(node, f"{module}.{node.attr}")
        if isinstance(node, ast.Name) and node.id in BANNED_NAMES:
            bad(node, node.id)
            continue
        if isinstance(node, ast.Attribute) and node.attr in BANNED_ATTRIBUTES:
            bad(node, f".{node.attr}")
        dunder = node.attr if isinstance(node, ast.Attribute) else node.id
        if DUNDER.match(dunder) and not allowed_dunder(node, parent, shapes):
            bad(node, f"dunder {dunder}")
    return out


# --- protected names ---------------------------------------------------------------------------


# The label a finding gives a name, by (node class, field). Labels only: what is read doesn't depend
# on this table (``identifiers`` reads every text field of every node), and a field not listed is
# labelled ``<Class>.<field>``. "definition" is also what ``ProtectedNames.definitions`` allows.
FORM_LABELS: dict[tuple[str, str], str] = {
    ("FunctionDef", "name"): "definition", ("AsyncFunctionDef", "name"): "definition",
    ("ClassDef", "name"): "definition", ("Attribute", "attr"): "attribute", ("Name", "id"): "name",
    ("arg", "arg"): "name", ("keyword", "arg"): "keyword", ("Constant", "value"): "string",
    ("alias", "name"): "import", ("alias", "asname"): "import",
}


def identifiers(node: ast.AST):
    """(form, text) for every name ``node`` writes, read generically (H2 review r1): every ``str``
    field and every list-of-``str`` field ``ast.iter_fields`` yields, whatever the node class
    (``Name.id``, ``Attribute.attr``, ``alias.name``, ``MatchClass.kwd_attrs``, ``MatchAs.name``,
    ``MatchMapping.rest``, ``Global.names``, ``ImportFrom.module``, ...), so no syntax form is left
    unread for lack of a case. A dotted name also yields each part. A string constant is
    ``Constant.value`` read the same way, labelled "string" and never split.
    test_s005_guardkit_reads_every_field checks every node class of the running Python."""
    cls = type(node).__name__
    for field, value in ast.iter_fields(node):
        texts = [value] if isinstance(value, str) else (
            [v for v in value if isinstance(v, str)] if isinstance(value, list) else [])
        form = FORM_LABELS.get((cls, field), f"{cls}.{field}")
        for text in texts:
            yield form, text
            if form != "string" and "." in text:
                for part in text.split("."):
                    if part:
                        yield form, part


@dataclass(frozen=True)
class ProtectedNames:
    """Names no module may write outside an approved site, in any form."""

    label: str
    names: frozenset[str] = frozenset()
    patterns: tuple[re.Pattern, ...] = ()  # every name that fullmatches one is protected too
    not_names: frozenset[str] = frozenset()  # values of a pattern's shape that name nothing
    approved: frozenset[tuple[str, str]] = frozenset()  # (module, site): references allowed
    definitions: frozenset[tuple[str, str]] = frozenset()  # (module, site): a definition allowed
    approved_modules: frozenset[str] = frozenset()  # every site of these modules
    in_modules: frozenset[str] | None = None  # the rule's scope; None: every module
    in_modules_importing: str | None = None  # the rule applies only where this package is imported
    required: frozenset[tuple[str, str]] = frozenset()  # approved sites the scan must see
    # Added for WI-M2-20 R10; each defaults to nothing, so a rule that doesn't set it reads as before.
    in_prefixes: tuple[str, ...] = ()  # the rule's scope: modules whose path starts with one;: every module
    exempt: frozenset[tuple[str, str]] = frozenset()  # (name, form) pairs that are no reference, anywhere
    ignore_forms: frozenset[str] = frozenset()  # forms of every name that are no reference
    approved_uses: frozenset[tuple[str, str, str, str]] = frozenset()  # (module, site, name, form): one use

    def protects(self, name: str) -> bool:
        return name in self.names or (name not in self.not_names and any(p.fullmatch(name) for p in self.patterns))

    def written(self, node: ast.AST):
        """(form, name) for each protected name ``node`` writes, once each."""
        seen = set()
        for form, name in identifiers(node):
            if (form, name) in seen or form in self.ignore_forms or (name, form) in self.exempt:
                continue
            if self.protects(name):
                seen.add((form, name))
                yield form, name


@dataclass(frozen=True)
class ProtectedStrings:
    """String literals no module may write outside an approved site."""

    label: str
    exact: frozenset[str] = frozenset()  # compared case folded and stripped
    prefixes: tuple[str, ...] = ()
    substrings: tuple[str, ...] = ()
    patterns: tuple[re.Pattern, ...] = ()
    approved: frozenset[tuple[str, str]] = frozenset()
    approved_modules: frozenset[str] = frozenset()
    in_modules: frozenset[str] | None = None
    in_modules_importing: str | None = None
    required: frozenset[tuple[str, str]] = frozenset()
    in_prefixes: tuple[str, ...] = ()  # as ProtectedNames.in_prefixes

    def matches(self, text: str) -> bool:
        return (text.strip().casefold() in self.exact or text.startswith(self.prefixes)
                or any(s in text for s in self.substrings) or any(p.search(text) for p in self.patterns))


@dataclass(frozen=True)
class ProtectedImports:
    """Modules no module may import outside an approved site, in any import form: ``import m``,
    ``import m.sub``, ``import m as x``, ``from m import y``, ``from m.sub import y`` and
    ``from parent import m``. A module is matched with its submodules."""

    label: str
    modules: frozenset[str]
    approved: frozenset[tuple[str, str]] = frozenset()
    approved_modules: frozenset[str] = frozenset()
    in_modules: frozenset[str] | None = None
    in_modules_importing: str | None = None
    required: frozenset[tuple[str, str]] = frozenset()
    # Added for WI-M2-20 R10; each defaults to nothing, so a rule that doesn't set it reads as before.
    in_prefixes: tuple[str, ...] = ()  # as ProtectedNames.in_prefixes
    package: str | None = None  # the scanned root's package: relative imports are resolved against it
    except_modules: frozenset[str] = frozenset()  # submodules of a protected module that aren't protected

    def imported(self, node: ast.AST) -> str | None:
        """The protected module ``node`` imports, or None (absolute imports; see ``imported_in``)."""
        return self.imported_in(node, None)

    def imported_in(self, node: ast.AST, module: str | None) -> str | None:
        """As ``imported``; with ``package`` set and ``module`` given, a relative import too."""
        paths: list[str] = []
        if isinstance(node, ast.Import):
            paths = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            paths = [node.module, *(f"{node.module}.{a.name}" for a in node.names)]
        elif isinstance(node, ast.ImportFrom) and node.level and self.package and module is not None:
            parts = [self.package, *module.split("/")[:-1]]
            base = parts[: max(len(parts) - (node.level - 1), 0)]
            mod = ".".join([*base, *([node.module] if node.module else [])])
            paths = [mod, *(f"{mod}.{a.name}" for a in node.names)]

        def under(path: str, roots) -> str | None:
            return next((m for m in sorted(roots) if path == m or path.startswith(m + ".")), None)

        for path in paths:
            if (found := under(path, self.modules)) is not None and under(path, self.except_modules) is None:
                return found
        return None


Rule = ProtectedNames | ProtectedStrings | ProtectedImports


def _in_scope(rule, module: str, tree: ast.AST) -> bool:
    if rule.in_modules is not None and module not in rule.in_modules:
        return False
    if rule.in_prefixes and not module.startswith(tuple(rule.in_prefixes)):
        return False
    return not (rule.in_modules_importing and not imports_package(tree, rule.in_modules_importing))


def _approved(rule, module: str, where: str) -> bool:
    return (module, where) in rule.approved or module in rule.approved_modules


def module_findings(module: str, tree: ast.AST, rules: tuple[Rule, ...], seen: set) -> list[str]:
    out: list[str] = []
    # Each rule's scope, decided once per module.
    active = [r for r in rules if _in_scope(r, module, tree)]
    for node, where in sites(tree):
        for rule in active:
            if isinstance(rule, ProtectedNames):
                for form, name in rule.written(node):
                    if form == "definition" and (module, where) in rule.definitions:
                        continue
                    if _approved(rule, module, where) or (module, where, name, form) in rule.approved_uses:
                        seen.add((rule.label, module, where))
                        continue
                    out.append(f"{module}:{getattr(node, 'lineno', 0)}: {rule.label}: {name} ({form}) in {where}")
            elif isinstance(rule, ProtectedImports):
                if (found := rule.imported_in(node, module)) is None:
                    continue
                if _approved(rule, module, where):
                    seen.add((rule.label, module, where))
                    continue
                out.append(f"{module}:{node.lineno}: {rule.label}: import of {found} in {where}")
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and rule.matches(node.value):
                if _approved(rule, module, where):
                    seen.add((rule.label, module, where))
                    continue
                out.append(f"{module}:{node.lineno}: {rule.label}: {node.value[:60]!r} in {where}")
    return out


def scan(root: Path, rules: tuple[Rule, ...], extra: Callable[[str, ast.AST], list[str]] | None = None,
         cache: dict | None = None) -> list[str]:
    """Every finding of ``rules`` (and ``extra``) over the package under ``root``, plus one for
    each required approved site the scan never saw.

    ``cache``: a dict the caller keeps for one ``rules`` and ``extra``, mapping a module's path and source
    to its findings and the approved sites it saw. A module's findings depend only on its own source, so a module
    whose text is unchanged since an earlier scan isn't parsed again; the result is the same as without it."""
    seen: set = set()
    out: list[str] = []
    for path in sorted(root.rglob("*.py")):
        module = path.relative_to(root).as_posix()
        source = path.read_text()
        key = (module, source)
        if cache is not None and key in cache:
            found, saw = cache[key]
        else:
            tree = ast.parse(source, filename=module)
            saw = set()
            found = module_findings(module, tree, rules, saw)
            if extra is not None:
                found = found + extra(module, tree)
            if cache is not None:
                cache[key] = (found, frozenset(saw))
        out += found
        seen |= saw
    for rule in rules:
        for module, where in getattr(rule, "required", ()):
            if (rule.label, module, where) not in seen:
                out.append(f"{module}: {rule.label}: the approved site {where} wasn't seen (the scan saw nothing)")
    return out


def module_scan(module: str, source: str, rules: tuple[Rule, ...]) -> list[str]:
    """One module's findings, for in-memory plants."""
    return module_findings(module, ast.parse(source), rules, set())
