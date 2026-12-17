"""WI-M2-34 AC-WI-M2-34.2 and .4: data for the shared guard kit (tests/unit/guardkit.py).

Every MLflow name comes from the mirror (contracts/mlflow_conventions.py), by construction:
- **no literal spells one**: a string starting ``g1e.``, ``poll.``, ``sql.``, ``genie_one.``,
  ``recommend.`` or an MLflow metadata prefix, or equal to an MLflow metadata key, is refused in
  every module but the mirror; and in a module that imports MLflow, a string equal to any mirror
  tag key, metadata key or span name (plain words such as ``citations`` included) is refused too;
- **one site for spans and tags** (trace review r2, decided past the cap): MLflow's span-starting
  and tagging calls are referenced, in any form, only in ``tracing/emit.py``, which takes span
  names and tag keys only as the mirror's ``SpanName``/``TagKey`` members and raises on anything
  else at run time (test_wi_m2_34_emit.py). No rule here judges what a name position holds;
  the type check does. Scope: a lint against drift, not a security boundary (guardkit's note);
- **the Prompt Registry** (mlflow_conventions 1.9): its calls only in
  ``scorers/prompts/registry.py``, and the MLflow client there only in its one version reader;
- **not_used** (the contract's list): prompt aliases, ``set_active_model``,
  ``enable_git_model_versioning``, any ``autolog`` and a ``predict_fn`` argument, in any reference
  form everywhere; and ``align``, ``start`` and ``register`` (Judge.align, Scorer.start, Scorer.register) in any form
  in a module that imports MLflow, called or not (mlflow_conventions ``judges.register`` retired, so no module
  registers a judge).
"""

import ast
import shutil
from pathlib import Path

import pytest

import genie_one_eval
from genie_one_eval.contracts import mlflow_conventions as c

from . import guardkit as kit

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
MIRROR = "contracts/mlflow_conventions.py"
MIRROR_ONLY = frozenset({MIRROR})
# Every tag key, metadata key and span name of the conventions, as written. The Document metadata
# keys (doc_uri, kind, updated_at) are ordinary words elsewhere (a manifest's updated_at); where
# they are MLflow names, a metadata= dict, the position rule refuses any literal.
CONVENTION_VALUES = frozenset({
    *c.RUN_TAGS, *c.TRACE_TAGS, *c.TRACE_METADATA, *c.SPANS, *c.DRAFT_TRACE_TAGS, *c.DRAFT_TRACE_METADATA,
    *c.DRAFT_SPANS, *c.FEEDBACK_METADATA, *c.LOGGED_MODEL_TAGS,
})
NOT_USED = frozenset({"set_prompt_alias", "set_active_model",
                      "enable_git_model_versioning", "autolog", "predict_fn"})
NOT_USED_IN_MLFLOW_MODULES = frozenset({"align", "start", "register"})  # register: JR-1, judges.register retired
EMIT = "tracing/emit.py"
# W-08 part 2 review r2 #2: MLflow's trace deletion (and the client that reaches it) only in the
# one owner check, which retires a trace only once its run, question and repeat tags are the
# observation's own, like F-065's deleter (test_wi_m2_29_guard).
RETIRE_SITE = ("tracing/build.py", "replace_trace")
TRACE_RETIREMENT = frozenset({"delete_traces", "delete_trace"})
REGISTRY = "scorers/prompts/registry.py"
PROMPT_REGISTRY_API = frozenset({"load_prompt", "register_prompt", "search_prompts", "search_prompt_versions"})
REGISTRY_VERSIONS_SITE = (REGISTRY, "MlflowRegistry._tagged_versions")  # the one reader of a prompt's versions
# MLflow's calls that start a span or set a trace, span or run tag (MLflow 3.11.1)
SPAN_AND_TAG_API = frozenset({"start_span", "start_span_no_context", "update_current_trace", "set_trace_tag",
                              "delete_trace_tag", "set_tag", "set_tags", "delete_tag"})

RULES = (
    kit.ProtectedStrings(
        label="MLflow name literal", approved_modules=MIRROR_ONLY,
        prefixes=("g1e.", "poll.", "sql.", "genie_one.", "recommend.", "mlflow.trace", "mlflow.source", "mlflow.model"),
        exact=frozenset(k.casefold() for k in (*c.TRACE_METADATA, *c.PROMPT_VERSION_TAGS))),
    kit.ProtectedStrings(
        label="conventions value in an MLflow module", approved_modules=MIRROR_ONLY, in_modules_importing="mlflow",
        exact=frozenset(v.casefold() for v in CONVENTION_VALUES)),
    kit.ProtectedNames(
        label="MLflow span and tag API", names=SPAN_AND_TAG_API, approved_modules=frozenset({EMIT}),
        required=frozenset({(EMIT, "start_root"), (EMIT, "start_child"), (EMIT, "set_run_tags")})),
    kit.ProtectedNames(
        label="trace retirement", names=TRACE_RETIREMENT, approved=frozenset({RETIRE_SITE}),
        required=frozenset({RETIRE_SITE})),
    kit.ProtectedNames(
        label="the MLflow client", names=frozenset({"MlflowClient"}),
        approved=frozenset({RETIRE_SITE, REGISTRY_VERSIONS_SITE}), required=frozenset({RETIRE_SITE, REGISTRY_VERSIONS_SITE})),
    kit.ProtectedNames(label="prompt registry", names=PROMPT_REGISTRY_API, approved_modules=frozenset({REGISTRY})),
    kit.ProtectedNames(label="not used", names=NOT_USED),
    kit.ProtectedNames(label="not used in an MLflow module", names=NOT_USED_IN_MLFLOW_MODULES,
                       in_modules_importing="mlflow"),
)


def scan(root: Path, cache: dict | None = None) -> list[str]:
    return kit.scan(root, RULES, cache=cache)


def test_wi_m2_34_no_mlflow_name_literal_outside_the_mirror():
    assert [f for f in scan(PACKAGE) if "not used" not in f] == []


def test_wi_m2_34_no_not_used_feature_is_called():
    assert [f for f in scan(PACKAGE) if "not used" in f] == []


def test_wi_m2_34_the_mirror_itself_holds_the_names():
    """The approved site's control: the mirror spells every name, and the kit admits it there."""
    source = (PACKAGE / MIRROR).read_text()
    texts = {n.value for n in ast.walk(ast.parse(source)) if isinstance(n, ast.Constant) and isinstance(n.value, str)}
    assert {c.RUN_ID, c.MODEL_ID, c.SPAN_ROOT, c.SPAN_CITATIONS} <= texts
    assert kit.module_scan(MIRROR, source, RULES) == []


# --- plants, one per form against each rule ---------------------------------------------------

LITERAL_PLANTS = [
    # literals that spell a name, in any module
    ("scorers/planted.py", "TAGS = {'g1e.run_id': 'x'}\n", "MLflow name literal"),
    ("pipeline_planted.py", "def f(a):\n    return f'g1e.agent.{a}'\n", "MLflow name literal"),
    ("scorers/planted.py", "KEY = 'mlflow.trace.user'\n", "MLflow name literal"),
    ("scorers/planted.py", "KEY = 'mlflow.modelId'\n", "MLflow name literal"),
    ("tracing/planted.py", "NAME = 'poll.1'\n", "MLflow name literal"),  # the reviewer's #3
    ("tracing/planted.py", "NAME = 'sql.i1'\n", "MLflow name literal"),  # the reviewer's #3
    ("tracing/planted.py", "def f(i):\n    return f'poll.{i}'\n", "MLflow name literal"),
    ("tracing/planted.py", "ROOT = 'genie_one.ask'\n", "MLflow name literal"),
    ("tracing/planted.py", "ROOT = 'recommend.draft'\n", "MLflow name literal"),
    ("scorers/prompts/registry.py", "TAGS = {'g1e_version': '1'}\n", "MLflow name literal"),  # a prompt tag key
    ("generate/planted.py", "KEY = 'g1e_sha256'\n", "MLflow name literal"),
    # a plain mirror word in a module that imports MLflow
    ("tracing/planted.py", "import mlflow\nNAME = 'citations'\n", "conventions value in an MLflow module"),
    ("scorers/planted.py", "import mlflow\nKEY = 'g1e.reason'\n", "MLflow name literal"),
    # MLflow's span or tag API outside tracing/emit.py, in any reference form, whatever it's given
    ("tracing/planted.py", "import mlflow\nmlflow.start_span_no_context(name=c.SpanName.ROOT)\n", "MLflow span and tag API"),
    ("tracing/planted.py", "import mlflow\nmlflow.start_span('x' + 'y')\n", "MLflow span and tag API"),
    ("tracing/planted.py", "from mlflow import start_span_no_context as s\n", "MLflow span and tag API"),
    ("tracing/planted.py", "import mlflow\nf = mlflow.update_current_trace\n", "MLflow span and tag API"),
    ("tracing/planted.py", "import mlflow\nmlflow.set_trace_tag(t, k, v)\n", "MLflow span and tag API"),
    ("tracing/build.py", "import mlflow\nmlflow.set_tags(t)\n", "MLflow span and tag API"),
    ("scorers/planted.py", "import mlflow\nmlflow.set_tags({'k': 'v'})\n", "MLflow span and tag API"),
    ("scorers/run.py", "from mlflow.tracking import MlflowClient\nMlflowClient().set_tag(r, k, v)\n",
     "MLflow span and tag API"),
    # MLflow's trace deletion anywhere but the owner check (W-08 part 2 review r2 #2)
    ("pipeline.py", "import mlflow\nmlflow.MlflowClient().delete_traces(e, trace_ids=[t])\n", "trace retirement"),
    ("tracing/build.py", "def other(c, e, t):\n    return c.delete_traces(e, trace_ids=[t])\n", "trace retirement"),
    ("tracing/planted.py", "from mlflow import MlflowClient as C\n", "the MLflow client"),
    ("pipeline.py", "import mlflow\nmlflow.genai.load_prompt('p')\n", "prompt registry"),
    ("scorers/ai.py", "import mlflow\nmlflow.genai.register_prompt(name='p', template='t')\n", "prompt registry"),
    ("generate/qualify.py", "def f(c):\n    return c.search_prompt_versions('p')\n", "prompt registry"),
    ("scorers/prompts/__init__.py", "from mlflow.genai import search_prompts\n", "prompt registry"),
    (REGISTRY, "def other(c):\n    import mlflow\n    return mlflow.MlflowClient()\n", "the MLflow client"),
    ("scorers/run.py", "def f(c, t):\n    c.delete_trace(t)\n", "trace retirement"),
    ("tracing/build.py", "def replace_traces(c):\n    return c.delete_traces\n", "trace retirement"),  # a near name
]


@pytest.mark.parametrize("module,source,label", LITERAL_PLANTS, ids=[p[1][:40] for p in LITERAL_PLANTS])
def test_wi_m2_34_each_literal_plant_is_found(module, source, label):
    assert any(label in f for f in kit.module_scan(module, source, RULES)), source


@pytest.mark.parametrize("module,source", [
    ("tracing/handoff.py", "update = {'handoff': None}\n"),  # a field name in a module that imports no MLflow
    ("map/path.py", "KIND = 'handoff'\n"),
    ("tracing/planted.py", "QUERY = 'select sql.text from x'\n"),  # a prefix inside a longer text
    (MIRROR, "RUN_ID = 'g1e.run_id'\n"),  # the approved site
    (EMIT, "import mlflow\nfrom genie_one_eval.contracts import mlflow_conventions as c\n"
           "def start_root(n, t):\n    return mlflow.start_span_no_context(name=c.span_text(n), tags=t)\n"),  # the one site
    (EMIT, "import mlflow\ndef set_run_tags(t):\n    mlflow.set_tags(t)\n"),
    ("scorers/run.py", "from genie_one_eval.tracing import emit\nemit.set_run_tags({c.TagKey.SCORER_VERSIONS: v})\n"),
])
def test_wi_m2_34_ordinary_words_mirror_expressions_and_the_mirror_are_not_findings(module, source):
    assert kit.module_scan(module, source, RULES) == []


NOT_USED_PLANTS = [
    "from mlflow.genai import set_prompt_alias\n",
    "import mlflow\nmlflow.set_active_model(name='m')\n",
    "import mlflow\nmlflow.enable_git_model_versioning()\n",
    "import mlflow\nmlflow.openai.autolog()\n",
    "import mlflow\nf = mlflow.autolog\n",  # bound, not called
    "import mlflow\nmlflow.genai.evaluate(data=[], predict_fn=lambda q: q)\n",
    "import mlflow\nj = mlflow.genai.make_judge(name=n)\nj.align([])\n",
    "import mlflow\ns = mlflow.genai.scorer(f, name=n)\ns.register(name=n)\n",
    "import mlflow\ns = mlflow.genai.scorer(f, name=n)\nr = s.register\n",  # Bound, not called
    "import mlflow\nimport functools\np = functools.partial(s.register)\n",
    "import mlflow\nfrom x import register\n",  # an import
    "import mlflow\nfrom x import y as register\n",  # an alias
    "import mlflow\ns.start()\n",
    "import mlflow\nstart = 1\n",  # a bare name in an MLflow module
]


@pytest.mark.parametrize("source", NOT_USED_PLANTS)
def test_wi_m2_34_each_not_used_plant_is_found(source):
    assert any("not used" in f for f in kit.module_scan("scorers/planted.py", source, RULES)), source


def test_wi_m2_34_a_start_outside_mlflow_modules_is_not_a_finding():
    source = "import threading\nthreading.Thread(target=print).start()\n"
    assert kit.module_scan("targets/planted.py", source, RULES) == []


@pytest.fixture(scope="module")
def _tree(tmp_path_factory):
    """The package copied once for this module's plants, with its control scan, and the scan's per-module
    cache (an unchanged module isn't parsed again)."""
    dest = tmp_path_factory.mktemp("m2_34") / "genie_one_eval"
    shutil.copytree(PACKAGE, dest, ignore=shutil.ignore_patterns("__pycache__"))
    cache: dict = {}
    assert scan(dest, cache) == []  # control before any plant
    return dest, cache


@pytest.fixture
def copy(_tree):
    """The copy as the control left it: each plant is an overlay on one file, put back after its case."""
    dest, _ = _tree
    before = {p: p.read_text() for p in dest.rglob("*.py")}
    yield dest
    for path, text in before.items():
        if path.read_text() != text:
            path.write_text(text)
    assert sorted(dest.rglob("*.py")) == sorted(before)  # a plant adds no file


@pytest.fixture
def scan_cache(_tree):
    return _tree[1]


REAL_PLANTS = [  # in real source files, through the whole-tree scan
    ("scorers/run.py", "conventions.TagKey.GRADER_MODEL: llm_endpoint or \"\"",
     "\"g1e.grader_model\": llm_endpoint or \"\"", "MLflow name literal"),
    ("tracing/build.py", "Key.MODEL_ID: run.model_id", "\"mlflow.modelId\": run.model_id", "MLflow name literal"),
    ("tracing/build.py", "\"name\": conventions.sql_span_name(item.item_id)", "\"name\": f\"sql.{item.item_id}\"",
     "MLflow name literal"),
    ("tracing/build.py", "CITATIONS = conventions.SpanName.CITATIONS", "CITATIONS = \"citations\"",
     "conventions value in an MLflow module"),
    # the reach: MLflow's span or tag API called anywhere but tracing/emit.py
    ("tracing/build.py", "    root = emit.start_root(", "    root = mlflow.start_span_no_context(",
     "MLflow span and tag API"),
    ("scorers/run.py", "            emit.set_run_tags({", "            mlflow.set_tags({", "MLflow span and tag API"),
    ("tracing/emit.py", "def set_run_tags(tags: dict) -> None:", "def set_run_tag_s(tags: dict) -> None:",
     "the approved site"),  # a required site gone: the scan must see each
    # a second reference to the retiring call, in real source (W-08 part 2 review r2 #2)
    ("tracing/build.py", "def end_time(obs: Observation):",
     "def _drop(e, t):\n    return mlflow.MlflowClient().delete_traces(e, trace_ids=[t])\n\n\ndef end_time(obs: Observation):",
     "trace retirement"),
    ("tracing/build.py", "def replace_trace(obs: Observation,", "def swap_trace(obs: Observation,", "the approved site"),
    ("scorers/run.py", "scorers=scorers, model_id=model_id)", "scorers=scorers, model_id=model_id, predict_fn=None)",
     "not used"),
    ("versions/snapshot.py", "    model = mlflow.create_external_model(",
     "    mlflow.set_active_model(name=scope)\n    model = mlflow.create_external_model(", "not used"),
]


@pytest.mark.parametrize("module,old,new,label", REAL_PLANTS, ids=[p[3] + ":" + p[0] for p in REAL_PLANTS])
def test_wi_m2_34_each_real_source_plant_is_found(copy, scan_cache, module, old, new, label):
    path = copy / module
    text = path.read_text()
    assert old in text, (module, old)
    path.write_text(text.replace(old, new, 1))
    assert any(label in f for f in scan(copy, scan_cache)), (module, new)
