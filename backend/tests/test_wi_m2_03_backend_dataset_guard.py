"""option (c), conditions 1 and 6 (the backend side): the app never
deletes an evaluation dataset or a record, and never writes one: the job's prepare is the
only writer (question_set 1.3), so the app can't write to an old plain-named dataset.

Scope: a lint against accidental drift over every ``.py`` file under ``backend/``
(``backend/tests/`` aside, whose plants name the forms as data). There is no allowlist. The
names of MLflow's dataset deletes (``delete_dataset``, ``delete_records``,
``delete_dataset_tag``, ``remove_dataset_from_experiments``) and writes (``create_dataset``,
``merge_records``, ``set_dataset_tags``, ``add_dataset_to_experiments``, ``set_profile``) are
refused in every reference form: an attribute, a name, an import or its alias, a definition,
an argument, a keyword, or a string (a ``getattr`` or ``attrgetter`` target). They are found by
reading the syntax tree, never the source text, and a file that doesn't parse fails. A test
checks that every routine of the installed ``mlflow.genai.datasets`` module and
``EvaluationDataset`` class is one of those or a named read, so a new MLflow routine fails
until someone classifies it. Deliberately evasive code beyond these forms (a name built at
run time) is out of scope: review owns it.
"""

from __future__ import annotations

import ast
import inspect
import shutil
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
DELETES = frozenset({"delete_dataset", "delete_records", "delete_dataset_tag",
                     "remove_dataset_from_experiments"})
WRITES = frozenset({"create_dataset", "merge_records", "set_dataset_tags",
                    "add_dataset_to_experiments", "set_profile"})
PROTECTED = DELETES | WRITES
# mlflow.genai.datasets routines that read, convert or aren't dataset calls at all.
READS = frozenset({
    "get_dataset", "search_datasets", "has_records", "list_versions", "to_df", "to_dict", "to_json", "to_proto",
    "to_pyfunc", "to_evaluation_dataset", "from_dict", "from_proto",
    "contextmanager", "deprecated_parameter", "get_db_info_from_uri", "get_tracking_uri",
    "is_databricks_uri"})


def _violations(source: str) -> list[tuple[int, str]]:
    """Every protected name in ``source``, as (line, form); a source that doesn't parse is one."""
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        return [(exc.lineno or 0, "unparseable")]
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        line = getattr(node, "lineno", 0)
        if isinstance(node, ast.Attribute) and node.attr in PROTECTED:
            found.append((line, f"attribute {node.attr}"))
        elif isinstance(node, ast.Name) and node.id in PROTECTED:
            found.append((line, f"name {node.id}"))
        elif isinstance(node, ast.alias) and (
                node.name.rsplit(".", 1)[-1] in PROTECTED or node.asname in PROTECTED):
            found.append((line, f"import {node.name}"))
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and (
                node.name in PROTECTED):
            found.append((line, f"definition {node.name}"))
        elif isinstance(node, ast.arg) and node.arg in PROTECTED:
            found.append((line, f"argument {node.arg}"))
        elif isinstance(node, ast.keyword) and node.arg in PROTECTED:
            found.append((getattr(node.value, "lineno", 0), f"keyword {node.arg}"))
        elif (isinstance(node, ast.Constant) and isinstance(node.value, str)
              and node.value.strip() in PROTECTED):
            found.append((line, f"string {node.value.strip()}"))
    return sorted(set(found))


def _tree_violations(root: Path) -> dict[str, list[tuple[int, str]]]:
    tests = root / "tests"
    files = sorted(p for p in root.rglob("*.py")
                   if tests not in p.parents and "__pycache__" not in p.parts)
    return {p.relative_to(root).as_posix(): v
            for p in files if (v := _violations(p.read_text(encoding="utf-8")))}


def test_wi_m2_03_backend_names_no_dataset_write_or_delete():
    tests = BACKEND / "tests"
    names = {p.relative_to(BACKEND).as_posix() for p in BACKEND.rglob("*.py")
             if tests not in p.parents and "__pycache__" not in p.parts}
    # Not vacuous: the scan reaches the files that list, start and compare question sets.
    assert {"services/genie_one_eval_question_sets.py", "services/genie_one_eval_results.py",
            "services/genie_one_eval_store.py", "routers/genie_one_eval.py"} <= names
    assert len(names) > 50
    assert _tree_violations(BACKEND) == {}


def test_wi_m2_03_the_two_named_deletes_are_protected():
    # names these two; mlflow_conventions 1.4's forbidden_everywhere holds them.
    assert {"delete_dataset", "delete_records"} <= DELETES
    assert not PROTECTED & READS


def test_wi_m2_03_every_mlflow_dataset_routine_is_classified():
    datasets = pytest.importorskip("mlflow.genai.datasets")
    routines = {n for n in dir(datasets)
                if not n.startswith("_") and inspect.isroutine(getattr(datasets, n))}
    evaluation_dataset = getattr(datasets, "EvaluationDataset", None)
    assert evaluation_dataset is not None
    routines |= {n for n in dir(evaluation_dataset)
                 if not n.startswith("_") and inspect.isroutine(getattr(evaluation_dataset, n, None))}
    assert {"delete_dataset", "delete_records", "merge_records", "create_dataset"} <= routines
    assert routines - READS - PROTECTED == set()


@pytest.mark.parametrize("source,expected", [
    ("mlflow.genai.delete_dataset(name)\n", [(1, "attribute delete_dataset")]),
    ("mlflow.genai.datasets.delete_dataset(dataset_id=i)\n", [(1, "attribute delete_dataset")]),
    ("ds.delete_records(['r1'])\n", [(1, "attribute delete_records")]),
    ("ds.merge_records(records)\n", [(1, "attribute merge_records")]),
    ("create_dataset(name=n)\n", [(1, "name create_dataset")]),
    ("from mlflow.genai.datasets import create_dataset as make\n", [(1, "import create_dataset")]),
    ("import mlflow.genai.datasets.merge_records\n",
     [(1, "import mlflow.genai.datasets.merge_records")]),
    ("from mlflow.genai import datasets\ndatasets.set_dataset_tags(n, {})\n",
     [(2, "attribute set_dataset_tags")]),
    ("from m import f as merge_records\n", [(1, "import f")]),
    ("getattr(ds, 'merge_records')(rows)\n", [(1, "string merge_records")]),
    ("x = attrgetter('delete_records')(ds)\n", [(1, "string delete_records")]),
    ("write = ds.merge_records\nwrite(rows)\n", [(1, "attribute merge_records")]),
    ("def delete_dataset(n): pass\n", [(1, "definition delete_dataset")]),
    ("def f(merge_records): pass\n", [(1, "argument merge_records")]),
    ("call(set_profile=p)\n", [(1, "keyword set_profile")]),
    ("ds.set_profile(p)\n", [(1, "attribute set_profile")]),
    ("mlflow.genai.datasets.add_dataset_to_experiments(i, [e])\n",
     [(1, "attribute add_dataset_to_experiments")]),
    ("mlflow.genai.datasets.remove_dataset_from_experiments(i, [e])\n",
     [(1, "attribute remove_dataset_from_experiments")]),
    ("mlflow.genai.delete_dataset_tag(i, 'k')\n", [(1, "attribute delete_dataset_tag")]),
    ("def broken(:\n", [(1, "unparseable")]),
])
def test_wi_m2_03_each_dataset_write_or_delete_form_is_refused(source, expected):
    assert _violations(source) == expected


@pytest.mark.parametrize("source", [
    "mlflow.genai.datasets.get_dataset(name=n)\n",
    "mlflow.genai.search_datasets(filter_string=f)\n",
    "ds.to_df()\n",
    "store.dataset_runs(settings)\n",
    "x = 'merge_records_count'; y = 'delete_dataset_rows'\n",
    "text = 'the app never calls merge_records'\n",
    "w.experiments.delete_run(r)\n",  # not a dataset call; other guards own deletes
])
def test_wi_m2_03_dataset_guard_near_misses_pass(source):
    assert _violations(source) == []


@pytest.mark.parametrize("plant,expected", [
    ("import mlflow\n\n\ndef retire(name):\n    mlflow.genai.delete_dataset(name)\n",
     [(5, "attribute delete_dataset")]),
    ("def top_up(ds, records):\n    ds.merge_records(records)\n",
     [(2, "attribute merge_records")]),
    ("def drop(ds):\n    fn = getattr(ds, 'delete_records')\n    return fn(['r'])\n",
     [(2, "string delete_records")]),
])
def test_wi_m2_03_a_dataset_plant_in_the_real_tree_fails(tmp_path, plant, expected):
    root = tmp_path / "backend"
    shutil.copytree(BACKEND, root, ignore=shutil.ignore_patterns("tests", "__pycache__"))
    assert _tree_violations(root) == {}  # the control: the real tree, copied, is clean
    (root / "services" / "_plant.py").write_text(plant, encoding="utf-8")
    assert _tree_violations(root) == {"services/_plant.py": expected}


def test_wi_m2_03_dataset_guard_states_its_scope():
    doc = __doc__ or ""
    assert "lint against accidental drift" in doc and "review owns it" in doc
