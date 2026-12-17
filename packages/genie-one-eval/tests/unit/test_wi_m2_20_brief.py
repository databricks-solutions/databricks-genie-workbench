"""WI-M2-20 AC-31 / AC-WI-M2-20.7: the closed draft brief (recommend/brief.py).

The brief holds exactly package/recommendation.yaml ``draft_brief.fields``, refuses any other
field and any lever outside ``drafted_levers``, is frozen, never carries a ``never`` item, and is
made only by ``build_draft_brief`` (a layering test over every module of the package).
Synthetic data only.
"""

import ast
import typing
from pathlib import Path

import pydantic
import pytest
from .contract_yaml import load_yaml

import genie_one_eval
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact
from genie_one_eval.recommend.brief import DRAFTED_LEVERS, DraftBrief, NotDrafted, build_draft_brief

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "recommendation.yaml"
DOC = load_yaml(CONTRACT)
SPEC = DOC["draft_brief"]

TABLE = "demo_catalog.demo_sales.orders"
# Planted values: each stands for one item on the contract's `never` list.
QUESTION_ID = "q-planted-question-id-4417"
REASON = "planted diagnosis reason 9182 northern stores"
QUESTION_TEXT = "How much did the planted northern stores book in planted October?"
EXPECTED_FACT = "planted fact: revenue was 77123.45"
REFERENCE_SQL = "SELECT planted_reference_column FROM planted_reference_table"
SAMPLE_VALUE = "planted-sample-value-EMEA-31"
FINAL_ANSWER = "The planted final answer says 55321."
EVIDENCE_DETAIL = "planted evidence detail 6614"
NEVER = (QUESTION_ID, REASON, QUESTION_TEXT, EXPECTED_FACT, REFERENCE_SQL, SAMPLE_VALUE, FINAL_ANSWER, EVIDENCE_DETAIL)


def diagnosis(asset: str | None = f"table:{TABLE}", reason: str = REASON, qid: str = QUESTION_ID) -> Diagnosis:
    return Diagnosis(run_id="run-1", question_id=qid, step=3, category="missing_context", owner_role="source_owner",
                     asset_ref=asset, reason=reason, confidence="exact", provisional=True, inconsistent=False,
                     secondary=[])


def artifact(lever: str = "comment", action: str = "extend_comment") -> Artifact:
    # The template text and evidence carry every planted value: the brief must take none of them.
    return Artifact(lever=lever, action=action,
                    content=f"COMMENT ON TABLE {TABLE} IS '{QUESTION_TEXT} {EXPECTED_FACT} {FINAL_ANSWER}';",
                    identifiers=(TABLE, SAMPLE_VALUE), current_text="Orders, one row per order line.",
                    items=(("reference_sql", QUESTION_ID, REFERENCE_SQL), ("rows", None, SAMPLE_VALUE),
                           ("evidence", QUESTION_ID, EVIDENCE_DETAIL)))


def brief(**kw) -> DraftBrief:
    args = dict(target_kind="table", current_text="Orders, one row per order line.",
                schema_names=[TABLE, f"{TABLE}.net_revenue"], key_terms=["net revenue"])
    args.update(kw)
    return build_draft_brief(diagnosis(), artifact(), **args)


def test_wi_m2_20_brief_fields_are_the_contracts():
    assert list(DraftBrief.model_fields) == [f["name"] for f in SPEC["fields"]]
    assert set(brief().model_dump()) == {f["name"] for f in SPEC["fields"]}


def test_wi_m2_20_brief_drafted_levers_are_the_contracts():
    assert list(DRAFTED_LEVERS) == SPEC["drafted_levers"]
    assert list(typing.get_args(DraftBrief.model_fields["lever"].annotation)) == SPEC["drafted_levers"]


def test_wi_m2_20_brief_target_kinds_are_the_contracts():
    (kind,) = [f for f in SPEC["fields"] if f["name"] == "target_kind"]
    assert list(typing.get_args(DraftBrief.model_fields["target_kind"].annotation)) == kind["enum"]


def test_wi_m2_20_brief_is_closed_to_any_other_field():
    fields = brief().model_dump()
    with pytest.raises(pydantic.ValidationError):
        DraftBrief(**fields, question_text=QUESTION_TEXT)


def test_wi_m2_20_brief_is_frozen_and_cant_be_copied_with_other_values():
    b = brief()
    with pytest.raises(pydantic.ValidationError):
        b.current_text = REASON
    with pytest.raises(TypeError):
        b.model_copy(update={"current_text": REASON})
    with pytest.raises(TypeError):
        DraftBrief.model_construct(**b.model_dump(), question_text=QUESTION_TEXT)


def test_wi_m2_20_brief_carries_only_what_the_builder_reads():
    b = brief()
    assert b.model_dump() == {
        "lever": "comment", "action": "extend_comment", "target_ref": f"table:{TABLE}", "target_kind": "table",
        "current_text": "Orders, one row per order line.", "category": "missing_context", "step": 3,
        "schema_names": (TABLE, f"{TABLE}.net_revenue"), "key_terms": ("net revenue",),
    }


def test_wi_m2_20_brief_never_carries_the_contracts_never_items():
    """Built from a diagnosis whose reason and question ID, and an artifact whose content and
    evidence, hold planted values: the brief holds none of them."""
    assert len(NEVER) == len(SPEC["never"])  # one planted value per never item
    text = brief().model_dump_json()
    assert [v for v in NEVER if v.casefold() in text.casefold()] == []


@pytest.mark.parametrize("lever,action", [("benchmark_fix", "fix_reference"), ("auto_optimize_seeds", "seed_benchmark"),
                                          ("access", "grant_access")])
def test_wi_m2_20_brief_refuses_a_lever_that_isnt_drafted(lever, action):
    with pytest.raises(Exception) as e:
        build_draft_brief(diagnosis(), artifact(lever, action), target_kind="table", current_text=None,
                          schema_names=[TABLE], key_terms=[])
    assert type(e.value) is NotDrafted


@pytest.mark.parametrize("asset", [None, f"question:{QUESTION_ID}", "agent:01ef0000000000000000000000000000"])
def test_wi_m2_20_brief_refuses_a_diagnosis_with_no_target_asset(asset):
    with pytest.raises(Exception) as e:
        build_draft_brief(diagnosis(asset=asset), artifact(), target_kind="table", current_text=None,
                          schema_names=[], key_terms=[])
    assert type(e.value) is NotDrafted


def test_wi_m2_20_brief_refuses_an_action_of_another_lever_and_an_unknown_target_kind():
    with pytest.raises(ValueError):
        build_draft_brief(diagnosis(), artifact("comment", "create_page"), target_kind="table", current_text=None,
                          schema_names=[], key_terms=[])
    with pytest.raises(pydantic.ValidationError):
        brief(target_kind="question")


def test_wi_m2_20_brief_refuses_one_string_for_a_list_of_names():
    with pytest.raises(TypeError):
        brief(schema_names=TABLE)


@pytest.mark.parametrize("lever,action,kind", [("page", "create_page", "page"), ("domain", "assign_domain", "domain")])
def test_wi_m2_20_brief_is_built_for_each_drafted_lever(lever, action, kind):
    b = build_draft_brief(diagnosis(), artifact(lever, action), target_kind=kind, current_text=None,
                          schema_names=[TABLE], key_terms=["net revenue"])
    assert (b.lever, b.action, b.target_kind, b.current_text) == (lever, action, kind, None)


# --- layering: only recommend/brief.py makes a DraftBrief --------------------------------------

BRIEF_MODULE = "recommend/brief.py"
NAME = "DraftBrief"


def brief_makers(rel: str, source: str) -> list[str]:
    """Every use of ``DraftBrief`` in one module outside the brief module that isn't an import of
    it from recommend.brief, an annotation, or the class argument of ``isinstance`` or of a
    ``type(x) is DraftBrief`` comparison. Anything else (a call, an attribute such as
    ``model_validate``, a binding, a subclass, passing the class on) could make one: refused."""
    if rel == BRIEF_MODULE:
        return []
    tree = ast.parse(source)
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    annotations = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.arg, ast.AnnAssign)) and node.annotation is not None:
            annotations |= set(ast.walk(node.annotation))
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.returns is not None:
            annotations |= set(ast.walk(node.returns))
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for a in node.names:
                if a.name == NAME and (node.module != "genie_one_eval.recommend.brief" or a.asname):
                    out.append(f"{rel}:{node.lineno}: imports {NAME} from {node.module} or under another name")
            continue
        if isinstance(node, ast.Name) and node.id == NAME:
            target = node
        elif isinstance(node, ast.Attribute) and node.attr == NAME:
            target = node
        elif isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == NAME:
            out.append(f"{rel}:{node.lineno}: defines {NAME}")
            continue
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value == NAME:
            out.append(f"{rel}:{node.lineno}: names {NAME} in a string")
            continue
        else:
            continue
        if target in annotations:
            continue
        parent = parents.get(target)
        if isinstance(target, ast.Name) and not isinstance(target.ctx, ast.Load):
            out.append(f"{rel}:{target.lineno}: binds {NAME}")
        elif (isinstance(parent, ast.Call) and isinstance(parent.func, ast.Name) and parent.func.id == "isinstance"
              and len(parent.args) == 2 and parent.args[1] is target):
            continue
        elif (isinstance(parent, ast.Compare) and len(parent.ops) == 1 and isinstance(parent.ops[0], (ast.Is, ast.IsNot))
              and parent.comparators[0] is target):
            continue
        else:
            out.append(f"{rel}:{target.lineno}: uses {NAME} as a value (a call, an attribute or passed on)")
    return out


def package_brief_makers(root: Path = PACKAGE) -> list[str]:
    return sorted(f for p in sorted(root.rglob("*.py"))
                  for f in brief_makers(p.relative_to(root).as_posix(), p.read_text()))


def test_wi_m2_20_brief_only_the_brief_module_makes_a_brief():
    assert package_brief_makers() == []


@pytest.mark.parametrize("source", [
    "from genie_one_eval.recommend.brief import DraftBrief\nB = DraftBrief(lever='comment')\n",
    "from genie_one_eval.recommend.brief import DraftBrief\nB = DraftBrief.model_validate({})\n",
    "from genie_one_eval.recommend import brief\nB = brief.DraftBrief(lever='comment')\n",
    "from genie_one_eval.recommend.brief import DraftBrief as B\n",
    "from genie_one_eval.recommend.brief import DraftBrief\nMAKE = DraftBrief\n",
    "from genie_one_eval.recommend.brief import DraftBrief\nclass Mine(DraftBrief):\n    pass\n",
    "from genie_one_eval.recommend.brief import DraftBrief\ndef f(make=DraftBrief):\n    return make()\n",
    "from pydantic import BaseModel\nclass DraftBrief(BaseModel):\n    lever: str\n",
    "from genie_one_eval.recommend import brief\nB = vars(brief)['DraftBrief']\n",
])
def test_wi_m2_20_brief_the_layering_check_refuses_each_making_shape(source):
    assert brief_makers("recommend/planted.py", source)


def test_wi_m2_20_brief_the_layering_check_admits_a_type_check_and_an_annotation():
    source = ("from __future__ import annotations\nfrom genie_one_eval.recommend.brief import DraftBrief\n"
              "def f(b: DraftBrief) -> DraftBrief:\n    if type(b) is not DraftBrief or not isinstance(b, DraftBrief):\n"
              "        raise TypeError\n    return b\n")
    assert brief_makers("scorers/ai.py", source) == []
