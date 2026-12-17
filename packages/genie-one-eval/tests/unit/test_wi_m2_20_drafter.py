"""WI-M2-20 AC-31, .10: the AI drafter (scorers/ai.py) and its
prompt (scorers/prompts DRAFT_TEXT).

``draft_text`` takes only a ``DraftBrief``, is the one call site of ``Drafter.complete``, and is
reached only from recommend/__init__.py; ``LlmDrafter`` goes through the route helper
and maps every failure to one of ``DRAFT_FAILURES``. No test calls a model or the network: the
Auto-Optimize client is replaced by a fake. Synthetic data only.
"""

import ast
import dataclasses
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml

import genie_one_eval
from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact
from genie_one_eval.recommend.brief import build_draft_brief
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.ai import DRAFT_FAILURES, DraftFailed, FakeDrafter, LlmDrafter, draft_text
from genie_one_eval.scorers.prompts import DRAFT_PROMPTS, DRAFT_TEXT, GraderPrompt
from genie_one_eval.scorers.prompts.registry import fake_registry

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
CONTRACTS = Path(__file__).resolve().parents[4] / "contracts" / "package"
RECOMMENDATION = load_yaml(CONTRACTS / "recommendation.yaml")
CONVENTIONS = load_yaml(CONTRACTS / "mlflow_conventions.yaml")
RUN = "run-0001"
TABLE = "demo_catalog.demo_sales.orders"
_W = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com"))  # a workspace client stand-in


def brief():
    d = Diagnosis(run_id=RUN, question_id="q-1", step=3, category="missing_context", owner_role="source_owner",
                  asset_ref=f"table:{TABLE}", reason="A synthetic reason.", confidence="exact", provisional=True,
                  inconsistent=False, secondary=[])
    a = Artifact(lever="comment", action="extend_comment", content=f"COMMENT ON TABLE {TABLE} IS 'x';")
    return build_draft_brief(d, a, target_kind="table", current_text="Orders.", schema_names=[TABLE],
                             key_terms=["net revenue"])


# --- the prompt: versioned, hash pinned ----------------------------------------------

PINNED = {("draft_text", 1): "c96abd369cfc3f02ae53a9b85d2831c5bf8c3243bb7ba362a9f5efa16b3c2f92",
          ("draft_text", 2): "ce55a4c590e8bcbe010f8bfd650ff29602ca671feca4274e4913fe4cde6d84bf"}  # Prose only


def drift(prompts=DRAFT_PROMPTS, pinned=PINNED) -> list[str]:
    out = []
    for p in prompts:
        key = (p.id, p.version)
        if key not in pinned:
            out.append(f"{p.ref}: no pinned hash; pin it")
        elif pinned[key] != p.sha256:
            out.append(f"{p.ref}: the text changed without a version bump")
    return out


def test_wi_m2_20_draft_prompt_matches_its_pinned_hash():
    assert drift() == []
    assert DRAFT_TEXT.ref == "draft_text@2" and DRAFT_TEXT.id in conventions.PROMPT_IDS
    assert DRAFT_TEXT.id in CONVENTIONS["prompts"]["ids"]


def test_wi_m2_20_draft_prompt_changed_without_a_version_bump_fails():
    edited = dataclasses.replace(DRAFT_TEXT, text=DRAFT_TEXT.text + " Be brief.")
    assert drift((edited,)) == ["draft_text@2: the text changed without a version bump"]
    assert drift((dataclasses.replace(edited, version=3),)) == ["draft_text@3: no pinned hash; pin it"]


def test_wi_m2_20_draft_prompt_says_what_to_write_from_the_brief_only():
    text = DRAFT_TEXT.text
    for field in (f["name"] for f in RECOMMENDATION["draft_brief"]["fields"]):
        assert field in text
    for words in ("Use only what the brief holds", "current_text whole and unchanged", "the definition only",
                  "why the target belongs in its domain", "write no heading, table, list of fields",
                  "Reply with the text alone"):
        assert words in text


# --- draft_text: a brief only, the one call site, DRAFT_TEXT --------------------------------


@pytest.mark.parametrize("given", ["brief_as_dict", "brief_as_json", "none", "a_brief_like_object"])
def test_wi_m2_20_draft_text_takes_only_a_brief(given):
    b = brief()
    value = {"brief_as_dict": b.model_dump(), "brief_as_json": b.model_dump_json(), "none": None,
             "a_brief_like_object": SimpleNamespace(**b.model_dump())}[given]
    fake = FakeDrafter(answer=lambda _: "COMMENT ON TABLE t IS 'x';")
    with pytest.raises(TypeError):
        draft_text(value, drafter=fake, run_id=RUN)
    assert fake.calls == []  # refused before any call


def test_wi_m2_20_draft_text_sends_the_draft_prompt_and_the_brief():
    b = brief()
    fake = FakeDrafter(answer=lambda got: f"COMMENT ON TABLE {TABLE} IS 'Orders. One row per line.';")
    assert draft_text(b, drafter=fake, run_id=RUN) == f"COMMENT ON TABLE {TABLE} IS 'Orders. One row per line.';"
    assert fake.calls == [("draft_text@2", b, RUN)]


@pytest.mark.parametrize("raised,reason", [
    (DraftFailed("drafter_timeout"), "drafter_timeout"),
    (DraftFailed("drafter_refused"), "drafter_refused"),
    (DraftFailed("something_else"), "drafter_error"),
    (RuntimeError("provider said https://host.example/secret"), "drafter_error"),
])
def test_wi_m2_20_draft_text_maps_a_drafters_failure_to_a_draft_reason(raised, reason):
    def answer(_):
        raise raised

    with pytest.raises(DraftFailed) as e:
        draft_text(brief(), drafter=FakeDrafter(answer=answer), run_id=RUN)
    assert e.value.args == (reason,)


@pytest.mark.parametrize("reply", ["", "   ", None, 7])
def test_wi_m2_20_draft_text_refuses_no_text(reply):
    with pytest.raises(DraftFailed) as e:
        draft_text(brief(), drafter=FakeDrafter(answer=lambda _: reply), run_id=RUN)
    assert e.value.args == ("drafter_refused",)


def test_wi_m2_20_draft_failures_are_contract_draft_reasons():
    assert set(DRAFT_FAILURES) == {"drafter_error", "drafter_timeout", "drafter_refused"}
    assert set(DRAFT_FAILURES) <= set(RECOMMENDATION["draft_reasons"])


# --- LlmDrafter: the route helper, and each failure's reason (R-31) -----------------------------


def reply(content, finish_reason="stop", refusal=None):
    return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content, refusal=refusal),
                                                    finish_reason=finish_reason)])


class _Client:
    def __init__(self, replies):
        self.replies, self.calls = list(replies), []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.max_retries = 2  # the OpenAI SDK's default; the engine turns it off (F-041 R2-1)

    def with_options(self, **options):
        self.max_retries = options.get("max_retries", self.max_retries)
        return self

    def _create(self, **kwargs):
        self.calls.append(kwargs)
        r = self.replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


@pytest.fixture
def client(monkeypatch):
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    holder = {}

    def make(replies):
        holder["c"] = _Client(replies)
        return holder["c"]

    monkeypatch.setattr(llm_client, "get_openai_client", lambda w: holder["c"])
    return make


def test_wi_m2_20_llm_drafter_sends_the_prompt_and_the_brief_through_the_route(client):
    c = client([reply("  COMMENT ON TABLE t IS 'Orders. More.';\n")])
    b = brief()
    text = draft_text(b, drafter=LlmDrafter(_W, "databricks-claude-sonnet-4-5", fake_registry()), run_id=RUN)
    assert text == "COMMENT ON TABLE t IS 'Orders. More.';"
    (call,) = c.calls
    assert call["model"] == "system.ai.claude-sonnet-4-5"  # llm_route.gateway_model_name
    assert RUN in call["extra_headers"]["Databricks-Ai-Gateway-Request-Tags"]
    assert call["messages"] == [{"role": "system", "content": DRAFT_TEXT.text},
                                {"role": "user", "content": json.dumps(b.model_dump(mode="json"), sort_keys=True)}]
    assert call["timeout"] > 0


def test_wi_m2_20_the_drafter_refuses_a_cut_off_reply(client):
    c = client([reply("COMMENT ON TABLE t IS 'Orders. Mo", finish_reason="length")])
    with pytest.raises(DraftFailed) as e:
        LlmDrafter(_W, "databricks-x", fake_registry()).complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert e.value.args == ("drafter_refused",) and len(c.calls) == 1  # a refusal isn't retried


@pytest.mark.parametrize("r", [
    reply(""), reply("   "), reply(None), reply(None, refusal="I can't help with that."),
    reply("I'm sorry, but I can't write that comment."), reply("I cannot do this."), reply("As an AI, I won't."),
], ids=["empty", "blank", "none", "refusal_field", "sorry", "cannot", "as_an_ai"])
def test_wi_m2_20_the_drafter_refuses_an_empty_reply_or_a_refusal(client, r):
    client([r])
    with pytest.raises(DraftFailed) as e:
        LlmDrafter(_W, "databricks-x", fake_registry()).complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert e.value.args == ("drafter_refused",)


class APITimeoutError(Exception):
    """Shaped like the OpenAI SDK's timeout (not a TimeoutError subclass)."""


class ReadTimeout(OSError):
    pass


@pytest.mark.parametrize("err", [TimeoutError("read timed out"), APITimeoutError("Request timed out."),
                                 ReadTimeout("timed out")], ids=["builtin", "sdk_shaped", "transport_shaped"])
def test_wi_m2_20_a_drafter_timeout_is_drafter_timeout(client, err):
    c = client([err, err])
    with pytest.raises(DraftFailed) as e:
        LlmDrafter(_W, "databricks-x", fake_registry()).complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert e.value.args == ("drafter_timeout",) and len(c.calls) == 2


def test_wi_m2_20_a_drafter_call_error_is_drafter_error_with_no_provider_text(client):
    c = client([RuntimeError("500 from https://host.example/ai-gateway"), ValueError("bad gateway token=abc")])
    with pytest.raises(DraftFailed) as e:
        LlmDrafter(_W, "databricks-x", fake_registry()).complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert e.value.args == ("drafter_error",) and len(c.calls) == 2
    assert e.value.__cause__ is None and "host.example" not in repr(e.value)


def test_wi_m2_20_a_drafter_whose_client_cant_be_built_is_drafter_error(monkeypatch):
    from genie_space_optimizer.optimization import llm_client

    def boom(w):
        raise RuntimeError("Cannot resolve a bearer token")

    monkeypatch.setattr(llm_client, "get_openai_client", boom)
    with pytest.raises(DraftFailed) as e:
        LlmDrafter(_W, "databricks-x", fake_registry()).complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert e.value.args == ("drafter_error",)


def test_wi_m2_20_a_drafter_after_one_failed_attempt_takes_the_retry(client):
    c = client([RuntimeError("blip"), reply("COMMENT ON TABLE t IS 'x';")])
    assert LlmDrafter(_W, "databricks-x", fake_registry()).complete(DRAFT_TEXT, brief(), run_id=RUN) == "COMMENT ON TABLE t IS 'x';"
    assert len(c.calls) == 2


def test_wi_m2_20_a_registry_that_is_off_drafts_on_the_pins_own_text(client):
    # Off sends the pin's text; the draft trace records the status off
    c = client([reply("COMMENT ON TABLE t IS 'x';")])
    drafter = LlmDrafter(_W, "databricks-x", fake_registry(fail=True))
    drafter.complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert drafter.registry == "off"
    (call,) = c.calls
    assert call["messages"][0] == {"role": "system", "content": DRAFT_TEXT.text}


def test_wi_m2_20_a_prompt_mismatch_is_drafter_error_before_anything_is_sent(client):
    c = client([reply("COMMENT ON TABLE t IS 'x';")])
    with pytest.raises(DraftFailed) as e:
        LlmDrafter(_W, "databricks-x", _mismatched()).complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert e.value.args == ("drafter_error",)
    assert c.calls == []


def _mismatched():
    """A registry whose version tagged with DRAFT_TEXT's version holds other text."""
    from genie_one_eval.contracts.mlflow_conventions import PROMPT_SHA256_TAG, PROMPT_VERSION_TAG
    from genie_one_eval.scorers.prompts.registry import Stored

    registry = fake_registry()
    registry.backend.prompts[registry.name(DRAFT_TEXT)] = [
        Stored(1, DRAFT_TEXT.text + " edited",
               {PROMPT_VERSION_TAG: str(DRAFT_TEXT.version), PROMPT_SHA256_TAG: "0" * 64})]
    return registry


def test_wi_m2_20_the_drafter_sends_the_registered_text(client):
    c = client([reply("COMMENT ON TABLE t IS 'x';")])
    registry = fake_registry()
    LlmDrafter(_W, "databricks-x", registry).complete(DRAFT_TEXT, brief(), run_id=RUN)
    assert c.calls[0]["messages"][0]["content"] == registry.text(DRAFT_TEXT) == DRAFT_TEXT.text
    assert [m for m, _ in registry.backend.calls] == ["versions", "add", "versions", "load"]  # registered once, loaded by number


def test_wi_m2_20_a_drafter_needs_an_endpoint():
    with pytest.raises(ValueError):
        LlmDrafter(_W, "", fake_registry())


def test_wi_m2_20_the_drafter_shares_the_one_route_function():
    """The route-contract guard of test_wi_m2_06 holds with the drafter in: one route import and one
    function making both the route call and the completion."""
    from .test_wi_m2_06_sources_and_graders import route_structure

    assert route_structure(Path(ai.__file__).read_text()) == []


# --- layering: draft_text only from recommend/__init__.py; complete only from draft_text ---------

CALLER = "recommend/__init__.py"
DEFINER = "scorers/ai.py"


def draft_text_reach(rel: str, source: str) -> list[str]:
    """Every reference to the name ``draft_text`` (a name, an attribute, an import, a keyword, a
    definition) outside recommend/__init__.py, but its one definition in scorers/ai.py; and every
    ``.complete`` attribute outside draft_text's body, but the drafters' own method definitions.
    String literals (the prompt's ID, the span name) aren't references: with no reflection in the
    package (guardkit), a name is reached only by being written."""
    tree = ast.parse(source)
    out = []
    for node in ast.walk(tree):
        names = []
        if isinstance(node, ast.Name):
            names = [node.id]
        elif isinstance(node, ast.Attribute):
            names = [node.attr]
        elif isinstance(node, ast.alias):
            names = [node.name.rsplit(".", 1)[-1], node.asname or ""]
        elif isinstance(node, ast.keyword):
            names = [node.arg or ""]
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names = [node.name]
            if rel == DEFINER and isinstance(node, ast.FunctionDef) and node.name == "draft_text":
                continue
        if "draft_text" in names and rel != CALLER:
            out.append(f"{rel}:{node.lineno}: reaches draft_text")
    calls_ok = set()
    if rel == DEFINER:
        for f in ast.walk(tree):
            if isinstance(f, ast.FunctionDef) and f.name == "draft_text":
                calls_ok = {n for n in ast.walk(f) if isinstance(n, ast.Attribute) and n.attr == "complete"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == "complete" and node not in calls_ok:
            out.append(f"{rel}:{node.lineno}: reaches .complete outside draft_text")
    if rel == DEFINER and len(calls_ok) != 1:
        out.append(f"{rel}: draft_text makes {len(calls_ok)} .complete calls, want 1")
    return out


def package_draft_text_reach(root: Path = PACKAGE) -> list[str]:
    return sorted(f for p in sorted(root.rglob("*.py"))
                  for f in draft_text_reach(p.relative_to(root).as_posix(), p.read_text()))


def test_wi_m2_20_draft_text_is_reached_only_from_recommend():
    assert package_draft_text_reach() == []


@pytest.mark.parametrize("rel,source", [
    ("tracing/draft.py", "from genie_one_eval.scorers.ai import draft_text\n"),
    ("pipeline.py", "from genie_one_eval.scorers import ai\nX = ai.draft_text\n"),
    ("recommend/levers/comment.py", "from genie_one_eval.scorers.ai import draft_text as d\n"),
    ("scorers/ai.py", "def draft_text(b):\n    return b\n\ndef other(b):\n    return draft_text(b)\n"),
    ("recommend/levers/page.py", "def f(drafter, p, b):\n    return drafter.complete(p, b, run_id='r')\n"),
    ("recommend/__init__.py", "def f(drafter, p, b):\n    return drafter.complete(p, b, run_id='r')\n"),
])
def test_wi_m2_20_the_draft_text_reach_check_refuses_each_shape(rel, source):
    assert draft_text_reach(rel, source)


def test_wi_m2_20_the_draft_text_reach_check_admits_recommend():
    source = ("from genie_one_eval.scorers.ai import draft_text\n"
              "def f(b, d):\n    return draft_text(b, drafter=d, run_id='r')\n")
    assert draft_text_reach(CALLER, source) == []


def test_wi_m2_20_a_prompt_is_a_grader_prompt():
    assert isinstance(DRAFT_TEXT, GraderPrompt) and DRAFT_TEXT.choices == ()
