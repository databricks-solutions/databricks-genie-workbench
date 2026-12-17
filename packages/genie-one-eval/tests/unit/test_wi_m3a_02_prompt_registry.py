"""WI-M3a-02 (mlflow_conventions 1.9 ``prompts.registry``): every prompt a model call sends is read
from the Unity Catalog Prompt Registry, by version number, checked against the package's pin.

``PromptRegistry`` over a ``FakeRegistry`` for the rules (AC-WI-M3a-02.1 to .4), and ``MlflowRegistry`` against a
monkeypatched MLflow for the calls it makes. No test reaches a live registry (conftest.py)."""

from __future__ import annotations

import hashlib
import importlib
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

import genie_one_eval
from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.scorers.prompts import GROUNDEDNESS, GraderPrompt
from genie_one_eval.scorers.prompts import registry as reg
from genie_one_eval.scorers.prompts.registry import FakeRegistry, PromptRegistry, PromptRegistryError, Stored

REAL = reg.MlflowRegistry  # read at import: conftest.py swaps it for the fake during each test
NAME = "cat.sch.groundedness"
TAGS = {conventions.PROMPT_VERSION_TAG: str(GROUNDEDNESS.version), conventions.PROMPT_SHA256_TAG: GROUNDEDNESS.sha256}


def _registry(**kw) -> PromptRegistry:
    return PromptRegistry("cat", "sch", backend=FakeRegistry(**kw))


def _code(call) -> str:
    with pytest.raises(PromptRegistryError) as caught:
        call()
    assert caught.value.args == (caught.value.code,)  # a code only: no name, host or MLflow text
    return caught.value.code


def test_wi_m3a_02_a_pin_not_in_the_registry_is_registered_once_then_read_by_its_number():
    r = _registry()
    got = r.resolve(GROUNDEDNESS)
    assert (got.name, got.version, got.text, got.uri) == (NAME, 1, GROUNDEDNESS.text, f"prompts:/{NAME}/1")
    assert r.backend.prompts[NAME] == [Stored(1, GROUNDEDNESS.text, TAGS)]
    # Listed again after the add: another job's register in between would be the lower version.
    assert r.backend.calls == [("versions", NAME), ("add", NAME), ("versions", NAME), ("load", NAME)]
    assert r.resolve(GROUNDEDNESS) is got and r.text(GROUNDEDNESS) == GROUNDEDNESS.text
    assert len(r.backend.calls) == 4  # a registry version never changes: read once per process


def test_wi_m3a_02_a_registered_pin_is_loaded_never_registered_again():
    other = Stored(1, "an older prompt", {conventions.PROMPT_VERSION_TAG: "1", conventions.PROMPT_SHA256_TAG: "x"})
    r = _registry(prompts={NAME: [other, Stored(2, GROUNDEDNESS.text, TAGS), Stored(3, GROUNDEDNESS.text, TAGS)]})
    got = r.resolve(GROUNDEDNESS)
    assert got.version == 2  # two jobs that synced at once: identical versions, the lowest is the pin's
    assert ("add", NAME) not in r.backend.calls


class _Racing(FakeRegistry):
    """Another job registers the same pin between this one's list and its add: the other's is the lower version."""

    def __init__(self, text=GROUNDEDNESS.text, tags=TAGS, **kw):
        super().__init__(**kw)
        self.other = (text, tags)

    def add(self, name, template, tags):
        self.prompts.setdefault(name, []).append(Stored(len(self.prompts.get(name, [])) + 1, *self.other))
        return super().add(name, template, tags)


def test_wi_m3a_02_a_pin_another_job_registered_at_once_is_its_lower_version():
    r = PromptRegistry("cat", "sch", backend=_Racing())
    got = r.resolve(GROUNDEDNESS)
    assert [v.version for v in r.backend.prompts[NAME]] == [1, 2]
    assert (got.version, got.uri) == (1, f"prompts:/{NAME}/1")  # every run names the same version
    assert r.backend.calls[-1] == ("load", NAME)


def test_wi_m3a_02_a_pin_another_job_registered_at_once_with_other_text_is_a_mismatch():
    r = PromptRegistry("cat", "sch", backend=_Racing(tags={**TAGS, conventions.PROMPT_SHA256_TAG: "f" * 64}))
    assert _code(lambda: r.resolve(GROUNDEDNESS)) == "prompt_mismatch"
    assert ("load", NAME) not in r.backend.calls


EDITED = Stored(1, "edited by hand", {**TAGS, conventions.PROMPT_SHA256_TAG: "f" * 64})


@pytest.mark.parametrize("versions", [
    [EDITED],
    [Stored(1, GROUNDEDNESS.text, TAGS), Stored(2, EDITED.template, EDITED.tags)],  # even beside a good one
])
def test_wi_m3a_02_the_pins_version_registered_with_other_text_is_a_mismatch(versions):
    r = _registry(prompts={NAME: versions})
    assert _code(lambda: r.resolve(GROUNDEDNESS)) == "prompt_mismatch"
    assert ("add", NAME) not in r.backend.calls  # never a second version beside it
    assert ("load", NAME) not in r.backend.calls  # refused on its tags, before any text is read


@pytest.mark.parametrize("stored", [
    Stored(1, "edited after it was written", TAGS),  # the template isn't the pin's text
    Stored(1, GROUNDEDNESS.text, {conventions.PROMPT_VERSION_TAG: "2", conventions.PROMPT_SHA256_TAG: "x"}),
])
def test_wi_m3a_02_a_loaded_version_that_isnt_the_pin_is_a_mismatch(stored):
    class Loads(FakeRegistry):
        def load(self, name, version):
            self._check("load", name)
            return stored

    r = PromptRegistry("cat", "sch", backend=Loads(prompts={NAME: [Stored(1, GROUNDEDNESS.text, TAGS)]}))
    assert _code(lambda: r.resolve(GROUNDEDNESS)) == "prompt_mismatch"


@pytest.mark.parametrize("failing", ["versions", "add", "load"])
def test_wi_m3a_02_a_registry_that_cant_be_read_or_written_is_off_and_the_pin_is_sent(failing):
    # PR-1 (mlflow_conventions prompts.registry): the registry is optional. Off is the pin's own text, never an error.
    class Fails(FakeRegistry):
        def _check(self, method, name):
            super()._check(method, name)
            if method == failing:
                raise PermissionError(f"User does not have CREATE FUNCTION on {name}")

    r = PromptRegistry("cat", "sch", backend=Fails())
    resolved = r.resolve(GROUNDEDNESS)
    assert (resolved.status, resolved.reason) == ("off", "prompt_registry_unavailable")
    assert resolved.text == GROUNDEDNESS.text and resolved.version is None and resolved.uri is None
    assert r.text(GROUNDEDNESS) == GROUNDEDNESS.text


def test_wi_m3a_02_sync_resolves_every_pin_and_raises_only_a_mismatch():
    pins = (GROUNDEDNESS, GraderPrompt("route_sql", 9, "a route prompt"))
    r = _registry()
    assert set(r.sync(pins)) == {p.ref for p in pins}
    off = _registry(fail=True).sync(pins)  # An unavailable registry syncs every pin, each off, nothing raised
    assert {v.status for v in off.values()} == {"off"}
    mismatch = PromptRegistry("cat", "sch", backend=FakeRegistry(prompts={NAME: [
        Stored(1, GROUNDEDNESS.text, {**TAGS, conventions.PROMPT_SHA256_TAG: "f" * 64})]}))
    assert _code(lambda: mismatch.sync(pins)) == "prompt_mismatch"  # a real error: the first pin's, nothing sent


def test_wi_m3a_02_threads_resolving_one_pin_register_it_once():
    r = _registry()
    threads = [threading.Thread(target=r.resolve, args=(GROUNDEDNESS,)) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert r.backend.calls.count(("add", NAME)) == 1 and len(r.backend.prompts[NAME]) == 1


def test_wi_m3a_02_a_pin_waiting_on_the_registry_never_holds_up_another_pin():
    route = GraderPrompt("route_sql", 9, "a route prompt")
    entered, release = threading.Event(), threading.Event()

    class Slow(FakeRegistry):
        def versions(self, name):
            if name == NAME:
                entered.set()
                assert release.wait(5)
            return super().versions(name)

    r, got = PromptRegistry("cat", "sch", backend=Slow()), []
    slow = threading.Thread(target=lambda: got.append(r.resolve(GROUNDEDNESS).version))
    slow.start()
    assert entered.wait(5)
    assert r.resolve(route).version == 1  # while groundedness is still waiting
    release.set()
    slow.join()
    assert got == [1]  # the waiting pin was released by the test, not timed out behind the other


# Unity Catalog's tag key rules: on dev a key with a dot was refused INVALID_PARAMETER_VALUE (mlflow_conventions 1.10).
UC_TAG_KEY_REFUSED = frozenset("*./<>%&?\\=,:")


@pytest.mark.parametrize("key", conventions.PROMPT_VERSION_TAGS)
def test_wi_m3a_02_each_prompt_tag_key_is_one_unity_catalog_accepts(key):
    assert key == key.strip() and 0 < len(key) <= 128, key
    assert not set(key) & UC_TAG_KEY_REFUSED, key
    assert all(ch.isascii() and (ch.isalnum() or ch == "_") for ch in key), key


def test_wi_m3a_02_a_prompt_is_named_in_the_engine_schema():
    assert _registry().name(GROUNDEDNESS) == NAME == conventions.prompt_name("cat", "sch", "groundedness")
    for catalog, schema in (("", "sch"), ("cat", "")):
        with pytest.raises(ValueError):
            PromptRegistry(catalog, schema, backend=FakeRegistry())


# --- every pin the package sends ------------------------------------------------------------------------------

PIN_MODULES = ("scorers.prompts", "scorers.rubric", "generate.phrase", "generate.plan", "generate.qualify", "generate.route",
               "generate.agent_questions", "generate.cross_asset", "scorers.special",  # mlflow_conventions 1.25; 1.26
               "generate.follow_up")  # mlflow_conventions 1.40: phrase_follow_up
SRC = Path(genie_one_eval.__file__).parent


def _pins() -> list[tuple[str, str, GraderPrompt]]:
    out = []
    for name in PIN_MODULES:
        module = importlib.import_module(f"genie_one_eval.{name}")
        out += [(name, attr, v) for attr, v in vars(module).items() if isinstance(v, GraderPrompt)]
    return out


def test_wi_m3a_02_every_module_that_defines_a_pin_is_read():
    defining = {str(p.relative_to(SRC).with_suffix("")).replace("/", ".").removesuffix(".__init__")
                for p in SRC.rglob("*.py") if "= GraderPrompt(" in p.read_text()}
    assert defining == set(PIN_MODULES)


def test_wi_m3a_02_every_pin_is_a_contracted_prompt_and_one_ref_names_one_text():
    pins = _pins()
    assert len({p.ref for _, _, p in pins}) >= 15  # the graders, the drafter and the generators
    texts: dict[str, set[str]] = {}
    for _, _, pin in pins:
        assert pin.id in conventions.PROMPT_IDS, pin.ref
        assert pin.sha256 == hashlib.sha256(pin.text.encode()).hexdigest()
        texts.setdefault(pin.ref, set()).add(pin.text)
    # Two texts under one ref would register once and then fail every other caller prompt_mismatch.
    assert {ref: len(t) for ref, t in texts.items() if len(t) > 1} == {}


# --- MlflowRegistry: the MLflow calls ------------------------------------------------------------------------

class _Page(list):
    def __init__(self, items, token):
        super().__init__(items)
        self.token = token


def _version(n, template="t", tags=None):
    return SimpleNamespace(version=str(n), template=template, tags=tags)


class _NotFound(Exception):
    error_code = "RESOURCE_DOES_NOT_EXIST"


@pytest.fixture
def mlflow_calls(monkeypatch):
    import mlflow
    import mlflow.genai

    calls: dict[str, list] = {"search": [], "register": [], "load": []}
    pages: dict = {}

    class Client:
        def search_prompt_versions(self, name, max_results, page_token=None):
            calls["search"].append((name, max_results, page_token))
            found = pages.get(page_token)
            if isinstance(found, Exception):
                raise found
            return found

    def register_prompt(**kw):
        calls["register"].append(kw)
        return _version(4)

    def load_prompt(name, version, link_to_model):
        calls["load"].append((name, version, link_to_model))
        return _version(version, "the text", {conventions.PROMPT_VERSION_TAG: "2"})

    monkeypatch.setattr(mlflow, "MlflowClient", Client)
    monkeypatch.setattr(mlflow.genai, "register_prompt", register_prompt)
    monkeypatch.setattr(mlflow.genai, "load_prompt", load_prompt)
    return SimpleNamespace(calls=calls, pages=pages)


def test_wi_m3a_02_versions_reads_every_page(mlflow_calls):
    mlflow_calls.pages.update({None: _Page([_version(1, tags={"a": "b"})], "p2"),
                               "p2": _Page([_version(2)], None)})
    got = REAL().versions(NAME)
    assert got == [Stored(1, "t", {"a": "b"}), Stored(2, "t", {})]
    assert [c[2] for c in mlflow_calls.calls["search"]] == [None, "p2"]


def test_wi_m3a_02_a_prompt_that_doesnt_exist_has_no_versions_and_any_other_error_raises(mlflow_calls):
    mlflow_calls.pages[None] = _NotFound("no such prompt")
    assert REAL().versions(NAME) == []
    live = _NotFound("no such prompt")
    live.error_code = "NOT_FOUND"  # what Unity Catalog answered on dev
    mlflow_calls.pages[None] = live
    assert REAL().versions(NAME) == []
    mlflow_calls.pages[None] = PermissionError("no EXECUTE")
    with pytest.raises(PermissionError):
        REAL().versions(NAME)  # a refused read is never an absent prompt
    for code in (None, 404, "PERMISSION_DENIED"):
        exc = Exception("x")
        exc.error_code = code
        assert reg._not_found(exc) is False


def test_wi_m3a_02_add_registers_with_the_pins_tags_and_load_reads_by_number_unlinked(mlflow_calls):
    m = REAL()
    assert m.add(NAME, "the text", TAGS) == 4
    [kw] = mlflow_calls.calls["register"]
    assert (kw["name"], kw["template"], kw["tags"]) == (NAME, "the text", TAGS)
    assert m.load(NAME, 3) == Stored(3, "the text", {conventions.PROMPT_VERSION_TAG: "2"})
    assert mlflow_calls.calls["load"] == [(NAME, 3, False)]  # never linked to the active model


# --- prepare: sync every runner prompt, distinguish a mismatch from registry off ---------

def _prepare(prompts, times=1):
    import json

    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import RUN_1, _config, _start, _workspace

    w, config = _workspace(), _config()
    s = _start(w, config=config)
    s.prompts = prompts
    for _ in range(times):
        run_phase("prepare", RUN_1, config, s)
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    return json.loads(run["config_json"])


def test_wi_m3a_02_prepare_registers_every_runner_prompt_once():
    from genie_one_eval.pipeline import RUNNER_PROMPTS
    from genie_one_eval.scorers.prompts import DRAFT_TEXT, JUDGE_PROMPTS

    from genie_one_eval.scorers.rubric import RUBRIC_JUDGE

    from genie_one_eval.scorers.special import INTENT_CLARIFY

    # The rubric judge's too; mlflow_conventions 1.43: the intent judge's too
    assert set(RUNNER_PROMPTS) == {*JUDGE_PROMPTS, DRAFT_TEXT, RUBRIC_JUDGE, INTENT_CLARIFY}
    r = _registry()
    recorded = _prepare(r, times=2)  # a repaired prepare registers nothing again
    names = {r.name(p) for p in RUNNER_PROMPTS}
    assert set(r.backend.prompts) == names and all(len(v) == 1 for v in r.backend.prompts.values())
    assert sorted(n for m, n in r.backend.calls if m == "add") == sorted(names)
    assert "mlflow_errors" not in recorded and "preflight" in recorded


def test_wi_m3a_02_a_registry_that_is_off_is_not_an_error_and_each_pin_is_recorded_with_its_status():
    # Prepare records each pin (ref, sha256, status off, its code) in config_json.prompts; nothing in mlflow_errors
    r = PromptRegistry("main", "genie_one_eval", backend=FakeRegistry(fail=True))
    assert r.name(GROUNDEDNESS) == "main.genie_one_eval.groundedness"
    recorded = _prepare(r, times=2)
    assert "mlflow_errors" not in recorded
    assert recorded["prompts"][GROUNDEDNESS.id] == {"ref": GROUNDEDNESS.ref, "sha256": GROUNDEDNESS.sha256,
                                                    "registry": "off", "reason": "prompt_registry_unavailable"}
    assert recorded["preflight"]["genie_one_mcp"]["status"] != "missing"  # the run went on to its preflight


def test_wi_m3a_02_a_prompt_mismatch_is_recorded_once_and_prepare_goes_on():
    from genie_one_eval.pipeline import PROMPTS_STEP

    r = PromptRegistry("main", "genie_one_eval", backend=FakeRegistry(prompts={"main.genie_one_eval.groundedness": [
        Stored(1, "edited by hand", {**TAGS, conventions.PROMPT_SHA256_TAG: "f" * 64})]}))
    try:
        recorded = _prepare(r, times=2)
    except PromptRegistryError as exc:
        raise AssertionError(f"prepare stopped on {exc.code}") from None
    errors = recorded.get("mlflow_errors", [])
    entry = f"{PROMPTS_STEP}: prompt_mismatch"
    assert errors == [entry], f"prepare recorded prompt_mismatch {errors.count(entry)} times"
    assert recorded["preflight"]["genie_one_mcp"]["status"] != "missing"  # the run went on to its preflight


def test_wi_m3a_02_prepare_with_no_registry_records_nothing():
    recorded = _prepare(None)
    assert "mlflow_errors" not in recorded and "preflight" in recorded and "prompts" not in recorded
