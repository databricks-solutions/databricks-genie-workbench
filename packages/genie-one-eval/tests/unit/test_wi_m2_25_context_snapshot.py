"""A context snapshot per scope as an external LoggedModel (MLflow practices §6).

MLflow is a fake LoggedModel store patched onto the two module attributes versions/snapshot.py
calls, so no test reaches a tracking server. Synthetic questions and IDs only. The pipeline step
(the ``g1e.context_snapshot`` tag, ``config_json``) is the role's wiring test.
"""

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import mlflow
import pytest
from mlflow.exceptions import RestException

from genie_one_eval.contracts.question_set import Question
from genie_one_eval.versions.snapshot import (
    ContextManifest,
    context_hash,
    context_manifest,
    ensure_snapshot,
    latest_snapshot,
)

T0 = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc)
PAGE_A = "0a1b2c3d-0000-4000-8000-00000000000a"
PAGE_B = "0a1b2c3d-0000-4000-8000-00000000000b"
AGENT = "0123456789abcdef0123456789abcd01"
SCOPE = "demo-airline"


def _q(qid, sources=(), route=None):
    return Question(id=qid, question=f"Synthetic {qid}?", expected_sources=[{"kind": k, "ref": r} for k, r in sources],
                    expected_route=None if route is None else {"kind": route[0], "ref": route[1]})


QUESTIONS = [
    _q("q1", [("table_or_metric_view", "Main.Sales.Orders"), ("page", PAGE_A)], route=("agent", AGENT)),
    _q("q2", [("table_or_metric_view", "main.sales.mv_revenue"), ("snippet", "snip-1")],
       route=("table_or_metric_view", "main.sales.orders")),
]
TIMES = {"main.sales.orders": T0, "main.sales.mv_revenue": T0 + timedelta(hours=1)}


def _manifest(questions=QUESTIONS, times=TIMES):
    return context_manifest(questions, lambda fqn: times.get(fqn))


# --- AC-24: one SHA-256 over sorted (fqn, updated_at), Page IDs and agent IDs ----


def test_wi_m2_25_the_manifest_is_sorted_casefolded_and_deduplicated():
    m = _manifest()
    assert m.assets == (("main.sales.mv_revenue", "2026-10-01T13:00:00+00:00"), ("main.sales.orders", "2026-10-01T12:00:00+00:00"))
    assert m.page_ids == (PAGE_A,) and m.agent_ids == (AGENT,)  # the snippet is no asset
    assert m.as_json() == {
        "assets": [{"fqn": "main.sales.mv_revenue", "updated_at": "2026-10-01T13:00:00+00:00"},
                   {"fqn": "main.sales.orders", "updated_at": "2026-10-01T12:00:00+00:00"}],
        "page_ids": [PAGE_A], "agent_ids": [AGENT],
    }


def test_wi_m2_25_the_hash_is_sha256_of_the_sorted_manifest_and_ignores_question_order():
    m = _manifest()
    canonical = json.dumps(m.as_json(), sort_keys=True, separators=(",", ":")).encode()
    assert context_hash(m) == hashlib.sha256(canonical).hexdigest()
    assert re.fullmatch(r"[0-9a-f]{64}", context_hash(m))
    assert context_hash(_manifest(list(reversed(QUESTIONS)))) == context_hash(m)
    eastern = {k: v.astimezone(timezone(timedelta(hours=-4))) for k, v in TIMES.items()}
    assert context_hash(_manifest(times=eastern)) == context_hash(m)  # the same instants


@pytest.mark.parametrize("change", ["updated_at", "new_page", "new_agent", "new_asset", "unknown_time"])
def test_wi_m2_25_a_changed_time_or_a_new_id_changes_the_hash(change):
    questions, times = list(QUESTIONS), dict(TIMES)
    if change == "updated_at":
        times["main.sales.orders"] = T0 + timedelta(seconds=1)
    elif change == "new_page":
        questions.append(_q("q3", [("page", PAGE_B)]))
    elif change == "new_agent":
        questions.append(_q("q3", route=("agent", AGENT[:-2] + "02")))
    elif change == "new_asset":
        questions.append(_q("q3", [("table_or_metric_view", "main.sales.returns")]))
    else:
        del times["main.sales.orders"]
    assert context_hash(_manifest(questions, times)) != context_hash(_manifest())


def test_wi_m2_25_a_reader_that_raises_or_knows_nothing_gives_no_time_and_never_fails():
    def boom(fqn):
        raise PermissionError("system.information_schema.tables")

    m = context_manifest(QUESTIONS, boom)
    assert m.assets == (("main.sales.mv_revenue", None), ("main.sales.orders", None))
    assert context_manifest(QUESTIONS, lambda fqn: None) == m


# --- a fake LoggedModel store ------------------------------------------------------------------

_FILTER = re.compile(r"^name = '(?P<name>[^']+)'$")


class FakeModels:
    """``filters``: 'supported' parses the name and hash filter; 'refused' raises on any filter, as a
    server without params filtering does; 'ignored' returns every model whatever the filter.
    ``experiments``: 'filtered' keeps ``experiment_ids``; 'ignored' returns every experiment's models,
    so only the code's own experiment check keeps them out.

    As the Databricks server does (qa's R3 probe): an ``order_by`` on any field but
    ``creation_time`` or ``name`` is refused with MLflow's own ``RestException``
    INVALID_PARAMETER_VALUE, where MLflow's local stores take ``creation_timestamp``. ``order``
    says how the models come back: 'stored' (oldest first) or 'shuffled'; never newest first unless
    the code sorts them itself."""

    ORDER_BY_FIELDS = frozenset({"creation_time", "name"})  # what dev accepts (qa's probe_order_by.txt)

    def __init__(self, filters="supported", fail=(), experiments="filtered", order="stored"):
        self.filters, self.fail, self.models, self.calls, self.clock = filters, set(fail), [], [], 0
        self.experiments, self.order = experiments, order

    def _call(self, api, **kw):
        self.calls.append((api, kw))
        if api in self.fail:
            raise RuntimeError(f"{api} failed: 503 from https://workspace.example.com/api/2.0/mlflow")

    def add(self, name, params, tags=None, experiment_id="100"):
        self.clock += 1
        model = SimpleNamespace(model_id=f"m-{len(self.models) + 1}", name=name, params=dict(params),
                                tags=dict(tags or {}), experiment_id=experiment_id, creation_timestamp=self.clock)
        self.models.append(model)
        return model

    def search_logged_models(self, experiment_ids=None, filter_string=None, datasets=None, max_results=None,
                             order_by=None, output_format="pandas"):
        self._call("search_logged_models", filter_string=filter_string, order_by=order_by)
        assert output_format == "list"
        for field in order_by or []:
            if field.get("field_name") not in self.ORDER_BY_FIELDS:
                raise RestException({"error_code": "INVALID_PARAMETER_VALUE",
                                     "message": f"Invalid attribute column '{field.get('field_name')}' for order_by"})
        found = [m for m in self.models if self.experiments == "ignored" or m.experiment_id in experiment_ids]
        if filter_string is not None:
            if self.filters == "refused":
                raise RuntimeError("INVALID_PARAMETER_VALUE: unsupported filter")
            if self.filters == "supported":
                parsed = _FILTER.match(filter_string)
                assert parsed, filter_string
                found = [m for m in found if m.name == parsed["name"]]
        if self.order == "shuffled":
            found = found[1::2] + found[0::2]
        return found

    def create_external_model(self, name=None, source_run_id=None, tags=None, params=None, model_type=None, experiment_id=None):
        self._call("create_external_model", name=name)
        return self.add(name, params, tags, experiment_id)

    def created(self):
        return [c for c in self.calls if c[0] == "create_external_model"]


@pytest.fixture
def fake_models(monkeypatch):
    def install(**kw):
        f = FakeModels(**kw)
        monkeypatch.setattr(mlflow, "search_logged_models", f.search_logged_models)
        monkeypatch.setattr(mlflow, "create_external_model", f.create_external_model)
        return f

    return install


# --- AC-25: created when the hash is new, reused when it isn't ------------------


@pytest.mark.parametrize("filters", ["supported", "refused", "ignored"])
def test_wi_m2_25_a_new_hash_creates_g1e_scope_with_its_params_and_tags(fake_models, filters):
    f = fake_models(filters=filters)
    m = _manifest()
    model_id = ensure_snapshot(SCOPE, m, "run-1", "100")
    (model,) = f.models
    assert model_id == model.model_id and model.name == "g1e-demo-airline" and model.experiment_id == "100"
    assert model.params == {"context_hash": context_hash(m), "asset_count": "2", "page_count": "1", "agent_count": "1"}
    assert model.tags == {"g1e.scope": SCOPE, "g1e.first_run_id": "run-1"}


@pytest.mark.parametrize("filters", ["supported", "refused", "ignored"])
def test_wi_m2_25_the_same_hash_reuses_the_model_and_a_changed_one_makes_another(fake_models, filters):
    f = fake_models(filters=filters)
    first = ensure_snapshot(SCOPE, _manifest(), "run-1", "100")
    assert ensure_snapshot(SCOPE, _manifest(list(reversed(QUESTIONS))), "run-2", "100") == first
    assert len(f.created()) == 1 and f.models[0].tags["g1e.first_run_id"] == "run-1"

    moved = dict(TIMES, **{"main.sales.orders": T0 + timedelta(days=1)})
    second = ensure_snapshot(SCOPE, _manifest(times=moved), "run-3", "100")
    assert second != first and len(f.created()) == 2
    assert f.models[1].tags["g1e.first_run_id"] == "run-3"
    assert f.models[1].params["context_hash"] == context_hash(_manifest(times=moved))
    assert ensure_snapshot(SCOPE, _manifest(times=moved), "run-4", "100") == second


@pytest.mark.parametrize("filters", ["supported", "refused", "ignored"])
def test_wi_m2_25_a_near_miss_model_is_never_reused(fake_models, filters):
    f = fake_models(filters=filters)
    digest = context_hash(_manifest())
    f.add("g1e-demo-airline-2", {"context_hash": digest})  # another scope's name, the same hash
    f.add("g1e-demo-airline", {"context_hash": digest[:-1] + ("0" if digest[-1] != "0" else "1")})  # one hex off
    f.add("g1e-demo-airline", {"context_hash": digest}, experiment_id="999")  # another experiment
    model_id = ensure_snapshot(SCOPE, _manifest(), "run-1", "100")
    assert model_id == f.models[-1].model_id and len(f.created()) == 1


@pytest.mark.parametrize("near_miss", ["another_scope", "another_experiment"])
def test_wi_m2_25_a_latest_near_miss_under_an_ignored_filter_is_never_reused(fake_models, near_miss):
    # The server ignores both the name filter and experiment_ids, and the near miss is the newest
    # model it returns: only the code's own name and experiment checks keep it out.
    f = fake_models(filters="ignored", experiments="ignored")
    digest = context_hash(_manifest())
    own = f.add("g1e-demo-airline", {"context_hash": "0" * 64})  # the scope's own, an older context
    if near_miss == "another_scope":
        f.add("g1e-demo-airline-2", {"context_hash": digest})
    else:
        f.add("g1e-demo-airline", {"context_hash": digest}, experiment_id="999")
    model_id = ensure_snapshot(SCOPE, _manifest(), "run-1", "100")
    assert len(f.created()) == 1 and model_id == f.models[-1].model_id and model_id != own.model_id
    assert (f.models[-1].name, f.models[-1].experiment_id) == ("g1e-demo-airline", "100")


@pytest.mark.parametrize("filters", ["supported", "refused", "ignored"])
def test_wi_m2_25_two_snapshots_with_one_hash_reuse_the_latest(fake_models, filters):
    # Two prepares racing on one scope can both create; the latest is the scope's snapshot.
    f = fake_models(filters=filters)
    digest = context_hash(_manifest())
    f.add("g1e-demo-airline", {"context_hash": digest})
    latest = f.add("g1e-demo-airline", {"context_hash": digest})
    assert ensure_snapshot(SCOPE, _manifest(), "run-3", "100") == latest.model_id and f.created() == []


@pytest.mark.parametrize("filters", ["supported", "refused", "ignored"])
def test_wi_m2_25_only_the_latest_snapshot_is_reused_so_a_return_to_old_context_makes_a_new_model(fake_models, filters):
    # AC-WI-M2-25.2 and MLflow practices §6: compared with the scope's latest snapshot, not any
    # earlier one. A -> B -> A gives three models, so a changed hash always marks a change.
    f = fake_models(filters=filters)
    moved = dict(TIMES, **{"main.sales.orders": T0 + timedelta(days=1)})
    a1 = ensure_snapshot(SCOPE, _manifest(), "run-1", "100")
    b = ensure_snapshot(SCOPE, _manifest(times=moved), "run-2", "100")
    a2 = ensure_snapshot(SCOPE, _manifest(), "run-3", "100")
    assert len({a1, b, a2}) == 3 and len(f.created()) == 3
    assert f.models[2].tags["g1e.first_run_id"] == "run-3"
    assert ensure_snapshot(SCOPE, _manifest(), "run-4", "100") == a2


# --- AC-27: no params filter -> list and compare; MLflow down -> it raises ------


@pytest.mark.parametrize("field", ["creation_timestamp", "creation_timestamp_ms", "last_updated_timestamp"])
def test_wi_m2_25_the_fake_server_refuses_what_databricks_refuses(fake_models, field):
    """The control for the tests below: the fake refuses dev's refused order_by fields as dev does."""
    fake_models()
    with pytest.raises(RestException) as e:
        mlflow.search_logged_models(experiment_ids=["100"], order_by=[{"field_name": field, "ascending": False}],
                                    output_format="list")
    assert e.value.error_code == "INVALID_PARAMETER_VALUE"


@pytest.mark.parametrize("filters", ["supported", "refused", "ignored"])
def test_wi_m2_25_the_lookup_sends_no_order_by_and_finds_the_scopes_model(fake_models, filters):
    """qa's R3 (2026-11-04-qa-ai-engineer-f054-snapshot-order-by.md): Databricks refused the
    `creation_timestamp` order_by on both the named search and the fallback. Neither sends one now,
    and the scope's model is found with and without the name filter."""
    f = fake_models(filters=filters)
    f.add("g1e-other-scope", {"context_hash": "x"})
    mine = f.add("g1e-demo-airline", {"context_hash": context_hash(_manifest())})
    try:
        found = latest_snapshot(SCOPE, "100")
        model_id = ensure_snapshot(SCOPE, _manifest(), "run-2", "100")
    except Exception as exc:  # noqa: BLE001 -- the dev failure: a refusal out of the lookup is a failed check
        raise AssertionError(f"the lookup was refused: {type(exc).__name__} {getattr(exc, 'error_code', '')}") from None
    assert found is mine
    assert model_id == mine.model_id and f.created() == []
    searches = [kw for name, kw in f.calls if name == "search_logged_models"]
    assert searches and all(kw["order_by"] is None for kw in searches)
    want = ["name = 'g1e-demo-airline'", None] if filters == "refused" else ["name = 'g1e-demo-airline'"]
    assert [kw["filter_string"] for kw in searches] == want * 2  # latest_snapshot, then ensure_snapshot


@pytest.mark.parametrize("order", ["stored", "shuffled"])
@pytest.mark.parametrize("filters", ["supported", "refused"])
def test_wi_m2_25_the_latest_is_chosen_in_code_whatever_order_the_server_gives(fake_models, order, filters):
    f = fake_models(filters=filters, order=order)
    digest = context_hash(_manifest())
    for k in range(4):
        f.add("g1e-demo-airline", {"context_hash": f"old-{k}"})
    newest = f.add("g1e-demo-airline", {"context_hash": digest})
    f.add("g1e-other-scope", {"context_hash": digest})  # newer, but another scope's
    assert latest_snapshot(SCOPE, "100") is newest
    assert ensure_snapshot(SCOPE, _manifest(), "run-9", "100") == newest.model_id and f.created() == []


class PagedServer:
    """The server behind MLflow's own fluent loop: ``MlflowClient.search_logged_models``
    answers one page at a time with a next-page token, refuses dev's refused order_by fields, and
    honours ``max_results`` as a cap on the page, as a server does. ``mlflow.search_logged_models``
    itself is never replaced, so its page_token loop is the one under test."""

    def __init__(self, pages, filters="supported"):
        self.pages, self.filters, self.calls = pages, filters, []

    def search_logged_models(self, client, experiment_ids, filter_string=None, datasets=None, max_results=None,
                             order_by=None, page_token=None):
        from mlflow.store.entities.paged_list import PagedList

        self.calls.append({"filter_string": filter_string, "max_results": max_results, "order_by": order_by,
                           "page_token": page_token})
        for field in order_by or []:
            if field.get("field_name") not in FakeModels.ORDER_BY_FIELDS:
                raise RestException({"error_code": "INVALID_PARAMETER_VALUE", "message": "Invalid attribute column"})
        if filter_string is not None and self.filters == "refused":
            raise RuntimeError("INVALID_PARAMETER_VALUE: unsupported filter")
        index = int(page_token or 0)
        items = [m for m in self.pages[index] if m.experiment_id in experiment_ids]
        if filter_string is not None:
            items = [m for m in items if m.name == _FILTER.match(filter_string)["name"]]
        if max_results is not None:
            items = items[:max_results]
        return PagedList(items, str(index + 1) if index + 1 < len(self.pages) else None)


def _model(model_id, name, stamp, digest="old"):
    return SimpleNamespace(model_id=model_id, name=name, params={"context_hash": digest}, tags={},
                           experiment_id="100", creation_timestamp=stamp)


@pytest.mark.parametrize("filters", ["supported", "refused"])
def test_wi_m2_25_the_real_pagination_loop_finds_the_newest_on_a_later_page(monkeypatch, tmp_path, filters):
    """Review r1 P2: through MLflow 3.11.1's own fluent loop, three pages, the newest model on the
    last; every page is read with no cap and no order_by, and the newest is the one reused."""
    from mlflow.tracking.client import MlflowClient

    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'unused.db'}")
    digest = context_hash(_manifest())
    newest = _model("m-new", "g1e-demo-airline", 900, digest)
    server = PagedServer([
        [_model(f"m-a{k}", "g1e-demo-airline", 100 + k) for k in range(3)] + [_model("m-x", "g1e-other-scope", 950)],
        [_model(f"m-b{k}", "g1e-demo-airline", 200 + k) for k in range(3)],
        [_model("m-c0", "g1e-demo-airline", 300), newest],
    ], filters=filters)
    monkeypatch.setattr(MlflowClient, "search_logged_models",
                        lambda client, *a, **kw: server.search_logged_models(client, *a, **kw))
    monkeypatch.setattr(mlflow, "create_external_model",
                        lambda **kw: pytest.fail("the newest snapshot has this hash: nothing is created"))
    assert latest_snapshot(SCOPE, "100") is newest
    assert ensure_snapshot(SCOPE, _manifest(), "run-9", "100") == "m-new"
    final = [c for c in server.calls if c["filter_string"] is None] if filters == "refused" else server.calls
    assert [c["page_token"] for c in final] == [None, "1", "2"] * 2  # every page, for both lookups
    assert all(c["max_results"] is None and c["order_by"] is None for c in server.calls)


@pytest.mark.parametrize("change", ["tie", "none", "text", "bool"])
def test_wi_m2_25_an_unclear_latest_makes_a_new_snapshot(fake_models, change):
    """A newest model that isn't shown (two share the newest time, or a time that isn't an
    integer) is never guessed: a new snapshot is made, never a stale one reused."""
    f = fake_models()
    digest = context_hash(_manifest())
    a = f.add("g1e-demo-airline", {"context_hash": digest})
    b = f.add("g1e-demo-airline", {"context_hash": "other"})
    b.creation_timestamp = {"tie": a.creation_timestamp, "none": None, "text": "2", "bool": True}[change]
    assert latest_snapshot(SCOPE, "100") is None
    model_id = ensure_snapshot(SCOPE, _manifest(), "run-3", "100")
    assert len(f.created()) == 1 and model_id == f.models[-1].model_id


def test_wi_m2_25_a_refused_filter_lists_the_scopes_models_and_compares_in_code(fake_models):
    f = fake_models(filters="refused")
    existing = f.add("g1e-demo-airline", {"context_hash": context_hash(_manifest())})
    assert ensure_snapshot(SCOPE, _manifest(), "run-2", "100") == existing.model_id
    searches = [kw["filter_string"] for name, kw in f.calls if name == "search_logged_models"]
    # The lookup never filters on params.context_hash: by name, then, refused, every model listed.
    assert searches == ["name = 'g1e-demo-airline'", None] and f.created() == []


@pytest.mark.parametrize("fail", [{"search_logged_models"}, {"create_external_model"}])
def test_wi_m2_25_an_mlflow_failure_raises_for_the_caller_to_record(fake_models, fail):
    f = fake_models(fail=fail)
    with pytest.raises(RuntimeError, match="failed: 503"):
        ensure_snapshot(SCOPE, _manifest(), "run-1", "100")
    assert f.models == []


def test_wi_m2_25_a_bad_scope_is_refused_before_any_mlflow_call(fake_models):
    f = fake_models()
    with pytest.raises(ValueError, match="^scope: "):
        ensure_snapshot("x' OR name != '", _manifest(), "run-1", "100")
    assert f.calls == []
