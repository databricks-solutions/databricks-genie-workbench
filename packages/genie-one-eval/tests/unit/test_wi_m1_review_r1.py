"""Review round 1 on slice-001/ai-engineer: one or more tests per finding, each failing on 2bf49ae.

Findings: 1 reference SQL validation,
2 schema guard, 3 raw volume paths, 4 hash normalization parity, 5 forced token refresh,
6 per-identity concurrency ceiling, 7 prepare re-run snapshot, 8 setup failures recorded,
9 evidence across polls.
"""

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
import yaml

from genie_one_eval import RunConfig, run_eval
from genie_one_eval.jobs.params import JobParamsError, parse_job_params
from genie_one_eval.pipeline import build_services, run_phase
from genie_one_eval.scorers.exact import ReferenceResult, is_read_only, row_match
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import RUNS
from genie_one_eval.store.fake import FakeColumn, FakeFiles, FakeSqlEngine, FakeTable
from genie_one_eval.store.guard import OutsideSchemaError, SchemaGuard
from genie_one_eval.store.sql import SqlError, SqlResult
from genie_one_eval.targets.fake import FakeGenieOneTarget, ReplayTransport
from genie_one_eval.targets.genie_one_mcp import GenieOneMcpTarget, HttpResponse, sdk_token_provider

from .fake_workspace import FakeWorkspaceClient
from .helpers import load_fixture
from .test_wi_m1_05_genie_one_mcp import Synthetic, Wrapping, _ask, _json, _target

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
QS = "/Volumes/main/genie_one_eval/question_sets/demo.yaml"
OURS = "`main`.`genie_one_eval`"


class Recorder:
    """An executor that accepts anything and records it: whatever the guard lets through shows here."""

    def __init__(self):
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append(sql)
        return SqlResult()


# --- 1. reference SQL validation (wi_m1_06) -------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT '--' AS a; SELECT 1",  # a line-comment marker inside a literal
        "SELECT \"--\" AS a;\nSELECT 2",
        "SELECT '/*' AS a; SELECT 2; SELECT '*/'",  # a block-comment marker inside a literal
        "SELECT r'\\' AS a; SELECT 2",  # a raw literal ending in a backslash
        "SELECT 'it\\'s' AS a; SELECT 2",
        "SELECT 1 /* unterminated",
        "SELECT 'unterminated",
        "SELECT `unterminated",
        "SELECT 1; SELECT 2",
        "-- only a comment",
        "WITH x AS (SELECT 1) SELECT * FROM x; UPDATE t SET a = 1",
    ],
)
def test_wi_m1_06_reference_sql_must_be_exactly_one_complete_read_only_statement(sql):
    assert not is_read_only(sql), sql


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1;",
        "SELECT 1; -- trailing note; with a semicolon",
        "SELECT 'a;b', \"c;d\", `e;f` FROM t",
        "SELECT 1 /* outer /* nested */ still a comment; */ FROM t",
        "SELECT 1 -- it's a note\nFROM t",
        "SELECT replace(name, 'x', 'y') FROM main.finance.revenue",
        "(SELECT 1) UNION ALL (SELECT 2)",
    ],
)
def test_wi_m1_06_complete_read_only_statements_still_pass(sql):
    assert is_read_only(sql), sql


# --- 2. schema guard, on its own (wi_m1_08) ------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        f"CREATE SCHEMA IF NOT EXISTS {OURS}; CREATE TABLE main.finance.x (a INT)",
        f"DESCRIBE TABLE {OURS}.`runs`; SELECT 1",
        f"ALTER TABLE {OURS}.`runs` SET TBLPROPERTIES ('k' = 'v') -- ADD COLUMNS",
        f"ALTER TABLE {OURS}.`runs` ADD COLUMNS (`x` STRING); ALTER TABLE main.finance.revenue ADD COLUMNS (y STRING)",
        f"ALTER TABLE {OURS}.`runs` ADD COLUMNS (`x` STRING) /* fine */ RENAME TO `y`",
        f"CREATE TABLE IF NOT EXISTS {OURS}.`x` (`a` STRING) USING DELTA LOCATION 's3://elsewhere/x'",
        f"CREATE TABLE IF NOT EXISTS {OURS}.`x` AS SELECT * FROM main.finance.revenue",
        f"CREATE VOLUME IF NOT EXISTS {OURS}.`raw` COMMENT 'x'; CREATE VOLUME IF NOT EXISTS main.finance.v",
        f"MERGE INTO {OURS}.`runs` AS t USING (SELECT * FROM VALUES (1) AS v(`a`)) AS s ON t.`a` = s.`a` "
        "WHEN MATCHED THEN DELETE",
        f"MERGE INTO {OURS}.`runs` AS t USING (SELECT * FROM main.finance.revenue) AS s ON t.`a` = s.`a` "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        f"MERGE INTO {OURS}.`runs` AS t USING (SELECT * FROM VALUES (1) AS v(`a`)) AS s ON t.`a` = s.`a` "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *; SELECT 1",
        f"UPDATE {OURS}.`runs` SET `status` = (SELECT max(a) FROM main.finance.revenue) WHERE `run_id` = :run_id",
        f"UPDATE {OURS}.`runs` SET `status` = :status",
        "UPDATE main.finance.revenue SET a = 1 WHERE b = 2",
        f"INSERT INTO {OURS}.`runs` SELECT * FROM main.finance.revenue",
        "SELECT 1; SELECT 2",
        "SELECT '--'; SELECT 2",
    ],
)
def test_wi_m1_08_schema_guard_checks_the_whole_statement(sql):
    rec = Recorder()
    with pytest.raises(OutsideSchemaError):
        SchemaGuard(rec, "main", "genie_one_eval").execute(sql)
    assert rec.statements == []


def test_wi_m1_08_schema_guard_passes_every_statement_the_engine_emits():
    # Record a whole run's statements on the fake, then replay each through a guard over a recorder.
    w = FakeWorkspaceClient()
    w.fake_files.files[QS] = yaml.safe_dump(
        {"schema_version": 1, "scope": "demo", "kind": "target",
         "questions": [{"id": "q13", "question": load_fixture("q13")["question"], "reference_sql": "SELECT 1"}]}
    ).encode()
    w.engine.register_query("SELECT 1", SqlResult([{"name": "x", "type_text": "INT"}], [["1"]]))
    run_eval(_cfg(), workspace_client=w, target=FakeGenieOneTarget({load_fixture("q13")["question"]: load_fixture("q13")}), run_id=RUN)
    emitted = [sql for sql, _ in w.engine.statements]
    assert len(emitted) > 20
    rec = Recorder()
    guard = SchemaGuard(rec, "main", "genie_one_eval")
    for sql in emitted:
        guard.execute(sql)
    assert rec.statements == emitted


# --- 3. raw volume paths (wi_m1_07, wi_m1_08) -----------------------------------------


@pytest.mark.parametrize(
    "run_id, question_id, repeat",
    [
        ("../../other_schema/raw", "q13", 1),
        ("..", "q13", 1),
        (RUN, "../x", 1),
        (RUN, "a/b", 1),
        (RUN, "q13", 0),
        (RUN, "q13", "1/../../x"),
        ("", "q13", 1),
    ],
)
def test_wi_m1_07_raw_writes_cannot_leave_the_raw_volume(run_id, question_id, repeat):
    files = FakeFiles()
    store = Store(FakeSqlEngine(), "main", "genie_one_eval", files=files)
    with pytest.raises(ValueError):
        store.write_raw(run_id, question_id, repeat, {"status": "completed"})
    assert files.writes == []


def test_wi_m1_07_volume_paths_are_checked_after_normalization():
    store = Store(FakeSqlEngine(), "main", "genie_one_eval", files=FakeFiles())
    assert store.volume_path("raw", RUN, "q13", "1.json") == f"/Volumes/main/genie_one_eval/raw/{RUN}/q13/1.json"
    for parts in [("..", "x"), ("a", "..", "..", "y"), ("a/../../y",), (".",)]:
        with pytest.raises(ValueError):
            store.volume_path("raw", *parts)


@pytest.mark.parametrize("run_id", ["../../x", "run-1", "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b/..", ""])
def test_wi_m1_08_job_params_and_the_api_reject_a_run_id_that_is_not_a_uuid(run_id):
    params = {"run_id": run_id, "catalog": "main", "question_set_ref": QS, "warehouse_id": "wh"}
    with pytest.raises(JobParamsError):
        parse_job_params(params)
    w = FakeWorkspaceClient()
    with pytest.raises(ValueError, match="run_id"):
        run_eval(_cfg(), workspace_client=w, target=FakeGenieOneTarget({}), run_id=run_id or "x")
    assert w.engine.statements == [] and w.fake_files.writes == []


@pytest.mark.parametrize(
    "ref",
    [
        "/Volumes/main/genie_one_eval/question_sets/../../finance/x.yaml",
        "/Volumes/main/finance/question_sets/x.yaml",
        "/Volumes/main/genie_one_eval/raw/x.yaml",
        "/Volumes/main/genie_one_eval/question_sets/sub/x.yaml",
        "/Volumes/main/genie_one_eval/question_sets/x.json",
    ],
)
def test_wi_m1_08_question_set_ref_must_be_a_file_in_the_question_sets_volume(ref):
    with pytest.raises(ValueError, match="question_set_ref"):
        RunConfig(question_set_ref=ref, catalog="main", warehouse_id="wh")
    with pytest.raises(JobParamsError, match="question_set_ref"):
        parse_job_params({"run_id": RUN, "catalog": "main", "question_set_ref": ref, "warehouse_id": "wh"})


# --- 4. normalization parity at 200/201 rows (wi_m1_06) ----------------------------------


def reference_spec(columns, rows):
    from genie_one_eval.contracts.rows import reference_spec as spec  # added by this fix

    return spec(columns, rows)


def _q01_with_rows(rows, columns):
    fixture = load_fixture("q01")
    for ex in fixture["exchanges"]:
        if (ex.get("params") or {}).get("name") == "genie_get_query_result":
            ex["response"]["result"]["structuredContent"].update(columns=columns, rows=rows, total_row_count=len(rows))
    return fixture


@pytest.mark.parametrize("n", [200, 201, 450])
def test_wi_m1_06_rounding_to_the_reference_scale_gives_the_same_verdict_at_any_size(n):
    columns = [{"name": "k", "type_text": "INT"}, {"name": "v", "type_text": "DOUBLE"}]
    genie = [[str(i), f"{i}.2345"] for i in range(n)]  # more precision than the reference
    reference = ReferenceResult(columns=columns, rows=[[str(i), f"{i}.23"] for i in reversed(range(n))])
    spec = reference_spec(reference.columns, reference.rows)
    fixture = _q01_with_rows(genie, columns)
    obs = _ask(_target(ReplayTransport(fixture)), fixture["question"], qid="q01", spec=spec)
    q = Question(id="q01", question="x", reference_sql="SELECT 1")
    s = row_match(obs, q, reference)
    assert s.outcome == "pass", s.evidence
    assert s.evidence.get("compared") == ("rows" if n <= 200 else "hash")


def test_wi_m1_06_a_real_difference_still_fails_on_the_hash_path():
    columns = [{"name": "v", "type_text": "DOUBLE"}]
    reference = ReferenceResult(columns=columns, rows=[[f"{i}.23"] for i in range(201)])
    genie = [[f"{i}.2345"] for i in range(201)]
    genie[150] = ["150.29"]
    fixture = _q01_with_rows(genie, columns)
    obs = _ask(_target(ReplayTransport(fixture)), fixture["question"], qid="q01", spec=reference_spec(columns, reference.rows))
    s = row_match(obs, Question(id="q01", question="x", reference_sql="SELECT 1"), reference)
    assert s.outcome == "fail" and s.reason == "rows_differ"


def test_wi_m1_08_ask_on_the_group_path_hands_no_reference_shape_to_the_target():
    """The asking run gets question texts and repeats, never a reference's shape. Grade re-hashes a large result
    from the raw answer, so the ask sends no spec."""
    seen = {}

    class Recording(FakeGenieOneTarget):
        def ask(self, question, **kw):
            seen[(kw["question_id"], kw["repeat"])] = kw.get("spec")
            return super().ask(question, **kw)

    w = FakeWorkspaceClient()
    q13 = load_fixture("q13")
    w.fake_files.files[QS] = yaml.safe_dump(
        {"schema_version": 1, "scope": "demo", "kind": "target",
         "questions": [{"id": "q13", "question": q13["question"], "reference_sql": "SELECT 1.25 AS x"}]}
    ).encode()
    w.engine.register_query("SELECT 1.25 AS x", SqlResult([{"name": "x", "type_text": "DOUBLE"}], [["1.25"]]))
    run_eval(_cfg(), workspace_client=w, target=Recording({q13["question"]: q13}), run_id=RUN)
    assert seen == {("q13", 1): None, ("q13", 2): None}


class _ByQuestion:
    """Asks q01 through the MCP target under test and anything else through the fixture fake."""

    def __init__(self, mcp, fake):
        self.mcp, self.fake = mcp, fake

    def ask(self, question, **kw):
        return (self.mcp if kw["question_id"] == "q01" else self.fake).ask(question, **kw)

    def fetch_result(self, **kw):
        return (self.mcp if kw["question_id"] == "q01" else self.fake).fetch_result(**kw)

    def history_api(self):  # one identity asks both ways, so one history: the fake's (empty)
        return self.fake.history_api()

    def probe(self, **kw):  # the asking group's probe: the fake's, as every ask goes through it
        return self.fake.probe(**kw)


def _refetch_failing_with(response=None, http_status=200, times=1):
    """Exchanges grade's re-fetch of q01's result gets: a tool error, or an HTTP status."""
    ex = {"method": "tools/call", "params": {"name": "genie_get_query_result", "arguments": {}},
          "http_status": http_status, "response": response}
    return [ex] * times


def _reference_recovers_after_ask(n, genie_value, *, refetch=None, with_q13=False):
    """Prepare and ask with q01's reference SQL failing, then grade with it working again.

    ``refetch`` replaces the recorded result for grade's re-fetch of the large result.
    Returns the services, the q01 transport and how many requests the ask made."""
    columns = [{"name": "k", "type_text": "INT"}, {"name": "v", "type_text": "DOUBLE"}]
    fixture = _q01_with_rows([[str(i), genie_value(i)] for i in range(n)], columns)
    # The session and the result once more, for grade's re-fetch.
    session = [ex for ex in fixture["exchanges"] if ex["method"] != "tools/call"]
    recorded = [ex for ex in fixture["exchanges"] if ex["method"] == "tools/call" and ex["params"]["name"] == "genie_get_query_result"]
    fixture["exchanges"] += session + (recorded if refetch is None else refetch)
    transport = ReplayTransport(fixture)
    questions = [{"id": "q01", "question": fixture["question"], "reference_sql": "SELECT k, v FROM ref"}]
    q13 = load_fixture("q13")
    if with_q13:
        questions.append({"id": "q13", "question": q13["question"]})
    w = FakeWorkspaceClient()
    w.fake_files.files[QS] = yaml.safe_dump(
        {"schema_version": 1, "scope": "demo", "kind": "target", "questions": questions}
    ).encode()
    cfg = _cfg(repeats=1)
    target = _ByQuestion(_target(transport), FakeGenieOneTarget({q13["question"]: q13}))
    s = build_services(w.engine, w.fake_files, cfg, target)
    w.engine.register_query("SELECT k, v FROM ref", SqlError("warehouse is starting"))
    s.store.ensure_tables()
    s.store.create_run(run_id=RUN, question_set_ref=QS, triggered_by="router", eval_identity="app", repeats=1)
    run_phase("prepare", RUN, cfg, s)
    run_phase("ask", RUN, cfg, s)
    asked = len(transport.requests)
    w.engine.register_query("SELECT k, v FROM ref", SqlResult(columns, [[str(i), f"{i}.23"] for i in range(n)]))
    run_phase("grade", RUN, cfg, s)
    return s, cfg, transport, asked


def _q01_rows_match(s):
    [score] = [r for r in s.store.scores(RUN) if r["check_id"] == "rows_match" and r["repeat"] == 1 and r["question_id"] == "q01"]
    return score


def _refetches(transport, asked):
    return [r for r in transport.requests[asked:] if (r["body"].get("params") or {}).get("name") == "genie_get_query_result"]


def _verdict_when_the_reference_fails_during_ask(n, genie_value):
    """rows_match for one repeat whose reference SQL fails during ask and works again by grade."""
    s, _, transport, asked = _reference_recovers_after_ask(n, genie_value)
    score = _q01_rows_match(s)
    return score["outcome"], score["reason"], len(_refetches(transport, asked))


@pytest.mark.parametrize(
    "genie_value, verdict",
    [
        (lambda i: f"{i}.2345", ("pass", None)),  # equal once rounded to the reference's scale (§6.3 step 2)
        (lambda i: f"{i}.29", ("fail", "rows_differ")),  # a real difference at the reference's scale
    ],
    ids=["below_scale", "differs"],
)
def test_wi_m1_06_reference_recovers_after_ask_preserves_normalization(genie_value, verdict):
    # The ask hashed without the reference's spec; grade rounds a full result to the reference's
    # scale, and fetches a large one again to hash it the same way: one verdict at 200 and 201 rows.
    assert _verdict_when_the_reference_fails_during_ask(200, genie_value) == (*verdict, 0)
    assert _verdict_when_the_reference_fails_during_ask(201, genie_value) == (*verdict, 1)


EXPIRED = {"jsonrpc": "2.0", "result": {"isError": True, "content": [{"type": "text", "text": "result expired"}]}}


def test_wi_m1_06_a_failed_refetch_saves_an_error_observation_with_its_evidence():
    s, _, _, _ = _reference_recovers_after_ask(201, lambda i: f"{i}.2345", refetch=_refetch_failing_with(EXPIRED))
    [obs] = s.store.observations(RUN)  # saved by grade, not just scored
    assert obs.status == "error"
    assert (obs.error.code, obs.error.message, obs.error.retryable) == ("tool_error", "result expired", False)
    assert obs.final_answer and obs.deep_link and obs.citations and obs.query_items
    assert [r.row_count for r in obs.result] == [201]  # the result collected during the ask stays
    score = _q01_rows_match(s)
    assert (score["outcome"], score["reason"]) == ("not_evaluable", "repeat_error")


def test_wi_m1_06_a_refetch_tool_error_at_grade_fails_the_run_at_publish():
    s, cfg, _, _ = _reference_recovers_after_ask(201, lambda i: f"{i}.2345", refetch=_refetch_failing_with(EXPIRED))
    run_phase("publish", RUN, cfg, s)
    run = s.store.get_run(RUN)
    assert run["status"] == "failed" and "all 1 repeats errored" in run["error"]


def test_wi_m1_06_a_refetch_that_exhausts_its_retries_makes_the_run_partial():
    s, cfg, transport, asked = _reference_recovers_after_ask(
        201, lambda i: f"{i}.2345", refetch=_refetch_failing_with(http_status=503, times=6), with_q13=True
    )
    assert len(_refetches(transport, asked)) == 6  # the first try and 5 back-offs (serving contract)
    by_id = {o.question_id: o for o in s.store.observations(RUN)}
    assert by_id["q01"].status == "error" and by_id["q01"].error.code == "http_503" and by_id["q01"].error.retryable
    assert by_id["q13"].status == "completed"
    assert _q01_rows_match(s)["reason"] == "repeat_error"
    run_phase("publish", RUN, cfg, s)
    assert s.store.get_run(RUN)["status"] == "partial"


# --- 5. forced token refresh in the SDK-backed provider (wi_m1_05) -----------------------


@pytest.fixture
def sdk_config(monkeypatch, tmp_path):
    import os

    from databricks.sdk.config import Config
    from databricks.sdk.credentials_provider import CredentialsStrategy

    for key in list(os.environ):
        if key.startswith("DATABRICKS_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", str(tmp_path / "none.cfg"))

    def offline(host):  # Config would fetch the host's discovery document; tests stay offline
        raise ConnectionError("offline test")

    monkeypatch.setattr("databricks.sdk.config.get_host_metadata", offline)

    class Issuing(CredentialsStrategy):
        """Like OAuth: each header factory caches its token until it's rebuilt."""

        issued = 0

        def auth_type(self):
            return "test-oauth"

        def __call__(self, cfg):
            Issuing.issued += 1
            token = f"tok-{Issuing.issued}"
            return lambda: {"Authorization": f"Bearer {token}"}

    Issuing.issued = 0
    return Config(host="https://workspace.example.com", credentials_strategy=Issuing())


def test_wi_m1_05_sdk_provider_honours_a_forced_refresh(sdk_config):
    provider = sdk_token_provider(SimpleNamespace(config=sdk_config))
    assert provider(False) == "tok-1"
    assert provider(False) == "tok-1"  # cached
    assert provider(True) == "tok-2"  # a 401 drops the cached token
    assert provider(False) == "tok-2"


def test_wi_m1_05_a_401_is_retried_with_a_fresh_sdk_token(sdk_config):
    def hook(msg, attempt, headers):
        if (msg.get("params") or {}).get("name") == "genie_ask" and headers["Authorization"] == "Bearer tok-1":
            return HttpResponse(401, {}, "expired")

    t = Wrapping(ReplayTransport(load_fixture("q13")), hook)
    target = GenieOneMcpTarget(
        host="https://workspace.example.com", workspace_id="1234567890123456",
        token_provider=sdk_token_provider(SimpleNamespace(config=sdk_config)), transport=t, sleep=lambda s: None,
    )
    obs = _ask(target)
    assert obs.status == "completed"
    asks = [r["headers"]["Authorization"] for r in t.requests if (r["body"].get("params") or {}).get("name") == "genie_ask"]
    assert asks == ["Bearer tok-1", "Bearer tok-2"]


# --- 6. at most 4 asks in flight per identity, however the target is built (wi_m1_05) -----


def test_wi_m1_05_four_is_a_ceiling_per_identity_across_targets():
    transport = Synthetic(polls_to_finish=2, delay=0.01)
    a = _target(transport, concurrency=8)
    b = _target(transport, concurrency=8)
    assert a.concurrency == b.concurrency == 4
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(lambda i: (a if i % 2 else b).ask(
            f"q{i}", identity="identity-cap", run_id=RUN, question_id=f"q{i}", repeat=1), range(16)))
    assert transport.max_active == 4


def test_wi_m1_05_the_ceiling_is_per_identity_not_global():
    transport = Synthetic(polls_to_finish=2, delay=0.02)
    t = _target(transport, concurrency=4)
    u = _target(transport, concurrency=4)
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(lambda i: (t if i % 2 else u).ask(
            f"q{i}", identity=f"identity-{i % 2}", run_id=RUN, question_id=f"q{i}", repeat=1), range(16)))
    assert 4 < transport.max_active <= 8


def test_wi_m1_05_every_construction_path_caps_concurrency():
    w = FakeWorkspaceClient()
    assert GenieOneMcpTarget.from_workspace_client(w, concurrency=12).concurrency == 4
    assert RunConfig(question_set_ref=QS, catalog="main", concurrency=12).effective_concurrency == 4
    _, config = parse_job_params({"run_id": RUN, "catalog": "main", "question_set_ref": QS, "warehouse_id": "wh", "concurrency": "9"})
    assert config.effective_concurrency == 4
    with pytest.raises(ValueError):
        _target(Synthetic(), concurrency=0)


# --- 7. a prepare re-run keeps the run's snapshot (wi_m1_08) -------------------------------


def _cfg(**kw):
    from ._run_config import run_config

    return run_config(question_set_ref=QS, catalog="main", warehouse_id="wh-1", **kw)


def _qs(question_text):
    return yaml.safe_dump(
        {"schema_version": 1, "scope": "demo", "kind": "target", "questions": [{"id": "q13", "question": question_text}]}
    ).encode()


def test_wi_m1_08_prepare_rerun_refuses_a_changed_question_set_and_keeps_the_snapshot():
    from genie_one_eval.pipeline import QuestionSetChangedError  # added by this fix

    q13 = load_fixture("q13")
    w = FakeWorkspaceClient()
    w.fake_files.files[QS] = _qs(q13["question"])
    s = build_services(w.engine, w.fake_files, _cfg(), FakeGenieOneTarget({q13["question"]: q13}))
    s.store.ensure_tables()
    s.store.create_run(run_id=RUN, question_set_ref=QS, triggered_by="admin", eval_identity="app", repeats=2)
    run_phase("prepare", RUN, _cfg(), s)
    run_phase("ask", RUN, _cfg(), s)
    version = s.store.get_run(RUN)["question_set_version"]

    run_phase("prepare", RUN, _cfg(), s)  # unchanged file: a no-op
    assert s.store.get_run(RUN)["question_set_version"] == version

    w.fake_files.files[QS] = _qs("A different question entirely?")
    with pytest.raises(QuestionSetChangedError):
        run_phase("prepare", RUN, _cfg(), s)
    run = s.store.get_run(RUN)
    assert run["status"] == "failed" and run["error"] == "prepare: QuestionSetChangedError"
    assert run["question_set_version"] == version
    (row,) = s.store.questions(RUN)
    assert row["question"] == q13["question"]  # the snapshot the observations answer


def test_wi_m1_08_run_eval_reused_id_preserves_snapshot():
    from genie_one_eval.pipeline import QuestionSetChangedError

    q13 = load_fixture("q13")
    asked = []

    class Counting(FakeGenieOneTarget):
        def ask(self, question, **kw):
            asked.append((kw["question_id"], kw["repeat"]))
            return super().ask(question, **kw)

    target = Counting({q13["question"]: q13})
    w = FakeWorkspaceClient()
    w.fake_files.files[QS] = _qs(q13["question"])
    run_eval(_cfg(), workspace_client=w, target=target, run_id=RUN, triggered_by="first")
    store = Store(w.engine, "main", "genie_one_eval")
    first = store.get_run(RUN)
    assert first["status"] == "succeeded" and first["question_set_version"]
    assert sorted(asked) == [("q13", 1), ("q13", 2)]
    kept = ("question_set_ref", "question_set_version", "scope", "config_json", "triggered_by", "started_at")

    # Same ID, same file: the run resumes; nothing is asked again and the row keeps its metadata.
    asked.clear()
    assert run_eval(_cfg(), workspace_client=w, target=target, run_id=RUN, triggered_by="second") == RUN
    again = store.get_run(RUN)
    assert asked == [] and again["status"] == "succeeded"
    assert {k: again[k] for k in kept} == {k: first[k] for k in kept}

    # Same ID, changed file: refused; the snapshot and the observations it answers are untouched.
    w.fake_files.files[QS] = _qs("A different question entirely?")
    with pytest.raises(QuestionSetChangedError):
        run_eval(_cfg(), workspace_client=w, target=target, run_id=RUN, triggered_by="third")
    after = store.get_run(RUN)
    assert asked == [] and after["status"] == "failed" and after["error"] == "prepare: QuestionSetChangedError"
    assert {k: after[k] for k in kept} == {k: first[k] for k in kept}
    (row,) = store.questions(RUN)
    assert row["question"] == q13["question"]
    assert [(o.question_id, o.repeat, o.status) for o in store.observations(RUN)] == [("q13", 1, "completed"), ("q13", 2, "completed")]


@pytest.mark.parametrize("changed", [{"repeats": 3}, {"clear_history": False}, {"concurrency": 2}])
def test_wi_m1_08_run_eval_reused_id_rejects_changed_config(changed):
    from genie_one_eval.api import RunConfigChangedError

    q13 = load_fixture("q13")
    target = FakeGenieOneTarget({q13["question"]: q13})
    w = FakeWorkspaceClient()
    w.fake_files.files[QS] = _qs(q13["question"])
    run_eval(_cfg(), workspace_client=w, target=target, run_id=RUN)
    store = Store(w.engine, "main", "genie_one_eval")
    before, calls = store.get_run(RUN), list(target.calls)

    with pytest.raises(RunConfigChangedError, match=next(iter(changed))):
        run_eval(_cfg(**changed), workspace_client=w, target=target, run_id=RUN)
    # Refused before any phase: no ask, and the stored run still describes what ran.
    assert target.calls == calls
    assert store.get_run(RUN) == before
    assert [o.repeat for o in store.observations(RUN)] == [1, 2]

    run_eval(_cfg(), workspace_client=w, target=target, run_id=RUN)  # its own config still resumes
    assert target.calls == calls and store.get_run(RUN)["status"] == "succeeded"


def test_wi_m1_06_fake_target_fetches_a_recorded_result_again():
    q13 = load_fixture("q13")
    target = FakeGenieOneTarget({q13["question"]: q13})
    obs = target.ask(q13["question"], identity="app", run_id=RUN, question_id="q13", repeat=1)
    r = obs.result[-1]
    again = target.fetch_result(conversation_id=obs.conversation_id, response_id=obs.response_id, item_id=r.item_id,
                                identity="app", run_id=RUN, question_id="q13", repeat=1)
    assert again == r
    assert target.fetch_result(conversation_id="nope", response_id="r", item_id=r.item_id, identity="app",
                               run_id=RUN, question_id="q13", repeat=1) is None


# --- 8. setup failures in prepare are recorded on the run (wi_m1_08) -----------------------


class FailOn:
    def __init__(self, inner, needle):
        self.inner, self.needle = inner, needle

    def execute(self, sql, params=()):
        if self.needle in sql:
            raise SqlError(f"PERMISSION_DENIED on {self.needle}")
        return self.inner.execute(sql, params)


def _router_state():
    """The schema, and a runs table holding the router's queued row."""
    engine = FakeSqlEngine()
    engine.schemas.add(OURS)
    row = {c.name: None for c in RUNS.columns} | {
        "run_id": RUN, "question_set_ref": QS, "status": "queued", "triggered_by": "admin",
        "eval_identity": "app", "repeats": "2", "started_at": "2026-10-29T10:00:00+00:00",
    }
    engine.tables[f"{OURS}.`runs`"] = FakeTable([FakeColumn(c.name, c.type, c.nullable) for c in RUNS.columns], [row])
    return engine


def test_wi_m1_08_a_ddl_failure_in_prepare_is_recorded_on_the_run():
    engine = _router_state()
    s = build_services(FailOn(engine, f"{OURS}.`scores`"), FakeFiles({QS: _qs("x")}), _cfg())
    with pytest.raises(SqlError, match="PERMISSION_DENIED"):
        run_phase("prepare", RUN, _cfg(), s)
    (run,) = engine.tables[f"{OURS}.`runs`"].rows
    assert run["status"] == "failed" and run["phase"] is None
    assert run["error"] == "prepare: SqlError"  # the class, never the message (D-RUNERR)
    assert run["finished_at"] is not None


def test_wi_m1_08_a_failed_phase_start_is_recorded_and_an_unwritable_runs_table_keeps_the_original_error():
    engine = _router_state()
    s = build_services(FailOn(engine, "SET `status` = :status, `phase`"), FakeFiles({QS: _qs("x")}), _cfg())
    with pytest.raises(SqlError):
        run_phase("ask", RUN, _cfg(), s)
    (run,) = engine.tables[f"{OURS}.`runs`"].rows
    assert run["status"] == "failed" and run["error"].startswith("ask: SqlError")

    s = build_services(FailOn(engine, "UPDATE"), FakeFiles({QS: _qs("x")}), _cfg())
    with pytest.raises(SqlError) as e:
        run_phase("ask", RUN, _cfg(), s)
    assert any("recording the failure on runs also failed" in n for n in e.value.__notes__)


# --- 9. evidence accumulates across polls (wi_m1_05) ----------------------------------------


class Scripted:
    """Poll 1 carries the query items and deep link; the terminal poll leaves them out."""

    def __init__(self, items, fail_items=()):
        self.items, self.fail_items, self.polls, self.requests = items, set(fail_items), 0, []

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        self.requests.append(msg)
        if msg["method"] == "notifications/initialized":
            return HttpResponse(202, {}, "")
        if msg["method"] == "initialize":
            return _json({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
        name, args = msg["params"]["name"], msg["params"]["arguments"]
        if name == "genie_ask":
            sc = {"conversation_id": "c", "response_id": "r", "status": "in_progress"}
        elif name == "genie_poll_response":
            self.polls += 1
            if self.polls == 1:
                sc = {"status": "in_progress", "progress_steps": ["Running SQL"], "query_items": self.items,
                      "deep_link": "https://workspace.example.com/one/chat/threads/c?o=1234567890123456"}
            else:
                sc = {"status": "completed", "final_answer": "[t](https://workspace.example.com/explore/data/a/b/c)",
                      "query_items": None, "deep_link": None, "progress_steps": None}
        else:
            if args["item_id"] in self.fail_items:
                return _json({"jsonrpc": "2.0", "id": msg["id"],
                              "result": {"isError": True, "content": [{"type": "text", "text": "result expired"}]}})
            sc = {"item_id": args["item_id"], "statement_state": "SUCCEEDED", "ready": True,
                  "columns": [{"name": "n", "type_text": "INT"}], "rows": [["1"]], "total_row_count": 1,
                  "truncated": False}
        return _json({"jsonrpc": "2.0", "id": msg["id"], "result": {"structuredContent": sc}})


def test_wi_m1_05_query_items_and_deep_link_from_an_earlier_poll_are_kept():
    t = Scripted([{"item_id": "a", "sql": "SELECT 1"}])
    obs = _ask(_target(t))
    assert obs.status == "completed"
    assert [(q.item_id, q.sql) for q in obs.query_items] == [("a", "SELECT 1")]
    assert [r.item_id for r in obs.result] == ["a"]
    assert obs.deep_link.startswith("https://workspace.example.com/one/chat/threads/c")
    assert [c.kind for c in obs.citations] == ["table_or_metric_view"]


def test_wi_m1_05_a_failed_result_fetch_fails_the_repeat_and_keeps_what_was_collected():
    t = Scripted([{"item_id": "a", "sql": "SELECT 1"}, {"item_id": "b", "sql": "SELECT 2"}], fail_items={"b"})
    obs = _ask(_target(t))
    # serving/genie_one_mcp.yaml: result.isError true -> the repeat fails with the tool's text
    assert obs.status == "error"
    assert (obs.error.code, obs.error.message, obs.error.retryable) == ("tool_error", "result expired", False)
    assert [q.item_id for q in obs.query_items] == ["a", "b"]
    assert [r.item_id for r in obs.result] == ["a"]
    assert obs.final_answer and obs.deep_link and obs.citations
    s = row_match(obs, Question(id="q", question="x", reference_sql="SELECT 1"),
                  ReferenceResult(columns=[{"name": "n", "type_text": "INT"}], rows=[["1"]]))
    assert (s.outcome, s.reason) == ("not_evaluable", "repeat_error")


def test_wi_m1_05_a_result_fetch_that_exhausts_its_retries_fails_the_repeat():
    class Overloaded(Scripted):
        def post(self, url, headers, body, timeout):
            msg = json.loads(body)
            if msg.get("params", {}).get("name") == "genie_get_query_result" and msg["params"]["arguments"]["item_id"] == "b":
                self.requests.append(msg)
                return HttpResponse(503, {}, "")
            return super().post(url, headers, body, timeout)

    t = Overloaded([{"item_id": "a", "sql": "SELECT 1"}, {"item_id": "b", "sql": "SELECT 2"}])
    obs = _ask(_target(t))
    assert obs.status == "error" and obs.error.code == "http_503" and obs.error.retryable
    assert [r.item_id for r in obs.result] == ["a"] and obs.final_answer
