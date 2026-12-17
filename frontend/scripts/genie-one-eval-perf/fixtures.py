"""Synthetic authored benchmark: one wrong and one right answer, one related page fix."""

from hashlib import sha256
from uuid import UUID

ORIGIN = "https://eval.invalid"
API = "/api/genie-one-eval"
RUN = str(UUID(int=1, version=4))
PATH = f"/runs/{RUN}"
FIX = sha256(b"net sales").hexdigest()
GROUP = "Sales operations"
NAME = "Quarterly sales"
DATASET = "demo.lab.benchmark_sales__b4"
STAMP = "2026-12-01T10:00:00Z"
QUESTION = "What were net sales?"
ASSET_DELAY_MS = 600

benchmark = dict(benchmark_id="sales", name=NAME, source="authored", origin="chat", scope_id=None,
                 owner=GROUP, question_set_ref=DATASET, latest_version=4, created_at=STAMP, saved_at=STAMP)
accuracy = dict(value=0.5, evaluable=2, total=2)
headline = dict(**accuracy, right=1, partial=False, reason=None, consistent=None, consistency_evaluable=0,
                not_evaluable=0, not_evaluable_by_reason={}, wrong_question_ids=["q1"])
run = dict(run_id=RUN, status="succeeded", phase="publish", benchmark_id="sales", dataset_ref=DATASET,
           question_set_ref=DATASET, question_set_name=NAME + " · v4", question_set_version="v4",
           set_kind="target", started_at=STAMP, finished_at="2026-12-01T10:01:00Z", triggered_by=GROUP,
           eval_identity="group", eval_principal_name=GROUP, personas=[], repeats=1, questions_total=2,
           questions_passed=1, questions_evaluable=2, answer_accuracy=accuracy, headline=headline,
           vs_baseline=None, fixes_waiting={"curator": 1})
latest = dict(run_id=RUN, started_at=STAMP, status="succeeded", headline=accuracy, fixes_waiting=1)
items = [
    dict(question_id=qid, question=text, expected_answer=answer, expected_facts=[], expected_sources=[], origin="chat")
    for qid, text, answer in [("q1", QUESTION, "$4.2 million"), ("q2", "How many stores?", "15")]
]
repeat = dict(repeat=1, status="completed", deep_link=None, citations=[], error_code=None)
rows = [
    dict(question_id=item["question_id"], question=item["question"], kind="target", outcome=outcome,
         answer_outcome=outcome, inconsistent=False, repeats_errored=0, repeats=[repeat],
         checks=[dict(check_id="correctness", outcome=outcome, reason=None)])
    for item, outcome in zip(items, ("fail", "pass"), strict=True)
]
verdicts = [
    dict(ref=f"{RUN}:q{i}:1", verdict=None, assessment_id=None, trace_id="tr-" + str(i) * 32)
    for i in (1, 2)
]
trace = verdicts[0]["trace_id"]
score = rows[0]["checks"][0] | dict(repeat=1, grader_kind="ai", grader_ref="correctness@1",
                                    probability=None, evidence=None, trace_id=trace)
observation = repeat | dict(final_answer="$4.5 million", asked_at=STAMP, latency_ms=1200, error=None,
                            observed=True, handoff=None, query_items=[], scores=[score], trace_id=trace,
                            trace_status="ok", path=[], path_reasons=[], missing=[])
target = f"page:{UUID(int=101, version=4)}"
reason = "The sales guide counts revenue before refunds."
diagnosis = dict(run_id=RUN, question_id="q1", step=2, category="conflicting_definitions",
                 category_label="Conflicting definitions", layer="context", sublayer="pages",
                 owner_role="curator", asset_ref=target, reason=reason, confidence="ai",
                 inconsistent=False, provisional=False, secondary=[])
detail = rows[0] | dict(run_id=RUN, persona="base", repeats=[observation], diagnosis=diagnosis,
                        ground_truth=dict(expected_answer=items[0]["expected_answer"], expected_facts=[]),
                        recommendation_ids=[FIX], not_evaluable_reason=None)
effect = dict(schema_version=1, question_ids=["q1"])
rec = dict(recommendation_id=FIX, run_id=RUN, theme_id=None, category=diagnosis["category"], lever="page",
           action="consolidate_pages", target_ref=target, owner_role="curator", owner_ref=GROUP,
           fix_state="proposed", confidence="Likely", proposed_content="# Net sales\n\nSubtract refunds.",
           evidence=effect | dict(category=diagnosis["category"], step=2,
                                  items=[dict(kind="citation", ref=target, detail=reason)]),
           expected_effect=effect, reach="asset", prerequisites=dict(schema_version=1, items=[]),
           verification_status="pending", rank_score=None, open_asset_url=None,
           artifact=dict(media_type="text/markdown", filename=f"page-{FIX[:12]}.md"),
           source_questions=[dict(question_id="q1", text=QUESTION, run_id=RUN, run_started_at=STAMP)])
ready = dict(run_id=RUN, status="succeeded", ready=True)
access = dict(enabled=True, configured=True)
routes = {
    "/availability": access,
    "/config": access | dict(catalog="demo", schema="genie_one_eval", job_id=1, can_start=True,
                             group_configured=True, grants=[]),
    "/scopes": [],
    "/benchmarks": [benchmark | dict(latest_run=latest)],
    "/benchmarks/sales/versions": [dict(benchmark_id="sales", version=4, item_count=2,
                                       dataset_ref=DATASET, created_at=STAMP)],
    "/benchmarks/sales/versions/4/items": items,
    "/question-sets": [dict(name=run["question_set_name"], ref=DATASET, source="dataset", scope=None,
                            version="v4", kind="target", question_count=2, error=None)],
    "/runs": [run],
    PATH: dict(run=run, questions=rows, asks_failed=0, job_run_url=None, error=None),
    PATH + "/verdicts": dict(run_id=RUN, verdicts=verdicts),
    PATH + "/questions/q1": detail,
    PATH + "/recommendations": ready | dict(agent_names={target.removeprefix("page:"): "Net sales"}, groups=[
        dict(owner_role="curator", owner_ref=GROUP, levers=[dict(lever="page", recommendations=[rec])])
    ]),
    PATH + "/scorecard": ready | dict(
        provisional=False, uncalibrated_questions=0, misses_total=1,
        measures=[dict(**accuracy, id="answer_accuracy", label="Answer accuracy", unit="questions",
                       status="computed", failed_question_ids=["q1"])],
        misses_by_layer=[dict(layer="context", sublayer="pages", count=1, question_ids=["q1"])],
        cost=dict(genie_calls=2, warehouse_statements=0, grader_calls={"ai": 2},
                  actual_status="pending", actual_reason="Pending", dbus=None, list_cost_usd=None)),
}
GET = {API + path: data for path, data in routes.items()} | {
    "/api/auth/me": dict(email="test-reviewer", is_admin=False, auth_source="obo", groups=[GROUP]),
    "/api/models": [dict(name="default-model", displayName="Default model", isDefault=True)],
    "/api/settings": {},
}


def response(path, query):
    if path == API + "/benchmarks" and query == {"runs": "false"}:
        return [benchmark]
    if path == API + "/scopes/assets":
        if query in ({"limit": "100"}, {"kind": "catalog", "limit": "100"}):
            return [dict(kind="catalog", name="demo", ref="demo")]
        if query == {"q": "sales", "limit": "100"}:
            return [dict(kind="table", name=f"sales_{i}", ref=f"demo.lab.sales_{i}") for i in range(100)]
    if path == API + "/runs" and query in ({"limit": "100"}, {"per_set": "true"}):
        return [run]
    if path == API + PATH + "/recommendations" and query in ({}, {"include_review": "true"}):
        return GET[path]
    if path in GET and not query:
        return GET[path]
    raise ValueError("unhandled_api")
