"""CW9 (the human's walk): a run's answer cited a table, and the run said it cited no sources.

Two faults, each pinned here:
- the API target's run ask (``ApiAskTarget.ask``) built its observation without parsing the answer's citations, so a
  run on the API target recorded none (the live ask's stream did parse them);
- Genie One cites a governed table as an in-page anchor, ``[<catalog>.<schema>.<name>](#source-<id>)``: no host, the
  asset's three-part name as the label (observation 1.21). It read as ``unknown`` and named no source.
"""

import json

from genie_one_eval.contracts.observation import parse_citations
from genie_one_eval.rules.citations import names_a_source
from genie_one_eval.targets.genie_one_api import ApiAskTarget
from genie_one_eval.targets.genie_one_mcp import HttpResponse

HOST = "workspace.example.com"
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
ANCHOR = "#source-00000000-0000-4000-8000-000000000007-0-2"


def _answer_stream(answer: str) -> str:
    def event(name, payload):
        return f"event: {name}\ndata: {json.dumps({'type': name, **payload})}\n\n"
    msg = {"type": "message", "id": "m1", "role": "assistant", "phase": "final_answer", "status": "completed",
           "content": [{"type": "output_text", "text": answer, "annotations": []}]}
    return "".join([event("response.created", {"response": {"id": "r1", "status": "in_progress", "conversation_id": "c1"}}),
                    event("response.output_item.done", {"output_index": 0, "item": msg}),
                    event("response.completed", {"response": {"id": "r1", "status": "completed", "conversation_id": "c1"}}),
                    "data: [DONE]\n\n"])


class _Transport:
    def __init__(self, text):
        self.text = text

    def request(self, method, url, headers, timeout, body=None):
        return HttpResponse(status=200, headers={}, text=self.text)


def test_a_source_anchor_labelled_with_a_three_part_name_is_that_table_or_metric_view():
    got = parse_citations(f"From [main.sales.orders]({ANCHOR}).", HOST)

    assert [(c.kind, c.ref) for c in got] == [("table_or_metric_view", "main.sales.orders")]
    assert names_a_source(got[0].kind)


def test_a_source_anchor_whose_label_isnt_a_three_part_name_stays_unknown():
    got = parse_citations(f"See [this table]({ANCHOR}).", HOST)

    assert [c.kind for c in got] == ["unknown"]


def test_the_api_targets_run_ask_records_the_answers_citations():
    answer = f"Southwest operated 1,380,086 flights. [main.ops.flights]({ANCHOR})"
    target = ApiAskTarget(host=f"https://{HOST}", token_provider=lambda refresh: "t0ken", warehouse_id="wh-1",
                          user_timezone=None, transport=_Transport(_answer_stream(answer)), sleep=lambda s: None)

    obs = target.ask("How many flights?", identity="eval-id", run_id=RUN, question_id="q1", repeat=1)

    assert obs.status == "completed"
    assert [(c.kind, c.ref) for c in obs.citations] == [("table_or_metric_view", "main.ops.flights")]
