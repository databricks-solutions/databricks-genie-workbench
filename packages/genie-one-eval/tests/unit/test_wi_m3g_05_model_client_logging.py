"""F-078 and F-085/F-086 review r1 P0: the model client's diagnostics are withheld at their source.

The production writers (``GenerateCompleter``, the only completer the generate job builds) call the installed OpenAI
client, as Auto-Optimize builds it, over ``httpx.MockTransport``: no socket, root at DEBUG, every record any logger
hands to its handlers captured at ``callHandlers``, and both streams. The OpenAI client logs each request's options
(the prompt's JSON, which names the asset) and the response headers, and httpx logs the request line; a canary sits in
the asset name, the reply's ``x-request-id`` and, on the failure case, the error body. Synthetic values only.
"""

from __future__ import annotations

import logging

import pytest
from genie_one_eval.generate import route as rt
from genie_one_eval.scorers.ai import GenerateCompleter, ModelCalls
from genie_one_eval.scorers.prompts.registry import fake_registry

from .test_wi_m3_08_sdk_logging import _texts
from .test_wi_m3g_05_route import COLS, NOW, ROWS, TZ, Executor, cell, semantics

CANARY = "canary-f078-model"
ASSET = f"main.demo.{CANARY.replace('-', '_')}"
HOST = "workspace-f078.example.com"
SECRETS = (CANARY, CANARY.replace("-", "_"), HOST, "/serving-endpoints", "chat/completions")
MODELS = ("databricks-claude-sonnet-4-5", "databricks-gpt-5")
RUN = "00000000-0000-4000-8000-0000000000f8"


@pytest.fixture
def client(monkeypatch):
    import httpx
    import openai
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    sent = []

    def install(fail: bool):
        def handle(request):
            sent.append(request)
            headers = {"x-request-id": f"req-{CANARY}"}
            if fail:
                return httpx.Response(500, headers=headers, json={"error": {"message": f"{CANARY} at {HOST}"}})
            sql = f"SELECT region, SUM(amount) FROM {ASSET} GROUP BY region"
            return httpx.Response(200, headers=headers, json={
                "id": "c-1", "object": "chat.completion", "created": 0, "model": "m",
                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": sql}}]})

        real = openai.OpenAI(api_key="synthetic", base_url=f"https://{HOST}/serving-endpoints",
                             http_client=httpx.Client(transport=httpx.MockTransport(handle)))
        monkeypatch.setattr(llm_client, "get_openai_client", lambda w: real)
        return sent

    return install


@pytest.mark.parametrize("fail", [False, True], ids=["success", "500"])
def test_wi_m3g_05_route_leaks_nothing_through_the_real_model_client(client, capfd, monkeypatch, fail):
    from types import SimpleNamespace

    sent = client(fail)
    w = SimpleNamespace(config=SimpleNamespace(host=f"https://{HOST}"))
    calls = ModelCalls()
    writers = [GenerateCompleter(w, m, fake_registry(), kind="generate_corroborate", calls=calls, run_id=RUN,
                                 sleep=lambda s: None)
               for m in MODELS]
    sem = semantics()["main.demo.orders"]
    sem = type(sem)(ASSET, sem.measures, sem.dimensions, sem.time_dimensions)
    c = cell("table", asset_ref=ASSET, filters=[])
    root = logging.getLogger()
    before = root.level
    root.setLevel(logging.DEBUG)
    # Importing litellm raises httpx to WARNING for the rest of the session; the worst case is every tree at DEBUG.
    trees = {n: logging.getLogger(n).level for n in ("openai", "httpx", "httpcore")}
    for n in trees:
        logging.getLogger(n).setLevel(logging.DEBUG)
    seen: list[tuple[str, list[str]]] = []
    original = logging.Logger.callHandlers

    def call_handlers(self, record):
        seen.append((record.name, _texts(record)))
        return original(self, record)

    monkeypatch.setattr(logging.Logger, "callHandlers", call_handlers)
    try:
        out = rt.route_cell(c, semantics={ASSET: sem}, curated=[], execute=Executor({"*": (COLS, ROWS)}),
                            writers=writers, run_as="app_sp", as_of=None, timezone=TZ, certification="none")
    finally:
        root.setLevel(before)
        for n, level in trees.items():
            logging.getLogger(n).setLevel(level)
    o, e = capfd.readouterr()
    assert sent, "no request reached the transport: nothing was tested"
    assert out.key_strength == ("draft" if fail else "inferred") and NOW  # the route ran end to end
    names = {name for name, _ in seen}
    assert any(n.startswith("openai") for n in names) and any(n.startswith("httpx") for n in names), names
    leaks = sorted({(name, s) for name, texts in seen for t in texts for s in SECRETS if s in t})
    assert leaks == [], f"leaked through a logger: {leaks}"
    assert [s for s in SECRETS if s in o or s in e] == [], "leaked through stdout or stderr"
