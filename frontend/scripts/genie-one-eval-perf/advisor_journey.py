"""Intercepted Chrome acceptance checks, not a timing suite or a live qualification.

From the root with the existing offline journey recordings, Chrome, Playwright and Vite:
  python3 -B frontend/scripts/genie-one-eval-perf/advisor_journey.py
  python3 -B frontend/scripts/genie-one-eval-perf/advisor_journey.py --scenarios wire stop lost

Generate missing recordings with ./scripts/test.sh tests/journeys/test_review_wire.py
tests/journeys/test_review_journey.py. Each invocation makes a new external directory and
builds there. The ordinary app reads the intercepted config. No local server or model.
"""

import argparse
import asyncio
import json
import os
import tempfile
from pathlib import Path
from uuid import uuid4

import advisor_story as a
import fixtures as fx
import measure
import review_journey as flights
from playwright.async_api import Error, async_playwright, expect

LAYOUTS = {
    "desktop": (1366, 768, "light"), "short": (390, 470, "light"), "phone": (390, 844, "dark"),
    "tablet": (768, 1024, "light"), "zoom": (683, 340, "dark"),  # CSS viewport at 200%, not native zoom
}
WIRE = ("wire", "lost", "uncertain", "stop", "timeout", "expired", "retry", "malformed", "denied")
IMPORTED = {f"imported-{layout}": layout for layout in LAYOUTS}
PROJECTED = {"blocks": "desktop", "blocks-phone": "phone"}
CASES = (*LAYOUTS, *WIRE, *IMPORTED, "generated", "earlier", "authoring", "switch", *PROJECTED)
BENCHMARK = "benchmark-ask-about-run"
DRAFT = "Keep this unsent question in the review."


class Walk:
    def __init__(self, page, story, out, case):
        self.page = page
        self.story = story
        self.out = out
        self.case = case
        self.shots = []
        self.release = asyncio.Event()
        self.delivered = asyncio.Event()
        self.release.set()

    def ui(self, name):
        return self.page.get_by_test_id("g1e-" + name)

    def panel(self, name):
        return self.ui("assistant-" + name)

    async def capture(self, name):
        await self.page.evaluate("async () => { await document.fonts.ready; await new Promise(requestAnimationFrame) }")
        shot = f"{self.case}-{name}.png"
        await self.page.screenshot(path=self.out / shot, animations="disabled")
        self.shots.append(shot)
        overflow = await self.page.evaluate("""() => [document.documentElement,
            ...document.querySelectorAll('[data-testid=g1e-run-assistant], [data-testid=g1e-run-assistant] [role=region]')
          ].some(el => el.scrollWidth > el.clientWidth + 1)""")
        if overflow:
            raise AssertionError(f"Horizontal overflow: {shot}")
        if await self.ui("run-assistant").count():
            await expect(self.panel("input")).to_be_in_viewport(ratio=0.99)

    async def open(self, trigger, rid, group):
        await self.ui(trigger).press("Enter")
        panel = self.ui("run-assistant")
        await expect(panel).to_have_attribute("data-run-id", rid)
        await expect(self.panel("meta")).to_contain_text("As " + group)
        await expect(self.panel("notice")).to_contain_text("Questions are sent to the Eval Advisor.")
        await expect(self.panel("input")).to_be_focused()
        available = await panel.evaluate("el => Math.min(innerWidth, el.parentElement.clientWidth)")
        if available < 768:
            await expect(panel).to_have_attribute("aria-modal", "true")
            await expect(self.panel("back")).to_be_in_viewport()
        else:
            await expect(panel).to_have_attribute("role", "complementary")

    async def verify_reply(self, count, content, *, replay=False):
        replies = self.panel("msg-assistant")
        await expect(replies).to_have_count(count)
        await expect(replies.last.locator("p").first).to_have_text(content)
        await expect(self.panel("verified-badge")).to_have_count(count)
        await expect(self.panel("evidence-cites")).to_have_count(count)
        await expect(self.ui("run-assistant").get_by_text("Review answer available.")).to_have_count(0 if replay else 1)
        self.story.check()

    async def send(self, thread, question, content, destination, **options):
        await self.panel("input").fill(question)
        thread.answer(question, content, destination, **options)
        await self.panel("send").press("Enter")
        await self.verify_reply(len(thread.session["messages"]) // 2, content)

    async def projected(self):
        await self.ui("benchmarks-open").filter(has_text="Flights Q1-Q2").click()
        await self.open(BENCHMARK, flights.RUN, flights.GROUP)
        thread = a.Thread(self.story, flights.RUN)
        req = a.request(thread.run, thread.session["publication_id"], "Which count needs checking?")
        user = {
            "role": "user", "turn_id": req["turn_id"], "content": req["message"], "verified": True,
            "evidence_citations": [], "guide_citations": [], "ui_elements": [],
        }
        destination = {"kind": "answer", "label": "Compare answer", "question_id": flights.Q1_ID, "repeat_num": 2}
        binding = {"handle": "second", "destination": destination}
        wording = "How many scheduled flights actually operated?"
        reply = user | {
            "role": "assistant", "ui_elements": [destination],
            "content": f"This run: Review is needed. Counts are unavailable.\n\nWhat to check: Compare answers. {wording}",
            "evidence_citations": [{"handle": key, "label": "Flight count"} for key in ("second", "first")],
            "blocks": {
                "lead": "Review is needed.",
                "this_run": [{"text": "Counts are unavailable.", "handles": ["first", "second"]}],
                "next": {"text": "Compare answers.", "binding": binding}, "suggested_wording": wording,
            },
        }
        events = [
            ("session", {"session_id": thread.sid}), ("message", reply),
            ("done", {"turn_id": req["turn_id"], "status": "completed", "needs_continuation": False}),
        ]
        self.story.send(req, "".join(f"event: {kind}\ndata: {json.dumps(data)}\n\n" for kind, data in events))
        await self.panel("input").fill(req["message"])
        await self.panel("send").click()
        await expect(self.panel("verified-badge")).to_have_text("From saved results · 2 sources")
        await expect(self.panel("msg-assistant").locator("blockquote")).to_have_text(wording)
        await expect(self.panel("msg-assistant")).to_contain_text("Not applied")
        await expect(self.panel("dest-answer")).to_have_text(destination["label"])
        await self.page.get_by_role("button", name="Read original").click()
        await expect(self.panel("msg-assistant").locator("p").last).to_have_text(reply["content"])
        await self.page.get_by_role("button", name="Hide original").click()
        await expect(self.page.get_by_role("button", name="Source 1: Flight count")).to_have_count(0)
        source = self.page.get_by_role("button", name="Source 2: Flight count")
        await self.panel("input").fill(DRAFT)
        await self.panel("input").evaluate("el => el.setSelectionRange(4, 5)")
        await source.focus()
        await expect(source).to_contain_text("Flight count")
        await self.capture("bound")
        offset = "el => el.getBoundingClientRect().top - el.closest('[role=region]').getBoundingClientRect().top"
        before = await source.evaluate(offset)
        reply["evidence_citations"].reverse()
        thread.session["messages"] = [user, reply]
        thread.restore()
        if self.case == "blocks-phone":
            await source.tap()
        else:
            await source.press("Enter")
        active = self.page.locator("[data-testid=g1e-ws-repeat]:not([hidden])")
        await expect(active).to_have_attribute("data-repeat", "2")
        thread.restore()
        await self.ui("ws-back").press("Enter")
        await expect(source).to_be_focused()
        await expect(self.panel("input")).to_have_value(DRAFT)
        assert await self.panel("input").evaluate("el => [el.selectionStart, el.selectionEnd]") == [4, 5]
        await self.capture("back")
        assert abs(await source.evaluate(offset) - before) <= 2, "Source offset changed on Back"
        # A structurally valid, reauthorized reply may now omit the original binding.
        del reply["blocks"]["next"]["binding"]
        thread.restore()
        await source.press("Enter")
        await expect(self.panel("status-notice")).to_contain_text("no longer available")
        await expect(source).to_have_count(0)
        await expect(self.panel("input")).to_be_focused()
        await expect(self.panel("msg-assistant")).to_contain_text("Counts are unavailable.")
        assert len(self.story.turns) == 1
        assert sum(path.startswith(a.SESSIONS) for _, path in self.story.calls) == 3
        await self.capture("unbound")

    async def authoring(self):
        await self.page.evaluate("pair => localStorage.setItem(...pair)", a.authoring_draft(self.story))
        for step in ("before", "after"):
            await self.ui("face-chat").click()
            question = self.ui("chat-draft-question")
            toggle = self.ui("chat-workspace-toggle")
            await expect(question).to_contain_text("How many seats were available?")
            # This desktop journey gets a confirmed draft, now opened alongside Write.
            await expect(toggle).to_have_attribute("aria-expanded", "true")
            await expect(question).to_be_visible()
            await toggle.click()
            await expect(question).to_be_hidden()
            await toggle.click()
            await expect(question).to_be_visible()
            await expect(question).to_contain_text("How many seats were available?")
            await expect(self.page.locator("main")).not_to_contain_text("Why no fixes?")
            await self.capture("draft-" + step)
            if step == "before":
                await self.ui("face-screens").click()
                await self.ui("benchmarks-open").filter(has_text="Flights Q1-Q2").click()
                await self.open(BENCHMARK, flights.RUN, flights.GROUP)
                thread = a.Thread(self.story, flights.RUN)
                target = {"kind": "answer", "label": "Compare answer", "question_id": flights.Q1_ID, "repeat_num": 1}
                for i in range(12):
                    question = "Why no fixes?" if not i else f"Question 1, follow-up {i}: what needs checking?"
                    await self.send(thread, question, "This run: Question 1 needs review.", target)
                await self.panel("input").fill("Thirteenth question")
                await expect(self.panel("send")).to_be_disabled()
                await self.ui("run-assistant").get_by_role("region").evaluate("el => el.scrollTop = 0")
                await self.panel("jump-latest").click()
                await expect(self.panel("msg-assistant").last).to_be_in_viewport()
                await self.capture("thread-limit")
                await self.page.keyboard.press("Escape")

    async def switch(self):
        await self.ui("benchmarks-open").filter(has_text="Flights Q1-Q2").click()
        await self.open(BENCHMARK, flights.RUN, flights.GROUP)
        await self.panel("input").fill("Why no fixes?")
        self.release.clear()
        thread = a.Thread(self.story, flights.RUN)
        thread.answer("Why no fixes?", "Two flight questions need review.",
                      {"kind": "answer", "label": "Compare answer", "question_id": flights.Q1_ID, "repeat_num": 1})
        async with self.page.expect_request(fx.ORIGIN + a.TURN):
            await self.panel("send").click()
        await self.panel("input").fill(DRAFT)
        await self.capture("pending")
        await self.page.go_back()
        await self.ui("benchmarks-open").filter(has_text=fx.NAME).click()
        await self.open(BENCHMARK, fx.RUN, fx.GROUP)
        self.release.set()
        await asyncio.wait_for(self.delivered.wait(), timeout=5)
        await self.capture("other-run")
        await expect(self.panel("input")).to_have_value("")
        await expect(self.panel("msg-assistant")).to_have_count(0)
        await expect(self.panel("restore")).to_have_count(0)
        await expect(self.panel("stop")).to_have_count(0)

    async def imported(self):
        await self.ui("benchmarks-open").filter(has_text="Flights Q1-Q2").click()
        await self.open(BENCHMARK, flights.RUN, flights.GROUP)
        await expect(self.panel("meta")).to_contain_text("Flights Q1-Q2 · v1")
        await self.panel("starter").first.press("Enter")
        assert not self.story.turns
        thread = a.Thread(self.story, flights.RUN)
        item, = self.story.routes[fx.API + "/benchmarks"]
        thread.run = dict(thread.run, benchmark_id=item["benchmark_id"], benchmark_version=1)
        link = {"kind": "answer", "label": "Compare answer", "question_id": flights.Q1_ID, "repeat_num": 2}
        await self.send(thread, "What about the second attempt?", "This run: Compare the recorded answer.", link)
        await self.capture("imported")
        thread.restore()
        await self.panel("dest-answer").press("Enter")
        repeat = self.page.locator("[data-testid=g1e-ws-repeat]:not([hidden])")
        await expect(repeat).to_have_attribute("data-repeat", "2")
        detail = self.story.routes[a.RUNS + flights.RUN + "/questions/" + flights.Q1_ID]
        await expect(self.ui("ws-title")).to_have_text(detail["question"])
        thread.restore()
        await self.ui("ws-back").press("Enter")
        await expect(self.panel("input")).to_be_visible()
        await expect(self.panel("dest-answer")).to_be_focused()
        await self.verify_reply(1, "This run: Compare the recorded answer.", replay=True)
        assert len(self.story.turns) == 1
        await self.capture("back")

    async def flights(self):
        await self.ui("benchmarks-open").filter(has_text="Flights Q1-Q2").click()
        await expect(self.ui("causes-review-note")).to_contain_text("2 questions still need review.")
        await expect(self.ui(BENCHMARK)).to_be_visible()
        await self.capture("overview")
        if any("/questions/" in path for _, path in self.story.calls):
            raise AssertionError("Overview read a question detail")
        await self.open(BENCHMARK, flights.RUN, flights.GROUP)
        await expect(self.panel("meta")).to_contain_text("Flights Q1-Q2 · v1")
        await self.capture("open")
        await expect(self.panel("starter").first).to_have_text("Why are there no suggested fixes for this run?")
        await self.panel("starter").first.press("Enter")
        await expect(self.panel("input")).to_have_value(await self.panel("starter").first.inner_text())
        await expect(self.panel("input")).to_be_focused()
        await self.page.keyboard.press("Escape")
        await expect(self.ui(BENCHMARK)).to_be_focused()
        await self.open(BENCHMARK, flights.RUN, flights.GROUP)
        thread = a.Thread(self.story, flights.RUN)
        answer = {"kind": "answer", "label": "Compare answer", "question_id": flights.Q1_ID, "repeat_num": 1}
        sources = {"kind": "sources", "label": "Review sources", "question_id": flights.Q1_ID, "repeat_num": 2}
        truth = {"kind": "ground_truth", "label": "Review ground truth", "question_id": flights.Q2_ID, "repeat_num": 1}
        await self.send(thread, "Why no fixes?", "This run: 2 questions need review. 0 suggested fixes.", answer)
        await self.capture("why")
        await self.send(thread, "What should I check for Question 1?",
                        "This run: the expected citation was missing.\n\nWhat to check: Compare the sources.",
                        sources, guide=True)
        await expect(self.panel("guide-cites")).to_contain_text("Guide: Supported remedies (guide-v1)")
        final = "This run: Question 2 has no saved expected answer."
        await self.send(thread, "What about Question 2?", final, truth)
        await self.panel("input").fill(DRAFT)
        if await self.panel("jump-latest").count():
            await self.panel("jump-latest").click()
        await self.capture("follow-up")
        overview = self.page.url
        for target in (truth, sources, answer):
            kind, qid = target["kind"], target["question_id"]
            read = a.RUNS + flights.RUN + "/questions/" + qid
            before = len(self.story.calls)
            thread.restore()
            await self.panel("dest-" + kind).press("Enter")
            await expect(self.ui("ws-title")).to_have_text(self.story.routes[read]["question"])
            await expect(self.ui("ws-back")).to_have_text("Back to Overview")
            active = self.page.locator("[data-testid=g1e-ws-repeat]:not([hidden])")
            await expect(active).to_have_attribute("data-repeat", str(target["repeat_num"]))
            if kind == "sources":
                await expect(active.get_by_test_id("g1e-ws-sources-details")).to_have_js_property("open", True)
            if kind == "ground_truth":
                await expect(self.ui("ws-add-ground-truth")).to_be_visible()
                await expect(self.ui("ws-gt-editor")).to_have_count(0)
            if kind == "answer":
                await expect(active).to_contain_text("8 operated")
            reads = [p for _, p in self.story.calls[before:] if "/questions/" in p or p.startswith(a.REVIEW)]
            if reads != [a.SESSIONS + thread.sid, read]:
                raise AssertionError(f"Expected reauthorization then only the intended detail: {reads}")
            await self.capture(kind)
            thread.restore()
            self.release.clear()
            if kind == "sources":
                await self.page.go_back()
            else:
                await self.ui("ws-back").press("Enter")
            await expect(self.page).to_have_url(overview)
            await expect(self.panel("input")).to_have_value(DRAFT)
            await expect(self.panel("input")).to_be_focused()
            await expect(self.panel("msg-assistant")).to_have_count(0)
            await expect(self.panel("msg-user")).to_have_count(0)
            await expect(self.panel("restore")).to_have_count(0)
            await expect(self.panel("activity")).to_have_text("Checking access…")
            self.release.set()
            await self.verify_reply(3, final, replay=True)
            await expect(self.panel("dest-" + kind)).to_be_focused()
            await self.capture("back-" + kind)
        stored = await self.page.evaluate("JSON.stringify([localStorage,sessionStorage,location.href,history.state])")
        if any(item in stored for item in (DRAFT, thread.sid, "Why no fixes?", final)):
            raise AssertionError("Review content escaped into browser storage or history")
        if self.page.viewport_size["width"] < 768:
            await self.panel("back").press("Enter")
            await expect(self.ui(BENCHMARK)).to_be_focused()

    async def wire(self, wire):
        if self.case == "uncertain":
            wire = wire["interrupted"]
        req = wire["request"]
        stream, restored = wire["stream"], wire["restored"]
        session = json.loads(restored["body"])
        sid = session["session_id"]
        if (stream["path"] != a.TURN or restored["path"] != a.SESSIONS + sid
                or (self.case != "uncertain" and wire["withheld"]["path"] != restored["path"])):
            raise AssertionError("Review routes changed")
        await self.open("ws-explain-answer", req["run_id"], "base-group")
        await expect(self.panel("context")).to_contain_text("Question q1? · Attempt 1")
        await self.panel("input").fill(req["message"])
        body = stream["body"]
        if self.case == "retry":
            self.story.send(req | {"turn_id": str(uuid4())}, "", status=429)
            await self.panel("send").press("Enter")
            await expect(self.panel("error")).to_contain_text("Too many requests")
            await expect(self.panel("input")).to_have_value(req["message"])
            await self.capture("refused")
        if self.case == "malformed":
            # The real wire is focused on try 1. Crossing only the destination must invalidate the reply.
            body = body.replace('"repeat_num": 1', '"repeat_num": 2')
            if body == stream["body"]:
                raise AssertionError("Missing recorded attempt")
        if self.case == "denied":
            body = (body[:body.index("event: message")]
                    + 'event: error\ndata: {"code":"review_evidence_changed","message":"Unavailable."}\n\n'
                    + 'event: done\ndata: ' + json.dumps({"turn_id": req["turn_id"], "status": "failed"}) + "\n\n")
        if self.case == "lost":
            body = body[:body.index("event: done")]
        if self.case in ("stop", "timeout"):
            self.release.clear()
            body = body[:body.index("event: activity")]
        self.story.send(req, body, stream["status"], stream["headers"]["content-type"])
        async with self.page.expect_request(fx.ORIGIN + a.TURN):
            await self.panel("send").click()
        if self.case == "uncertain":
            await expect(self.panel("restore")).to_have_text("Check status")
            await expect(self.panel("input")).to_have_value(req["message"])
            await expect(self.panel("send")).to_have_count(0)
            self.story.restore(sid, restored["body"])
            await self.panel("restore").press("Enter")
            await expect(self.panel("status-notice")).to_contain_text("still in progress")
            await expect(self.panel("stop")).to_be_enabled()
            await expect(self.panel("send")).to_have_count(0)
            await expect(self.panel("msg-assistant")).to_have_count(0)
            await self.capture("uncertain")
            return
        if self.case in ("malformed", "denied"):
            if self.case == "malformed":
                await expect(self.panel("restore")).to_have_text("Check status")
            else:
                await expect(self.panel("error")).to_contain_text("unavailable")
                await expect(self.panel("send")).to_be_disabled()
            await expect(self.panel("msg-assistant")).to_have_count(0)
            await expect(self.panel("dest-answer")).to_have_count(0)
            await self.capture("withheld")
            return
        if self.case in ("stop", "timeout"):
            await expect(self.panel("activity")).to_have_text("Checking saved results...")
            await self.capture("pending")
            if self.case == "stop":
                await self.panel("stop").press("Enter")
                await expect(self.panel("activity")).to_have_text("Stopping…")
                self.story.stop(sid)
                self.release.set()
                await expect(self.panel("status-notice")).to_have_text("Stopped.")
                await expect(self.panel("send")).to_be_enabled()
            else:
                await self.page.clock.fast_forward(301_000)
                await expect(self.panel("status-notice")).to_contain_text("may still be running")
                await expect(self.panel("send")).to_have_count(0)
                await expect(self.panel("restore")).to_have_count(0)
                self.release.set()
            await expect(self.panel("input")).to_have_value(req["message"])
            await expect(self.panel("msg-assistant")).to_have_count(0)
            await self.capture("recovery")
            return
        if self.case == "lost":
            await expect(self.panel("restore")).to_have_text("Check status")
            await expect(self.panel("input")).to_have_value(req["message"])
            await expect(self.panel("msg-assistant")).to_have_count(0)
            await self.capture("no-done")
            self.story.restore(sid, restored["body"])
            await self.panel("restore").press("Enter")
        await self.verify_reply(1, session["messages"][1]["content"], replay=self.case == "lost")
        await self.capture("reply")
        if self.case == "expired":
            await self.page.keyboard.press("Escape")
            self.story.restore(sid, "{}", status=404)
            await self.open("ws-explain-answer", req["run_id"], "base-group")
            await expect(self.panel("restore")).to_have_count(0)
        else:
            self.story.restore(sid, wire["withheld" if self.case == "lost" else "restored"]["body"])
            await self.panel("dest-answer").press("Enter")
        if self.case in ("wire", "retry"):
            await expect(self.ui("run-assistant")).to_have_count(0)
            await expect(self.ui("ws-title")).to_have_text("Question q1?")
            await expect(self.ui("ws-repeat")).to_have_attribute("data-repeat", "1")
            self.story.restore(sid, restored["body"])
            await self.ui("ws-back").press("Enter")
            await self.verify_reply(1, session["messages"][1]["content"], replay=True)
            await expect(self.panel("restore")).to_have_count(0)
        else:
            await expect(self.panel("error")).to_contain_text("Couldn't verify the saved review")
            await expect(self.panel("msg-assistant")).to_have_count(0)
            await expect(self.panel("send")).to_be_disabled()
        await self.capture("return")
        if self.case in ("wire", "retry"):
            # A late-loaded question must not reclaim focus from the original action.
            await expect(self.ui("ws-title")).to_have_text("Question q1?")
            await self.page.evaluate("() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))")
            await expect(self.panel("dest-answer")).to_be_focused()

    async def generated(self):
        if self.case == "earlier":
            await expect(self.ui("scope-results")).to_have_attribute("data-state", "ready")
            await expect(self.ui("scope-line")).to_contain_text("benchmark v2")
            await expect(self.ui(BENCHMARK)).to_have_count(0)
            await self.ui("benchmark-tab-runs").click()
            await expect(self.ui("runs-row")).to_have_attribute("data-run-id", fx.RUN)
            await self.ui("runs-row").get_by_role("button").first.click()
            await self.open("ask-about-run", fx.RUN, fx.GROUP)
        else:
            await self.open(BENCHMARK, fx.RUN, fx.GROUP)
        await expect(self.panel("meta")).to_contain_text("v1")
        thread = a.Thread(self.story, fx.RUN)
        target = {"kind": "suggestion", "recommendation_id": fx.FIX, "label": "Open suggested fix"}
        await self.send(thread, "Which fix relates to net sales?", "This run: Review the net sales suggestion.", target)
        await self.capture("suggestion")
        thread.restore()
        await self.panel("dest-suggestion").click()
        card = self.page.locator(f'[data-recommendation-id="{fx.FIX}"]')
        await expect(card.get_by_test_id("g1e-fix-title")).to_contain_text("Related suggestion")
        await expect(card).to_have_attribute("data-state", "proposed")
        await self.capture("target")
        title = await card.get_by_test_id("g1e-fix-title").get_attribute("title")
        assert title
        if self.case == "earlier":
            thread.restore()
        await card.get_by_test_id("g1e-fix-ask").click()
        await expect(self.panel("context")).to_have_text(title)
        if self.case == "generated":
            focused = a.Thread(self.story, fx.RUN)
            await self.send(focused, "Is this applied?", "This run: The suggestion is proposed.", target, fix=fx.FIX)
            await self.panel("back-whole-run").click()
            await expect(self.panel("turn-focus")).to_have_text(title)
            a.remove_evidence(self.story)
            self.story.restore(focused.sid, json.dumps(focused.session | {"messages": []}))
            await self.panel("dest-suggestion").click()
            await expect(self.panel("error")).to_contain_text("Couldn't verify the saved review")
            await expect(self.panel("dest-suggestion")).to_have_count(0)
            await self.capture("proof-withheld")
            self.story.document = a.HOME + "&run=" + fx.RUN + "&tab=recommendations"
            await self.page.goto(fx.ORIGIN + self.story.document)
            await expect(self.ui("review-item")).to_contain_text(fx.QUESTION)
            await self.ui("review-item").scroll_into_view_if_needed()
            await expect(card).to_have_count(0)
            await self.capture("reopened")
            return
        await self.panel("back-whole-run").click()
        await expect(self.panel("context")).to_have_text("Whole run")


async def attempt(browser, assets, case, out):
    layout = PROJECTED.get(case, IMPORTED.get(case, case))
    width, height, theme = LAYOUTS.get(layout, LAYOUTS["desktop"])
    profile = measure.PROFILE | {
        "viewport": {"width": width, "height": height}, "color_scheme": theme,
        "device_scale_factor": 2 if layout == "zoom" else 1,
        "has_touch": case == "blocks-phone",
    }
    wire = a.recording("wire") if case in WIRE else None
    if wire:
        story = a.recorded_question(wire)
    elif case == "switch":
        story = a.two_benchmarks()
    elif case in ("earlier", "generated"):
        story = a.generated_run(earlier=case == "earlier")
    elif case in IMPORTED:
        story = a.imported()
    else:
        story = a.authored()
    story = a.Story(story.routes, story.document, advisor_enabled=True)
    ctx = await browser.new_context(**profile)
    errors = []

    async def intercept(route):
        req = route.request
        try:
            opted = req.url == fx.ORIGIN + a.TURN or req.method == "GET" and req.url.startswith(fx.ORIGIN + a.SESSIONS)
            if req.headers.get("genie-one-eval-reply-format") != ("blocks-v1" if opted else None):
                raise ValueError("unexpected review format header")
            response = story.reply(req.method, req.url, req.post_data, assets)
            if opted:
                await walk.release.wait()
            await route.fulfill(**response)
            if req.url == fx.ORIGIN + a.TURN:
                walk.delivered.set()
        except (Error, KeyError, TypeError, ValueError) as exc:
            path = req.url[len(fx.ORIGIN):] if req.url.startswith(fx.ORIGIN + "/") else "off-origin"
            errors.append(f"{req.method} {path}: {exc}")
            await route.abort("blockedbyclient")

    async def block_ws(ws):
        errors.append("blocked WebSocket")
        await ws.close()

    await ctx.route("**/*", intercept)
    await ctx.route_web_socket("**/*", block_ws)
    page = await ctx.new_page()
    page.on("pageerror", lambda e: errors.append(str(e)))
    page.on("crash", lambda _: errors.append("Chrome crash"))
    page.set_default_timeout(5000)
    walk = Walk(page, story, out, case)
    try:
        if case == "timeout":
            await page.clock.install()
        await page.goto(fx.ORIGIN + story.document, wait_until="domcontentloaded")
        if wire:
            await walk.wire(wire)
        elif case in PROJECTED:
            await walk.projected()
        elif case == "authoring":
            await walk.authoring()
        elif case == "switch":
            await walk.switch()
        elif case in IMPORTED:
            await walk.imported()
        elif case in LAYOUTS:
            await walk.flights()
        else:
            await walk.generated()
        story.check()
        if await page.evaluate("document.documentElement.classList.contains('dark')") != (theme == "dark"):
            raise AssertionError("Theme mismatch")
    except (Error, AssertionError, ValueError, TimeoutError) as exc:
        errors.append(await page.evaluate("""() => `Focused: ${document.activeElement?.tagName} ${
          document.activeElement?.dataset.testid ?? ''}`"""))
        errors.append(str(exc) or type(exc).__name__)
        walk.shots.append(f"{case}-failure.png")
        await page.screenshot(path=out / walk.shots[-1])
    finally:
        walk.release.set()
        await ctx.close()
    report = {
        "case": case, "screenshots": walk.shots, "errors": errors, "sends": len(story.turns),
        "restores": sum(m == "GET" and p.startswith(a.SESSIONS) for m, p in story.calls),
        "cancels": sum(m == "POST" and p.endswith("/cancel") for m, p in story.calls),
    }
    measure.emit(**report)
    return report


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenarios", nargs="+", choices=CASES, default=CASES)
    parser.add_argument("--out", type=Path, default=Path(tempfile.gettempdir()), help="external parent directory")
    args = parser.parse_args()
    base = args.out.resolve()
    if base.is_relative_to(a.ROOT):
        parser.error("--out must be outside the checkout")
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix="g1e-advisor-", dir=base))
    measure.emit(output=str(out))
    vite = await asyncio.create_subprocess_exec(
        "node", str(Path(__file__).with_name("advisor_build.mjs").resolve()), str(out),
        cwd=a.ROOT / "frontend", env={"PATH": os.environ["PATH"], "NODE_ENV": "production"},
    )
    if await vite.wait():
        raise SystemExit("Isolated Advisor build failed")
    assets, build = measure.build(out / "advisor-dist")
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(channel="chrome", headless=True, args=measure.CHROME_ARGS)
        measure.emit(chrome=browser.version, **build)
        results = [await attempt(browser, assets, case, out) for case in args.scenarios]
        report = {"chrome": browser.version, **build, "results": results}
        (out / "report.json").write_text(json.dumps(report, indent=2))
        await browser.close()
    return int(any(result["errors"] for result in results))


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
