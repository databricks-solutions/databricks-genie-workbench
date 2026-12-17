"""Intercepted Write in Chat journey, separate from the read-only timing lab.

python3 -B frontend/scripts/genie-one-eval-perf/write_journey.py --dist frontend/dist --out /tmp/write-check

Exercises the live ask → Right → accept_answer → new version path in
tests/journeys/test_chat_journey.py. No server, workspace, run or model.
"""

import argparse
import asyncio
import json
import re
import tempfile
from pathlib import Path
from uuid import UUID

import advisor_story as advisor
import fixtures as fx
import measure
import review_journey as flights
from playwright.async_api import async_playwright, expect
from scope_story import unique_fields

SID = UUID(int=81, version=4).hex
REF = UUID(int=82, version=4).hex
TRACE = "tr-" + "3" * 32
TURN = fx.API + "/chat/turn"
DRAFT = fx.API + "/question-sets/drafts/" + flights.DRAFT_ID
LIVE = fx.API + "/ask/live"
VERDICT = fx.API + "/ask/" + REF + "/verdict"
BENCHMARKS = fx.API + "/benchmarks"
ITEMS = BENCHMARKS + "/flight_checks/versions/1/items"
DATASET = "demo.lab.benchmark_flight_checks__b1"
NAME = "Scheduled and operated flights"
FIRST = "Create five questions that test the difference between scheduled and operated flights."
REVISE = "Make question 3 less ambiguous."
ORIGINAL = "How many flights were there in 2025?"
UPDATED = "How many scheduled flights actually operated in 2025?"
ANSWER = "Of 10 scheduled flights, 8 operated and 2 were cancelled."
QUESTIONS = (
    ("How many flights were scheduled in 2025?", "10 flights were scheduled."),
    ("How many scheduled flights were cancelled in 2025?", "2 flights were cancelled."),
    (ORIGINAL, None),
    ("What share of scheduled flights operated in 2025?", "80%."),
    ("How did the operated total change in 2026?", None),
)


def draft(revision):
    rows = [
        {
            "id": f"q{i}",
            "question": text,
            "expected_answer": answer,
            "expected_facts": [],
            "expected_sources": [],
            "origin": "chat",
        }
        for i, (text, answer) in enumerate(QUESTIONS, 1)
    ]
    if revision >= 3:
        rows[2].update(question=UPDATED)
    if revision == 4:
        rows[2].update(expected_answer=ANSWER, graded_by="42", verdict_trace_id=TRACE)
    return {
        "draft_id": flights.DRAFT_ID,
        "name": "Chat questions",
        "revision": revision,
        "owner": "42",
        "questions": rows,
        "created_at": flights.STAMP,
        "updated_at": flights.STAMP,
    }


def stream(*events):
    body = "".join(
        f"event: {event}\ndata: {json.dumps(data)}\n\n" for event, data in events
    )
    return {"content_type": "text/event-stream", "body": body}


class WriteStory:
    """Each user action arms only its known requests, consumed once. Never forward to a live host."""

    def __init__(self):
        self.assets = advisor.Story({}, flights.HOME)
        self.calls = []
        self.pending = {}
        self.initial = {}
        for path in (
            "/api/auth/me",
            "/api/models",
            fx.API + "/config",
            fx.API + "/availability",
            fx.API + "/scopes",
            BENCHMARKS,
            BENCHMARKS + "?runs=false",
        ):
            resource, _, query = path.partition("?")
            data = flights.timing_response(resource, {"runs": "false"} if query else {})
            self.initial[path] = {"json": data}

    def check(self):
        if self.pending:
            raise AssertionError(f"Missing requests: {list(self.pending)}")

    def reply(self, method, url, raw, assets):
        if not url.startswith(fx.ORIGIN + "/"):
            raise ValueError("blocked origin")
        path = url[len(fx.ORIGIN) :]
        if not path.startswith("/api/"):
            if path == flights.HOME and (method, path) in self.calls:
                raise ValueError("unexpected reload")
            response = self.assets.reply(method, url, raw, assets)
        elif method == "GET" and raw is None and path in self.initial:
            response = self.initial.pop(path)
        else:
            if (method, path) not in self.pending:
                raise ValueError(f"unarmed {method} {path}")
            # Reads follow the change; button notes may race their sibling read or edit.
            if (
                (("POST", VERDICT) in self.pending and path != VERDICT)
                or (
                    ("POST", DRAFT + "/save") in self.pending
                    and path != DRAFT + "/save"
                )
                or (("POST", TURN) in self.pending and path in (DRAFT, "/api/settings"))
            ):
                raise ValueError(f"premature {method} {path}")
            expected, response = self.pending[method, path]
            if expected is None:
                if raw is not None:
                    raise ValueError("unexpected request body")
            else:
                payload = json.loads(raw or "", object_pairs_hook=unique_fields)
                if json.dumps(payload, sort_keys=True) != json.dumps(
                    expected, sort_keys=True
                ):
                    raise ValueError(f"unexpected payload for {path}")
            del self.pending[method, path]
        self.calls.append((method, path))
        return response

    def change(self, revision):
        self.check()
        doc = draft(revision)
        binding = {"draft_id": flights.DRAFT_ID, "revision": revision}
        result = {"draft": doc, "changed": binding}
        if revision == 2:
            message, session, tool = FIRST, None, "add_questions"
            args = {
                "questions": [
                    {"question": q, **({"expected_answer": a} if a else {})}
                    for q, a in QUESTIONS
                ]
            }
            result["offered"] = {
                "action": "try_question",
                "draft_id": flights.DRAFT_ID,
                "question_id": "q1",
                "question": QUESTIONS[0][0],
            }
        elif revision == 3:
            message, session, tool = REVISE, SID, "edit_question"
            args = {"question_id": "q3", "question": UPDATED}
        else:
            raise ValueError("unexpected revision")
        body = {"message": message, "session_id": session, "notes": []}
        self.pending["POST", TURN] = (
            body,
            stream(
                ("session", {"session_id": SID}),
                ("step", {"label": "Preparing questions…"}),
                ("tool_call", {"tool": tool, "args": args}),
                ("tool_result", {"tool": tool, "result": result}),
                ("draft_changed", binding),
                ("done", {"needs_continuation": False}),
            ),
        )
        self.pending["GET", DRAFT] = None, {"json": doc}
        if revision == 2:
            # The first live offer resolves the workspace host for its link.
            self.pending["GET", "/api/settings"] = None, {"json": {}}

    def live(self):
        self.check()
        body = {
            "question": UPDATED,
            "draft_id": flights.DRAFT_ID,
            "question_id": "q3",
            "session_id": SID,
        }
        started = {
            "run_id": flights.CTRL_RUN,
            "question_id": "q3",
            "observation_ref": REF,
            "contamination": {"possibly": False, "marked_run_id": None},
        }
        done = {
            "observation_ref": REF,
            "trace_id": None,
            "trace_status": None,
            "status": "completed",
        }
        self.pending["POST", LIVE] = (
            body,
            stream(
                ("started", started),
                ("final_answer", {"text": "Of 10 scheduled flights…"}),
                ("final_answer", {"text": ANSWER}),
                ("done", done),
            ),
        )

    def note_turn(self, notes, text):
        body = {"message": "", "session_id": SID, "notes": notes}
        self.pending["POST", TURN] = (
            body,
            stream(
                ("session", {"session_id": SID}),
                ("message", {"content": text}),
                ("done", {"needs_continuation": False}),
            ),
        )

    def grade(self):
        self.check()
        verdict = {"verdict": "right"}
        self.pending["POST", VERDICT] = (
            verdict,
            {"json": dict(verdict, ref=REF, trace_id=TRACE, recorded=True)},
        )
        ref = {"question_id": "q3", "observation_ref": REF}
        edit = {"revision": 3, "edits": [dict(ref, op="accept_answer")]}
        self.pending["POST", DRAFT + "/edits"] = edit, {"json": draft(4)}
        self.note_turn(
            [
                dict(ref, kind="live_asked"),
                dict(ref, kind="live_answered", status="completed"),
                {
                    "kind": "verdict_recorded",
                    "observation_ref": REF,
                    "verdict": "right",
                },
            ],
            "Review the expected answer before saving.",
        )

    def save(self):
        self.check()
        saved = {
            "benchmark_id": "flight_checks",
            "version": 1,
            "question_set_ref": DATASET,
            "skipped": 0,
        }
        self.pending["POST", DRAFT + "/save"] = (
            {"revision": 4, "name": NAME},
            {"json": saved},
        )
        self.pending["GET", fx.API + "/asking-group?question_set_ref=" + DATASET] = (
            None,
            {
                "json": {"name": flights.GROUP, "group_id": None, "source": "default"},
            },
        )
        self.pending["GET", ITEMS] = (
            None,
            {"json": [dict(q, question_id=q["id"]) for q in draft(4)["questions"]]},
        )
        self.pending["GET", BENCHMARKS] = (
            None,
            {
                "json": [
                    {
                        "benchmark_id": "flight_checks",
                        "latest_version": 1,
                        "name": NAME,
                        "source": "authored",
                        "origin": "chat",
                        "owner": "42",
                        "question_set_ref": DATASET,
                        "created_at": flights.STAMP,
                        "saved_at": flights.STAMP,
                    }
                ]
            },
        )
        self.note_turn(
            [
                {
                    "kind": "draft_saved",
                    "draft_id": flights.DRAFT_ID,
                    "revision": 4,
                    "question_set_ref": DATASET,
                }
            ],
            "Open the benchmark to review this version.",
        )


async def check_composer(page):
    """A button can fit the viewport and still cover its neighbour's label."""
    bounds = await page.get_by_test_id("chat-composer").evaluate(
        """form => {
          const model = form.querySelector('button[aria-haspopup="listbox"]')
          const label = model.querySelector('span')
          const action = form.querySelector('[data-testid="chat-send"], [data-testid="chat-stop"]')
          const range = document.createRange()
          range.selectNodeContents(label)
          const text = range.getBoundingClientRect(), clip = label.getBoundingClientRect()
          const button = model.getBoundingClientRect(), target = action.getBoundingClientRect()
          return {action: action.dataset.testid, recipient: action.innerText,
            textWidth: Math.min(text.right, clip.right) - Math.max(text.left, clip.left),
            gap: target.left - Math.max(button.right, Math.min(text.right, clip.right))}
        }"""
    )
    assert bounds["textWidth"] > 1 and bounds["gap"] >= 0, bounds
    assert "assistant" in bounds["recipient"].lower(), bounds


async def walk(page, story, out):
    ui = page.get_by_test_id
    box, send = ui("chat-input"), ui("chat-send")
    toggle = ui("g1e-chat-workspace-toggle")
    row = page.locator('[data-testid="g1e-chat-draft-question"][data-question-id="q3"]')

    async def capture(name):
        story.check()
        await check_composer(page)
        await page.screenshot(path=out / f"{name}.png", animations="disabled")

    await page.goto(fx.ORIGIN + flights.HOME, wait_until="domcontentloaded")
    await ui("g1e-benchmarks-open").first.wait_for()
    await ui("g1e-face-chat").press("Enter")
    await expect(box).to_have_value("")
    await expect(send).to_contain_text("assistant")
    await capture("empty")
    await ui("g1e-chat-example").press("Enter")
    await expect(box).to_be_focused()
    assert await box.evaluate(
        "i => i.value.length > 0 && i.selectionEnd - i.selectionStart === i.value.length"
    )
    await page.keyboard.insert_text(FIRST)
    await expect(box).to_have_value(FIRST)
    await capture("edited-example")

    for revision, target in ((2, ORIGINAL), (3, UPDATED)):
        if revision == 3:
            await ui("g1e-chat-workspace-close").press("Enter")
            # Effective CSS viewport of a 1366x768 window at 200% zoom.
            original = page.viewport_size
            await page.set_viewport_size({"width": 683, "height": 384})
            await expect(ui("g1e-chat-face")).to_have_attribute("data-short-chat", "")
            await capture("compact-session")
            await page.set_viewport_size(original)
            await expect(ui("g1e-chat-face")).not_to_have_attribute("data-short-chat", "")
            await box.fill(REVISE)
        story.change(revision)
        async with page.expect_response(fx.ORIGIN + DRAFT):
            await send.press("Enter")
        await expect(ui("g1e-chat-draft-question")).to_have_count(5)
        await expect(row).to_contain_text(target)
        if await toggle.get_attribute("aria-expanded") == "false":
            await toggle.press("Enter")
        await expect(row).to_be_visible()
        await row.scroll_into_view_if_needed()
        await capture(f"revision-{revision}")

    await row.get_by_test_id("g1e-chat-draft-try-live").press("Enter")
    card = ui("g1e-live-answer").filter(has_text=UPDATED)
    await expect(card.get_by_test_id("g1e-live-first-ask")).to_contain_text("as you")
    await capture("live-offer")
    story.live()
    await card.get_by_test_id("g1e-live-ask").press("Enter")
    await expect(card.get_by_test_id("g1e-live-final")).to_have_text(ANSWER)
    story.grade()
    await card.get_by_test_id("g1e-live-right").press("Enter")
    await expect(card.get_by_test_id("g1e-answer-kept")).to_be_visible()
    await expect(ui("chat-assistant-message").last).to_contain_text("before saving")
    if await toggle.get_attribute("aria-expanded") == "false":
        await toggle.press("Enter")
    await row.locator("summary").first.press("Enter")
    await expect(row.get_by_test_id("g1e-next-run-check")).to_contain_text(
        "What the next run will check"
    )
    await expect(row.get_by_test_id("g1e-chat-draft-expected-answer")).to_contain_text(
        ANSWER
    )
    await row.get_by_test_id("g1e-next-run-check").scroll_into_view_if_needed()
    await capture("grading")
    await ui("g1e-chat-draft-benchmark-name").fill(NAME)
    story.save()
    async with page.expect_response(fx.ORIGIN + ITEMS):
        await ui("g1e-chat-draft-save").press("Enter")
    await expect(ui("g1e-chat-draft-saved-version")).to_contain_text(
        re.compile("version 1", re.IGNORECASE)
    )
    await expect(ui("g1e-chat-draft-save")).to_be_disabled()
    await expect(ui("chat-assistant-message").last).to_contain_text(
        "review this version"
    )
    await capture("saved")


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    base = args.out.resolve()
    if base.is_relative_to(advisor.ROOT) or base.is_relative_to(args.dist.resolve()):
        parser.error("--out must be outside the checkout and dist")
    assets, build = measure.build(args.dist)
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix="write-", dir=base))
    story, errors = WriteStory(), []

    async def intercept(route):
        req = route.request
        try:
            await route.fulfill(
                **story.reply(req.method, req.url, req.post_data, assets)
            )
        except (ValueError, KeyError, TypeError) as exc:
            errors.append(str(exc))
            await route.abort("blockedbyclient")

    async def block_ws(ws):
        errors.append("unexpected websocket")
        await ws.close()

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(channel="chrome", args=measure.CHROME_ARGS)
        ctx = await browser.new_context(**measure.PROFILE)
        await ctx.route("**/*", intercept)
        await ctx.route_web_socket("**/*", block_ws)
        page = await ctx.new_page()
        page.set_default_timeout(5000)
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.on("crash", lambda _: errors.append("Chrome crashed"))
        try:
            await walk(page, story, out)
        finally:
            await ctx.close()
            await browser.close()
            measure.emit(
                output=str(out),
                chrome=browser.version,
                errors=errors,
                requests=[
                    (method, path)
                    for method, path in story.calls
                    if path.startswith("/api/")
                ],
                **build,
            )
    if errors:
        raise AssertionError(errors)


if __name__ == "__main__":
    asyncio.run(main())
