"""Intercepted Advisor timings only. Run from the checkout with existing journey recordings:

python3 -B frontend/scripts/genie-one-eval-perf/advisor_timing.py --samples 1 --out /tmp
python3 -B frontend/scripts/genie-one-eval-perf/advisor_timing.py --samples 20 --out /tmp

Both commands use identical production assets and exercise both CPU/API profiles.
1 is smoke only. 20 excludes the first pair, reverses pair order every iteration and
retains every observation. No retry, server, live model, or changes to measure.py.
Two consecutive animation frames are a paint proxy, not INP. Recorded progress and
message+done are delivered 150 ms apart; Send times include this artificial interval.
"""

import argparse
import asyncio
import json
import math
import os
import tempfile
from collections import Counter
from hashlib import sha256
from pathlib import Path

import advisor_story as a
import fixtures as fx
import measure
from playwright.async_api import Error, async_playwright

COHORTS = {"native": (1, 0), "constrained": (2, 80)}
GAP_MS = 150
CLOSED = {"benchmark": ("home", "overview"), "question": ("question",)}
WARM_BARS = {
    "composer_warm": 1000,
    "typing": 100,
    "send_feedback": 100,
    "activity_to_paint": 100,
    "message_to_paint": 100,
    "done_to_paint": 100,
    "back": 300,
    "restore": 2000,
}
INTERACTIONS = (
    *WARM_BARS,
    "composer_cold",
    "send_status",
    "send_answer",
    "send_completion",
    "back_ready",
    "cancel_confirmation",
)


def schedule(samples):
    if samples not in (1, 20):
        raise ValueError("Expected one smoke or twenty samples")
    arms = ("off", "enabled")
    yield 0, arms
    if samples == 20:
        for i in range(1, 21):
            yield i, arms if i % 2 else arms[::-1]


def distribution(values):
    # Never publish quantiles for a surviving subset, even if 20 valid rows remain.
    valid = sum(type(x) in (int, float) and math.isfinite(x) and x >= 0 for x in values)
    if len(values) == valid == 20:
        return measure.summary(values)
    return measure.summary([]) | {"attempted": len(values), "successful": valid, "failed": len(values) - valid}


def digest(data):
    return sha256(json.dumps(data, sort_keys=True, allow_nan=False).encode()).hexdigest()


def closed_reads(calls):
    if any(method != "GET" or path.startswith(a.REVIEW) for method, path in calls):
        raise ValueError("Advisor request or write while closed")
    paths = sorted(path for _, path in calls if path.startswith("/api/"))
    return {"count": len(paths), "multiset_sha256": digest(paths)}


def check_api(calls, entries, delay):
    expected = Counter(fx.ORIGIN + path for _, path in calls if path.startswith("/api/"))
    api = [e for e in entries if e["name"].startswith(fx.ORIGIN + "/api/")]
    if Counter(e["name"] for e in api) != expected:
        raise ValueError("API timing mismatch")
    if any(e["responseStatus"] != 200 or e["responseEnd"] - e["startTime"] < delay - 1 for e in api):
        raise ValueError("Failed API or missing delay")


def cls(shifts):
    """Largest shift window: under 5 s, under 1 s apart, ignoring recent input."""
    start = previous = score = largest = 0
    for t, value, recent in shifts:
        if recent:
            continue
        if not score or t - previous >= 1000 or t - start >= 5000:
            start, score = t, 0
        previous = t
        score += value
        largest = max(largest, score)
    return largest


def arm_turn(story, wire, *, cancel=False):
    """Check the recorded oracle before arming one exact POST; Story binds the browser's turn ID."""
    req, stream, restored = wire["request"], wire["stream"], wire["restored"]
    session = json.loads(restored["body"])
    sid = session["session_id"]
    content_type = stream["headers"]["content-type"]
    body = stream["body"]
    if (
        stream["status"] != 200
        or stream["path"] != a.TURN
        or content_type.split(";")[0] != "text/event-stream"
        or restored["status"] != 200
        or restored["path"] != a.SESSIONS + sid
        or not body.endswith("\n\n")
    ):
        raise ValueError("Unexpected recorded response")
    events = []
    for frame in body.removesuffix("\n\n").split("\n\n"):
        tag, data = frame.split("\ndata: ")
        events.append((tag.removeprefix("event: "), json.loads(data)))
    if (
        len(events) < 4
        or events[0] != ("session", {"session_id": sid})
        or events[-1][0] != "done"
        or events[-1][1]["turn_id"] != req["turn_id"]
        or any(kind != "activity" for kind, _ in events[1:-2])
    ):
        raise ValueError("Unexpected recorded turn")
    if cancel:
        if session["active_turn_id"] != req["turn_id"] or session["messages"] or events[-2][0] != "error":
            raise ValueError("Expected a pending turn")
        # Replay only the pending prefix. The browser holds it open until the real Stop handler aborts.
        body = body[: body.index("event: error")]
    else:
        reply = session["messages"][-1]
        if (
            events[-2] != ("message", reply)
            or reply["verified"] is not True
            or not reply["evidence_citations"]
            or reply["turn_id"] != req["turn_id"]
            or events[-1][1]["status"] != "completed"
            or events[-3] != ("activity", {"label": "Verifying explanation..."})
        ):
            raise ValueError("Expected a verified reply matching the saved session")
    story.send(req, body, stream["status"], content_type)
    return session


# Only the next armed SSE fetch gets chunk boundaries. Playwright fulfills whole bodies.
# Pull on demand (no queue) so the clock starts as the app's reader receives each chunk,
# not at Python dispatch, HTTP headers or the start of the synthetic gap.
REPLAY = r"""({url, split, gap}) => {
  const original = window.fetch
  window.fetch = function(input, options) {
    const pending = original(input, options)
    if (new URL(input, location.href).href !== url || options?.method !== 'POST') return pending
    window.fetch = original
    return pending.then(async response => {
      const bytes = new Uint8Array(await response.arrayBuffer())
      let first = true
      const stream = new ReadableStream({
        async pull(controller) {
          if (first) {
            first = false
            if (split === null) {
              options.signal.addEventListener('abort', () => controller.close(), {once:true})
              lab.received.pending = performance.now()
              controller.enqueue(bytes)
            } else {
              lab.received.activity = performance.now()
              controller.enqueue(bytes.subarray(0, split))
            }
          } else if (split !== null) {
            await new Promise(resolve => setTimeout(resolve, gap))
            lab.received.message = lab.received.done = performance.now()
            controller.enqueue(bytes.subarray(split))
            controller.close()
          }
        }
      }, {highWaterMark:0})
      return new Response(stream, {headers: response.headers, status: response.status})
    })
  }
}"""


PROBE = r"""({journey, enabled, run, prompt, answer, citation}) => {
  const lab = window.lab = {marks:{}, received:{}, tasks:[], shifts:[]}
  for (const type of ['longtask', 'layout-shift']) {
    new PerformanceObserver(list => {
      for (const e of list.getEntries()) {
        if (type === 'longtask') lab.tasks.push([e.startTime, e.duration])
        else lab.shifts.push([e.startTime, e.value, e.hadRecentInput])
      }
    }).observe({type, buffered:true})
  }
  let originalURL
  const find = id => document.querySelector(`[data-testid="g1e-${id}"]`)
  const visible = el => el?.checkVisibility({opacityProperty:true, visibilityProperty:true})
    && el.getClientRects().length && !el.closest('[inert]')
  const ready = id => visible(find(id)) && !find(id).matches(':disabled,[aria-disabled=true],[readonly]')
  const has = (id, text) => visible(find(id)) && find(id).textContent.includes(text)
  const entry = id => enabled ? ready(id) : !find(id)
  const input = () => find('assistant-input')
  const composer = () => ready('assistant-input')
    && find('run-assistant')?.dataset.runId === run && has('assistant-context', 'Question q1? · Attempt 1')
  const editable = () => composer() && input() === document.activeElement
  const returned = () => location.href === originalURL && composer() && input().value === 'unsent'
    && !find('assistant-restore')
    && has('ws-title','Question q1?') && find('ws-repeat')?.dataset.repeat === '1'
  const verified = () => {
    const reply = find('assistant-msg-assistant')
    return visible(reply) && reply.dataset.verified === 'true' && reply.querySelector('p')?.textContent === answer
      && visible(find('assistant-verified-badge')) && find('assistant-evidence-cites')?.textContent.includes(citation)
  }
  const settled = () => verified() && !find('assistant-stop') && !find('assistant-activity')
    && ready('assistant-reset') && ready('assistant-dest-answer')
  const complete = () => settled() && has('run-assistant','Review answer available.')
  const question = () => new URLSearchParams(location.search).get('run') === run
    && has('ws-title','Question q1?') && find('ws-repeat')?.dataset.repeat === '1' && ready('ws-back')
    && !find('run-assistant')
  function watch(name, check, start = performance.now()) {
    let previous = false
    requestAnimationFrame(function frame() {
      // A missed transient status is unknown, never satisfied by the later cancellation turn.
      if (lab.marks.send_completion && (name === 'send_feedback' || name === 'send_status')) return
      if (name === 'back' && lab.backState) return
      const ok = !!check()
      if (ok && previous) {
        const end = performance.now()
        lab.marks[name] = {start, end}
      } else {
        previous = ok
        requestAnimationFrame(frame)
      }
    })
  }
  if (journey === 'benchmark') {
    watch('home', () => ready('benchmarks-open') && has('benchmarks-open','Flights Q1-Q2')
      && has('benchmarks-result','0%') && has('benchmarks-result','0 of 1')
      && !find('benchmark-ask-about-run') && !find('run-assistant'), 0)
  } else {
    watch('question', () => question() && entry('ws-explain-answer'), 0)
  }
  addEventListener('input', e => {
    if (e.target === input() && e.target.value === prompt && !lab.marks.typing)
      watch('typing', () => editable() && input().value === prompt && ready('assistant-send'))
  }, true)
  addEventListener('click', e => {
    const t = performance.now()
    switch (e.target.closest('button[data-testid]')?.dataset.testid) {
      case 'g1e-benchmarks-open':
        watch('overview', () => has('causes-review-note','2 questions still need review.')
          && has('level-headline-count','0 of 1 Certified or Defined right')
          && entry('benchmark-ask-about-run') && !find('run-assistant'), t)
        break
      case 'g1e-ws-explain-answer':
        watch(lab.marks.composer_cold ? 'composer_warm' : 'composer_cold', editable, t)
        break
      case 'g1e-assistant-send':
        if (lab.marks.send_completion) break
        watch('send_feedback', () => ready('assistant-stop') && has('assistant-msg-user',prompt)
          && (has('assistant-activity','Checking saved results...') || has('assistant-activity','Reviewing evidence...')
              || has('assistant-activity','Verifying explanation...')), t)
        watch('send_status', () => lab.received.activity != null && has('assistant-activity','Verifying explanation...'), t)
        watch('send_answer', () => lab.received.message != null && verified(), t)
        watch('send_completion', () => lab.received.done != null && complete(), t)
        break
      case 'g1e-assistant-dest-answer':
        originalURL = location.href
        watch('evidence', () => location.href !== originalURL && question(), t)
        break
      case 'g1e-ws-back':
        watch('back_ready', returned, t)
        watch('back', () => returned() && document.activeElement === find('assistant-dest-answer'), t)
        watch('restore', () => returned() && settled() && !has('run-assistant','Review answer available.'), t)
        break
      case 'g1e-assistant-stop':
        watch('cancel_confirmation', () => has('assistant-status-notice','Stopped.') && ready('assistant-send')
          && input().value === prompt && !find('assistant-msg-assistant') && !find('assistant-stop'), t)
    }
  }, true)
}"""


async def wait(page, *keys):
    await page.wait_for_function("keys => keys.every(k => k in lab.marks)", arg=keys)


async def interact(page, story, wire, row):
    def button(name):
        return page.get_by_test_id("g1e-assistant-" + name)

    async def send(record, cancel=False):
        session = arm_turn(story, record, cancel=cancel)
        # The only substitution in Story is an equal-length client UUID.
        prefix = record["stream"]["body"].partition("event: message")[0]
        await page.evaluate(
            REPLAY,
            {"url": fx.ORIGIN + a.TURN, "gap": GAP_MS, "split": None if cancel else len(prefix.encode())},
        )
        await button("send").click()
        return session["session_id"]

    for stage in ("composer_cold", "composer_warm"):
        row["stage"] = stage
        await page.get_by_test_id("g1e-ws-explain-answer").click()
        await wait(page, stage)
        if stage == "composer_cold":
            await page.keyboard.press("Escape")
            await button("input").wait_for(state="detached")
    row["stage"] = "typing"
    await button("input").press_sequentially(wire["request"]["message"], delay=35)
    await wait(page, "typing")
    if closed_reads(story.calls) != row["closed"]["question"]:
        raise ValueError("Opening or typing dispatched API calls")
    row["stage"] = "send"
    sid = await send(wire)
    await wait(page, "send_answer", "send_completion")
    story.check()
    row["stage"] = "evidence"
    await button("input").fill("unsent")
    story.restore(sid, wire["restored"]["body"])
    await button("dest-answer").click()
    await wait(page, "evidence")
    story.check()
    row["stage"] = "back"
    story.restore(sid, wire["restored"]["body"])
    await page.get_by_test_id("g1e-ws-back").click()
    await wait(page, "back_ready")
    row["stage"] = "restore"
    await wait(page, "restore")
    # A competing focus effect can run after the original action is restored.
    row["back_state"] = await page.evaluate("""async () => {
      await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))
      return lab.backState = {
        focused: document.activeElement?.dataset.testid === 'g1e-assistant-dest-answer',
        heading_focused: document.activeElement?.tagName === 'H1',
      }
    }""")
    story.check()
    row["stage"] = "cancel"
    await button("reset").click()
    await button("msg-assistant").wait_for(state="detached")
    pending = wire["interrupted"]
    await button("input").fill(pending["request"]["message"])
    sid = await send(pending, cancel=True)
    await page.wait_for_function("() => lab.received.pending != null")
    story.stop(sid)
    await button("stop").click()
    await wait(page, "cancel_confirmation")
    story.check()


def record(row, data, calls, delay):
    entries = data["entries"]
    check_api(calls, entries, delay)
    marks, received = data["marks"].copy(), data["received"]
    closed = CLOSED[row["journey"]]
    keys = closed
    if row["journey"] == "question" and row["arm"] == "enabled":
        keys += INTERACTIONS
        if not row.get("back_state", {}).get("focused"):
            marks.pop("back", None)
        for event, end in (
            ("activity", "send_status"),
            ("message", "send_answer"),
            ("done", "send_completion"),
        ):
            if event in received and end in marks:
                marks[event + "_to_paint"] = {"start": received[event], "end": marks[end]["end"]}
    times = {}
    for key in keys:
        mark = marks.get(key)
        times[key] = round(mark["end"] - mark["start"], 2) if mark and mark["end"] > mark["start"] else None
    initial = marks[closed[0]]["end"]
    reads = sum(method == "GET" and p.startswith("/api/") for method, p in calls)
    row.update(
        ms=times,
        app_reads=reads,
        restores=sum(p.startswith(a.SESSIONS) and m == "GET" for m, p in calls),
        sends=sum(p == a.TURN for _, p in calls),
        cancels=sum(p.endswith("/cancel") for _, p in calls),
        initial_js_decoded_bytes=sum(
            e["decodedBodySize"] for e in entries if e["name"].endswith(".js") and e["startTime"] < initial
        )
        or None,
        api_decoded_bytes=sum(
            e["decodedBodySize"] for e in entries if e["name"].startswith(fx.ORIGIN + "/api/")
        )
        or None,
        long_tasks=data["tasks"],
        cls=cls(data["shifts"]),
        shifts=data["shifts"],
    )


async def attempt(browser, assets, template, wire, cohort, arm, journey, iteration):
    cpu, delay = COHORTS[cohort]
    story = a.Story(template.routes, template.document, advisor_enabled=arm == "enabled")
    errors = []
    row = {
        "iteration": iteration,
        "kind": "sample" if iteration else "smoke",
        "cohort": cohort,
        "arm": arm,
        "journey": journey,
        "stage": "visit",
        "errors": errors,
    }
    ctx = await browser.new_context(**measure.PROFILE)

    async def intercept(route):
        req = route.request
        try:
            response = story.reply(req.method, req.url, req.post_data, assets)
            if delay and req.url.startswith(fx.ORIGIN + "/api/"):
                await asyncio.sleep(delay / 1000)
            await route.fulfill(**response)
        except (Error, KeyError, TypeError, ValueError):
            errors.append("blocked_request")
            await route.abort("blockedbyclient")

    async def block_ws(ws):
        errors.append("blocked_websocket")
        await ws.close()

    try:
        await ctx.route("**/*", intercept)
        await ctx.route_web_socket("**/*", block_ws)
        reply = json.loads(wire["restored"]["body"])["messages"][-1]
        config = {
            "journey": journey,
            "enabled": arm == "enabled",
            "run": wire["request"]["run_id"],
            "prompt": wire["request"]["message"],
            "answer": reply["content"],
            "citation": reply["evidence_citations"][0]["label"],
        }
        await ctx.add_init_script(script=f"({PROBE})({json.dumps(config)})")
        page = await ctx.new_page()
        if cpu != 1:
            cdp = await ctx.new_cdp_session(page)
            await cdp.send("Emulation.setCPUThrottlingRate", {"rate": cpu})
        page.on("pageerror", lambda _: errors.append("page_error"))
        page.on("crash", lambda _: errors.append("crash"))
        page.set_default_timeout(6000)
        await page.goto(fx.ORIGIN + story.document, wait_until="domcontentloaded")
        row["closed"] = {}
        for key in CLOSED[journey]:
            row["stage"] = key
            if key == "overview":
                await page.get_by_test_id("g1e-benchmarks-open").click()
            await wait(page, key)
            # Cumulative snapshots catch a request moved from Overview onto the Home critical path.
            await page.wait_for_load_state("networkidle")
            row["closed"][key] = closed_reads(story.calls)
        if journey == "question" and arm == "enabled":
            await interact(page, story, wire, row)
        row["stage"] = "record"
        data = await page.evaluate("""async () => {
          await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))
          return {...lab, entries:performance.getEntriesByType('resource').map(e => e.toJSON())}
        }""")
        record(row, data, story.calls, delay)
        row["stage"] = "finished"
    except (Error, AssertionError, KeyError, TypeError, ValueError) as exc:
        # Playwright exceptions can include user text, query strings, HTML and IDs.
        errors.append(type(exc).__name__)
        if row["stage"] != "visit" and not page.is_closed() and "crash" not in errors:
            row["visible_controls"] = await page.evaluate("""() => [
              'causes-review-note', 'level-headline-count', 'benchmark-ask-about-run', 'ws-title',
              'ws-explain-answer', 'assistant-input', 'assistant-activity', 'assistant-restore',
              'assistant-error', 'assistant-stop', 'assistant-verified-badge', 'assistant-status-notice'
            ].filter(id => document.querySelector(`[data-testid=g1e-${id}]`)?.checkVisibility())""")
    finally:
        await ctx.close()
    return row


def summarize(rows):
    report = {}
    for journey, cold in CLOSED.items():
        arms = {}
        for arm in ("off", "enabled"):
            group = [r for r in rows if r["iteration"] and r["arm"] == arm and r["journey"] == journey]
            if group and [r["iteration"] for r in group] != list(range(1, 21)):
                raise ValueError("Missing, duplicated or reordered observation")
            keys = cold + (INTERACTIONS if journey == "question" and arm == "enabled" else ())
            ms = {k: distribution([None if r["errors"] else r["ms"][k] for r in group]) for k in keys}
            arms[arm] = {
                "ms": ms,
                "p75_over_bar": [
                    k for k, bar in WARM_BARS.items() if k in ms and ms[k]["complete"] and ms[k]["p75"] > bar
                ],
                "unknown": [k for k in keys if not ms[k]["complete"]],
                "initial_js_decoded_bytes": distribution([r.get("initial_js_decoded_bytes") for r in group]),
                "cls_over_bar": [r["iteration"] for r in group if r.get("cls") is not None and r["cls"] > 0.1],
            }
        flags = []
        for key in cold:
            before, after = (arms[arm]["ms"][key]["p95"] for arm in ("off", "enabled"))
            if before is not None and after is not None and after > before * 1.1 and after - before > 50:
                flags.append(key)
        report[journey] = {"arms": arms, "closed_p95_regressions": flags}
    return report


def output_dir(parent):
    base = parent.resolve()
    if base.is_relative_to(a.ROOT):
        raise ValueError("--out must be outside the checkout")
    base.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix="g1e-advisor-timing-", dir=base))


async def builds(out):
    # Only GET /config varies. Test the ordinary entry in both arms.
    process = await asyncio.create_subprocess_exec(
        "node", str(Path(__file__).with_name("advisor_build.mjs").resolve()), str(out),
        cwd=a.ROOT / "frontend", env={"PATH": os.environ["PATH"], "NODE_ENV": "production"},
    )
    if await process.wait():
        raise SystemExit("Isolated build failed")
    candidate = measure.build(out / "advisor-dist")
    return {"off": candidate, "enabled": candidate}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", choices=(1, 20), default=1, type=int)
    parser.add_argument(
        "--out", type=Path, default=Path(tempfile.gettempdir()), help="external parent directory"
    )
    args = parser.parse_args()
    try:
        out = output_dir(args.out)
    except ValueError as exc:
        parser.error(str(exc))
    measure.emit(output=str(out))
    wire = a.recording("wire")
    templates = {"benchmark": a.authored(), "question": a.recorded_question(wire)}
    arms = await builds(out)
    report = {
        "mode": "smoke" if args.samples == 1 else "timed",
        "profile": measure.PROFILE,
        "cohorts": {k: {"cpu_rate": cpu, "api_delay_ms": delay} for k, (cpu, delay) in COHORTS.items()},
        "builds": {k: v[1] for k, v in arms.items()},
        "runner_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
        "fixture_sha256": digest([wire, *(s.routes for s in templates.values())]),
        "gap_ms": GAP_MS,
        "paint": "Two consecutive animation frames. Message and done delivered together after simulated gap.",
        "cancellation": "Recorded pending prefix held open until Stop; synthetic confirmed cancellation.",
        "unknown": ["transfer_bytes", "warehouse_reads", "sql_statements", "managed_processing_ms", "cost"],
        "model_calls": 0,
        "bars_ms": WARM_BARS,
        "observations": [],
        "summaries": {},
        "status": "incomplete",
    }
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(channel="chrome", headless=True, args=measure.CHROME_ARGS)
        report["chrome"] = browser.version
        try:
            for cohort in COHORTS:
                rows = []
                for i, order in schedule(args.samples):
                    pair = {}
                    for arm in order:
                        for journey, template in templates.items():
                            row = await attempt(browser, arms[arm][0], template, wire, cohort, arm, journey, i)
                            if not row["errors"] and pair.setdefault(journey, row["closed"]) != row["closed"]:
                                row["errors"].append("closed_reads_differ")
                            rows.append(row)
                            report["observations"].append(row)
                            measure.emit(**row)
                            if row["errors"]:
                                return 1
                if args.samples == 20:
                    report["summaries"][cohort] = summarize(rows)
            report["status"] = "finished"
        finally:
            (out / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False))
            await browser.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
