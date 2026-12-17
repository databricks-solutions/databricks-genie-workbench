"""Offline Chrome lab. From the repo root, with Python Playwright and Chrome already installed:

python3 -B frontend/scripts/genie-one-eval-perf/measure.py --dist frontend/dist --suite smoke --samples 1
python3 -B frontend/scripts/genie-one-eval-perf/measure.py --baseline /tmp/before --candidate frontend/dist --suite priority --samples 20
python3 -B frontend/scripts/genie-one-eval-perf/measure.py --dist /tmp/before --suite generated --samples 1
python3 -B frontend/scripts/genie-one-eval-perf/measure.py --baseline /tmp/before --candidate frontend/dist --suite authored --samples 20 --constrained

JSONL to stdout. Times in ms from navigation or captured input, not field INP.
Request windows end at each marker (Home windows overlap); body_ms is responseEnd,
not JSON parsing. Journey counts include setup and reads after a marker.
Generated is separate: one smoke or >=20 samples. Timed suites alternate builds
after one excluded smoke each. Any failed journey invalidates
all its markers for that attempt. Checkout metadata describes invocation, not dist provenance.
"""

import argparse
import asyncio
import json
import platform
import re
import subprocess
from collections import Counter, defaultdict
from hashlib import sha256
from math import ceil
from pathlib import Path
from statistics import median
from urllib.parse import parse_qsl, unquote, urlsplit

import fixtures as fx
import generated as gen
from playwright.async_api import Error, async_playwright

CHROME_ARGS = ["--disable-background-networking", "--host-resolver-rules=MAP * ~NOTFOUND"]
PROFILE = dict(viewport=dict(width=1366, height=768), color_scheme="light", reduced_motion="reduce",
               locale="en-US", timezone_id="UTC", offline=True, service_workers="block")
STATIC = re.compile(r"/(?:index\.html|favicon\.svg|assets/[\w.-]+\.(?:js|css|svg|png|webp)|fonts/[\w.-]+\.woff2)")
# The app preloads optional fonts even when public/fonts is absent. Preserve browser fallback.
FONT = re.compile(r"/fonts/(?:CabinetGrotesk-(?:Bold|Extrabold)|GeneralSans-(?:Regular|Medium|Semibold)|JetBrainsMono-(?:Regular|Medium))\.woff2")

# Each trigger starts its own clock. Markers sharing a trigger are independent.
VISITS = {"review": "", "summary": "&run=" + fx.RUN, "scope": "&new_scope=1", "chat": ""}
STEPS = {
    "review": {"visit": ["home_open", "home_result"], "g1e-benchmarks-open": ["overview"],
               "g1e-causes-wrong": ["incorrect"], "g1e-q-open": ["detail"], "g1e-ws-open-fix": ["fix"]},
    "summary": {"visit": ["summary"]},
    "scope": {"visit": ["catalog"], "g1e-scope-tree-search": ["matches"]},
    "chat": {"g1e-face-chat": ["composer"], "chat-input": ["send_ready"]},
}
AUTHORED = {"authored_review": {
    "visit": ["authored_fixes"], "g1e-review-open": ["first_q2"], "g1e-ws-back": ["first_back"],
    "warm:g1e-review-open": ["warm_q2"], "warm:g1e-ws-back": ["warm_back"],
}}
AUTHORED_READS = {
    **dict.fromkeys(("first_q2", "warm_q2"), "/runs/:run/questions/:question"),
    **dict.fromkeys(("authored_fixes", "first_back", "warm_back"), "/runs/:run/recommendations?include_review"),
}


def steps_for(journey):
    return STEPS.get(journey) or AUTHORED.get(journey) or gen.STEPS[journey]


def probe(journey):
    args = json.dumps([steps_for(journey), fx.RUN, fx.FIX, fx.QUESTION, fx.GROUP])
    extra = gen.probe() if journey in gen.STEPS else ""
    if journey in AUTHORED:
        import review_journey as flights
        extra = flights.timing_probe()
    return r"""(([steps, run, fix, question, owner]) => {
      const find = id => document.querySelector(`[data-testid="${id}"]`)
      const visible = el => el && el.checkVisibility({opacityProperty:true, visibilityProperty:true})
        && el.getClientRects().length && !el.closest('[inert]')
      const has = (id, text='') => visible(find(id)) && find(id).innerText.includes(text)
      const ready = id => has(id) && !find(id).matches(':disabled,[aria-disabled=true],[readonly]')
      const current = () => new URLSearchParams(location.search).get('run') === run
      const score = () => has('g1e-headline-pct','50%') && has('g1e-headline-count','1 of 2 right')
        && ready('g1e-causes-wrong') && find('g1e-causes-wrong').tagName === 'BUTTON'
      const checks = {
        home_open: () => ready('g1e-benchmarks-open') && has('g1e-benchmarks-open','Quarterly sales')
          && find('g1e-benchmarks-row')?.dataset.benchmarkId === 'sales'
          && find('g1e-benchmarks-version')?.innerText === '4',
        home_result: () => has('g1e-benchmarks-result','50%') && has('g1e-benchmarks-result','1 of 2'),
        overview: () => new URLSearchParams(location.search).get('benchmark') === 'sales'
          && has('g1e-benchmark-panel-overview','Version 4') && score(),
        summary: () => current() && has('g1e-summary') && score(),
        incorrect: () => current() && document.querySelectorAll('[data-testid=g1e-q-row]').length === 1
          && find('g1e-q-row').dataset.questionId === 'q1' && ready('g1e-q-open') && has('g1e-q-open',question),
        detail: () => current() && has('g1e-ws-title',question) && has('g1e-ws-answer','Wrong')
          && has('g1e-ws-expected-answer','$4.2 million') && has('g1e-ws-answered-text','$4.5 million'),
        fix: () => current() && find('g1e-fix-card')?.dataset.recommendationId === fix
          && has('g1e-fix-title','Net sales') && has('g1e-fix-owner',owner)
          && ready('g1e-fix-question-link') && has('g1e-fix-question-link',question),
        catalog: () => ready('g1e-scope-tree-search') && has('g1e-scope-tree-node','demo'),
        matches: () => ready('g1e-scope-tree-search') && find('g1e-scope-tree-search') === document.activeElement
          && document.activeElement.value === 'sales' && ready('g1e-scope-tree-search-checkbox')
          && find('g1e-scope-tree-search-result')?.dataset.ref === 'demo.lab.sales_0',
        composer: () => ready('chat-input') && has('chat-send') && /assistant/i.test(find('chat-send').innerText),
        send_ready: () => find('chat-input')?.value === 'sales' && ready('chat-send'),
      }
      const lab = window.lab = {marks:{}, starts:{}, stale:false, tasks:[], shifts:[]}
      for (const type of ['longtask','layout-shift']) {
        new PerformanceObserver(list => {
          for (const e of list.getEntries()) {
            if (type === 'longtask') lab.tasks.push([e.startTime,e.duration])
            else lab.shifts.push([e.startTime,e.value,e.hadRecentInput])
          }
        }).observe({type, buffered:true})
      }
      let active = [], prior = {}
      function start(id, t) {
        if (steps['warm:'+id] && steps[id].every(k => k in lab.marks)) id = 'warm:'+id
        active = steps[id] || []
        for (const key of active) lab.starts[key] = t
      }
      start('visit',0)
      addEventListener('click', e => {
        const id = e.target.closest('button[data-testid]')?.dataset.testid
        if (steps[id]) start(id, performance.now())
      }, true)
      addEventListener('input', e => {
        active = []
        if (e.target.value === 'sales') start(e.target.dataset.testid, performance.now())
      }, true)
      // Two consecutive rendered frames. Keep checking for stale replacement until departure.
      lab.sample = t => {
        for (const key of active) {
          const ok = !!checks[key]()
          if (ok && prior[key]) lab.marks[key] ??= t
          if (!ok && key in lab.marks) lab.stale = true
          prior[key] = ok
        }
      }
      """ + extra + r"""
      requestAnimationFrame(function frame() {
        lab.sample(performance.now())
        requestAnimationFrame(frame)
      })
    })(""" + args + ")"


def resolve(method, url, assets, journey=None):
    u = urlsplit(url)
    if method != "GET" or u.scheme != "https" or u.netloc != "eval.invalid":
        raise ValueError("blocked")
    path = unquote(u.path)
    if path.startswith("/api/"):
        pairs = parse_qsl(u.query, keep_blank_values=True)
        if len(dict(pairs)) != len(pairs):
            raise ValueError("duplicate_parameter")
        if journey in gen.STEPS:
            return gen.route(path, dict(pairs), journey)
        if journey in AUTHORED:
            import review_journey as flights
            return flights.timing_response(path, dict(pairs))
        return fx.response(path, dict(pairs))
    if path == "/":
        path = "/index.html"
    if path in assets:
        return assets[path]
    if FONT.fullmatch(path):
        return None
    raise ValueError("unhandled_asset")


def family(url, journey=None):
    u = urlsplit(url)
    path = unquote(u.path)
    if journey in gen.STEPS:
        return gen.family(path, dict(parse_qsl(u.query, keep_blank_values=True)), journey)
    keys = sorted(k for k, _ in parse_qsl(u.query))
    if journey in AUTHORED:
        import review_journey as flights
        name = path.removeprefix(fx.API).replace(flights.RUN, ":run").replace(flights.Q2_ID, ":question")
        return name + ("?" + "&".join(keys) if keys else "")
    if (path not in fx.GET and path != fx.API + "/scopes/assets") or set(keys) - {"kind", "q", "limit", "runs", "per_set", "include_review"}:
        return "unhandled"
    if path == fx.API + fx.PATH + "/recommendations" and keys == ["include_review"]:
        keys = []
    name = path.removeprefix(fx.API).replace(fx.PATH, "/runs/:run")
    name = name.replace("/questions/q1", "/questions/:question").replace("/sales/versions", "/:benchmark/versions")
    return name + ("?" + "&".join(keys) if keys else "")


def window(entries, start, end, journey=None):
    """Resource Timing has one entry per dispatch, regardless of response clones."""
    calls = []
    js_bytes = 0
    for e in sorted(entries, key=lambda entry: entry["startTime"]):
        if not start <= e["startTime"] < end:
            continue
        if urlsplit(e["name"]).path.endswith(".js"):
            js_bytes += e["decodedBodySize"]
        if not e["name"].startswith(fx.ORIGIN + "/api/"):
            continue
        calls.append({
            "family": family(e["name"], journey), "dispatch_ms": round(e["startTime"] - start, 1),
            "headers_ms": round(e["responseStart"] - start, 1) if e["responseStart"] else None,
            "body_ms": round(e["responseEnd"] - start, 1) if e["responseEnd"] else None,
            "decoded_bytes": e["decodedBodySize"],
        })
    return dict(first_dispatch_ms=calls[0]["dispatch_ms"] if calls else None, requests=calls,
                counts=Counter(c["family"] for c in calls), js_decoded_bytes=js_bytes)


def summary(samples, requested=20):
    values = sorted(v for v in samples if v is not None)
    n = len(values)
    return dict(attempted=len(samples), successful=n, failed=len(samples) - n,
                complete=n >= 20 and n == len(samples) == requested,
                median=median(values) if n else None, minimum=min(values, default=None), maximum=max(values, default=None),
                p75=values[ceil(n * .75) - 1] if n >= 20 else None,
                p95=values[ceil(n * .95) - 1] if n >= 20 else None)


def scorecard(key, markers, requested):
    """Dispatch means the required read, not whatever happens to fire first."""
    family_name = {
        "home_open": "/benchmarks?runs", "home_result": "/benchmarks",
        "overview": "/benchmarks?runs", "incorrect": "/runs/:run",
        "detail": "/runs/:run/questions/:question", "fix": "/runs/:run/recommendations",
        "summary": "/runs/:run", "catalog": "/scopes/assets?kind&limit", "matches": "/scopes/assets?limit&q",
        **gen.READS,
        **AUTHORED_READS,
    }.get(key)
    report = summary([m["ms"] if m else None for m in markers], requested)
    valid = [m for m in markers if m]
    dispatch = [next((r["dispatch_ms"] for r in m["requests"] if r["family"] == family_name), None) for m in valid]
    report["dispatch_p75_ms"] = summary(dispatch, requested)["p75"]
    report["median_js_bytes"] = median(m["js_decoded_bytes"] for m in valid) if valid else None
    if key == "matches":
        report["reply_to_render_p75_ms"] = summary([m["reply_to_render_ms"] for m in valid], requested)["p75"]
    if key in gen.READS or key in AUTHORED_READS or key in ("return_question", "return_list"):
        for field in ("feedback_ms", "reply_to_render_ms"):
            report[field.removesuffix("_ms") + "_p75_ms"] = summary([m.get(field) for m in valid], requested)["p75"]
    return report


def overlapping_read(entries):
    """Compare exact requests within one isolated journey, not the sanitized family labels."""
    previous = {}
    for entry in sorted(entries, key=lambda e: e["startTime"]):
        if not entry["name"].startswith(fx.ORIGIN + "/api/"):
            continue
        url = urlsplit(entry["name"])
        key = unquote(url.path), tuple(sorted(parse_qsl(url.query, keep_blank_values=True)))
        if previous.get(key, 0) > entry["startTime"]:
            return True
        previous[key] = entry["responseEnd"]
    return False


def record(result, data):
    entries = data["entries"]
    errors = result["errors"]
    journey = result["journey"]
    if data["stale"]:
        errors.append("stale")
    if window(entries, 0, float("inf"), journey)["counts"] != result["counts"]:
        errors.append("incomplete_request_timing")
    if any(e.get("responseStatus") != 200 for e in entries if e["name"].startswith(fx.ORIGIN + "/api/")):
        errors.append("api_failure")
    delay = result.get("api_delay_ms", 0)
    if delay and any(e["responseEnd"] - e["startTime"] < delay - 1 for e in entries
                     if e["name"].startswith(fx.ORIGIN + "/api/")):
        errors.append("missing_api_delay")
    if (journey in gen.STEPS or journey in AUTHORED) and overlapping_read(entries):
        errors.append("overlapping_read")
    if journey in AUTHORED:
        # A populated list can render before focus is restored. Report these independently.
        result["restored"] = data["restored"]
        if result["counts"].get(AUTHORED_READS["first_q2"]) != 2:
            errors.append("authored_detail_fanout")
    if journey == "scope_fixes":
        requests = [e["name"] for e in entries if e["name"].endswith("/recommendations")]
        if len(requests) != gen.SCOPE_RUNS or len(set(requests)) != gen.SCOPE_RUNS:
            errors.append("scope_fix_fanout")
    result.update(long_tasks=data["tasks"], layout_shifts=data["shifts"])
    markers = result["markers"]
    for names in steps_for(journey).values():
        for key in names:
            start, end = data["starts"].get(key), data["marks"].get(key)
            if start is None or end is None or end <= start:
                errors.append("missing:" + key)
                continue
            markers[key] = dict(ms=round(end - start, 1), navigation_offset_ms=round(start, 1),
                                **window(entries, start, end, journey))
            if journey in gen.STEPS or journey in AUTHORED:
                marker = markers[key]
                cue = data["feedback"].get(key)
                marker["feedback_ms"] = round(cue - start, 1) if cue is not None else None
                read = AUTHORED_READS.get(key) or gen.READS.get(key)
                replies = [r["body_ms"] for r in marker["requests"] if r["family"] == read]
                if journey in AUTHORED and len(replies) != 1:
                    errors.append("authored_request_mismatch:" + key)
                reply = replies[0] if len(replies) == 1 else None
                marker["reply_to_render_ms"] = (round(marker["ms"] - reply, 1)
                                                if reply is not None and reply <= marker["ms"] else None)
    if "matches" in markers:
        reads = markers["matches"]["requests"]
        if (len(reads) != 1 or reads[0]["family"] != "/scopes/assets?limit&q"
                or not reads[0]["body_ms"] or reads[0]["body_ms"] - reads[0]["dispatch_ms"] < fx.ASSET_DELAY_MS - 1):
            errors.append("invalid_search_timing")
        else:
            markers["matches"]["reply_to_render_ms"] = round(markers["matches"]["ms"] - reads[0]["body_ms"], 1)


async def attempt(browser, assets, journey, *, api_delay_ms=0, cpu_rate=1):
    ctx = await browser.new_context(**PROFILE)
    errors, dispatched, fallback = [], Counter(), set()

    async def intercept(route):
        request = route.request
        try:
            body = resolve(request.method, request.url, assets, journey)
        except ValueError as exc:
            errors.append(str(exc) if str(exc) in {"unhandled_api", "unhandled_asset"} else "blocked")
            return await route.abort("blockedbyclient")
        if body is None:
            fallback.add(urlsplit(request.url).path)
            return await route.fulfill(status=404)
        if isinstance(body, bytes):
            suffix = Path(urlsplit(request.url).path).suffix
            mime = {".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml",
                    ".woff2": "font/woff2", ".webp": "image/webp", ".png": "image/png"}
            return await route.fulfill(body=body, content_type=mime.get(suffix, "text/html; charset=utf-8"))
        dispatched[family(request.url, journey)] += 1
        if api_delay_ms:
            await asyncio.sleep(api_delay_ms / 1000)
        if urlsplit(request.url).path == fx.API + "/scopes/assets":
            await asyncio.sleep(fx.ASSET_DELAY_MS / 1000)
        await route.fulfill(json=body)

    async def block_socket(ws):
        errors.append("websocket")
        await ws.close()

    result = dict(journey=journey, markers={}, errors=errors, counts=dispatched, api_delay_ms=api_delay_ms)
    stage = "visit"
    try:
        await ctx.route("**/*", intercept)
        await ctx.route_web_socket("**/*", block_socket)
        await ctx.add_init_script(script=probe(journey))
        page = await ctx.new_page()
        if cpu_rate != 1:
            cdp = await ctx.new_cdp_session(page)
            await cdp.send("Emulation.setCPUThrottlingRate", {"rate": cpu_rate})
        page.on("pageerror", lambda _: errors.append("page_error"))
        page.set_default_timeout(6000)
        if journey in AUTHORED:
            import review_journey as flights
            visit = "&benchmark=" + flights.BENCH_ID + "&tab=fixes"
        else:
            visit = gen.visit(journey) if journey in gen.STEPS else VISITS[journey]
        await page.goto(fx.ORIGIN + "/?view=genie-one-eval" + visit, wait_until="domcontentloaded")
        if journey == "chat":
            await page.get_by_test_id("g1e-benchmarks-open").wait_for()
        for stage, keys in steps_for(journey).items():
            if stage != "visit":
                button = stage.removeprefix("warm:")
                trigger = page.get_by_test_id(button)
                if journey in AUTHORED and button == "g1e-review-open":
                    await trigger.filter(has_text="Review ground truth").click()
                elif stage in ("chat-input", "g1e-scope-tree-search"):
                    await trigger.press_sequentially("sales", delay=65)
                elif stage == "g1e-bench-version":
                    await trigger.select_option("1")
                elif journey == "generated_review" and stage == "g1e-q-open":
                    await trigger.filter(has_text=re.compile("^" + re.escape(fx.QUESTION) + "$")).click()
                else:
                    await trigger.click()
            await page.wait_for_function("keys => keys.every(k => k in lab.marks)", arg=keys)
        data = await page.evaluate("""async () => {
          await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))
          return {...lab, sample:undefined, entries:performance.getEntriesByType('resource').map(e => e.toJSON())}
        }""")
        record(result, data)
    except Error as exc:
        errors.append(f"{stage}:{type(exc).__name__}")
    finally:
        await ctx.close()
    result["fallback_fonts"] = len(fallback)
    return result


def fingerprint(files):
    return sha256(b"".join(name.encode() + b"\0" + sha256(data).digest()
                           for name, data in sorted(files.items()))).hexdigest()


def checkout():
    def git(*args):
        return subprocess.check_output(["git", *args])

    paths = git("ls-files", "-co", "--exclude-standard", "-z", "--", "frontend/src", "frontend/public",
                "frontend/index.html", "frontend/package*.json", "frontend/vite.config.*", "frontend/tsconfig*.json")
    inputs = {p: Path(p).read_bytes() for p in paths.decode().split("\0") if p and Path(p).is_file()
              and not Path(p).is_symlink() and not Path(p).name.startswith(".env")}
    return dict(revision=git("rev-parse", "HEAD").decode().strip(), dirty=bool(git("status", "--porcelain")),
                frontend_inputs_sha256=fingerprint(inputs))


def build(dist):
    root = dist.resolve()
    assets = {}
    for pattern in ("index.html", "favicon.svg", "assets/*", "fonts/*"):
        for path in root.glob(pattern):
            name = "/" + path.relative_to(root).as_posix()
            if STATIC.fullmatch(name) and path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(root):
                assets[name] = path.read_bytes()
    entry = re.search(rb'src="(/assets/[\w.-]+\.js)"', assets.get("/index.html", b""))
    if not entry or entry[1].decode() not in assets:
        raise SystemExit("Expected a local compiled Vite dist with index.html and its entry chunk")
    return assets, dict(dist_sha256=fingerprint(assets), entry_sha256=sha256(assets[entry[1].decode()]).hexdigest(),
                        dist_bytes=sum(map(len, assets.values())))


def emit(**data):
    print(json.dumps(data, allow_nan=False, separators=(",", ":")), flush=True)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", "--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--suite", choices=("smoke", "priority", "generated", "authored"), default="smoke")
    parser.add_argument("--constrained", action="store_true", help="2x CPU slowdown and 80 ms added to each API response")
    parser.add_argument("--samples", type=int)
    args = parser.parse_args()
    generated = args.suite == "generated"
    authored = args.suite == "authored"
    journeys = gen.STEPS if generated else AUTHORED if authored else STEPS
    cpu_rate, api_delay_ms = (2, 80) if args.constrained else (1, 0)
    n = args.samples if args.samples is not None else (20 if args.suite == "priority" else 1)
    if not ((n == 1 and args.suite != "priority") or (n >= 20 and args.suite != "smoke")):
        parser.error("smoke requires 1 sample; priority requires >=20; generated and authored require 1 or >=20")
    arms = {"baseline": build(args.dist)}
    if args.candidate:
        if args.dist.resolve() == args.candidate.resolve():
            parser.error("comparison requires separate baseline and candidate directories")
        arms["candidate"] = build(args.candidate)
    samples = defaultdict(list)
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(channel="chrome", headless=True, args=CHROME_ARGS)
        extra = {"suite": args.suite, "samples": n, "api_delay_ms": api_delay_ms}
        if authored:
            import review_journey as flights
            extra["authored_sha256"] = sha256(Path(flights.__file__).read_bytes()).hexdigest()
        if generated:
            import scope_story
            extra.update({
                "generated_delay_ms": api_delay_ms, "suggestions": gen.COUNT,
                "generated_sha256": sha256(Path(gen.__file__).read_bytes()).hexdigest(),
                "scope_story_sha256": sha256(Path(scope_story.__file__).read_bytes()).hexdigest(),
            })
        emit(kind="profile", chrome=browser.version, os=platform.system(), release=platform.release(),
             arch=platform.machine(), cpu="native" if cpu_rate == 1 else f"{cpu_rate}x slowdown",
             cache="fresh routed context", transfer_bytes=None,
             **PROFILE, checkout=checkout(), builds={k: v[1] for k, v in arms.items()},
             runner_sha256=sha256(Path(__file__).read_bytes()).hexdigest(),
             fixture_sha256=sha256(Path(fx.__file__).read_bytes()).hexdigest(), assets_delay_ms=fx.ASSET_DELAY_MS, **extra)
        for i in range(n + 1 if n >= 20 else 1):
            failed = False
            for arm in (reversed(arms) if i and i % 2 == 0 else arms):
                for journey, steps in journeys.items():
                    result = await attempt(browser, arms[arm][0], journey, api_delay_ms=api_delay_ms, cpu_rate=cpu_rate)
                    emit(kind="sample" if i else "smoke", arm=arm, iteration=i, **result)
                    failed |= bool(result["errors"])
                    if i:
                        for names in steps.values():
                            for key in names:
                                value = None if result["errors"] else result["markers"][key]
                                samples[arm, key].append(value)
            if failed:
                break
        await browser.close()
    for (arm, key), values in samples.items():
        emit(kind="summary", arm=arm, marker=key, requested=n, **scorecard(key, values, n))
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
