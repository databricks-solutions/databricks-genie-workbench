"""Compiled UI, offline Chrome, synthetic responses only. From the repo root:

python3 -B frontend/scripts/genie-one-eval-perf/scope_journey.py --dist /tmp/before --out /tmp/shots
python3 -B frontend/scripts/genie-one-eval-perf/scope_journey.py --dist frontend/dist --out /tmp/after --verify

JSONL to stdout; one fresh context per case. Requests include failed attempts;
writes list confirmed changes only. Times run from captured input to two
visible frames of feedback, including Playwright overhead; not INP.
"""

import argparse
import asyncio
import mimetypes
import re
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import fixtures as fx
import measure
import scope_story as s
from playwright.async_api import Error, async_playwright, expect

CASES = ("run", "finish", "limited", "stale", "aside", "partial", "unconfirmed",
         "domain", "domain-unavailable", "domain-opt-out")
CAPTURE = """for (const event of ['input','click']) {
  addEventListener(event, e => { if (e.isTrusted) window.scopeStart ??= performance.now() }, true)
}"""
FEEDBACK = """async el => {
  for (let frame = 0; frame < 2; frame++) {
    await new Promise(requestAnimationFrame)
    if (!el.isConnected || el.closest('[inert]') || !el.getClientRects().length ||
        !el.checkVisibility({opacityProperty:true, visibilityProperty:true})) throw Error('lost feedback')
  }
  if (window.scopeStart == null) throw Error('missing input')
  return performance.now() - window.scopeStart
}"""


async def reveal(control):
    """The matrix and settings may be in closed native disclosures."""
    await control.wait_for(state="attached")
    summaries = control.locator("xpath=ancestor::details[not(@open)]/summary")
    for _ in range(await summaries.count()):
        await summaries.first.click()


async def walk(page, story, out, report, verify):
    case = story.case
    full_run = case in ("run", "domain")

    def ui(name, suffix=""):
        return page.locator(f'[data-testid="g1e-{name}"]{suffix}') if isinstance(name, str) else name

    def current(**ids):
        url = urlsplit(page.url)
        params = parse_qs(url.query, keep_blank_values=True)
        for key, value in dict(view="genie-one-eval", **ids).items():
            if params.get(key) != [value]:
                raise AssertionError(f"expected {key}={value} in {url.query}")

    async def step(name, trigger, feedback, *writes, text="", fill=None, shot=True):
        report["stage"] = name
        control = ui(trigger)
        await reveal(control)
        await page.evaluate("window.scopeStart = null")
        story.arm(*writes)
        if fill is None:
            await control.click()
        else:
            await control.fill(fill)
        target = ui(feedback).filter(has_text=text)
        # Playwright's normal wait backs off by up to 500 ms between probes.
        try:
            async with asyncio.timeout(6):
                while not await target.is_visible():
                    await page.evaluate("() => new Promise(requestAnimationFrame)")
        except TimeoutError as exc:
            raise AssertionError(f"no feedback: {target}") from exc
        report["feedback_ms"][name] = round(await target.evaluate(FEEDBACK), 1)
        story.check()
        if shot:
            await screenshot(name)

    async def screenshot(name):
        path = out / f"{case}-{name}.png"
        if path.is_symlink():
            raise ValueError("refusing screenshot symlink")
        # A full-page capture from halfway down would paint a sticky toolbar over the content.
        offset = await page.evaluate("() => [scrollX, scrollY]")
        await page.evaluate("""async () => {
          scrollTo({top: 0, left: 0, behavior: 'instant'})
          await document.fonts.ready
          await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))
        }""")
        try:
            overflow = await page.evaluate("document.documentElement.scrollWidth - innerWidth")
            if overflow > 1:
                report["overflow_px"][name] = overflow
            await page.screenshot(path=path, full_page=True, animations="disabled")
        finally:
            await page.evaluate("([left, top]) => scrollTo({left, top, behavior: 'instant'})", offset)
        report["screenshots"].append(path.name)

    await page.goto(fx.ORIGIN + s.HOME, wait_until="domcontentloaded")
    start = ui("benchmarks").get_by_role("button", name="Generate from a scope", exact=True)
    if case == "run":
        await start.wait_for()
        await screenshot("benchmarks")
    parent = ui("scope-domain-node", '[data-kind="domain"][data-ref="Commerce"][data-depth="0"]')
    if story.offers_domains:
        await step("choose", start, parent, text="Commerce")
        await expect(ui("lens-domain")).to_be_checked()
        if case == "domain-opt-out":
            await step("catalog", "lens-catalog", "scope-tree-node", text="demo")
    else:
        await step("choose", start, "scope-tree-node", text="demo", shot=case == "run")
    if case == "domain-unavailable":
        await expect(ui("lens-note")).to_contain_text("can't read Domains")
        await expect(ui("lens-open-setup")).to_be_visible()
        await expect(ui("lens-domain")).to_be_disabled()
        await screenshot("unavailable")
    current(new_scope="1")
    await ui("scope-name").fill(fx.NAME)
    if case == "domain":
        child = ui("scope-domain-node", f'[data-ref="{s.DOMAIN_KEY}"][data-depth="1"]')
        await step("expand-parent", parent.get_by_role("button", name="Expand Commerce"), child, text="Retail")
        chip = ui("scope-chip", f'[data-key="domain:{s.DOMAIN_KEY}"]')
        await step("pick-domain", child.get_by_role("checkbox", name="Add Domain Retail"), chip, text="Commerce › Retail")
        members = [child.get_by_role("checkbox", name="Include Table " + t["ref"].split(".")[-1]) for t in s.TABLES]
        await step("members", child.get_by_role("button", name="Expand Retail"), members[0])
        for member in members:
            await expect(member).to_be_checked()
        await expect(ui("scope-chip")).to_have_count(1)
    else:
        if case in ("domain-unavailable", "domain-opt-out"):
            await expect(ui("lens-catalog")).to_be_checked()
            await expect(ui("scope-domain-tree")).to_have_count(0)
        search = "scope-tree-search"
        if case == "limited":
            await step("no-matches", search, search + "-empty", fill="empty")
        matches = [ui(search + "-result", f'[data-kind="table"][data-ref="{t["ref"]}"]') for t in s.TABLES]
        await step("search", search, matches[0], fill="sales", shot=case == "run")
        for i, row in enumerate(matches):
            await step(f"pick-{i}", row.get_by_test_id("g1e-scope-tree-search-checkbox"),
                       ui("scope-chip", f'[data-key="table:{s.TABLES[i]["ref"]}"]'), shot=i == 1 and case == "run")
    if case == "limited":
        await step("retry", "scope-save", "scope-save-error", "create")
        await expect(ui("scope-chip")).to_have_count(2)
    await step("resolved", "scope-save", ui("scope-plan", ":enabled"), "create", "resolve", shot=case == "run")
    if verify:
        assert story.calls.count(("GET", s.BASE + "/access", 200)) <= 1, "duplicate access read on save"
    if case.startswith("domain"):
        await expect(ui("scope-check-verdict")).to_have_text("Thin")
        if case != "domain":
            await expect(ui("scope-chip", '[data-key^="table:"]')).to_have_count(2)
            await screenshot("catalog-resolved")
            return
        reasons = ui("scope-resolved-asset-reasons")
        await reveal(reasons.first)
        await expect(reasons).to_have_text(["Domain: Commerce › Retail"] * 2)
        await screenshot("resolved")
    await step("access", "scope-plan", "access-count", text="1 of 2" if case == "limited" else "2 of 2",
               shot=full_run or case == "limited")
    current(scope=s.SCOPE, step="access")
    if case == "limited":
        await expect(ui("access-sql")).to_be_visible()
        await expect(ui("access-sql")).to_have_text(
            f"GRANT SELECT ON TABLE `demo`.`retail`.`store_sales_by_day` TO `{fx.GROUP}`;")
        assert not any("grants" in path for _, path, _ in story.calls)
        return  # Never take permission actions, even in the simulated browser.

    await step("plan", "access-continue", "plan", shot=full_run)
    current(scope=s.SCOPE, step="plan")
    count = ui(f'plan-count-{s.CELLS[0]["asset_ref"]}-aggregation')
    await ui("plan-total").wait_for(state="attached")
    selector = ui("plan-asset-select")
    if await selector.count():
        await reveal(selector)
        option = selector.locator("option", has_text=s.CELLS[0]["asset_ref"].split(".")[-1])
        await selector.select_option(value=await option.get_attribute("value"))
    await expect(count).to_have_value("1")
    await expect(ui("plan-total")).to_have_text("3")
    await step("edited", count, "plan-total", text="4", fill="2", shot=full_run)
    await expect(ui("plan-total")).to_have_text("4")
    if case == "stale":
        await step("estimate", "plan-generate", "plan-stale", "plan")
        await expect(ui("plan-generate")).to_be_disabled()
        return

    def band(state):
        return ui("generate-band", f'[data-state="{state}"]')

    state = {"run": "generating", "aside": "none_checked", "partial": "stopped"}.get(case, "done")
    await step(state, "plan-generate", band(state), "plan", "generate", shot=case in ("run", "aside"))
    current(scope=s.SCOPE, step="review")
    if case == "aside":
        await expect(ui("review-card")).to_have_count(0)
        await expect(ui("review-continue")).to_have_count(0)
        return
    if case == "run":
        await expect(ui("generate-band-bar")).to_have_attribute("aria-valuenow", "1")
        await expect(ui("review-card")).to_have_count(0)
        draft = ui("benchmarks-draft", f'[data-scope-id="{s.SCOPE}"]')
        leave = ui("review-leave")
        if not await leave.is_visible():
            leave = ui("breadcrumb").get_by_role("link", name="Benchmarks", exact=True)
        await step("leave", leave, draft, text=fx.NAME)
        resume = draft.get_by_test_id("g1e-benchmarks-continue")
        await expect(resume).to_have_attribute("data-step", "review")
        await step("resume", resume, band("generating"))
        current(scope=s.SCOPE, step="review")
        await expect(ui("review-card")).to_have_count(0)
        report["stage"] = "poll"
        story.finish_on_poll = True  # only the UI's own /generate/latest poll can publish
        await band("done").wait_for(timeout=12000)

    await expect(ui("review-version")).to_have_text("Version 1")
    pending = ui("review-approval").get_by_test_id("g1e-review-card")
    await expect(pending).to_have_count(2)
    await expect(ui("review-continue")).to_have_text(re.compile(r"^Continue with 1(?: ready)?$"))
    if case == "partial":
        await screenshot("stopped")
        return
    sales = ui("review-card", f'[data-pattern-id="{s.SALES["pattern_id"]}"]')
    await expect(sales).to_contain_text(fx.QUESTION)
    if full_run:
        await screenshot("pending")
    await step("evidence", sales.get_by_test_id("g1e-review-card-toggle"),
               sales.get_by_test_id("g1e-review-card-key-row"), text="4200000", shot=full_run)
    approve = sales.get_by_test_id("g1e-review-card-approve")
    if case == "unconfirmed":
        await step("decision", approve, ui("review-card-failed", '[data-outcome="unconfirmed"]'), "approve")
        await expect(pending).to_have_count(2)
        return
    await step("approved", approve, "review-continue", "approve", text=re.compile(r"^Continue with 2(?: ready)?$"),
               shot=full_run)
    await expect(pending).to_have_count(1)
    await expect(pending).to_have_attribute("data-pattern-id", s.UNITS["pattern_id"])
    await step("ready", "review-continue", ui("run-step-run", '[data-state="ready"]:enabled'), shot=False)
    current(scope=s.SCOPE, step="run")
    await expect(ui("run-step-version")).to_have_text("Benchmark v1, from scope version 1")
    await expect(ui("run-step-run-action")).to_contain_text(fx.GROUP)
    if verify or await ui("run-step-eligibility").count():
        await expect(ui("run-step-eligibility")).to_contain_text("2 ready · 1 waiting")
    if case == "finish":
        row = ui("benchmarks-row", f'[data-benchmark-id="{s.KEY}"][data-source="generated"]')
        await step("saved", "run-step-save-without-running", row, text=fx.NAME, shot=False)
        await expect(row.get_by_test_id("g1e-benchmarks-version")).to_have_text("1")
        await expect(row.get_by_test_id("g1e-benchmarks-result")).to_contain_text("No run yet")
        await screenshot("saved")
        await step("reopen", row.get_by_test_id("g1e-benchmarks-open"), "benchmark-covers-versions", text="benchmark version 1")
        current(benchmark=s.KEY)
        await step("saved-plan", "benchmark-covers-generate", "plan")
        current(scope=s.SCOPE, step="plan")
        await reveal(count)
        await expect(count).to_have_value("2")
        return

    await screenshot("ready")
    await step("results", "run-step-run", "level-headline-count", "run", text="1 of 2")
    current(run=fx.RUN)
    await expect(ui("detail-version")).to_have_text("benchmark v1")
    await expect(ui("detail-size")).to_contain_text("2 of 3 questions")
    await expect(ui("level-headline-count")).to_have_text("1 of 2 Certified or Defined right")
    await expect(ui("level-coverage")).to_contain_text("1 waiting")
    wrong = ui("q-row", f'[data-question-id="{s.Q1}"]')
    await step("wrong", "causes-wrong", wrong, text=fx.QUESTION)
    await expect(ui("q-row")).to_have_count(1)
    await step("question", wrong.get_by_test_id("g1e-q-open"), "ws-answered-text", text="$4.5 million")
    current(run=fx.RUN, q=s.Q1)
    await expect(ui("ws-title")).to_contain_text(fx.QUESTION)
    await expect(ui("ws-answer")).to_contain_text("Wrong")
    await expect(ui("answer-pair")).to_contain_text("net_sales: 4200000")
    fix = ui("fix-card", f'[data-recommendation-id="{fx.FIX}"]')
    await step("fix", "ws-open-fix", fix, text="Net sales")
    await expect(fix.get_by_test_id("g1e-fix-owner")).to_contain_text(fx.GROUP)
    link = fix.get_by_test_id("g1e-fix-question-link")
    await expect(link).to_have_text(fx.QUESTION)
    if case == "domain":
        return
    report["stage"] = "back"  # This is a document link, not an in-page action.
    await link.click()
    await page.wait_for_url(fx.ORIGIN + s.QUESTION_LINK)
    await expect(ui("panel-title")).to_contain_text(fx.QUESTION)
    await step("expand", "panel-expand", "ws-title", text=fx.QUESTION, shot=False)
    editor = ui("ws-gt-editor", f'[data-draft-id="{s.DRAFT_ID}"]')
    await step("draft", "ws-edit-ground-truth", editor, "draft", text="revision 1")
    await expect(ui("ws-gt-answer")).to_have_value("")
    await ui("ws-gt-answer").fill(s.NEW_ANSWER)
    await step("apply", "ws-gt-apply", editor, "edit", text="revision 2")
    await expect(ui("ws-gt-answer")).to_have_value(s.NEW_ANSWER)
    if verify:
        await expect(ui("ws-gt-effect")).to_be_visible()
        await expect(ui("ws-gt-effect")).to_contain_text("The calculation still decides the score.")
    await step("curated", "ws-gt-save", ui("ws-gt-saved", '[data-version="2"][data-run-version="1"]'), "save")
    current(run=fx.RUN, q=s.Q1)
    await expect(ui("ws-answer")).to_contain_text("Wrong")
    await expect(ui("answer-pair")).to_contain_text("net_sales: 4200000")

    report["stage"] = "return-after-correction"
    await page.goto(fx.ORIGIN + s.HOME, wait_until="domcontentloaded")
    row = ui("benchmarks-row", f'[data-benchmark-id="{s.KEY}"][data-source="generated"]')
    await expect(row.get_by_test_id("g1e-benchmarks-version")).to_have_text("2")
    await step("version-two", row.get_by_test_id("g1e-benchmarks-open"), "benchmark-covers-versions", text="benchmark version 2")
    await step("new-plan", "benchmark-covers-generate", ui("plan-generate", ":enabled"))
    await step("regenerated", "plan-generate", "review-version", "regenerate", text="Version 3")
    current(scope=s.SCOPE, step="review")
    await expect(pending).to_have_count(1)
    if verify:
        await expect(ui("generate-band-carried")).to_have_text("1 carried, 2 new")
    await step("version-three", "review-continue", "run-step-version", text="Benchmark v3")
    await expect(ui("run-step-run")).to_be_enabled()
    assert story.done.count("run") == 1, "v3 must not start a run"


async def attempt(browser, assets, profile, case, out, verify=False):
    ctx = await browser.new_context(**profile)
    story, errors = s.Story(case, legacy_launch=not verify), []
    report = {"case": case, "stage": "home", "feedback_ms": {}, "screenshots": [], "overflow_px": {}, "errors": errors}

    async def intercept(route):
        req = route.request
        try:
            status, body = story.reply(req.method, req.url, req.post_data, assets)
            if isinstance(body, bytes):
                mime = mimetypes.guess_type(urlsplit(req.url).path)[0] or "text/html; charset=utf-8"
                return await route.fulfill(body=body, content_type=mime)
            if body is None:
                return await route.fulfill(status=status)
            if urlsplit(req.url).path == s.ASSETS:
                await asyncio.sleep(fx.ASSET_DELAY_MS / 1000)
            await route.fulfill(status=status, json=body, headers=story.headers(req.url[len(fx.ORIGIN):]))
        except (Error, ValueError, TypeError, KeyError) as exc:
            path = req.url[len(fx.ORIGIN):] if req.url.startswith(fx.ORIGIN + "/") else "off-origin"
            errors.append(f"{req.method} {path}: {exc}")
            await route.abort("blockedbyclient")

    async def block_socket(ws):
        errors.append("websocket")
        await ws.close()

    try:
        await ctx.route("**/*", intercept)
        await ctx.route_web_socket("**/*", block_socket)
        await ctx.add_init_script(script=CAPTURE)
        await ctx.add_init_script(f"localStorage.setItem('genierx-theme','{profile['color_scheme']}')")
        page = await ctx.new_page()
        ctx.on("page", lambda _: errors.append("unexpected page"))
        page.on("pageerror", lambda exc: errors.append(f"page error: {exc}"))
        page.on("crash", lambda _: errors.append("page crashed"))
        page.set_default_timeout(6000)
        await page.clock.set_fixed_time(s.NOW)
        await walk(page, story, out, report, verify)
        story.check()
        if verify and report["overflow_px"]:
            errors.append("page overflow")
    except (Error, AssertionError, ValueError) as exc:
        errors.append(str(exc))
    finally:
        await ctx.close()
    return report | {"requests": story.calls, "writes": story.done, "version": story.version}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="screenshot directory outside the checkout and dist")
    parser.add_argument("--scenarios", nargs="+", choices=CASES, default=CASES)
    parser.add_argument("--width", type=int, default=measure.PROFILE["viewport"]["width"])
    parser.add_argument("--height", type=int, default=measure.PROFILE["viewport"]["height"])
    parser.add_argument("--theme", choices=["light", "dark"], default=measure.PROFILE["color_scheme"])
    parser.add_argument("--verify", action="store_true", help="candidate: require the displayed group, disclosures, no duplicate reads or page overflow; omit for the frozen baseline")
    args = parser.parse_args()
    out = args.out.resolve()
    if out.is_relative_to(Path(__file__).resolve().parents[3]) or out.is_relative_to(args.dist.resolve()):
        parser.error("--out must be outside the checkout and dist")
    assets, build = measure.build(args.dist)
    out.mkdir(parents=True, exist_ok=True)
    profile = measure.PROFILE | {"viewport": {"width": args.width, "height": args.height}, "color_scheme": args.theme}
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(channel="chrome", headless=True, args=measure.CHROME_ARGS)
        measure.emit(kind="profile", chrome=browser.version, **profile, **build, assets_delay_ms=fx.ASSET_DELAY_MS)
        failed = False
        for case in args.scenarios:
            result = await attempt(browser, assets, profile, case, out, args.verify)
            measure.emit(kind="scope_journey", **result)
            failed |= bool(result["errors"])
        # Chrome can exit without acknowledging close to Playwright.
        try:
            await asyncio.wait_for(browser.close(), timeout=15)
        except TimeoutError:
            raise SystemExit("Timed out closing Chrome after the last journey") from None
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
