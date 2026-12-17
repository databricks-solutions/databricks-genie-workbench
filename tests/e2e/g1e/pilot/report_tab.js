// qa's F-055 capture of one run's Report tab (E-60, E-61, E-63), run by browser_capture.sh through `pw run-code`.
// RUN_ID and MODE are replaced by the script. Download and Copy are read at the app's own call: the Blob handed to
// URL.createObjectURL (and the link's download name), and the string handed to navigator.clipboard.writeText. The
// OS clipboard and the saved file aren't read; what's compared is the payload each button gives.
async page => {
  const RUN_ID = "__RUN_ID__", MODE = "__MODE__";
  // The v2 run screen has no runs list to click: the run's Report tab is its own route.
  await page.goto(new URL(`?view=genie-one-eval&run=${encodeURIComponent(RUN_ID)}&tab=report`, page.url()).href);
  // While the run runs, the v2 screen's Report panel is its own pending line, not ReportTab's.
  const PENDING = "[data-testid=g1e-report-pending], [data-testid=g1e-detail-report-pending]";
  const tab = page.locator(`[data-testid=g1e-report], ${PENDING}`).first();
  await tab.waitFor({timeout: 60000});
  await page.waitForFunction(() => !document.querySelector("[data-testid=g1e-report][data-state=loading]"), null, {timeout: 60000});
  const out = {run_id: RUN_ID, mode: MODE};
  const pending = page.locator(PENDING).first();
  const compare = page.locator("[data-testid=g1e-report-compare]");
  out.compare_present = await compare.count() > 0;
  if (MODE === "running") {
    out.text = await pending.count() ? (await pending.textContent()).trim() : null;
    return JSON.stringify(out);
  }
  out.state = await page.locator("[data-testid=g1e-report]").getAttribute("data-state");
  out.download = await page.locator("[data-testid=g1e-report-download]").count() > 0;
  out.copy = await page.locator("[data-testid=g1e-report-copy]").count() > 0;
  if (MODE === "no_report") {
    const none = page.locator("[data-testid=g1e-report-none]");
    out.text = await none.count() ? (await none.textContent()).trim() : null;
    return JSON.stringify(out);
  }
  // F-119 (AC-WI-M2-26.1 as amended, UX2-09.5): the report is rendered Markdown under a lead, so what's read is the
  // rendered tree (its tag, the tags inside, its first heading, its text) and the lead's title and headline.
  const body = page.locator("[data-testid=g1e-report-text]");
  Object.assign(out, await body.evaluate(el => ({
    body_tag: el.tagName,
    tags: [...new Set([...el.querySelectorAll("*")].map(e => e.tagName.toLowerCase()))].sort(),
    h1: el.querySelector("h1") ? el.querySelector("h1").textContent : null,
    shown_text: el.innerText,
  })));
  const lead = id => page.locator(`[data-testid=${id}]`).evaluateAll(els => els.length ? els[0].textContent : null);
  out.lead_title = await lead("g1e-report-title");
  out.lead_headline = await lead("g1e-report-headline");
  out.print_root = await page.locator("[data-testid=g1e-report-body]").evaluate(el => el.hasAttribute("data-print-root")
    && el.contains(document.querySelector("[data-testid=g1e-report-lead]")));
  await page.evaluate(() => {
    const orig = URL.createObjectURL.bind(URL);
    URL.createObjectURL = blob => { window.__qaBlob = blob; return orig(blob); };
    const click = HTMLAnchorElement.prototype.click;
    HTMLAnchorElement.prototype.click = function () { window.__qaName = this.download; return click.call(this); };
    window.__qaCopy = null;
    if (navigator.clipboard) navigator.clipboard.writeText = async s => { window.__qaCopy = s; };
  });
  await page.locator("[data-testid=g1e-report-download]").click();
  await page.locator("[data-testid=g1e-report-download-md]").click();
  out.download_text = await page.evaluate(() => window.__qaBlob ? window.__qaBlob.text() : null);
  out.download_name = await page.evaluate(() => window.__qaName || null);
  await page.locator("[data-testid=g1e-report-copy]").click();
  await page.waitForTimeout(500);
  out.copy_text = await page.evaluate(() => window.__qaCopy);
  if (out.compare_present) {
    // Compare is disabled without a title while the previous-run lookup is in flight; it settles enabled (an
    // earlier run) or disabled with its reason (none, or the lookup failed). Read it before then and a run with
    // an earlier one reads as having none.
    await page.waitForFunction(() => {
      const b = document.querySelector("[data-testid=g1e-report-compare]");
      return b && (!b.disabled || b.title);
    }, null, {timeout: 60000});
    out.compare_disabled = await compare.isDisabled();
    out.compare_title = await compare.getAttribute("title");
    if (!out.compare_disabled) {
      const [req] = await Promise.all([page.waitForRequest(r => r.url().includes(`/runs/${RUN_ID}/compare`), {timeout: 60000}),
                                       compare.click()]);
      out.compare_with = new URL(req.url()).searchParams.get("with");
      await page.locator("[data-testid=g1e-compare][data-state=done], [data-testid=g1e-compare-conflict], [data-testid=g1e-compare-error]")
        .first().waitFor({timeout: 60000});
      out.compare_state = await page.locator("[data-testid=g1e-compare]").first().getAttribute("data-state");
      out.shown_measures = await page.locator("[data-testid=g1e-compare-measure]").evaluateAll(els => els.map(e => e.getAttribute("data-measure")));
      out.shown_question_texts = await page.locator("[data-testid=g1e-compare-flipped-pass-question], [data-testid=g1e-compare-flipped-fail-question]")
        .evaluateAll(els => els.map(e => e.textContent.trim()));
    }
  }
  return JSON.stringify(out);
}
