// qa's F-046 AC-17.4 capture (E-73): the New run panel's estimate label with the pilot's set picked, run by
// browser_capture.sh; __RUN_ID__ is the question_set_ref. Waits for the set list (a count before it loads picks nothing).
// Reads only; starts nothing.
async page => {
  const QSET = "__RUN_ID__";
  // v2: the panel opens from the set page's Run benchmark, not on the landing page.
  await page.goto(new URL(`?view=genie-one-eval&set=${encodeURIComponent(QSET)}&tab=overview`, page.url()).href);
  await page.locator("[data-testid=g1e-set-run]").click({timeout: 90000});
  const panel = page.locator("[data-testid=g1e-launch]");
  await panel.waitFor({timeout: 90000});
  const set = page.locator("[data-testid=g1e-launch-set]");
  await set.waitFor({timeout: 90000});
  await page.waitForFunction(() => document.querySelectorAll("[data-testid=g1e-launch-set] option").length > 0, null, {timeout: 90000});
  const out = {picked: false};
  if (await set.count()) {
    const values = await set.locator("option").evaluateAll(os => os.map(o => o.value));
    if (values.includes(QSET)) { await set.selectOption(QSET); out.picked = (await set.inputValue()) === QSET; await page.waitForTimeout(1500); }
  }
  out.estimate_label = (await page.locator("[data-testid=g1e-launch-estimate]").textContent() || "").trim();
  return JSON.stringify(out);
}
