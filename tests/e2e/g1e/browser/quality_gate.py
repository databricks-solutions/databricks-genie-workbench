"""The dev quality gate for the screens: axe and the load and interaction timings (-10.4).

    python3 quality_gate.py --base URL --spec SPEC.json [--spec ...] --ids IDS.json --axe AXE.min.js --out DIR

SPEC.json is the fidelity sheets' list of {name, dev_path, dev_click?, dev_wait?, allow_empty?}; dev_path's {run},
{set}, {q} and {last} come from IDS.json, which stays outside the repo, as BASE does (the proxy, never the app's
host). One browser, one page at a time, light then dark, after one unmeasured warm-up load (`measure`). Writes DIR/quality-gate.json with rule IDs, counts and
milliseconds only, and exits 1 unless `gate` passes. The verdict functions are pure and tested offline in
tests/contract/g1e/test_wi_ux2_10_quality_gate.py; Playwright is imported only for a live run.

A skeleton is the first loading or content element; content is the first moment the screen's elements show and none
is loading (`aria-busy`, a `-loading` or `skeleton` test ID); an `-empty` test ID on a screen whose data exists is
"no records" before data. INP is the 75th percentile, over every interaction measured, of each interaction's
longest event (the Event Timing API, threshold 16 ms). Anything not read fails: unknown is never 0.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import urllib.parse
from pathlib import Path

SKELETON_MS = 1000
CONTENT_MS = 2500
INP_MS = 200
BLOCKING = frozenset({"serious", "critical"})
AXE_TAGS = ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"]


class Unreadable(ValueError):
    """An axe result the gate can't read: never a clean one."""


def blocking(result: object) -> list[dict]:
    """The violations that fail the gate: serious, critical, or an impact axe didn't give."""
    violations = result.get("violations") if isinstance(result, dict) else None
    if not isinstance(violations, list):
        raise Unreadable("axe returned no violations list")
    return [v for v in violations if v.get("impact") in BLOCKING or v.get("impact") is None]


def p75(values: list[float]) -> float | None:
    """The nearest-rank 75th percentile; None when nothing was measured."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[math.ceil(0.75 * len(ordered)) - 1]


def interaction_durations(entries: list[dict]) -> list[float]:
    """Each interaction's longest event; an event with no interaction ID is no interaction."""
    longest: dict[int, float] = {}
    for e in entries:
        iid = e.get("interactionId") or 0
        if iid > 0:
            longest[iid] = max(longest.get(iid, 0), e["duration"])
    return list(longest.values())


def screen_reasons(timing: dict) -> list[str]:
    """Why one screen's load fails AC-WI-UX2-10.4; empty when it passes."""
    missing = [k for k in ("skeleton_ms", "content_ms", "empty_seen") if timing.get(k) is None]
    if missing:
        return [f"{k} not read" for k in missing]
    reasons = []
    if timing["skeleton_ms"] > SKELETON_MS:
        reasons.append(f"skeleton at {timing['skeleton_ms']} ms, over {SKELETON_MS}")
    if timing["content_ms"] > CONTENT_MS:
        reasons.append(f"content at {timing['content_ms']} ms, over {CONTENT_MS}")
    if timing["empty_seen"]:
        reasons.append(f"an empty state showed on a screen with data: {', '.join(timing['empty_seen'])}")
    return reasons


def gate(screens: list[dict], interactions: list[float]) -> tuple[bool, list[str]]:
    """The whole gate: every screen clean in axe and in its load, and INP measured and within its bound."""
    if not screens:
        return False, ["no screen was checked"]
    reasons = []
    for s in screens:
        at = f"{s['name']}/{s['theme']}"
        if s.get("axe_blocking") is None:
            reasons.append(f"{at}: axe not read")
        for v in s.get("axe_blocking") or []:
            reasons.append(f"{at}: axe {v.get('impact') or 'unrated'} {v['id']} on {len(v['nodes'])} nodes")
        reasons.extend(f"{at}: {r}" for r in screen_reasons(s.get("timing") or {}))
    inp = p75(interactions)
    if inp is None:
        reasons.append("INP not measured: no interaction recorded")
    elif inp > INP_MS:
        reasons.append(f"INP p75 {round(inp)} ms, over {INP_MS} ({len(interactions)} interactions)")
    return not reasons, reasons


_RECORDER = """(() => {
  const s = window.__g1e = { skeleton_ms: null, content_ms: null, busy_seen: false, empty_seen: [], events: [] };
  const BUSY = '[aria-busy="true"], [data-testid*="-loading"], [data-testid*="skeleton"]';
  const look = () => {
    const now = Math.round(performance.now());
    const busy = document.querySelector(BUSY);
    const any = document.querySelector('[data-testid^="g1e-"]');
    if (busy) s.busy_seen = true;
    if ((busy || any) && s.skeleton_ms === null) s.skeleton_ms = now;
    if (any && !busy && s.content_ms === null) s.content_ms = now;
    for (const e of document.querySelectorAll('[data-testid$="-empty"]')) {
      if (!s.empty_seen.includes(e.dataset.testid)) s.empty_seen.push(e.dataset.testid);
    }
  };
  new MutationObserver(look).observe(document, { subtree: true, childList: true, attributes: true });
  try {
    new PerformanceObserver((list) => {
      for (const e of list.getEntries()) s.events.push({ interactionId: e.interactionId || 0, duration: e.duration, name: e.name });
    }).observe({ type: "event", durationThreshold: 16, buffered: true });
  } catch (err) { s.events = null; }
})();"""

_VIEW = {"width": 1440, "height": 1000}


def until_idle(page, inflight, quiet_ms: int = 500, timeout_ms: int = 30000) -> bool:
    """Wait until none of the page's requests is in flight for `quiet_ms`; False at `timeout_ms`.
    Closing a page doesn't stop the statements its reads started on the warehouse, so a screen
    closed mid-read would slow the next screen's load."""
    waited, quiet_since = 0, None
    while True:
        if inflight:
            quiet_since = None
        elif quiet_since is None:
            quiet_since = waited
        elif waited - quiet_since >= quiet_ms:
            return True
        if waited >= timeout_ms:
            return False
        page.wait_for_timeout(100)
        waited += 100


def _check(browser, base: str, spec: dict, fill: dict, theme: str, axe: str) -> tuple[dict, list[dict] | None]:
    ctx = browser.new_context(viewport=_VIEW, color_scheme=theme)
    ctx.add_init_script(f"localStorage.setItem('genierx-theme', '{theme}')")
    ctx.add_init_script(_RECORDER)
    page = ctx.new_page()
    inflight: set = set()
    page.on("request", lambda r: inflight.add(r))
    page.on("requestfinished", lambda r: inflight.discard(r))
    page.on("requestfailed", lambda r: inflight.discard(r))
    page.goto(base + "/" + spec["dev_path"].format(**fill), wait_until="networkidle", timeout=120000)
    page.wait_for_timeout(2000)
    for sel in spec.get("dev_click", []):
        loc = page.locator(sel)
        if loc.count():
            loc.first.click()
            page.wait_for_timeout(1500)
    if spec.get("dev_wait"):
        page.wait_for_selector(spec["dev_wait"], timeout=60000)
    page.add_script_tag(path=axe)
    try:
        axe_blocking = [
            {"id": v["id"], "impact": v.get("impact"), "nodes": [n["target"] for n in v["nodes"]]}
            for v in blocking(page.evaluate("t => axe.run(document, { runOnly: { type: 'tag', values: t } })", AXE_TAGS))
        ]
    except Unreadable:
        axe_blocking = None
    for tab in page.locator("[role=tab]:not([aria-selected=true])").all()[:5]:
        if tab.is_visible() and tab.is_enabled():
            tab.click()
            page.wait_for_timeout(800)
    rec = page.evaluate("() => window.__g1e")
    settled = until_idle(page, inflight)
    ctx.close()
    allowed = set(spec.get("allow_empty", []))
    empty = None if rec is None else [e for e in rec["empty_seen"] if e not in allowed]
    timing = {"skeleton_ms": rec and rec["skeleton_ms"], "content_ms": rec and rec["content_ms"], "empty_seen": empty,
              "busy_seen": bool(rec and rec["busy_seen"])}
    screen = {"name": spec["name"], "theme": theme, "axe_blocking": axe_blocking, "timing": timing,
              "settled": settled}
    return screen, None if rec is None else rec["events"]


def measure(check, specs: list[dict]) -> tuple[dict | None, list[dict], list[float], list[str]]:
    """The warm-up load, then every screen light then dark. The warm-up is the first screen once in light, kept
    apart and never in the verdict: a proxy idle since its last run reconnects over HTTP/1.1, one TLS handshake per
    parallel read, where a browser reuses one HTTP/2 connection."""
    warmup = check(specs[0], "light")[0] if specs else None
    screens, interactions, unread = [], [], []
    for spec in specs:
        for theme in ("light", "dark"):
            screen, events = check(spec, theme)
            screens.append(screen)
            if events is None:
                unread.append(f"{spec['name']}/{theme}")
            else:
                interactions.extend(interaction_durations(events))
            print(f"{spec['name']}/{theme}: axe {screen['axe_blocking']!r:.120} timing {screen['timing']} settled {screen.get('settled')}", flush=True)
    return warmup, screens, interactions, unread


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--spec", action="append", required=True)
    ap.add_argument("--ids", required=True)
    ap.add_argument("--axe", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    fill = {k: urllib.parse.quote(v, safe="") for k, v in json.loads(Path(a.ids).read_text()).items()}
    specs = [s for path in a.spec for s in json.loads(Path(path).read_text())]
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        warmup, screens, interactions, unread = measure(
            lambda spec, theme: _check(browser, a.base.rstrip("/"), spec, fill, theme, a.axe), specs)
        browser.close()
    ok, reasons = gate(screens, interactions)
    reasons += [f"{at}: event timing not read" for at in unread]
    ok = ok and not unread
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "quality-gate.json").write_text(json.dumps(
        {"ok": ok, "reasons": reasons, "inp_p75_ms": p75(interactions), "interactions": len(interactions),
         "screens": screens, "warmup": warmup}, indent=1) + "\n")
    print("PASS" if ok else "FAIL", *reasons, sep="\n  ")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
