#!/usr/bin/env python3
"""Pass conditions for qa's slice-004 browser rows, from the files browser_run.sh wrote.

    python3 -I browser_check.py <E-02|E-03|E-04|E-10|E-11> <row output folder> [--repeats 2]

Reads the snapshots (<row>-<step>.yml), the probes (probe-*.json, page facts the snapshot doesn't
carry: focus, disabled, title, tag names), the oracle's own API reads (api-*.json) and the request
log. Prints one line per condition: PASS, FAIL or BLOCKED (the dev app can't show it; says why).
Exit 1 when any condition FAILs, 0 otherwise. Copy is compared character for character with the
strings below, which are ux-spec's (test-plan "Copy sources").
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

PATH_TITLE = "Path, as observed"                                                  # ux-spec :321, :460
BANNED = ("reasoning", "thought process")                                          # ux-spec :460, ADR-025
NO_RECS = "No recommendations. Every miss is either explained or not evaluable."   # ux-spec :379
RECS_NOT_BUILT = "Recommendations aren't in this version yet."                     # ux-spec "Not built yet"
NO_EARLIER = "No earlier run of this question set"                                 # ux-spec :133, :405
REPORT_PENDING = "Writing the report, about 1 min. The report is written when the run finishes."  # ux-spec Screen 13, AC-WI-M2-26.4
# What the shared Markdown renderer emits (no raw HTML; Markdown.tsx wraps a table in a div): anything else is HTML let in.
MARKDOWN_TAGS = {"h1", "h2", "h3", "h4", "h5", "h6", "p", "ul", "ol", "li", "strong", "em", "del", "code", "pre", "a", "blockquote",
                 "hr", "br", "table", "thead", "tbody", "tr", "th", "td", "div", "input", "sup", "section"}
REPORT_NOT_BUILT = "The report isn't in this version yet."                         # ux-spec :302
NO_EVALUABLE = "No evaluable questions"
NO_MISSES = "No misses"
LAYER = {"context": "Context", "routing": "Routing", "agent": "Agent", "access": "Access"}
SUBLAYER = {"pages": "Pages", "metric_views": "Metric views", "comments": "Comments", "domains": "Domains"}


class R:
    def __init__(self, row: str):
        self.row, self.failed, self.blocked = row, False, 0

    def out(self, verdict: str, cid: str, text: str) -> None:
        self.failed |= verdict == "FAIL"
        self.blocked += verdict == "BLOCKED"
        print(f"{verdict} {self.row} {cid}: {text}")

    def check(self, ok: bool, cid: str, text: str, detail: str = "") -> bool:
        self.out("PASS" if ok else "FAIL", cid, text + ("" if ok or not detail else f" [{detail}]"))
        return ok


def load(d: Path, name: str):
    p = d / name
    if not p.is_file() or p.stat().st_size == 0:
        return None
    try:
        v = json.loads(p.read_text())
    except ValueError:
        return None
    # --raw run-code returns a JSON string when the function returned a string
    if isinstance(v, str) and v[:1] in "{[":
        try:
            return json.loads(v)
        except ValueError:
            return v
    return v


def snap(d: Path, row: str, step: str) -> str | None:
    p = d / f"{row}-{step}.yml"
    return p.read_text() if p.is_file() else None


def api(d: Path, name: str):
    status = (d / f"api-{name}.status").read_text().strip() if (d / f"api-{name}.status").is_file() else None
    return status, load(d, f"api-{name}.json")


def banned_hits(texts: dict[str, str | None]) -> list[str]:
    hits = []
    for where, t in texts.items():
        if t is None:
            continue
        low = t.lower()
        hits += [f"{w!r} in {where}" for w in BANNED if w in low]
    return hits


def errors(d: Path, r: R) -> None:
    e = d / "errors.txt"
    if e.is_file() and e.read_text().strip():
        r.out("FAIL", "runner", "a runner step failed: " + "; ".join(e.read_text().split("\n")[:6]))


def view_calls(d: Path) -> list[str]:
    log = d / "requests.log"
    if not log.is_file():
        return []
    start = int((d / "reqlog-start.txt").read_text().strip() or 0) if (d / "reqlog-start.txt").is_file() else 0
    lines = log.read_text().splitlines()[start:]
    return [ln for ln in lines if not ln.endswith(" oracle")]


# ---------------------------------------------------------------- E-02
def e02(d: Path, r: R, repeats: int) -> None:
    pick = load(d, "probe-pick.json") or {}
    qstatus, q = api(d, "question")
    drawer = snap(d, "E-02", "drawer") or ""
    dtext = load(d, "probe-drawer-text.json") or ""
    r.out("PASS" if pick.get("picked") else "FAIL", "row", f"opened question {pick.get('picked')} ({pick.get('why')})")
    if qstatus != "200" or not isinstance(q, dict):
        r.out("FAIL", "api", f"GET question answered {qstatus}; the drawer has nothing to compare with")
        q = {}
    diag = q.get("diagnosis")
    if diag:
        where = None
        if diag.get("layer"):
            where = LAYER.get(diag["layer"], diag["layer"])
            if diag.get("sublayer"):
                where += " · " + SUBLAYER.get(diag["sublayer"], diag["sublayer"])
        parts = ["Diagnosis:", diag.get("category_label") or ""] + ([where] if where else [])
        missing = [p for p in parts if p not in dtext]
        r.check(not missing, "diagnosis", "diagnosis area shows layer, lever and label", f"missing {missing}")
        r.check(bool(diag.get("reason")) and diag["reason"] in dtext, "reason", "the reason sentence is shown verbatim",
                "not found in the drawer text")
    elif q:
        r.out("BLOCKED", "diagnosis", f"question {pick.get('picked')} has no diagnosis (outcome {q.get('outcome')}); "
              "rerun with E02_QUESTION_ID=<a question with a diagnosis>")
        r.out("BLOCKED", "reason", "no diagnosis, so no reason sentence")
    r.check(re.search(r'heading "' + re.escape(PATH_TITLE) + r'"', drawer) is not None, "path-title",
            f'heading "{PATH_TITLE}" in the drawer snapshot')
    toggles = re.findall(r'button "Repeat (\d+)"', drawer.split('group "Repeat"', 1)[1] if 'group "Repeat"' in drawer else "")
    api_repeats = len(q.get("repeats") or []) if q else None
    r.check(len(toggles) == repeats and (api_repeats in (None, repeats)), "toggles",
            f"one toggle per repeat: {len(toggles)} shown, {repeats} expected, {api_repeats} in the API")
    rep2 = load(d, "probe-repeat2.json") or {}
    if repeats >= 2:
        r.check(rep2.get("timelineRepeat") == "2" and rep2.get("pressed", [None, None])[1] == "true", "repeat-2",
                "Repeat 2's toggle shows repeat 2's timeline", str(rep2))
    fo = load(d, "probe-focus-open.json") or {}
    r.check(fo.get("inside") is True, "focus-open", f"focus moves into the drawer on open (on {fo.get('active')})")
    tabs = [load(d, p.name) or {} for p in sorted(d.glob("probe-tab-*.json"))]
    outside = [i + 1 for i, t in enumerate(tabs) if not t.get("inside")]
    first = fo.get("active")
    wrapped = any(t.get("active") == first for t in tabs)
    r.check(bool(tabs) and not outside, "tab-trap", f"{len(tabs)} Tab presses all keep focus inside the drawer",
            f"outside after presses {outside}")
    r.check(wrapped, "tab-wrap", "Tab wraps from the last element back to the first", f"never back on {first}")
    st = load(d, "probe-shift-tab.json") or {}
    last = (fo.get("focusable") or [None])[-1]
    r.check(st.get("inside") is True and st.get("active") == last, "shift-tab",
            "Shift+Tab on the first element wraps to the last", f"on {st.get('active')}, last is {last}")
    fc = load(d, "probe-focus-closed.json") or {}
    r.check(fc.get("drawerOpen") is False, "escape", "Escape closes the drawer")
    r.check(fc.get("activeTestid") == "g1e-questions-open" and fc.get("activeRow") == fc.get("picked"), "focus-return",
            "focus is back on the row's button", str(fc))
    texts = {f.name: f.read_text() for f in sorted(d.glob("*.yml"))}
    texts["page text (drawer open)"] = load(d, "probe-body-open.json")
    texts["page text (repeat 2)"] = load(d, "probe-body-repeat2.json")
    hits = banned_hits(texts)
    r.check(not hits and texts["page text (drawer open)"] is not None, "banned-words",
            'no "reasoning" or "thought process" (any case) in the page text or snapshots', "; ".join(hits) or "no page text")


# ---------------------------------------------------------------- E-03
def e03(d: Path, r: R) -> None:
    status, body = api(d, "recs")
    shown = load(d, "probe-recs.json") or {}
    text = (shown.get("text") or "").strip()
    r.out("PASS", "api", f"GET recommendations answered {status}" + (
        f", ready={body.get('ready')}, groups={len(body.get('groups') or [])}" if isinstance(body, dict) else ""))
    if text == NO_RECS:
        r.out("PASS", "empty-state", f'"{NO_RECS}" exactly')
    elif text == RECS_NOT_BUILT:
        r.out("FAIL", "empty-state", f'"{RECS_NOT_BUILT}" (501). Recorded. F-042\'s recommendations route is built on the '
              "trunk, so per E-03 this fails F-051")
    elif shown.get("testid") == "g1e-recs":
        r.out("FAIL", "empty-state", "recommendation cards rendered; dev was expected to have none until F-039")
    else:
        r.out("FAIL", "empty-state", f"shows {shown.get('testid')}: {text[:200]!r}")


# ---------------------------------------------------------------- E-04 and E-10 shared
def report_state(d: Path, r: R, cid: str):
    rep = load(d, "probe-report.json") or {}
    if rep.get("state") == "ready":
        return rep, True
    other = rep.get("other") or {}
    text = (other.get("text") or "").strip()
    verbatim = text in (REPORT_PENDING, REPORT_NOT_BUILT)
    r.check(verbatim, cid, f"report not shown; the tab's text is verbatim: {text!r}", "not one of ux-spec's texts")
    return rep, False


def previous_of(run: dict, runs: list[dict]) -> dict | None:
    """qa's own reading of ux-spec J7: newest, not this run, started before, same version, succeeded or partial."""
    from datetime import datetime

    def t(s):
        return datetime.fromisoformat(s.replace("Z", "+00:00"))

    c = [x for x in runs if x["run_id"] != run["run_id"] and t(x["started_at"]) < t(run["started_at"])
         and run.get("question_set_version") is not None and x.get("question_set_version") == run["question_set_version"]
         and x["status"] in ("succeeded", "partial")]
    return max(c, key=lambda x: t(x["started_at"])) if c else None


# ---------------------------------------------------------------- E-04
def e04(d: Path, r: R) -> None:
    _, run = api(d, "run3")
    _, runs = api(d, "runs3")
    if isinstance(run, dict) and isinstance(runs, list):
        prev = previous_of(run["run"], runs)
        r.check(prev is None, "oracle", "the API shows no earlier finished run of R3's set and version",
                f"the oracle found {prev and prev['run_id']}")
    rep, ready = report_state(d, r, "report-text")
    if not ready:
        r.out("BLOCKED", "compare-disabled", "the Report tab renders Compare with previous only with a report "
              "(ReportTab.tsx returns before the buttons when report is null or 501), so it can't be checked here")
        return
    c = load(d, "probe-compare.json") or {}
    r.check(c.get("present") is True and c.get("disabled") is True, "compare-disabled",
            "Compare with previous is disabled", str(c))
    r.check(c.get("title") == NO_EARLIER, "compare-tooltip", f'its tooltip is "{NO_EARLIER}" exactly',
            f"title={c.get('title')!r} wrap={c.get('wrapTitle')!r}")


# ---------------------------------------------------------------- E-10
def delta_text(pts: float) -> str:
    import math
    rounded = math.floor(abs(pts) * 10 + 0.5) / 10      # JS Math.round, not Python's banker's rounding
    s = f"{rounded:g}" if rounded != int(rounded) else str(int(rounded))
    return ("−" if pts < 0 else "+") + s + " pts"


def e10(d: Path, r: R) -> None:
    rstatus, report = api(d, "report2")
    _, run = api(d, "run2")
    _, runs = api(d, "runs2")
    cstatus, comp = api(d, "compare21")
    expected_with = (d / "expected-with.txt").read_text().strip() if (d / "expected-with.txt").is_file() else None
    rep, ready = report_state(d, r, "report-text")
    for f in ("body", "body-compare"):
        hits = banned_hits({f: load(d, f"probe-{f}.json")})
        if hits:
            r.out("FAIL", "banned-words", "; ".join(hits))
    if not ready:
        for cid in ("rendered", "download-copy", "compare-enabled", "compare-deltas"):
            r.out("BLOCKED", cid, "no report text on the tab, so no rendered report, Download .md, Copy or Compare to check")
        return
    text = report.get("report") if isinstance(report, dict) else None
    def b64(k):
        return base64.b64decode(rep.get(k) or "").decode("utf-8", "replace")
    shown, h1, lead = b64("shownB64"), b64("h1B64"), b64("leadB64")
    stray = sorted(set(rep.get("tags") or ["?"]) - MARKDOWN_TAGS)
    r.check(rep.get("bodyTag") not in (None, "PRE") and rep.get("tags") is not None and not stray, "rendered",
            "the report is rendered Markdown, not a <pre>, with no element raw HTML would add", str({"bodyTag": rep.get("bodyTag"), "stray": stray}))
    first = next((ln[2:].strip() for ln in (text or "").splitlines() if ln.startswith("# ")), None)
    r.check(text is not None and first is not None and h1 == first and "**" not in shown
            and not any(ln.startswith("# ") for ln in shown.splitlines()), "report-heading",
            "its heading is the API report's, and no Markdown marker shows", f"API {rstatus}, {h1[:40]!r} vs {str(first)[:40]!r}")
    r.check(lead.startswith("Genie One in "), "lead", "the lead's title comes first", repr(lead[:60]))
    cd = load(d, "probe-copy-download.json") or {}
    dl = d / "download.md"
    if not cd or not dl.is_file():
        r.out("FAIL", "download-copy", f"the download or the clipboard couldn't be read: {cd}")
    else:
        clip = base64.b64decode(cd.get("clipB64") or "")
        got = dl.read_bytes()
        r.check(clip == got, "download-copy", "Download .md and Copy give the same bytes",
                f"sha256 {hashlib.sha256(got).hexdigest()[:12]} vs {hashlib.sha256(clip).hexdigest()[:12]}, {len(got)} vs {len(clip)} bytes")
        r.check(text is not None and got.startswith(b"# Genie One in ") and got.endswith(b"\n" + text.encode("utf-8")),
                "download-is-report", "and both are the lead, then the API's report")
        run_id = run["run"]["run_id"] if isinstance(run, dict) else ""
        r.check(cd.get("filename") == f"report-{run_id[:8]}.md", "download-name",
                f"the file is report-<first 8 of R2>.md ({cd.get('filename')})")
    cb = load(d, "probe-compare-before.json") or {}
    prev = previous_of(run["run"], runs) if isinstance(run, dict) and isinstance(runs, list) else None
    r.check(prev is not None and prev["run_id"] == expected_with, "oracle", "the oracle's previous run of R2 is R1",
            f"oracle found {prev and prev['run_id']}")
    if not r.check(cb.get("present") is True and cb.get("disabled") is False, "compare-enabled",
                   "Compare with previous is enabled", str(cb)):
        r.out("BLOCKED", "compare-deltas", "Compare wasn't enabled, so it wasn't clicked")
        return
    calls = view_calls(d)
    lookups = [i for i, c in enumerate(calls) if re.match(r"GET /api/genie-one-eval/runs\?", c)]
    compares = [i for i, c in enumerate(calls) if "/compare?" in c]
    lk_ok = False
    if lookups:
        q = parse_qs(urlsplit(calls[lookups[-1]].split(" ")[1]).query)
        lk_ok = q.get("limit") == ["100"] and q.get("question_set_ref") == [run["run"]["question_set_ref"]]
    cmp_ok = False
    if compares:
        u = urlsplit(calls[compares[-1]].split(" ")[1])
        cmp_ok = parse_qs(u.query).get("with") == [expected_with] and u.path.endswith(f"/runs/{run['run']['run_id']}/compare")
    r.check(lk_ok and cmp_ok and lookups[-1] < compares[-1], "calls",
            "the view called GET /runs?limit=100&question_set_ref=<R2's set>, then /runs/{R2}/compare?with={R1}",
            f"{len(lookups)} lookups, {len(compares)} compares in the request log")
    c = load(d, "probe-compare.json") or {}
    if c.get("state") != "done":
        r.out("FAIL", "compare-deltas", f"the compare panel shows {c.get('testid')}: {(c.get('text') or '')[:200]!r} (API {cstatus})")
        return
    want_m = [m for m in comp["measures"] if m.get("delta_pts") not in (None, 0)]
    got_m = c.get("measures") or []
    r.check([m["label"] for m in got_m] == [m["label"] for m in want_m], "moved-only",
            "only measures that moved are shown, in the API's order",
            f"shown {[m['label'] for m in got_m]}, moved {[m['label'] for m in want_m]}")
    r.check([m["delta"] for m in got_m] == [delta_text(m["delta_pts"]) for m in want_m], "delta-text",
            "each delta reads as the API's delta_pts", f"{[m['delta'] for m in got_m]}")
    for kind, key in (("flipped_to_pass", "toPass"), ("flipped_to_fail", "toFail")):
        want = [q["question"] for q in comp["questions"] if q["change"] == kind]
        r.check(c.get(key) == want, f"flipped-{kind[8:]}", f"{kind}: exactly the API's flipped questions",
                f"shown {c.get(key)}, API {want}")
    if not want_m and not any(q["change"].startswith("flipped") for q in comp["questions"]):
        r.check(c.get("nothing") == "No measure moved and no question flipped.", "nothing-moved",
                "nothing moved: the panel says so")


# ---------------------------------------------------------------- E-11
def tile_text(m: dict) -> tuple[str, str | None]:
    """qa's reading of the tile copy (ux-spec copy rules: coverage beside every percentage)."""
    if m["status"] == "not_run":
        return "not run", None
    misses = m["unit"] == "misses"
    if m["status"] == "no_evaluable" or m["evaluable"] <= 0:
        return (NO_MISSES if misses else NO_EVALUABLE), None
    cov = f"of {m['total']} {'miss' if m['total'] == 1 else 'misses'}" if misses else f"{m['evaluable']} of {m['total']} evaluable"
    if m["value"] is None:
        return "-", cov
    return f"{int(m['value'] * 100 + 0.5)}%", cov


# What never measures (the plan's UX v2 preamble), listed after the scorecard's not-run measures.
NOT_MEASURED_IN_M2 = ("from certified sources", "judge agreement", "safety")


def evidence_ids(rec: dict) -> set[str]:
    return {i for i in (rec.get("evidence") or {}).get("question_ids") or [] if isinstance(i, str)}


def cause_rows(recs: list[dict]) -> list[tuple[str, int]]:
    """qa's rebuild of "Where it goes wrong": (category, distinct questions its recommendations'
    evidence names), empty causes left out, most questions first."""
    by: dict[str, set[str]] = {}
    for x in recs:
        by.setdefault(x.get("category"), set()).update(evidence_ids(x))
    return sorted(((c, len(ids)) for c, ids in by.items() if ids), key=lambda x: -x[1])


def count_tiers(pairs: list[tuple]) -> list[set]:
    """Rows grouped by equal count, in order: ties are ordered by step and label, which qa doesn't rebuild."""
    out: list[set] = []
    for i, p in enumerate(pairs):
        if i and pairs[i - 1][1] == p[1]:
            out[-1].add(p)
        else:
            out.append({p})
    return out


def e11(d: Path, r: R) -> None:
    sstatus, sc = api(d, "scorecard")
    rstatus, run = api(d, "run")
    recstatus, recs = api(d, "recommendations")
    _, cfg = api(d, "config")
    ov = load(d, "probe-overview.json") or {}
    if not isinstance(run, dict) or not isinstance(run.get("run"), dict):
        r.out("FAIL", "summary", f"GET /runs/<R1> answered {rstatus}; E-11 can't check the Summary against it")
        return
    if not isinstance(sc, dict) or not sc.get("ready"):
        r.out("FAIL", "summary", f"the scorecard isn't ready (API {sstatus}); E-11 needs a finished R1")
        return
    if not isinstance(recs, dict):
        r.out("FAIL", "summary", f"GET /runs/<R1>/recommendations answered {recstatus}; E-11 can't check the causes")
        return
    # The Summary: the headline is the run's own, never re-derived from the measures.
    h = run["run"].get("headline")
    hl = ov.get("headline") or {}
    if h is None:
        r.check(ov.get("none") is not None, "headline", "a run with no headline says so on its Summary", f"shown {hl}")
    elif h.get("right") is None or h.get("evaluable", 0) == 0:
        r.check(hl.get("pct") is None and (hl.get("nothing") or "").startswith("No questions could be checked"), "headline",
                "nothing evaluable says so and shows no percentage", f"shown {hl}")
    else:
        want = (f"{int(100 * h['right'] / h['evaluable'] + 0.5)}%", f"{h['right']} of {h['evaluable']} right")
        r.check((hl.get("pct"), hl.get("count")) == want, "headline", "the headline's percentage and count are the run's headline",
                f"shown {hl.get('pct')!r} {hl.get('count')!r}, want {want}")
    if h is not None:
        r.check(hl.get("partial") is bool(h.get("partial")), "headline-partial", "the partial tag shows exactly when the headline is partial")
        ne = h.get("not_evaluable", 0)
        r.check((hl.get("notEvaluable") or "").startswith(f"{ne} not evaluable") if ne > 0 else hl.get("notEvaluable") is None,
                "headline-not-evaluable", "the not-evaluable count is the headline's", f"shown {hl.get('notEvaluable')!r}, want {ne}")
    # Each computed measure on the Summary reads as the scorecard (ux-spec copy rules: coverage beside every percentage).
    shown = {m["id"]: m for m in ov.get("measures") or []}
    bad = []
    for m in sc["measures"]:
        key = {"source_quality": "source-quality", "fix_confidence": "fix-confidence"}.get(m["id"])
        if key is None:
            continue
        got = shown.get(key)
        if m["status"] == "not_run":
            if got is not None:
                bad.append(f"{m['id']}: not run but shown")
            continue
        fig, cov = tile_text(m)
        want = f"{fig} ({cov})" if cov else fig
        if got is None or (got.get("label"), got.get("value")) != (m["label"], want):
            bad.append(f"{m['id']}: shown {got}, want {m['label']!r} {want!r}")
    r.check(not bad, "measure-text", "each measure row's label, figure and coverage match the scorecard", "; ".join(bad))
    r.check((shown.get("ai") or {}).get("value") == "uncalibrated", "ai-checks", "the AI checks read uncalibrated and count in no figure",
            f"shown {(shown.get('ai') or {}).get('value')!r}")
    acc = next((m for m in sc["measures"] if m["id"] == "answer_accuracy"), None)
    if h is not None and acc is not None:
        r.check(h.get("evaluable") == acc.get("evaluable"), "headline-evaluable",
                "the headline's evaluable count is the scorecard's answer accuracy coverage",
                f"headline {h.get('evaluable')}, scorecard {acc.get('evaluable')}")
    if h is not None:
        c, ce = h.get("consistent"), h.get("consistency_evaluable") or 0
        want_c = "No questions could be checked" if c is None or ce == 0 else f"{int(100 * c / ce + 0.5)}% ({c} of {ce} evaluable)"
        got_c = (shown.get("consistent") or {}).get("value")
        r.check(got_c == want_c, "consistency", "consistency across repeats is the headline's", f"shown {got_c!r}, want {want_c!r}")
    want_nm = [m["label"].lower() for m in sc["measures"] if m["status"] == "not_run"] + list(NOT_MEASURED_IN_M2)
    want_nm_text = f"Not measured in this run: {', '.join(want_nm)}."
    r.check(ov.get("notMeasured") == want_nm_text, "not-measured",
            "the not-run measures, then what M2 never measures, named in words with no number",
            f"shown {ov.get('notMeasured')!r}, want {want_nm_text!r}")
    # Where it goes wrong: exactly qa's rebuild from the run's recommendations, in its order.
    flat = [x for g in recs.get("groups") or [] for lv in (g.get("levers") or []) for x in (lv.get("recommendations") or [])]
    rows = ov.get("causeRows") or []
    got_rows = [(c.get("category"), c.get("count")) for c in rows]
    exp_rows = [(c, f"{n} question{'' if n == 1 else 's'}") for c, n in cause_rows(flat)]
    r.check(count_tiers(got_rows) == count_tiers(exp_rows), "cause-rows",
            "one row per cause with its distinct questions, empty causes left out, most questions first",
            f"shown {got_rows}, want {exp_rows}")
    r.check(all(re.fullmatch(r"\d+ questions?", c.get("count") or "") and not (c.get("count") or "").startswith("0 ") for c in rows),
            "cause-counts", "each cause row counts its questions, never 0", f"{[c.get('count') for c in rows]}")
    r.check(ov.get("causesWrong") != "0 wrong", "causes-wrong", 'no "0 wrong" beside the causes')
    if h is not None and acc is not None and isinstance(acc.get("failed_question_ids"), list):
        wrong_ids = set(acc["failed_question_ids"])
        placed = {i for x in flat for i in evidence_ids(x)}
        unplaced = len(wrong_ids - placed)
        m = re.fullmatch(r"(\d+) (?:more )?wrong answers? ha(?:s|ve) no cause listed\.", ov.get("causesUnplaced") or "")
        shown_unplaced = int(m.group(1)) if m else 0
        r.check(shown_unplaced == unplaced, "causes-unplaced", "the wrong answers no cause lists are counted, never dropped",
                f"shown {ov.get('causesUnplaced')!r}, want {unplaced}")
        if wrong_ids:
            r.check(ov.get("causesWrong") == f"{len(wrong_ids)} wrong", "causes-wrong-count",
                    "the wrong count beside the causes is the answers it opens", f"shown {ov.get('causesWrong')!r}, want {len(wrong_ids)}")
    qs = load(d, "probe-questions.json") or {}
    want_q = [q["question_id"] for q in run["questions"]] if isinstance(run, dict) else None
    r.check(qs.get("selected") == "Questions" and qs.get("rows") == want_q, "questions",
            "the Questions tab lists R1's questions in the API's order", f"selected {qs.get('selected')!r}, {len(qs.get('rows') or [])} rows vs {len(want_q or [])}")
    st = load(d, "probe-setup.json") or {}
    if st.get("state") is None:
        r.out("FAIL", "copy-blocks", "the setup checklist didn't render on Setup and access (?setup=1)")
        return
    grants = (cfg or {}).get("grants") or []
    want_blocks = {f"g1e-setup-sql-{g['id']}": (g["grant_sql"], f"Copy SQL for {g['privilege']} on {g['object']}")
                   for g in grants if g.get("status") == "missing" and g.get("source") != "run"}
    got = {b["testid"]: (b["pre"], b["button"]) for b in st.get("blocks") or []}
    if not want_blocks:
        r.out("BLOCKED", "copy-blocks", f"no grant is missing on dev (checklist {st.get('state')}), so no copy block renders")
        return
    # Show SQL is an admin's; anyone else gets the same statements under Request access.
    if st.get("admin") == "true":
        r.check(got == want_blocks, "copy-blocks",
                f"an admin's Show SQL gives a copy block (code + Copy SQL button) for each of the {len(want_blocks)} missing grants",
                f"shown {sorted(got)}, want {sorted(want_blocks)}")
    else:
        sql = sorted(code for code, _ in want_blocks.values())
        r.check(not got and st.get("showSql") == 0 and sorted((st.get("request") or "").split("\n")) == sql, "copy-blocks",
                f"read-only: no Show SQL, and Request access holds the {len(sql)} missing grants' statements",
                f"{len(got)} blocks, {st.get('showSql')} Show SQL, request {len((st.get('request') or '').splitlines())} lines")
    cp = load(d, "probe-setup-copy.json") or {}
    r.check(cp.get("clicked") is True and cp.get("same") is True, "copy-block-copy", "its Copy button copies the code exactly", str(cp))


# The deep-link copy by deep_links. Expired: ux-spec.md:350. Unknown: openapi 1.10's copy
# (contracts/CHANGELOG.md:413; the ux-spec line follows in a later docs batch).
DEEP_EXPIRED = "Genie One link expired: a later run cleared this identity's history."
DEEP_UNKNOWN = "This link may have expired: the run records can't show whether a later run cleared this identity's history."


def f068(d: Path, r: R) -> None:
    for name in ("expired", "live", "unknown"):
        status, run = api(d, f"run-{name}")
        if status != "200" or not isinstance(run, dict):
            r.out("FAIL", f"{name}-api", f"GET /runs/<{name} run> answered {status}")
            continue
        r.check(run.get("deep_links") == name, f"{name}-api", f"the API says deep_links {name!r} for this run",
                f"it says {run.get('deep_links')!r}")
        for where, links_key, exp_key, unk_key in (("table", "links", "expired", "unknown"),
                                                   ("drawer", "drawerLink", "drawerExpired", "drawerUnknown")):
            p = load(d, f"probe-{where}-{name}.json") or {}
            links, expired, unknown = p.get(links_key), p.get(exp_key) or [], p.get(unk_key) or []
            if name == "expired":
                ok = not links and expired and all(t.strip() == DEEP_EXPIRED for t in expired) and not unknown
                text = "the expired text in place of the link, character for character, and no link"
            elif name == "live":
                ok = bool(links) and not expired and not unknown
                text = "the link, with neither text"
            else:
                ok = bool(links) and not expired and unknown and all(t.strip() == DEEP_UNKNOWN for t in unknown)
                text = "the link and then the may-have-expired text, character for character"
            r.check(bool(ok), f"{name}-{where}", f"{where}: {text}",
                    f"links {links}, expired {expired[:2]}, unknown {unknown[:2]}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("row", choices=["E-02", "E-03", "E-04", "E-10", "E-11", "F-068"])
    ap.add_argument("dir")
    ap.add_argument("--repeats", type=int, default=2)
    a = ap.parse_args()
    d = Path(a.dir)
    if not d.is_dir():
        print(f"browser_check: {d.name} is not a folder (run browser_run.sh first)", file=sys.stderr)
        return 2
    r = R(a.row)
    errors(d, r)
    try:
        {"E-02": lambda: e02(d, r, a.repeats), "E-03": lambda: e03(d, r), "E-04": lambda: e04(d, r),
         "E-10": lambda: e10(d, r), "E-11": lambda: e11(d, r), "F-068": lambda: f068(d, r)}[a.row]()
    except (KeyError, TypeError, AttributeError, IndexError, ValueError) as exc:
        r.out("FAIL", "checker", f"a file the checker needs is missing or malformed ({type(exc).__name__}: {exc})")
    print(f"{a.row}: " + ("FAIL" if r.failed else f"NOT PROVEN ({r.blocked} blocked, none failed)" if r.blocked else "PASS"))
    return 1 if r.failed else 0


if __name__ == "__main__":
    sys.exit(main())
