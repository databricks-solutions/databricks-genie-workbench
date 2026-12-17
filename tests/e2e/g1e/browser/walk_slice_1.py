#!/usr/bin/env python3
"""The slice 1 walkthrough, scripted and read-only (`.harness/reports/walkthrough-slice-1.md`).

    HARNESS=<harness> python3 -I walk_slice_1.py --app-url https://<app> --scope-id <existing scope> --out <folder>
    HARNESS=<harness> python3 -I walk_slice_1.py --dry-run --dist <frontend/dist> --openapi <openapi.yaml> \
        --scope-id <id> --out <folder>

For each step it opens the step's route, reads what a person reads (one line per text node, code included), applies the
display rule (`display_rules.py`, the TS table's port, read from its fixture) and checks the exact words the walkthrough
names. It writes `walk-slice-1.json` and `walk-slice-1.txt` to --out, which must sit outside the repo.

Read-only. The walk navigates by URL and clicks only the test IDs in ALLOWED_CLICKS (`guard_click` refuses any other
before the browser is asked). It never types. The browser is `bin/pw.sh qa`, as browser_run.sh drives it. Live, `proxy.py`
adds the token, as it does for the other browser rows; this script never reads a token or a credentials file.

Exit: 0 when every step passes; 1 when a step fails or is blocked; 2 on a usage or environment error.
A run is for the human's walk to confirm: do not run it against dev from a lane.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import socket
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))  # the script runs under -I, which leaves its own folder off sys.path
from display_rules import display_problems

REPO = Path(__file__).resolve().parents[4]
TOKEN_VARS = ("DATABRICKS_TOKEN", "DATABRICKS_ACCESS_TOKEN", "DATABRICKS_CLIENT_SECRET", "BEARER_TOKEN", "APP_TOKEN")
HARNESS_PROJECT_NAME = "genie-one-eval"

# The only clicks the walk makes: each test ID of a read-only control the walkthrough names, with its label for the report.
# "Show them" opens rows of the plan grid; "Show the current version" leaves an older benchmark; "Check again" re-reads setup.
ALLOWED_CLICKS: dict[str, str] = {
    "g1e-setup-recheck": "Check again",
    "g1e-plan-show-all": "Show them",
    "g1e-bench-current": "Show the current version",
}
# Defence in depth: a name that reads as a write is refused even if someone adds it to the allow-list.
WRITE_WORDS = re.compile(r"generate|save|approve|reject|mark|applied|retest|start|create|regenerate|request|delete|"
                         r"cancel|submit|apply|propose|send", re.IGNORECASE)
SCOPE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
# What a person reads: every displayed text node, never a script's, style's, noscript's or template's source
# (index.html's loading shell is a <script> holding markup) nor a hidden element's (App.tsx keeps the Create chat
# mounted with display: none). Read once the screen settles: no aria-busy element and the same text twice,
# 250 ms apart, for at most 30 s, then as it stands (the first live run, read the boot shell).
READ_TEXT_JS = ("async () => { const skip = new Set(['SCRIPT', 'STYLE', 'NOSCRIPT', 'TEMPLATE']);"
                " const read = () => { const parts = []; const w = document.createTreeWalker(document.body,"
                " NodeFilter.SHOW_TEXT, { acceptNode: (n) => { for (let e = n.parentElement; e; e = e.parentElement) {"
                " if (skip.has(e.tagName) || e.hidden) return NodeFilter.FILTER_REJECT;"
                " const c = getComputedStyle(e); if (c.display === 'none' || c.visibility === 'hidden')"
                " return NodeFilter.FILTER_REJECT } return NodeFilter.FILTER_ACCEPT } });"
                " for (let n = w.nextNode(); n; n = w.nextNode()) { const t = (n.textContent || '').trim();"
                " if (t) parts.push(t) } return parts.join('\\n') };"
                " let last = null; for (let i = 0; i < 120; i++) { const now = read();"
                " if (!document.querySelector('[aria-busy=\"true\"]') && now === last) return now; last = now;"
                " await new Promise((r) => setTimeout(r, 250)) } return read() }")


class BrowserError(RuntimeError):
    """A screen the walk couldn't read: its step is BLOCKED, never a pass."""


class RefusedClick(RuntimeError):
    """A click that isn't a read-only control on the allow-list."""


@dataclass(frozen=True)
class Step:
    id: str
    title: str
    route: str
    must: tuple[str, ...]
    must_any: tuple[tuple[str, ...], ...] = ()
    clicks: tuple[str, ...] = ()
    needs_scope: bool = True


# The steps' exact words, as the walkthrough writes them (a test checks each `must` against the walkthrough's text).
STEPS: tuple[Step, ...] = (
    Step("1", "Setup and access", "setup", must=("Setup and access",), must_any=(("Ready to run", "GRANT"),),
         clicks=("g1e-setup-recheck",), needs_scope=False),
    Step("2", "New benchmark, step 1 of 5: Choose data", "scope",
         must=("Step 1 of 5 ·", "Which data should Genie use?", "View by", "Domain", "Catalog")),
    Step("3", "Step 2 of 5: Check access", "access",
         must=("Step 2 of 5 ·", "Check access", "The app calculates expected results.", "You can’t run a benchmark as yourself.", "See personas",
               "Each run clears earlier Genie One chats for every group it uses.", "Check again")),
    Step("4", "Step 3 of 5: Plan questions", "plan",
         must=("Step 3 of 5 ·", "Plan questions", "What will this benchmark test?", "Adjust coverage",
               "How we estimated this", "Generate questions"),
         clicks=("g1e-plan-show-all",)),
    Step("5", "Step 4 of 5: Review", "review", must=("Step 4 of 5 ·", "Review questions", "Version ")),
    Step("6", "Step 5 of 5: Run", "run",
         must=("Step 5 of 5 ·", "Run this benchmark?", "Find results in Benchmarks.",
               "Finish without running", "Open the benchmark")),
    Step("7", "The Benchmark", "benchmark",
         must=("Benchmark", "Certified", "Defined", "Inferred", "· generated"), clicks=("g1e-bench-current",)),
)


def guard_click(testid: str) -> str:
    """The test ID if the walk may click it; RefusedClick for anything else (a write, a label, an unknown ID)."""
    if testid not in ALLOWED_CLICKS or WRITE_WORDS.search(testid):
        raise RefusedClick(f"the walk clicks only its read-only controls, not {testid!r}")
    return testid


def valid_scope_id(value: str) -> str:
    if not SCOPE_ID.match(value or ""):
        raise ValueError("the scope ID has odd characters or is empty")
    return value


def route_url(base: str, step: Step, scope_id: str | None) -> str:
    if step.route == "setup":
        return f"{base}/?view=genie-one-eval&setup=1"
    return f"{base}/?view=genie-one-eval&scope={urllib.parse.quote(scope_id or '', safe='')}&step={step.route}"


def die(message: str, code: int = 2) -> None:
    print(message, file=sys.stderr)
    raise SystemExit(code)


def check_out_dir(out: Path, repo_root: Path = REPO) -> Path:
    """The report folder, created; it must not be inside the repo (a report names what the screens show)."""
    resolved = Path(out).resolve()
    if resolved == repo_root.resolve() or repo_root.resolve() in resolved.parents:
        die(f"walk: --out is inside the repo ({repo_root}); give a folder outside it")
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved


def refuse_token_env(environ) -> None:
    for var in TOKEN_VARS:
        if environ.get(var):
            die(f"walk: {var} is set in the environment; unset it (only proxy.py reads the token)")


def _check(name: str, ok: bool, detail: str = "") -> dict:
    return {"check": name, "status": "PASS" if ok else "FAIL", "detail": detail}


def run_walk(browser, base: str, scope_id: str | None, steps: tuple[Step, ...] = STEPS) -> dict:
    """Walk each step through `browser` (goto, read_text, click). Returns the report: per step, its checks and the
    display problems found, and the verdict."""
    results = []
    for step in steps:
        result = {"id": step.id, "title": step.title, "route": step.route, "status": "PASS", "checks": [],
                  "display_problems": [], "clicks": []}
        results.append(result)
        if step.needs_scope and not scope_id:
            result.update(status="BLOCKED", checks=[{"check": "scope", "status": "BLOCKED",
                                                     "detail": "pass --scope-id of an existing scope"}])
            continue
        try:
            browser.goto(route_url(base, step, scope_id))
            text = browser.read_text()
            for testid in step.clicks:
                guard_click(testid)
                if browser.click(testid):
                    result["clicks"].append(testid)
                    text = browser.read_text()
        except BrowserError as exc:
            result.update(status="BLOCKED", checks=[{"check": "read the screen", "status": "BLOCKED", "detail": str(exc)}])
            continue
        checks = [_check(word, word in text) for word in step.must]
        checks += [_check(" or ".join(group), any(word in text for word in group)) for group in step.must_any]
        problems = display_problems(text)
        checks.append(_check("display rule", not problems, f"{len(problems)} found"))
        result["checks"] = checks
        result["display_problems"] = problems
        result["status"] = "FAIL" if any(c["status"] == "FAIL" for c in checks) else "PASS"
    if any(r["status"] == "FAIL" for r in results):
        verdict = "FAIL"
    elif any(r["status"] == "BLOCKED" for r in results):
        verdict = "BLOCKED"
    else:
        verdict = "PASS"
    return {"walkthrough": "walkthrough-slice-1", "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "scope_given": bool(scope_id), "steps": results, "verdict": verdict}


def write_report(report: dict, out: Path) -> None:
    out = Path(out)
    (out / "walk-slice-1.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    lines = [f"walkthrough slice 1: {report['verdict']}"]
    for step in report["steps"]:
        lines.append(f"{step['id']} {step['title']}: {step['status']}")
        for check in step["checks"]:
            if check["status"] != "PASS":
                lines.append(f"    {check['status']}: {check['check']}" + (f" ({check['detail']})" if check["detail"] else ""))
        for problem in step["display_problems"]:
            lines.append(f"    FOUND: {problem}")
    (out / "walk-slice-1.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


class PwBrowser:
    """The browser: `bin/pw.sh qa`, the same CLI browser_run.sh drives. Output is parsed as JSON, as browser_run reads it."""

    def __init__(self, harness: str):
        self.pw = Path(harness) / "bin" / "pw.sh"

    def _pw(self, *args: str) -> str:
        env = {**os.environ, "HARNESS_PROJECT": HARNESS_PROJECT_NAME}
        try:
            proc = subprocess.run([str(self.pw), "qa", *args], capture_output=True, text=True, env=env, timeout=120, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise BrowserError(f"the browser command didn't run ({type(exc).__name__})") from exc
        if proc.returncode != 0:
            raise BrowserError(f"the browser command {args[0]} exited {proc.returncode}")
        return proc.stdout

    def goto(self, url: str) -> None:
        self._pw("goto", url)

    def read_text(self) -> str:
        try:
            return json.loads(self._pw("--raw", "eval", READ_TEXT_JS).strip())
        except ValueError as exc:
            raise BrowserError("the page's text didn't come back") from exc

    def click(self, testid: str) -> bool:
        js = (f"async page => {{ const l = page.locator({json.dumps(f'[data-testid={testid}]')}); "
              "if (await l.count() === 0) return false; await l.first().click(); return true }")
        try:
            return json.loads(self._pw("--raw", "run-code", js).strip()) is True
        except ValueError:
            return False

    def close(self) -> None:
        try:
            self._pw("close")
        except BrowserError:
            pass


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_port(port: int, seconds: float = 30) -> None:
    for _ in range(int(seconds / 0.25)):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.25)
    die("walk: the local server didn't start")


def main(argv: list[str] | None = None, browser_factory=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--app-url", help="the https app URL (live); the proxy is started for it")
    ap.add_argument("--scope-id", help="an existing scope to read (the walk stops short of every write)")
    ap.add_argument("--out", required=True, help="the report folder, outside the repo")
    ap.add_argument("--dry-run", action="store_true", help="run against mock_api.py (needs --dist and --openapi)")
    ap.add_argument("--dist", help="dry run: the built frontend (frontend/dist)")
    ap.add_argument("--openapi", help="dry run: the openapi file the mock's examples come from")
    ap.add_argument("--port", type=int, default=4190, help="live: the proxy's local port")
    a = ap.parse_args(argv)

    refuse_token_env(os.environ)
    harness = os.environ.get("HARNESS", "")
    if not harness or not (Path(harness) / "bin" / "pw.sh").exists():
        print("walk: HARNESS is unset or has no bin/pw.sh: export HARNESS=<harness workspace>", file=sys.stderr)
        return 2
    out = check_out_dir(Path(a.out))
    scope_id = valid_scope_id(a.scope_id) if a.scope_id else None
    if a.dry_run and not (a.dist and a.openapi):
        print("walk: --dry-run needs --dist and --openapi", file=sys.stderr)
        return 2
    if not a.dry_run and not (a.app_url or "").startswith("https://"):
        print("walk: --app-url must be the https app URL (or use --dry-run)", file=sys.stderr)
        return 2

    procs: list[subprocess.Popen] = []
    try:
        if a.dry_run:
            port = _free_port()
            log = out / "mock-requests.log"
            procs.append(subprocess.Popen([sys.executable, "-I", str(HERE / "mock_api.py"), "--dist", a.dist,
                                           "--openapi", a.openapi, "--port", str(port), "--log", str(log),
                                           "--report", "text", "--recs", "empty", "--max-seconds", "900"],
                                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            base = f"http://127.0.0.1:{port}"
            _wait_port(port)
        else:
            port = a.port
            procs.append(subprocess.Popen([sys.executable, "-I", str(HERE / "proxy.py"), "--upstream", a.app_url,
                                           "--port", str(port), "--log", str(out / "requests.log"),
                                           "--max-seconds", "900"],
                                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            base = f"http://127.0.0.1:{port}"
            _wait_port(port)
        browser = browser_factory() if browser_factory else PwBrowser(harness)
        report = run_walk(browser, base, scope_id)
        write_report(report, out)
        print(f"walk slice 1: {report['verdict']} ({out})")
        return 0 if report["verdict"] == "PASS" else 1
    finally:
        for p in procs:
            p.terminate()
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    sys.exit(main())
