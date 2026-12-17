"""The scripted slice 1 walk is read-only, checks the walkthrough's own words, applies the display rule, and writes its
report outside the repo ("Parity at a slice's start"; `.harness/reports/walkthrough-slice-1.md`). Offline:
a fake browser stands in for `bin/pw.sh`, and `mock_api.py` is started for real in the dry-run leg.
"""

import importlib.util
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
BROWSER = ROOT / "tests" / "e2e" / "g1e" / "browser"
OPENAPI = ROOT / "contracts" / "api" / "openapi.yaml"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, BROWSER / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod  # a dataclass looks its module up while it's built
    spec.loader.exec_module(mod)
    return mod


walk = _load("walk_slice_1")

WRITE_CONTROLS = ["g1e-bench-regenerate-create", "g1e-plan-generate", "g1e-plan-save", "g1e-review-approve",
                  "g1e-setup-save", "g1e-scope-save-resolve", "g1e-plan-start", "g1e-fix-mark-applied"]


@pytest.mark.parametrize("testid", sorted(walk.ALLOWED_CLICKS))
def test_wi_m21_walk_wi_read_only_the_allow_listed_test_ids_may_be_clicked(testid):
    assert walk.guard_click(testid) == testid


@pytest.mark.parametrize("testid", WRITE_CONTROLS + ["", " g1e-setup-recheck", "g1e-setup-recheck ", "Generate questions",
                                                       "*", "button", "g1e-setup-recheck\"]; fetch('/x')", "Check again"])
def test_wi_m21_walk_wi_read_only_every_other_click_is_refused(testid):
    with pytest.raises(walk.RefusedClick):
        walk.guard_click(testid)


def test_wi_m21_walk_wi_read_only_the_allow_list_names_no_write():
    for testid in walk.ALLOWED_CLICKS:
        assert not walk.WRITE_WORDS.search(testid), testid


def test_wi_m21_walk_wi_read_only_no_step_clicks_a_name_outside_the_allow_list():
    for step in walk.STEPS:
        for testid in step.clicks:
            assert testid in walk.ALLOWED_CLICKS


class FakeBrowser:
    """Stands in for the pw.sh driver: text per route, a read that fails, and a record of every call."""

    def __init__(self, texts, fail_on=()):
        self.texts = texts
        self.fail_on = set(fail_on)
        self.url = None
        self.urls = []
        self.clicked = []

    def goto(self, url):
        self.url = url
        self.urls.append(url)
        if any(f in url for f in self.fail_on):
            raise walk.BrowserError("the page didn't answer")

    def read_text(self):
        for key, text in self.texts.items():
            if key in self.url:
                return text
        return ""

    def click(self, testid):
        self.clicked.append(testid)
        return True


def _all_words_text():
    return "\n".join(w for s in walk.STEPS for w in s.must) + "\nReady to run\nSetup and access"


def test_wi_m21_walk_wi_every_step_passes_when_its_words_show_and_nothing_breaks_the_display_rule():
    browser = FakeBrowser({"view=genie-one-eval&setup": _all_words_text(), "step=": _all_words_text()})
    report = walk.run_walk(browser, "http://127.0.0.1:1", "0123abcd")
    assert [s["status"] for s in report["steps"]] == ["PASS"] * len(walk.STEPS)
    assert report["verdict"] == "PASS"


def test_wi_m21_walk_wi_a_display_problem_fails_its_step_and_names_what_it_found():
    text = _all_words_text() + "\nPlan for 0123456789abcdef0123456789abcdef"
    browser = FakeBrowser({"view=genie-one-eval&setup": _all_words_text(), "step=": text})
    report = walk.run_walk(browser, "http://127.0.0.1:1", "0123abcd")
    step2 = report["steps"][1]
    assert step2["status"] == "FAIL"
    assert any(p.startswith("a hex ID") for p in step2["display_problems"])


def test_wi_m21_walk_wi_a_missing_walkthrough_word_fails_the_step():
    missing = _all_words_text().replace("View by", "")
    browser = FakeBrowser({"view=genie-one-eval&setup": _all_words_text(), "step=": missing})
    report = walk.run_walk(browser, "http://127.0.0.1:1", "0123abcd")
    assert report["steps"][1]["status"] == "FAIL"
    assert any(c["check"] == "View by" and c["status"] == "FAIL" for c in report["steps"][1]["checks"])


def test_wi_m21_walk_wi_without_a_scope_id_only_setup_runs_and_the_scope_steps_are_blocked():
    browser = FakeBrowser({"setup": _all_words_text()})
    report = walk.run_walk(browser, "http://127.0.0.1:1", None)
    assert report["steps"][0]["status"] == "PASS"
    assert [s["status"] for s in report["steps"][1:]] == ["BLOCKED"] * (len(walk.STEPS) - 1)
    assert report["verdict"] != "PASS"


def test_wi_m21_walk_wi_a_browser_read_that_fails_is_blocked_never_a_pass():
    browser = FakeBrowser({"setup": _all_words_text()}, fail_on=["step=access"])
    report = walk.run_walk(browser, "http://127.0.0.1:1", "0123abcd")
    access = next(s for s in report["steps"] if s["title"].startswith("Step 2 of 5"))
    assert access["status"] == "BLOCKED"
    assert report["verdict"] != "PASS"


def test_wi_m21_walk_wi_the_walk_clicks_only_what_each_step_names_and_checks_after_the_click():
    browser = FakeBrowser({"setup": _all_words_text(), "step=": _all_words_text()})
    walk.run_walk(browser, "http://127.0.0.1:1", "0123abcd")
    assert browser.clicked == ["g1e-setup-recheck", "g1e-plan-show-all", "g1e-bench-current"]


def test_wi_m21_walk_wi_routes_are_the_app_routes_the_walkthrough_names():
    base = "http://127.0.0.1:4190"
    assert walk.route_url(base, walk.STEPS[0], "0123abcd") == f"{base}/?view=genie-one-eval&setup=1"
    assert walk.route_url(base, walk.STEPS[1], "0123abcd") == f"{base}/?view=genie-one-eval&scope=0123abcd&step=scope"
    assert walk.route_url(base, walk.STEPS[-1], "0123abcd") == f"{base}/?view=genie-one-eval&scope=0123abcd&step=benchmark"


@pytest.mark.parametrize("value", ["abc/../x", "a b", "x;rm", "", "x" * 200])
def test_wi_m21_walk_wi_a_scope_id_with_odd_characters_is_refused(value):
    with pytest.raises(ValueError):
        walk.valid_scope_id(value)


def test_wi_m21_walk_wi_the_report_folder_must_be_outside_the_repo(tmp_path):
    with pytest.raises(SystemExit):
        walk.check_out_dir(ROOT / "scratch-walk", ROOT)
    assert walk.check_out_dir(tmp_path, ROOT) == tmp_path.resolve()


def test_wi_m21_walk_wi_the_walk_refuses_a_token_variable_in_its_environment():
    with pytest.raises(SystemExit) as exc:
        walk.refuse_token_env({"DATABRICKS_TOKEN": "x"})
    assert exc.value.code == 2
    walk.refuse_token_env({"HOME": "/tmp"})


def test_wi_m21_walk_wi_the_report_is_json_and_text_outside_the_repo_and_names_no_host(tmp_path):
    browser = FakeBrowser({"setup": _all_words_text(), "step=": _all_words_text()})
    report = walk.run_walk(browser, "http://127.0.0.1:1", "0123abcd")
    walk.write_report(report, tmp_path)
    data = json.loads((tmp_path / "walk-slice-1.json").read_text(encoding="utf-8"))
    assert data["verdict"] == "PASS"
    text = (tmp_path / "walk-slice-1.txt").read_text(encoding="utf-8")
    assert "Setup and access" in text and "PASS" in text
    assert "127.0.0.1" not in json.dumps(data) and "0123abcd" not in json.dumps(data)


def test_wi_m21_walk_wi_dry_run_without_harness_refuses_cleanly(tmp_path):
    env = {k: v for k, v in os.environ.items() if k != "HARNESS"}
    proc = subprocess.run([sys.executable, "-I", str(BROWSER / "walk_slice_1.py"), "--dry-run",
                           "--dist", str(tmp_path), "--openapi", str(OPENAPI), "--scope-id", "0123abcd",
                           "--out", str(tmp_path / "out")], capture_output=True, text=True, env=env, timeout=60, check=False)
    assert proc.returncode == 2
    assert "HARNESS" in proc.stderr


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_wi_m21_walk_wi_the_dry_run_server_is_mock_api_and_answers_the_app_and_its_api(tmp_path):
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "index.html").write_text("<!doctype html><title>dry</title>", encoding="utf-8")
    port = _free_port()
    log = tmp_path / "mock.log"
    proc = subprocess.Popen([sys.executable, "-I", str(BROWSER / "mock_api.py"), "--dist", str(dist), "--openapi",
                             str(OPENAPI), "--port", str(port), "--log", str(log), "--max-seconds", "60"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    try:
        for _ in range(120):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=1)
                break
            except OSError:
                time.sleep(0.25)
        home = urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5).read().decode()
        api = urllib.request.urlopen(f"http://127.0.0.1:{port}/api/genie-one-eval/runs", timeout=5)
        assert "dry" in home
        assert api.status == 200
    finally:
        proc.terminate()
        proc.wait(timeout=10)


# --- the live reader (its first live run): what a person reads, once the screen has settled -------------
JSDOM = ROOT / "frontend" / "node_modules" / "jsdom"


def _read_in_dom(html: str, script: str = "") -> str:
    """READ_TEXT_JS run in a real DOM (jsdom), as the browser runs it; `script` changes the page meanwhile."""
    if not JSDOM.exists():
        pytest.skip("frontend/node_modules/jsdom isn't installed")
    js = (f"const {{ JSDOM }} = require({json.dumps(str(JSDOM))});"
          f"const dom = new JSDOM({json.dumps(html)}, {{ runScripts: 'outside-only' }});"
          "const w = dom.window; for (const k of ['document', 'NodeFilter', 'getComputedStyle']) global[k] = w[k];"
          f"w.eval({json.dumps(script)});"
          f"Promise.resolve(({walk.READ_TEXT_JS})()).then((t) => {{ process.stdout.write(JSON.stringify(t)); process.exit(0) }});")
    out = subprocess.run(["node", "-e", js], capture_output=True, text=True, timeout=60, check=True).stdout
    return json.loads(out)


def test_wi_m21_walk_wi_the_reader_skips_script_and_style_source():
    """index.html's loading shell is a <script> whose source holds markup; no person reads it."""
    html = ("<body><div id=root><p>Setup: Ready</p></div><script>var x = '<div class=\"h-14\">';</script>"
            "<style>.a { color: red }</style><noscript>Enable JavaScript</noscript><template><b>t</b></template></body>")
    assert _read_in_dom(html) == "Setup: Ready"


def test_wi_m21_walk_wi_the_reader_waits_for_a_busy_screen_to_settle():
    """The loading shell is aria-busy until the app's first render replaces it; the walk reads the rendered screen."""
    html = '<body><div id=root><div aria-busy="true"><span>Loading Genie One Eval</span></div></div></body>'
    later = ("setTimeout(() => { document.getElementById('root').innerHTML = '<h1>New scope</h1>' }, 600)")
    assert _read_in_dom(html, later) == "New scope"


def test_wi_m21_walk_wi_the_reader_skips_what_isnt_displayed():
    """App.tsx keeps the Create Genie Agent chat mounted with display: none; no person reads a hidden element."""
    html = ("<head><style>.hidden { display: none }</style></head><body><h1>Step 2 of 5</h1>"
            "<div class=hidden><h1>Create Genie Agent</h1></div><p hidden>gone</p>"
            "<p style='visibility: hidden'>invisible</p></body>")
    assert _read_in_dom(html) == "Step 2 of 5"


def test_wi_m21_walk_wi_the_setup_and_benchmark_words_are_the_apps_own_copy():
    """Smoke W1: the walk's words drifted from the app's ("Setup: Ready", "Generated "). These two name app copy,
    so each must be a literal in the frontend source, and a copy change fails here, not on dev."""
    src = "\n".join(p.read_text(encoding="utf-8") for p in (ROOT / "frontend" / "src").rglob("*.ts*")
                    if ".test." not in p.name)
    setup = next(s for s in walk.STEPS if s.route == "setup")
    bench = next(s for s in walk.STEPS if s.route == "benchmark")
    assert setup.must_any == (("Ready to run", "GRANT"),)
    assert '"Ready to run"' in src
    assert "· generated" in bench.must and "· generated {" in src

