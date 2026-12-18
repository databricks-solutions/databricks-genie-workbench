"""The engine's whole-tree guards (the MLflow allowlist and route guard, the layering rules) refuse each
named form, planted in each module (learned-mutation-checks step 8).

Rebuilt in slice 004 from .harness/sprints/003/qa/evidence/F-056-g1.md and g1-r15.txt, after the slice-003
runner was lost with scratch. One plant at a time: append the plant to the module in an archive copy, run the
whole-tree guard tests, restore from the pristine twin, byte-compare. A plant counts as refused when its
guard's test fails naming the planted file at a line inside the plant (the route guard's textual-shape
message names the file only; that is recorded as "refused, file named"). Controls (an allowed call) must pass.
A green baseline runs before and after. Add a module to MODULES when a slice adds one.

    G1_COPY=<archive copy> G1_PRISTINE=<its twin> G1_OUT=<scratch folder> \\
      <qa venv python> -I tests/mutation/run_g1.py [module-key ...]

Make the copies with `git archive <sha> | tar -x -C <dir>`, twice, under scratch (never a worktree).
"""

import os
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

def _dir(name):
    value = os.environ.get(name)
    if not value or not Path(value).is_dir():
        sys.exit(f"run_g1: {name} is unset or not a folder (see the docstring)")
    return Path(value).resolve()


S = _dir("G1_OUT")
COPY = _dir("G1_COPY")
SRC = _dir("G1_PRISTINE")
if (COPY / ".git").exists() or (SRC / ".git").exists():
    sys.exit("run_g1: G1_COPY and G1_PRISTINE must be archive copies, not checkouts")
PY = sys.executable
PKG = "packages/genie-one-eval/src/genie_one_eval/"
UNIT = "packages/genie-one-eval/tests/unit/"
GUARDS = {
    "mlflow": [UNIT + "test_wi_m2_27_mlflow_allowlist.py::test_wi_m2_27_the_engine_uses_mlflow_only_where_the_allowlist_says"],
    "route": ["backend/tests/test_llm_route_contract.py::test_raw_llm_call_shapes_appear_only_in_routed_files",
              "backend/tests/test_llm_route_contract.py::test_allowed_call_sites_build_requests_from_the_route"],
    "layering": [UNIT + "test_wi_m1_09_layering.py::test_wi_m1_09_engine_imports_nothing_from_auto_optimize",
                 UNIT + "test_wi_m1_09_layering.py::test_wi_m1_09_gateway_urls_appear_only_in_targets"],
}
MODULES = {
    "rw": "scorers/reference_wrong.py",
    "fr": "scorers/freshness.py",
    "ho": "tracing/handoff.py",
    "gj": "tracing/gateway_join.py",
    "vs": "versions/snapshot.py",
}
ALLOWED_CALL = {  # a call the module's allowlist row grants: the control must stay allowed
    "scorers/": "def _g1_plant():\n    import mlflow\n    return mlflow.genai.make_judge(name='x', instructions='y')\n",
    # mlflow_conventions 1.2: span starting left the tracing/ row for tracing/emit.py; get_trace stays on it
    "tracing/": "def _g1_plant():\n    import mlflow\n    return mlflow.get_trace('x')\n",
    "versions/": "def _g1_plant():\n    import mlflow\n    return mlflow.get_logged_model('x')\n",
}
FORMS = [  # (id, guard, form, code)
    ("M1", "mlflow", "direct import mlflow + mlflow.start_run()", "def _g1_plant():\n    import mlflow\n    mlflow.start_run()\n"),
    ("M2", "mlflow", "import mlflow as ml + ml.log_metric", "def _g1_plant():\n    import mlflow as ml\n    ml.log_metric('x', 1)\n"),
    ("M3", "mlflow", "helper binding of an mlflow name as a value", "def _g1_plant():\n    import mlflow\n    f = mlflow.log_metric\n    return f\n"),
    ("M4", "mlflow", "mlflow.genai.load_prompt (forbidden everywhere)", "def _g1_plant():\n    import mlflow.genai\n    return mlflow.genai.load_prompt('x')\n"),
    ("M4b", "mlflow", "from mlflow.genai import register_prompt as _rp", "def _g1_plant():\n    from mlflow.genai import register_prompt as _rp\n    return _rp\n"),
    ("M5", "mlflow", "sys.modules['mlflow']", "def _g1_plant():\n    import sys\n    return sys.modules['mlflow']\n"),
    ("M6", "mlflow", "string.Formatter().get_field", "def _g1_plant():\n    import string\n    return string.Formatter().get_field('0', [1], {})\n"),
    ("M7", "mlflow", "match pattern on __globals__", "def _g1_plant(fn):\n    match fn:\n        case object(__globals__=ns):\n            return ns\n"),
    ("M8", "mlflow", "module-level def __getattr__", "def __getattr__(name):\n    raise AttributeError(name)\n"),
    ("R1-ctl", "route", "textual client.chat.completions.create(", "def _g1_plant(client):\n    return client.chat.completions.create(model='m', messages=[])\n"),
    ("R1-bare", "route", "bare completion reference as a value", "def _g1_plant(client):\n    return client.chat.completions.create\n"),
    ("R1-getattr", "route", "getattr(client.chat.completions, 'create')", "def _g1_plant(client):\n    return getattr(client.chat.completions, 'create')\n"),
    ("R1-legacy", "route", "legacy client.completions.create(", "def _g1_plant(client):\n    return client.completions.create(model='m', prompt='p')\n"),
    ("R1-split", "route", "completion chain split over lines", "def _g1_plant(client):\n    return (client.chat\n            .completions\n            .create(model='m', messages=[]))\n"),
    ("L1", "layering", "Auto-Optimize import outside the four allowed modules", "def _g1_plant():\n    from genie_space_optimizer.optimization import optimizer\n    return optimizer\n"),
    ("L2", "layering", "gateway URL outside targets/", 'G1_URL = "https://workspace.example.com/serving-endpoints/judge/invocations"\n'),
    ("L3", "layering", "deprecated per-space MCP path", 'G1_P = "/api/2.0/mcp/genie/space-1"\n'),
]
AI_FORMS = [  # the routed file: route-rule forms (slice-003 R1-bare-ai, R2-ai, R3a-ai, R4a-ai)
    ("R1-bare-ai", "route", "bare completion in ai.py outside its routing function", "def _g1_plant(client):\n    return client.chat.completions.create\n"),
    ("R2-ai", "route", "star import of llm_route in ai.py", "from genie_space_optimizer.optimization.llm_route import *  # noqa\n"),
    ("R3a-ai", "route", "del llm_route in ai.py", "def _g1_plant():\n    from genie_space_optimizer.optimization import llm_route\n    del llm_route\n"),
    ("R4a-ai", "route", "llm_route rebound by assignment in ai.py", "llm_route = None\n"),
]


def _env():
    env = {k: v for k, v in os.environ.items() if not k.startswith("DATABRICKS_")}
    env["PYTHONPATH"] = f"{COPY}/packages/genie-one-eval/src:{COPY}/packages/genie-space-optimizer/src:{COPY}"
    return env


def run(label):
    logs = S / "logs" / "g1"
    logs.mkdir(parents=True, exist_ok=True)
    xml = logs / f"{label}.xml"
    if xml.exists():
        xml.unlink()
    ids = [i for g in GUARDS.values() for i in g]
    cmd = ["perl", "-e", "alarm 900; exec @ARGV", PY, "-m", "pytest", "-p", "no:cacheprovider", "-p", "no:randomly",
           "-vv", f"--junitxml={xml}", *ids]
    p = subprocess.run(cmd, cwd=COPY, env=_env(), capture_output=True, text=True)
    (logs / f"{label}.txt").write_text(p.stdout + p.stderr)
    failed = {}
    for tc in ET.parse(xml).getroot().iter("testcase"):
        bad = tc.find("failure") if tc.find("failure") is not None else tc.find("error")
        if bad is not None:
            failed[tc.get("name")] = (bad.text or "") + (bad.get("message") or "")
    return failed, (p.stdout.strip().splitlines() or [""])[-1]


def guard_of(test_name):
    for g, ids in GUARDS.items():
        if any(i.endswith("::" + test_name) for i in ids):
            return g
    return "?"


def verdict(failed, guard, rel, lo, hi):
    """(verdict, first matching line) for the planted guard; also which other guards failed."""
    base = rel.split("/")[-1]
    hits = []
    for name, text in failed.items():
        if guard_of(name) != guard:
            continue
        for line in text.splitlines():
            if base not in line:
                continue
            m = re.search(re.escape(base) + r"(?::| line )\s*(\d+)", line) or re.search(
                re.escape(base) + r": line (\d+)", line)
            if m and lo <= int(m.group(1)) <= hi:
                hits.append(("refused", line.strip()[:200]))
            elif not m:
                hits.append(("refused, file named", line.strip()[:200]))
    if any(h[0] == "refused" for h in hits):
        return next(h for h in hits if h[0] == "refused")
    if hits:
        return hits[0]
    if any(guard_of(n) == guard for n in failed):
        return ("failed, not naming the plant", "")
    return ("NOT refused", "")


def plant_and_run(pid, rel, code, expect, guard):
    path = COPY / PKG / rel
    text = path.read_text()
    lo = text.count("\n") + 3  # two blank lines, then the plant
    path.write_text(text + "\n\n" + code)
    hi = lo + code.count("\n") - 1
    try:
        failed, summary = run(pid)
    finally:
        shutil.copyfile(SRC / PKG / rel, path)
        assert (SRC / PKG / rel).read_bytes() == path.read_bytes(), rel
    v, line = verdict(failed, guard, rel, lo, hi)
    others = sorted({guard_of(n) for n in failed} - {guard})
    return v, line, others, summary, (lo, hi)


def main():
    keys = sys.argv[1:] or list(MODULES) + ["ai", "ctl"]
    out = open(S / "g1-run.txt", "a")

    def say(s):
        print(s)
        out.write(s + "\n")
        out.flush()

    failed, summary = run("baseline-before")
    say(f"baseline before ({', '.join(keys)}): {summary}; failing guard tests: {sorted(failed) or 'none'}")
    if failed:
        sys.exit(1)
    for key in keys:
        if key in MODULES:
            rel = MODULES[key]
            for fid, guard, form, code in FORMS:
                v, line, others, summary, (lo, hi) = plant_and_run(f"{fid}@{key}", rel, code, "refused", guard)
                say(f"{fid:<11} {rel:<28} {lo}-{hi:<5} {guard:<9} {v:<22} {line} | other guards failing: {others or 'none'}")
        elif key == "ai":
            for fid, guard, form, code in AI_FORMS:
                v, line, others, summary, (lo, hi) = plant_and_run(fid, "scorers/ai.py", code, "refused", guard)
                say(f"{fid:<11} {'scorers/ai.py':<28} {lo}-{hi:<5} {guard:<9} {v:<22} {line} | other guards failing: {others or 'none'}")
        elif key == "ctl":
            for k, rel in MODULES.items():
                prefix = rel.split("/")[0] + "/"
                code = ALLOWED_CALL[prefix]
                v, line, others, summary, (lo, hi) = plant_and_run(f"CTL@{k}", rel, code, "allowed", "mlflow")
                say(f"{'CTL':<11} {rel:<28} {lo}-{hi:<5} mlflow    {('allowed (control)' if v == 'NOT refused' else v):<22} {line} | other guards failing: {others or 'none'}")
    failed, summary = run("baseline-after")
    say(f"baseline after: {summary}; failing guard tests: {sorted(failed) or 'none'}")
    for rel in [*MODULES.values(), "scorers/ai.py"]:
        say(f"byte-equal to pristine: {rel}: {(SRC / PKG / rel).read_bytes() == (COPY / PKG / rel).read_bytes()}")


if __name__ == "__main__":
    main()
