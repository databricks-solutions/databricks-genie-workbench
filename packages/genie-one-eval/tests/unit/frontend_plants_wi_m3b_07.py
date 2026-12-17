"""F-162, the Estate map's limits: the frontend's planted faults, run through vitest.

Plantkit's runner is pytest-only, so this is its loop over vitest (the same loop as frontend_plants_wi_ux2_25.py): copy
``frontend/`` (node_modules linked) into the scratch directory, change one line, run one named test, restore it, and
give the same verdicts (caught, MISSED, WRONG FAILURE, NOT APPLIED). Two plants:

- the banner: a truncated map shows no "capped" banner;
- the culling threshold: 601 nodes pass through uncut (CULL_THRESHOLD 600 moved to 601).

A reviewer replays (the scratch directory must exist or be creatable with mkdir):

    env -u G1E_JOB_ID uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/frontend_plants_wi_m3b_07.py --scratch DIR
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import ROOT, Plant, _verdict  # noqa: E402

WI = "src/components/genie-one-eval/__tests__/wi_m3b_07.test.tsx"
MAP = "src/components/estate-map/EstateMap.tsx"
LAYOUT = "src/components/estate-map/ontologyTreeLayout.ts"
CAPPED = f"{WI}::wi_m3b_07 a truncated map says it is capped at about 2,000 nodes, with the counts it shows"
CULLED = f"{WI}::wi_m3b_07 culls the nodes out of view above 600 nodes"

PLANTS = [
    Plant("the cap banner never shown", MAP,
          "      {(graph.domains.truncated || graph.assets.truncated) && (",
          "      {false && (",
          CAPPED),
    Plant("the culling threshold moved from 600 to 601", LAYOUT,
          "export const CULL_THRESHOLD = 600", "export const CULL_THRESHOLD = 601",
          CULLED),
]


def run_frontend(scratch: str) -> int:
    front = ROOT / "frontend"
    Path(scratch).mkdir(parents=True, exist_ok=True)
    dest = Path(tempfile.mkdtemp(prefix="plants-fe-", dir=scratch))
    copy = dest / "frontend"
    shutil.copytree(front, copy, ignore=shutil.ignore_patterns("node_modules", "dist", "coverage"))
    os.symlink((front / "node_modules").resolve(), copy / "node_modules")
    print(f"copy: {dest}")
    vitest_bin = copy / "node_modules" / ".bin" / "vitest"

    def vitest(test: str) -> tuple[int, str, str]:
        file, _, name = test.partition("::")
        r = subprocess.run([str(vitest_bin), "run", file, "-t", name], cwd=copy, capture_output=True, text=True,
                           env={**os.environ, "CI": "1"}, timeout=900)
        out = re.sub(r"\x1b\[[0-9;]*m", "", r.stdout + r.stderr)  # vitest colours its summary
        first = next((line for line in out.splitlines() if re.search(r"AssertionError|Error:", line)), "")
        summary = next((line.strip() for line in reversed(out.splitlines()) if line.strip().startswith("Tests ")), "")
        return r.returncode, first, summary

    rows, bad = [], 0
    for test in dict.fromkeys(p.test for p in PLANTS):
        code, _, summary = vitest(test)
        rows.append(("control before", test, "pass" if code == 0 else "FAIL", summary if code else ""))
        bad += code != 0
    for p in PLANTS:
        f = copy / p.path
        text = f.read_text(encoding="utf-8")
        if text.count(p.old) != 1:
            rows.append((p.name, p.test, "NOT APPLIED", f"old text found {text.count(p.old)} times"))
            bad += 1
            continue
        f.write_text(text.replace(p.old, p.new), encoding="utf-8")
        try:
            code, first, summary = vitest(p.test)
        finally:
            f.write_text(text, encoding="utf-8")
        verdict = _verdict(code, first, summary, p.expect)
        rows.append((p.name, p.test, verdict, f"{first.strip()[:160]} ; {summary[:80]}"))
        bad += verdict != "caught"
    print("| plant | test | result | first failing line |")
    print("|---|---|---|---|")
    for r in rows:
        print("| " + " | ".join(str(c).replace("|", "/") for c in r) + " |")
    print(f"{sum(1 for r in rows if r[2] == 'caught')} caught, {bad} problems")
    return 1 if bad else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--scratch", required=True)
    args = ap.parse_args()
    raise SystemExit(run_frontend(args.scratch))
