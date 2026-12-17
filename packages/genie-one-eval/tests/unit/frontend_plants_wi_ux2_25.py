"""F-156, the Scope check's decisions D4: the frontend's planted faults, run through vitest.

Plantkit's runner is pytest-only, so this is its loop over vitest: copy ``frontend/`` (node_modules linked) into the
scratch directory, change one line, run one named test, restore it, and give the same verdicts (caught, MISSED,
WRONG FAILURE, via plantkit's ``_verdict``). A reviewer replays:

    env -u G1E_JOB_ID uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/frontend_plants_wi_ux2_25.py --scratch DIR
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

FRONT = "src/components/genie-one-eval/scope"
PANEL_TEST = f"{FRONT}/ScopeCheckPanel.d4.test.tsx"
SCOPE_COPY = f"{FRONT}/scope-copy.ts"
SCOPE_PANEL = f"{FRONT}/ScopeCheckPanel.tsx"
SCOPE_PICKER = f"{FRONT}/ScopePicker.tsx"
PICKER_TEST = f"{FRONT}/ScopePicker.test.tsx"

PLANTS = [
    Plant("\"Most\" again for the Inferred sentence", SCOPE_COPY,
          "${inferred} of ${questions} answer keys would be Inferred, so scores would say less than they could.",
          "Most answer keys would be Inferred, so scores would say less than they could.",
          "the Inferred sentence gives the exact count"),
    Plant("cells counted in Not asked yet", SCOPE_COPY,
          '${plural(n, "question", "questions")} (a kind not built yet)',
          '${plural(n, "cell", "cells")} (a kind not built yet)',
          "Not asked yet counts questions"),
    Plant("Can't plan's next step fixed text for every refusal", SCOPE_COPY,
          "export function scopeNextStepText(code: string, cap: number | null): string {",
          "export function scopeNextStepText(code: string, cap: number | null): string {\n"
          '  return "Narrow the picks on Choose so the scope resolves to 500 or fewer assets, then Re-check."',
          "each recorded refusal has its own next step"),
    Plant("\"Thin warns; Generate stays open\" back", SCOPE_COPY,
          'export const THIN_SENTENCE_TEXT = "You can generate now."',
          'export const THIN_SENTENCE_TEXT = "You can generate now. Thin warns; Generate stays open."',
          "is not shown on any verdict"),
    Plant("three actions shown", SCOPE_COPY,
          "export const ACTION_GROUP_LIMIT = 2", "export const ACTION_GROUP_LIMIT = 3",
          "at most two actions show"),
    Plant("the asset table open by default", f"{FRONT}/ResolvedAssets.tsx",
          '<details className="min-w-0" data-testid="g1e-scope-assets-detail">',
          '<details className="min-w-0" data-testid="g1e-scope-assets-detail" open>',
          "every asset is closed by default"),
    # F-156 AC-WI-UX2-25.12 to 25.20 (the approved mock's structure, the human's 2026-12-02 report).
    Plant("the check's card removed (a plain wrapper, no card look)", SCOPE_PANEL,
          "import { Card, DataTable } from \"../v2/shell/visual\"",
          "import { DataTable } from \"../v2/shell/visual\"\n"
          "const Card = ({ className = \"\", ...rest }: { className?: string; \"data-testid\"?: string; children?: unknown }) => "
          "<div {...rest} className={className} />",
          "the check is its own card"),
    Plant("the action numbers dropped", SCOPE_PANEL,
          "          {number}\n        </span>",
          "          {\"\"}\n        </span>",
          "each action is a numbered card"),
    Plant("the per-table list's Questions column dropped", SCOPE_PANEL,
          '<TableHead className="min-w-0 whitespace-nowrap text-right" data-testid="g1e-scope-check-table-head">{QUESTIONS_COLUMN_TEXT}</TableHead>',
          "{null}",
          "the opened table has the mock's columns"),
    Plant("Re-check gone from the check", SCOPE_PANEL,
          "const recheckButton = onRecheck ? (",
          "const recheckButton = false ? (",
          "the Thin and Ready checks carry Re-check"),
    Plant("the check's own Generate back (a second Generate on the Plan step)", SCOPE_PANEL,
          "{backButton}{recheckButton}",
          "{backButton}{recheckButton}<button type=\"button\">Generate questions</button>",
          "the Thin and Ready checks carry Re-check"),
    # D6 (api 1.84a): a save's notices are shown on the save path, one line each.
    Plant("a notice dropped (the save reply's notices not shown)", SCOPE_PICKER,
          "      setSaveNotices(reply.data.notices ?? [])",
          "      setSaveNotices([])",
          f"{PICKER_TEST}::D6: a save that removes a stored agent shows the notice with the agent's name"),
]


def run_frontend(scratch: str) -> int:
    front = ROOT / "frontend"
    Path(scratch).mkdir(parents=True, exist_ok=True)
    dest = Path(tempfile.mkdtemp(prefix="plants-fe-", dir=scratch))
    copy = dest / "frontend"
    shutil.copytree(front, copy, ignore=shutil.ignore_patterns("node_modules", "dist", "coverage"))
    os.symlink((front / "node_modules").resolve(), copy / "node_modules")
    print(f"copy: {dest}")

    def vitest(test: str) -> tuple[int, str, str]:
        # A test named "<file>::<name>" runs in that file; otherwise it's a name in the Scope check's panel test.
        target, sep, name = test.partition("::")
        file, name = (target, name) if sep else (PANEL_TEST, test)
        r = subprocess.run(["npx", "vitest", "run", file, "-t", name], cwd=copy, capture_output=True, text=True,
                           env={**os.environ, "CI": "1"}, timeout=900)
        out = re.sub(r"\x1b\[[0-9;]*m", "", r.stdout + r.stderr)  # vitest colours its summary
        first = next((line for line in out.splitlines() if re.search(r"AssertionError|Error:", line)), "")
        # vitest's own summary line ("Tests  1 failed | 16 passed"), never the "Failed Tests 1" banner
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
    ap.add_argument("--scratch", default=str(ROOT.parents[1] / "scratch" / "x2" / "fe"))
    args = ap.parse_args()
    raise SystemExit(run_frontend(args.scratch))
