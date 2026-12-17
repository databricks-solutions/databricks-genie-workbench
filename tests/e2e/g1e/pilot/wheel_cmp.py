"""The job's wheel and requirements vs the deployed sha (read-only). Usage: wheel_cmp.py <job-get.json> <sha> <out-dir>
Exports the wheel named in the job's environment, and each requirements-job.txt it names, and compares every
genie_one_eval .py in the wheel byte for byte with `git show <sha>:packages/genie-one-eval/src/genie_one_eval/<f>`.
Also lists trunk .py files missing from the wheel. Exit 1 on any difference."""
import json
import subprocess
import sys
import zipfile
from pathlib import Path

WT = str(Path(__file__).resolve().parents[4])  # tests/e2e/g1e/pilot -> the repo root
P = "<dev-profile>"
job, sha, out = json.load(open(sys.argv[1])), sys.argv[2], Path(sys.argv[3])
out.mkdir(parents=True, exist_ok=True)
deps = [d for e in job["settings"].get("environments") or [] for d in (e.get("spec") or {}).get("dependencies") or []]


def export(ws_path, dest):
    p = subprocess.run(["databricks", "workspace", "export", ws_path, "--format", "AUTO", "--file", str(dest),
                        "--profile", P], capture_output=True, text=True, timeout=180)
    if p.returncode:
        sys.exit(f"export failed for {Path(ws_path).name}: {p.stderr.strip()[:200]}")


def git_show(rel):
    p = subprocess.run(["git", "-C", WT, "show", f"{sha}:{rel}"], capture_output=True)
    return p.stdout if p.returncode == 0 else None


bad = 0
for d in deps:
    if d.startswith("-r "):
        ws = d[3:].strip()
        rel = ws.split("/app/files/", 1)[1]
        dest = out / rel.replace("/", "__")
        export(ws, dest)
        same = dest.read_bytes() == git_show(rel)
        bad += 0 if same else 1
        print(f"requirements {rel}: {'equal' if same else 'DIFFERS'} to {sha}")
        for line in dest.read_text().splitlines():
            if line.strip().lower().startswith(("pandas", "sqlglot", "mlflow", "databricks-sdk")):
                print("   ", line.strip())
whls = [d for d in deps if d.endswith(".whl")]
print("wheels:", [Path(w).name for w in whls])
for w in whls:
    if "genie_one_eval" not in Path(w).name:
        continue
    dest = out / Path(w).name
    export(w, dest)
    with zipfile.ZipFile(dest) as z:
        names = [n for n in z.namelist() if n.startswith("genie_one_eval/") and n.endswith(".py")]
        diff, equal = [], 0
        for n in names:
            trunk = git_show("packages/genie-one-eval/src/" + n)
            if trunk is not None and z.read(n) == trunk:
                equal += 1
            else:
                diff.append(n)
    listing = subprocess.run(["git", "-C", WT, "ls-tree", "-r", "--name-only", sha, "packages/genie-one-eval/src/genie_one_eval/"],
                             capture_output=True, text=True).stdout.split()
    missing = [f for f in listing if f.endswith(".py") and f.split("/src/", 1)[1] not in names]
    print(f"wheel {Path(w).name}: {equal}/{len(names)} .py equal to {sha}; differ: {diff}; trunk .py not in wheel: {missing}")
    bad += len(diff) + len(missing)
sys.exit(1 if bad else 0)
