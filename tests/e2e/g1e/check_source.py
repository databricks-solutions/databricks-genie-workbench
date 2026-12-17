"""Before any e2e check: the dev app's deployed source equals the deployed sha (read-only; qa-03 step 1a).

`databricks apps get` names the active deployment's source folder, not a sha. This exports each file
below from that folder (`databricks workspace export --format AUTO --file`) and compares it byte for byte
with `git show <sha>:<file>` in this repo. app.yaml may differ only in `env` values (the installer's
patch, and any flag a person set by hand), never in its keys or command; those names are printed. Prints
paths relative to the source folder only, never the folder itself.

    <qa venv python> -I tests/e2e/g1e/check_source.py <sha> <apps-get.json> <out-dir> [file ...]
    <qa venv python> -I tests/e2e/g1e/check_source.py --self-test

`--self-test` stands a git archive of HEAD in for the deployed folder: every file is equal; one planted
byte in a code file is caught; an app.yaml env value change is allowed; an app.yaml key change is not.
"""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[3]  # tests/e2e/g1e/check_source.py -> the repo root
PROFILE = "<dev-profile>"
FILES = [
    "app.yaml",
    "backend/main.py",
    "backend/routers/genie_one_eval.py",
    "backend/services/genie_one_eval_results.py",
    "backend/services/genie_one_eval_store.py",
    "backend/models.py",
    "packages/genie-one-eval/src/genie_one_eval/scorers/exact.py",
    "packages/genie-one-eval/src/genie_one_eval/tracing/handoff.py",
    "packages/genie-one-eval/src/genie_one_eval/contracts/observation.py",
    "packages/genie-one-eval/src/genie_one_eval/pipeline.py",
]


def at_sha(sha, f):
    return subprocess.run(["git", "-C", str(REPO), "show", f"{sha}:{f}"], capture_output=True, timeout=60).stdout


def app_yaml_diff(want: bytes, got: bytes):
    """(ok, changed env names): ok when only env values differ."""
    a, b = yaml.safe_load(want) or {}, yaml.safe_load(got) or {}
    env = lambda d: {e.get("name"): e.get("value") for e in d.get("env") or []}  # noqa: E731
    ea, eb = env(a), env(b)
    same_shape = ({k: v for k, v in a.items() if k != "env"} == {k: v for k, v in b.items() if k != "env"}
                  and set(ea) == set(eb))
    return same_shape, sorted(k for k in ea if ea.get(k) != eb.get(k))


def compare(sha, fetch, files):
    bad = 0
    for f in files:
        got = fetch(f)
        if got is None:
            print(f"{f}: export failed")
            bad += 1
            continue
        want = at_sha(sha, f)
        if got == want:
            print(f"{f}: equal")
        elif f == "app.yaml":
            ok, changed = app_yaml_diff(want, got)
            print(f"app.yaml: {'env values differ only' if ok else 'DIFFERS beyond env values'}: {changed}")
            bad += not ok
        else:
            print(f"{f}: DIFFERS")
            bad += 1
    print("source check:", "PASS" if bad == 0 else f"FAIL ({bad})")
    return bad


def workspace_fetcher(root, out):
    def fetch(f):
        target = out / f.replace("/", "__")
        p = subprocess.run(["databricks", "workspace", "export", f"{root}/{f}", "--format", "AUTO",
                            "--file", str(target), "--profile", PROFILE], capture_output=True, text=True, timeout=120)
        return target.read_bytes() if p.returncode == 0 and target.exists() else None
    return fetch


def self_test():
    head = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        tar = subprocess.run(["git", "-C", str(REPO), "archive", head, *FILES], capture_output=True, check=True).stdout
        subprocess.run(["tar", "-x", "-C", str(root)], input=tar, check=True)
        local = lambda f: (root / f).read_bytes() if (root / f).exists() else None  # noqa: E731
        results.append(("clean copy is equal", compare(head, local, FILES) == 0))
        code = root / FILES[1]
        code.write_bytes(code.read_bytes() + b"#")
        results.append(("one planted byte is caught", compare(head, local, FILES[1:2]) == 1))
        app = yaml.safe_load((root / "app.yaml").read_bytes())
        env = app.get("env") or []
        if env:
            env[0]["value"] = "planted-value"
            (root / "app.yaml").write_text(yaml.safe_dump(app))
            results.append(("an app.yaml env value change is allowed", compare(head, local, ["app.yaml"]) == 0))
        app["planted_key"] = 1
        (root / "app.yaml").write_text(yaml.safe_dump(app))
        results.append(("an app.yaml key change is caught", compare(head, local, ["app.yaml"]) == 1))
    for name, ok in results:
        print(f"selftest {'ok ' if ok else 'BAD'} {name}")
    bad = sum(not ok for _, ok in results)
    print(f"selftest: {'all ok' if not bad else f'{bad} BAD'}")
    return 1 if bad else 0


def main():
    if sys.argv[1:] == ["--self-test"]:
        sys.exit(self_test())
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    sha, apps_get, out = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
    out.mkdir(parents=True, exist_ok=True)
    root = json.loads(apps_get.read_text())["active_deployment"]["source_code_path"].rstrip("/")
    sys.exit(1 if compare(sha, workspace_fetcher(root, out), sys.argv[4:] or FILES) else 0)


if __name__ == "__main__":
    main()
