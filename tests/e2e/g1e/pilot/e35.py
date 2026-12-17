"""E-35 / E-36 (AC-35.1 to 35.3; ADR-118 X.next): read /config's grants. Usage: e35.py <config.json> before|after [R1]
Prints PASS/FAIL per condition. Before the first run: no eval_sp or secret-scope row, no asking_group row, can_start true.
After: R1 (the newest finished run that asked as a group) is named, and no row is not_yet_observed."""
import json
import sys
from pathlib import Path

import yaml

WT = Path(__file__).resolve().parents[4]  # tests/e2e/g1e/pilot -> the repo root
cfg = json.load(open(sys.argv[1]))
when = sys.argv[2]
r1 = sys.argv[3] if len(sys.argv) > 3 else None
contract = yaml.safe_load(open(WT / "contracts/api/openapi.yaml"))
ids = [g["id"] for g in contract["info"]["x-grant-ids"]]
grants = cfg.get("grants") or []
got = [g["id"] for g in grants]
bad = 0


def say(ok, what):
    global bad
    bad += 0 if ok else 1
    print(("PASS " if ok else "FAIL ") + what)


print("enabled", cfg.get("enabled"), "configured", cfg.get("configured"), "can_start", cfg.get("can_start"),
      "caller_is_admin", cfg.get("caller_is_admin"))
for g in grants:
    print(f"  {g['id']:<48} {g['status']:<17} req={g.get('required')!s:<5} src={g.get('source')!s:<6} "
          f"principal={g.get('principal')} run={g.get('recorded_run_id')}")
unknown = [i for i in got if i not in ids]
say(not unknown, f"every row is a contract id (unknown: {unknown})")
order = [i for i in ids if i in got]
say(got == order, "rows in contract order")
m2 = [g["id"] for g in contract["info"]["x-grant-ids"] if g.get("x-milestone") == "M2"]
missing_m2 = [i for i in m2 if i not in got]
print("M2 contract rows not shown:", missing_m2)
# The eval_sp mode is removed. GET /config holds no eval_sp row, no secret-scope row and no asking_group row
# (the asking group's identity is read on the scope's access route, not here).
say(not any(g["id"].startswith("eval_sp.") or g["id"] == "app_sp.eval_secret_scope.read" for g in grants),
    "no eval_sp row and no secret-scope row (ADR-118)")
say(not any(g.get("identity") == "asking_group" for g in grants), "no asking_group row in GET /config")
if when == "before":
    say(cfg.get("can_start") is True, "can_start true (the first ask tests Genie One, nothing blocks Start)")
else:
    say(r1 is not None and r1 != "", f"the newest finished group run is named ({'set' if r1 else 'none'})")
    say(not any(g["status"] == "not_yet_observed" for g in grants), "no row still not_yet_observed")
sys.exit(1 if bad else 0)
