#!/usr/bin/env python3
"""Plant a FAKE token (self-test only) in the ways a leak shows up, one file each.

    python3 -I plant_token.py <fake-token-file> <empty folder>
"""
import base64
import json
import sys
import zipfile
from pathlib import Path
from urllib.parse import quote

tok = Path(sys.argv[1]).read_text().strip()
out = Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)
(out / "raw-header.log").write_text(f"GET /api x\nAuthorization: Bearer {tok}\n")
# base64 of a longer blob, the token at an offset that isn't a multiple of 3
blob = json.dumps({"headers": [{"name": "authorization", "value": f"Bearer {tok}"}]}).encode()
(out / "b64-blob.txt").write_bytes(b"prefix:" + base64.b64encode(b"xy" + blob) + b"\n")
(out / "urlencoded.txt").write_text("next=" + quote(f"Bearer {tok}", safe="") + "\n")
with zipfile.ZipFile(out / "trace.zip", "w", zipfile.ZIP_DEFLATED) as z:
    z.writestr("trace.network", json.dumps({"request": {"headers": {"Authorization": f"Bearer {tok}"}}}))
print(f"plant_token: 4 planted files in {out.name}/")
