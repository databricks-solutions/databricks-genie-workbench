"""Rewrite a proxy-resolved uv.lock to public PyPI URLs, file by file, only where the hash is the public one.

Usage: restore_lock_urls.py <proxy-resolved uv.lock> <pre-change uv.lock> <output> [<PyPI JSON for new versions>...]

Public hashes come from the pre-change lock (resolved against pypi.org) or, for versions it lacks, from PyPI's
JSON API saved locally. Any file without a matching public hash stops the rewrite. The proxy host is never printed.
"""
import json
import re
import sys
import tomllib
from pathlib import Path

PUBLIC_REGISTRY = "https://pypi.org/simple"
PUBLIC_FILES = "https://files.pythonhosted.org"

new_path, old_path, out_path, *pypi_json = sys.argv[1:]
text = Path(new_path).read_text()
new = tomllib.loads(text)
old = tomllib.loads(Path(old_path).read_text())

public = {}
for pkg in old["package"]:
    for f in [pkg["sdist"]] if "sdist" in pkg else []:
        public[f["url"].rsplit("/", 1)[1]] = (f["hash"], f.get("size"), f["url"])
    for f in pkg.get("wheels", []):
        public[f["url"].rsplit("/", 1)[1]] = (f["hash"], f.get("size"), f["url"])
for j in pypi_json:
    raw = Path(j).read_text()
    data = json.loads(raw[raw.index("{"):])
    for f in data["urls"]:
        public[f["filename"]] = ("sha256:" + f["digests"]["sha256"], f["size"], f["url"])

registries = {p["source"]["registry"] for p in new["package"] if "registry" in p.get("source", {})}
if len(registries) != 1:
    sys.exit(f"expected one registry, found {len(registries)}")
proxy_registry = registries.pop()
proxy_files = re.match(r"https?://[^/]+", proxy_registry).group(0)

checked, problems, rewrites = 0, [], {}
for pkg in new["package"]:
    if "registry" not in pkg.get("source", {}):
        continue
    files = ([pkg["sdist"]] if "sdist" in pkg else []) + pkg.get("wheels", [])
    for f in files:
        name = f["url"].rsplit("/", 1)[1]
        checked += 1
        if name not in public:
            problems.append(f"{pkg['name']} {pkg['version']}: {name} has no public hash")
            continue
        h, size, url = public[name]
        if h != f["hash"] or (size is not None and size != f.get("size")):
            problems.append(f"{pkg['name']} {pkg['version']}: {name} differs from the public file")
            continue
        if f["url"].replace(proxy_files, PUBLIC_FILES, 1) != url:
            problems.append(f"{pkg['name']} {pkg['version']}: {name} sits at a different public path")
            continue
        rewrites[f["url"]] = url

if problems:
    print(f"checked {checked} files; {len(problems)} problems, nothing written")
    print("\n".join(problems))
    sys.exit(1)

for proxy_url, public_url in rewrites.items():
    text = text.replace(f'"{proxy_url}"', f'"{public_url}"')
text = text.replace(f'registry = "{proxy_registry}"', f'registry = "{PUBLIC_REGISTRY}"')
host = proxy_files.split("//", 1)[1]
if host in text:
    sys.exit("the proxy host is still in the rewritten lock; nothing written")
Path(out_path).write_text(text)
print(f"checked {checked} files, all hash-identical to public PyPI; {len(rewrites)} URLs rewritten; proxy host gone")
