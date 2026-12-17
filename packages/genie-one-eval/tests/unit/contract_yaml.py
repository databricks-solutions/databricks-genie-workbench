"""One YAML parse per contract file per process, for the package's tests.

The contract files are large (api/openapi.yaml is about 690 KB), and pure-Python YAML parses it in over a second.
``load_yaml`` parses a file once with libyaml's ``CSafeLoader`` (``SafeLoader`` where the C extension isn't built)
and hands every caller its own fresh copy, so no test can change another's. The cache is keyed by the file's path,
size and modification time, so a test that writes a YAML file reads what it wrote.

A copy of tests/contract/g1e/contract_yaml.py, which the repository-root trees import: the plant runner copies the
package alone, so the package's tests can't import from outside it.
"""

from __future__ import annotations

import pickle
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

try:
    from yaml import CSafeLoader as LOADER
except ImportError:  # libyaml isn't built: the same documents, parsed slower
    from yaml import SafeLoader as LOADER


@lru_cache(maxsize=None)
def _parsed(path: str, size: int, mtime_ns: int) -> bytes:
    with open(path, encoding="utf-8") as f:
        return pickle.dumps(yaml.load(f.read(), Loader=LOADER), protocol=pickle.HIGHEST_PROTOCOL)


def load_yaml(path: str | Path) -> Any:
    """The YAML document at ``path``, parsed once per process; each call returns its own copy."""
    stat = Path(path).stat()
    return pickle.loads(_parsed(str(Path(path).resolve()), stat.st_size, stat.st_mtime_ns))
