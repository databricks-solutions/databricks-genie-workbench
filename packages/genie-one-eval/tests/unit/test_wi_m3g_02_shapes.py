"""Outputs checked against scope.yaml 1.0 itself, until ``contracts/scope.py`` is on this
branch's base (lane resolve Q-01). ``problems`` walks the YAML's schema: required keys, no key it
doesn't list, types, enums, minimums, patterns and ``$ref``; the W-04 tests use it too.
"""

import re
from pathlib import Path

from .contract_yaml import load_yaml

ROOT = Path(__file__).resolve().parents[4]
SCOPE = load_yaml(ROOT / "contracts" / "package" / "scope.yaml")
_TYPES = {"object": dict, "array": list, "string": str, "integer": int, "number": (int, float), "boolean": bool,
          "null": type(None)}


def _is(value, name: str) -> bool:
    if name in ("integer", "number") and isinstance(value, bool):
        return False
    return isinstance(value, _TYPES[name])


def problems(value, schema: dict, path: str = "$") -> list[str]:
    if "$ref" in schema:
        return problems(value, SCOPE[schema["$ref"].removeprefix("#/")], path)
    out = []
    types = schema.get("type")
    if types is not None:
        types = types if isinstance(types, list) else [types]
        if not any(_is(value, t) for t in types):
            return [f"{path}: {value!r} isn't {types}"]
    if "enum" in schema and value not in schema["enum"]:
        out.append(f"{path}: {value!r} not in {schema['enum']}")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            out.append(f"{path}: under {schema['minimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            out.append(f"{path}: over {schema['maximum']}")
    if isinstance(value, str) and "pattern" in schema and not re.search(schema["pattern"], value):
        out.append(f"{path}: {value!r} doesn't match {schema['pattern']}")
    if isinstance(value, dict) and "properties" in schema:
        props = schema["properties"]
        out += [f"{path}.{k}: required" for k in schema.get("required", []) if k not in value]
        out += [f"{path}.{k}: not in the contract" for k in value if k not in props]
        for k, v in value.items():
            if k in props:
                out += problems(v, props[k], f"{path}.{k}")
    if isinstance(value, list) and "items" in schema:
        if len(value) < schema.get("minItems", 0):
            out.append(f"{path}: under {schema['minItems']} items")
        for i, v in enumerate(value):
            out += problems(v, schema["items"], f"{path}[{i}]")
    return out


def test_wi_m3g_02_shape_checker_catches_each_kind_of_drift():
    asset = dict(SCOPE["examples"]["resolved_asset"])
    assert problems(asset, SCOPE["resolved_asset"]) == []
    assert problems({**asset, "extra": 1}, SCOPE["resolved_asset"]) == ["$.extra: not in the contract"]
    assert problems({k: v for k, v in asset.items() if k != "status"}, SCOPE["resolved_asset"]) == ["$.status: required"]
    assert problems({**asset, "status": "fine"}, SCOPE["resolved_asset"])
    assert problems({**asset, "use_30d": True}, SCOPE["resolved_asset"])
    assert problems({**asset, "included_because": []}, SCOPE["resolved_asset"])
    cell = dict(SCOPE["examples"]["plan_cell"])
    assert problems(cell, SCOPE["plan_cell"]) == []
    assert problems({**cell, "cell_id": "c-xyz"}, SCOPE["plan_cell"])
