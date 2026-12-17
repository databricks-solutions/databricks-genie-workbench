"""Cell normalization and the row hash shared by the target and the row check.

Both sides of a row comparison arrive as strings with a column type (MCP
``genie_get_query_result`` and the Statement Execution API return the same
shape), so normalization is driven by ``type_text``.

The rounding rule (JR-1 P1-4): a number is rounded half to even to the reference
column's scale (its DECIMAL scale, or the most decimal places its values hold, at most MAX_SCALE) on
both sides before they compare. So at scale 2 an answer's 2.675 and 2.685 both round to 2.68 and match a
reference 2.68, and 2.665 rounds to 2.66 and doesn't. An answer within half a reference unit of the
reference's value therefore matches: that is the tolerance, and it is the reference's own precision,
not a looser one. Values wider than DECIMAL_CONTEXT raise ValueOverflow.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_EVEN, Context, Decimal, InvalidOperation

MAX_SCALE = 6
SAMPLE_ROWS = 200
# The arithmetic a cell is rounded in (JR-1 P1-5): wide enough for any DECIMAL(38, s) value at its scale (38 digits and
# up to MAX_SCALE more), so a legitimate large decimal compares. A value wider than this is ValueOverflow, not a crash.
DECIMAL_CONTEXT = Context(prec=80, rounding=ROUND_HALF_EVEN)


class ValueOverflow(ValueError):
    """A cell's decimal value can't be written at its scale in DECIMAL_CONTEXT. The row check grades the item not
    evaluable, reason value_overflow (diagnosis 1.20); a result hashed at ask time carries an empty rows_hash."""

_NUMERIC = re.compile(r"^(TINYINT|SMALLINT|INT|INTEGER|BIGINT|LONG|SHORT|BYTE|FLOAT|DOUBLE|REAL|DECIMAL|NUMERIC)\b", re.I)
_DECIMAL_SCALE = re.compile(r"^(?:DECIMAL|NUMERIC)\s*\(\s*\d+\s*,\s*(\d+)\s*\)", re.I)


def _kind(type_text: str | None) -> str:
    t = (type_text or "").strip().upper()
    if _NUMERIC.match(t):
        return "number"
    if t.startswith("BOOLEAN"):
        return "boolean"
    if t.startswith("TIMESTAMP"):
        return "timestamp"
    if t == "DATE":
        return "date"
    if t.startswith("STRING") or t.startswith("VARCHAR") or t.startswith("CHAR"):
        return "string"
    return "unknown"


def _to_decimal(value) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        return Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None


def _scale_of(d: Decimal) -> int:
    exp = d.as_tuple().exponent
    return max(0, -exp) if isinstance(exp, int) else 0


def column_scale(type_text: str | None, values) -> int:
    """The scale numbers in this column are rounded to: a DECIMAL's own scale, else
    the most decimal places among the values, never more than MAX_SCALE."""
    m = _DECIMAL_SCALE.match((type_text or "").strip())
    if m:
        return min(int(m.group(1)), MAX_SCALE)
    scale = 0
    for v in values:
        d = _to_decimal(v) if v is not None else None
        if d is not None and d.is_finite():
            scale = max(scale, _scale_of(d))
    return min(scale, MAX_SCALE)


def _canon_decimal(d: Decimal, scale: int) -> str:
    """``d`` rounded half to even at ``scale`` places, as text without trailing zeros. Raises ValueOverflow when the
    rounded value needs more digits than DECIMAL_CONTEXT holds."""
    try:
        q = d.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_EVEN, context=DECIMAL_CONTEXT)
    except InvalidOperation:
        raise ValueOverflow(f"a decimal value of more than {DECIMAL_CONTEXT.prec} digits at scale {scale}") from None
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("-0", "") else text


def _iso_utc(value) -> str | None:
    text = str(value).strip()
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def normalize_cell(value, type_text: str | None, scale: int = MAX_SCALE):
    """One cell as a hashable, JSON-safe value: numbers as canonical decimal strings
    tagged ``n:``, booleans as bools, timestamps as UTC ISO 8601, strings trimmed."""
    if value is None:
        return None
    kind = _kind(type_text)
    if kind in ("number", "unknown"):
        d = _to_decimal(value)
        if d is not None and d.is_finite():
            return "n:" + _canon_decimal(d, scale)
        if kind == "number":
            return "s:" + str(value).strip()  # NaN, Infinity
    if kind == "boolean":
        text = str(value).strip().lower()
        if text in ("true", "false"):
            return text == "true"
    if kind == "timestamp":
        iso = _iso_utc(value)
        if iso is not None:
            return "t:" + iso
    if kind == "date":
        try:
            return "d:" + date.fromisoformat(str(value).strip()[:10]).isoformat()
        except ValueError:
            pass
    return "s:" + str(value).strip()


def normalize_rows(columns: list[dict], rows: list[list], scales: list[int] | None = None) -> list[tuple]:
    types = [c.get("type_text") for c in columns]
    if scales is None:
        scales = [MAX_SCALE] * len(types)
    out = []
    for row in rows:
        out.append(
            tuple(
                normalize_cell(v, types[i] if i < len(types) else None, scales[i] if i < len(scales) else MAX_SCALE)
                for i, v in enumerate(row)
            )
        )
    return out


def reference_spec(columns: list[dict], rows: list[list]) -> list[dict]:
    """How the reference result says cells are normalized: each column's type and scale.

    The row check applies it to both sides, and the ask phase hands it to the target so a
    large result is hashed by the same rule.
    """
    return [
        {"type_text": c.get("type_text"), "scale": column_scale(c.get("type_text"), [r[i] for r in rows if i < len(r)])}
        for i, c in enumerate(columns)
    ]


def rows_hash(
    columns: list[dict],
    rows: list[list],
    *,
    order_sensitive: bool = False,
    spec: list[dict] | None = None,
) -> str:
    """SHA-256 over all normalized rows, sorted unless order-sensitive.

    With a reference ``spec`` (same column count), cells are normalized by the reference's
    types and scales; without one, by the result's own types at MAX_SCALE.
    """
    if spec is not None and len(spec) == len(columns):
        normalized = normalize_rows(spec, rows, [s["scale"] for s in spec])
    else:
        normalized = normalize_rows(columns, rows)
    encoded = [json.dumps(list(r), separators=(",", ":")) for r in normalized]
    if not order_sensitive:
        encoded.sort()
    h = hashlib.sha256()
    for line in encoded:
        h.update(line.encode())
        h.update(b"\n")
    return h.hexdigest()
