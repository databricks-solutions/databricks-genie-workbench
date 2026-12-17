"""Cross-asset family 1 (benchmark 1.31; mlflow_conventions 1.25): the phrase, the
closed-plan round trip, the qualification and the stored item. The key itself is ``route.cross_route``: one statement,
no model. Model use is two calls per question: ``phrase_cross_asset`` (the question from names, filters and the period,
never a key value or SQL) and ``round_trip_cross_asset`` (another family reads the question into a closed JSON plan; an
answer off that shape is undecidable, never a pass). The re-keyed plan must reproduce the key's rows hash and columns; a
mismatch is ``key_not_reproduced``, an ambiguity test (benchmark 1.6).
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace

from genie_one_eval.contracts.benchmark import BenchmarkItem, Check, Key, Provenance, Qualification, Repair
from genie_one_eval.generate.phrase import PhraseError, gate_question, restate
from genie_one_eval.generate.qualify import Qualified
from genie_one_eval.generate.store import item_from_qualified
from genie_one_eval.generate.qualify_checks import ROW_CAP, Candidate, sql_detail
from genie_one_eval.generate.route import CrossSpec, cross_error_class, cross_route
from genie_one_eval.scorers.prompts import GraderPrompt

FAMILY = "cross_asset"
COMBINATION = "ratio"
PHRASE_CROSS_ASSET = GraderPrompt(
    id="phrase_cross_asset",
    version=1,
    text=(
        "You write one plain business question. The input is a JSON object: two measures, the dimension they are "
        "grouped by, the filters, the combination (a ratio of the first measure over the second) and the time "
        "period. Ask for the first measure per the second, by the dimension. Reply with one JSON object and nothing "
        'else: {"question": "..."}.'
    ),
)
ROUND_TRIP_CROSS_ASSET = GraderPrompt(
    id="round_trip_cross_asset",
    version=1,
    text=(
        "You read one business question over two metric views. The input is a JSON object: the question and, for "
        "each view, its ref, measures and dimensions. Name which view and measure is the numerator, which is the "
        "denominator, the dimension to group by, and the filters the question states. Reply with one JSON object and "
        'nothing else: {"numerator": {"asset": "...", "measure": "..."}, "denominator": {"asset": "...", '
        '"measure": "..."}, "group_by": ["..."], "filters": [{"dimension": "...", "op": "eq" or "in", '
        '"values": ["..."]}]}. Never write SQL.'
    ),
)
# G5 (benchmark 1.52; mlflow_conventions): a grouped_by cross (a fact's measure by a dimension's attribute) is phrased
# and read back too. The @1 texts above stay defined; the job and the code use the @2 ones below.
PHRASE_CROSS_ASSET_V2 = GraderPrompt(
    id="phrase_cross_asset",
    version=2,
    text=(
        "You write one plain business question. The input is a JSON object: the measures, the dimension the question is "
        "asked by, the filters, the combination and the time period. For a ratio, ask for the first measure per the "
        "second measure, by the dimension. For a grouped_by, ask for the first measure by the dimension, with no second "
        "measure. Name the measures in business words, never a count of records, rows or entries, and never SQL or a key "
        'value. Reply with one JSON object and nothing else: {"question": "..."}.'
    ),
)
ROUND_TRIP_CROSS_ASSET_V2 = GraderPrompt(
    id="round_trip_cross_asset",
    version=2,
    text=(
        "You read one business question over two views. The input is a JSON object: the question and, for each view, its "
        "ref, measures and dimensions. A ratio asks one view's measure per the other view's measure: name the numerator "
        "and the denominator, each with its view and measure. A grouped question asks one view's measure by one "
        "dimension of the other view: then the denominator is null. Name the dimension to group by and the filters the "
        'question states. Reply with one JSON object and nothing else: {"numerator": {"asset": "...", "measure": "..."}, '
        '"denominator": {"asset": "...", "measure": "..."} or null, "group_by": ["..."], "filters": [{"dimension": "...", '
        '"op": "eq" or "in", "values": ["..."]}]}. Never write SQL.'
    ),
)
_SQL_IN_QUESTION = re.compile(r"(?i)\bselect\s|\bmeasure\s*\(|\bjoin\s|`|;")
_ROUND_TRIP_KEYS = {"numerator", "denominator", "group_by", "filters"}


def _filters(spec: CrossSpec) -> list[dict]:
    """The filters in one canonical order, so the same question is the same payload, key and item ID."""
    return [{"dimension": d, "op": op, "values": list(v)} for d, op, v in sorted(spec.filters)]


def _route_view(spec: CrossSpec, as_of: str | None, timezone: str) -> SimpleNamespace:
    """The allow-listed fields ``phrase`` reads of a route, for the gate (``gate_question``) and restatement."""
    return SimpleNamespace(measure=spec.first_measure, group_by=(spec.attribute or spec.shared,), filters=_filters(spec),
                           time_grain=None, as_of=as_of, timezone=timezone)


def phrase_cross(spec: CrossSpec, key: Key, *, scope_timezone: str, complete: Callable[..., str],
                 as_of: str | None = None) -> str:
    """One question from the cross spec's meaning: the payload holds names, filters and the period only. The phrase gate
    (``gate_question``) refuses a key value, a copy of an example, or SQL in the question (``sql_in_question``)."""
    grouped = spec.kind == "grouped_by"
    measures = [spec.first_measure] if grouped else [spec.first_measure, spec.second_measure]
    payload = {"measures": measures, "dimensions": [spec.attribute if grouped else spec.shared],
               "filters": _filters(spec), "combination": spec.kind,
               "time_period": {"time_grain": None, "as_of": as_of, "timezone": scope_timezone}}
    try:
        raw = complete(PHRASE_CROSS_ASSET_V2, payload)
    except Exception as exc:  # noqa: BLE001 -- the code only, never the gateway's text
        error = PhraseError("completer_error")
        error.cause = exc  # benchmark 1.40: named by the allow-list alone, as phrase's is
        raise error from None
    question = gate_question(raw, _route_view(spec, as_of, scope_timezone), key=key)
    if _SQL_IN_QUESTION.search(question):
        raise PhraseError("sql_in_question")
    return question


def round_trip_cross(question: str, spec: CrossSpec, semantics: Mapping, complete: Callable[..., str]
                     ) -> CrossSpec | None:
    """Another family reads the question into a closed plan, and the plan becomes a cross spec; None when it doesn't
    read as one of this pair's shapes (the round trip is then undecidable, never passing). The reader never writes SQL."""
    assets = [{"ref": ref, "measures": [f.name for f in semantics[ref].measures],
               "dimensions": [f.name for f in semantics[ref].dimensions]} for ref in (spec.first, spec.second)]
    try:
        raw = complete(ROUND_TRIP_CROSS_ASSET_V2, {"question": question, "assets": assets})
        doc = json.loads(raw) if isinstance(raw, str) else None
        if not isinstance(doc, dict) or set(doc) != _ROUND_TRIP_KEYS:
            return None
        num, den = doc["numerator"], doc["denominator"]
        pair = {spec.first, spec.second}
        grouped = spec.kind == "grouped_by"  # A grouped question names no denominator and groups by the attribute
        if (not isinstance(num, dict) or set(num) != {"asset", "measure"} or num["asset"] not in pair
                or not isinstance(num["measure"], str) or doc["group_by"] != [spec.attribute if grouped else spec.shared]):
            return None
        if grouped:
            if den is not None or num["asset"] != spec.first:
                return None
        elif (not isinstance(den, dict) or set(den) != {"asset", "measure"} or den["asset"] not in pair
              or not isinstance(den["measure"], str)):
            return None
        filters = []
        for f in doc["filters"]:  # the reader states the filters the question asks: a dropped one doesn't reproduce
            if (not isinstance(f, dict) or set(f) != {"dimension", "op", "values"} or f["op"] not in ("eq", "in")
                    or not isinstance(f["values"], list) or not f["values"]
                    or not all(isinstance(v, str) for v in f["values"])):
                return None
            filters.append((f["dimension"], f["op"], tuple(f["values"])))
        if grouped:
            return CrossSpec(spec.first, num["measure"], spec.second, None, spec.shared, tuple(filters), spec.kind,
                             spec.attribute)
        return CrossSpec(num["asset"], num["measure"], den["asset"], den["measure"], spec.shared, tuple(filters))
    except Exception:  # noqa: BLE001 -- unparseable, or a completer error: undecidable, never a pass
        return None


def _check(name: str, ok: bool, reason: str | None = None, **detail) -> Check:
    return Check(check=name, outcome="pass" if ok else "fail", reason=None if ok else reason, detail=detail)


def qualify_cross(spec: CrossSpec, key: Key, question: str, *, semantics: Mapping, certification: Mapping[str, str],
                  evidence, execute, run_as: str, as_of: str | None, timezone: str,
                  round_trip_complete: Callable[..., str], tables: Mapping | None = None, writers=None,
                  inferred: dict | None = None) -> tuple[str, list[Check]]:
    """The cross question's checks, as qualify runs them for a single-asset question: deterministic (the spec's key
    re-runs to the same rows hash and columns), non_empty, row_cap, and round_trip (the closed plan re-keys to the same
    rows hash and columns). A round trip that doesn't reproduce makes an ambiguity test; anything else that fails, or
    an undecidable round trip, excludes the question. ``tables``: the table records a table part is built from."""
    kw = dict(semantics=semantics, certification=certification, evidence=evidence, execute=execute, run_as=run_as,
              as_of=as_of, timezone=timezone, tables=tables, writers=writers, inferred=inferred)
    checks: list[Check] = []
    try:
        _, again, _ = cross_route(spec, **kw)
    except Exception as exc:  # noqa: BLE001 -- the route's refusal: its class only
        # A failed statement's closed detail rides beside the class, as a single-asset re-run's does
        checks.append(_check("deterministic", False, "route_error", error_class=cross_error_class(exc), **sql_detail(exc)))
        again = None
    if again is not None:
        same = again.rows_hash == key.rows_hash and again.columns == key.columns
        checks.append(_check("deterministic", same, "results_differ"))
    checks.append(_check("non_empty", key.row_count > 0, "no_rows"))
    checks.append(_check("row_cap", key.row_count <= ROW_CAP, "over_row_cap"))
    read = round_trip_cross(question, spec, semantics, round_trip_complete)
    if read is None:
        checks.append(Check(check="round_trip", outcome="fail", reason="undecidable",
                            detail={"undecidable": "unusable_answer"}))
    else:
        try:
            _, reproduced, _ = cross_route(read, **kw)
        except Exception as exc:  # noqa: BLE001 -- the reader's plan refused by the route: undecidable, never a pass
            checks.append(Check(check="round_trip", outcome="fail", reason="undecidable",
                                detail={"undecidable": cross_error_class(exc)}))
        else:
            same = reproduced.rows_hash == key.rows_hash and reproduced.columns == key.columns
            checks.append(_check("round_trip", same, "key_not_reproduced"))
    failed = [c for c in checks if c.outcome != "pass"]
    if not failed:
        return "qualified", checks
    if [c.check for c in failed] == ["round_trip"] and failed[0].reason == "key_not_reproduced":
        return "ambiguity_test", checks
    return "excluded", checks


def item_id(spec: CrossSpec, scope_id: str) -> str:
    """A deterministic ID from the route's meaning: both parts, the shared dimension, the filters, the ratio."""
    meaning = {"scope_id": scope_id, "family": FAMILY, "numerator": [spec.first, spec.first_measure],
               "denominator": [spec.second, spec.second_measure], "shared": spec.shared, "filters": _filters(spec),
               "combination": spec.kind}
    if spec.kind == "grouped_by":  # A grouped question's meaning is its attribute; a ratio's ID is unchanged
        meaning["attribute"] = spec.attribute
    return "g-" + hashlib.sha256(json.dumps(meaning, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


def _concept(first: str, first_measure: str, second: str, second_measure: str | None, attribute: str | None = None) -> str:
    if second_measure is None:  # A grouped_by concept is a measure by the dimension's attribute
        text = f"{first}.{first_measure}_by_{second}.{attribute}".lower()
    else:
        text = f"{first}.{first_measure}_per_{second}.{second_measure}".lower()
    return re.sub(r"[^a-z0-9_.]", "_", text)[:190]


def pattern_of(first: str, first_measure: str, second: str, second_measure: str | None,
               attribute: str | None = None) -> str:
    """A cross answer's pattern_id: its concept over both parts, at the aggregation shape every cross cell has."""
    return f"{_concept(first, first_measure, second, second_measure, attribute)}:aggregation"


def pattern_of_spec(spec: CrossSpec) -> str:
    return pattern_of(spec.first, spec.first_measure, spec.second, spec.second_measure, spec.attribute)


def pattern_of_route(route) -> str:
    """The same pattern_id, read from a cross route: its two views and its parts' measures. A grouped_by route's second
    part has no measure; its attribute is the route's group_by."""
    second_measure = route.cross.parts[1].measure
    attribute = None if second_measure is not None else route.group_by[0]
    return pattern_of(route.asset_refs[0].ref, route.measure, route.asset_refs[1].ref, second_measure, attribute)


def restatement_of(spec: CrossSpec, as_of: str | None, timezone: str) -> str:
    return restate(_route_view(spec, as_of, timezone))


def qualified(candidate: Candidate, state: str, checks: Sequence[Check], key: Key | None) -> Qualified:
    """The cross question's verdict as the store reads a qualified item (``qualify.Qualified``): an ambiguity test is an
    ambiguous draft, as the single-asset gate makes it. A cross answer never repairs, so its repair is not attempted."""
    reasons = [] if state == "qualified" else [f"{c.check}:{c.reason}" for c in checks if c.outcome != "pass"]
    kept = replace(candidate, item_kind="ambiguous", expect="clarify", key_strength="draft") \
        if state == "ambiguity_test" else candidate
    return Qualified(kept, Qualification(schema_version=1, state=state, checks=list(checks), reasons=reasons,
                                         repair=Repair(attempted=False, failed_before=[], outcome=None),
                                         key_at_generate=key))


def cross_item(spec: CrossSpec, route, key: Key, level: str, question: str, checks: Sequence[Check], state: str, *,
               scope_id: str, scope_version: int, benchmark_version: int, when: datetime) -> BenchmarkItem:
    """The stored item (benchmark 1.31): a keyed BenchmarkItem whose golden route is the cross route and whose key
    strength is the route's level (Defined or Inferred, never Certified); an ambiguity test is an ambiguous item that
    expects a clarification. The stored item round-trips through benchmark_items (generate/store.py)."""
    # One builder for every kind: the candidate and its verdict go through generate's item_from_qualified. An ambiguity
    # test is an ambiguous draft (``qualified``), and the key strength is the route's level, never certified.
    candidate = Candidate(
        item_id=item_id(spec, scope_id), cell_id="", question=question,
        restatement=restatement_of(spec, route.as_of.isoformat() if route.as_of else None, route.timezone),
        item_kind="keyed", expect="answer", route=route, key=key, key_strength=level,
        pattern_id=pattern_of_spec(spec), provenance=Provenance(schema_version=1, origin="generated", source=None),
        asset_ref=spec.first)
    return item_from_qualified(qualified(candidate, state, checks, key), scope_id=scope_id,
                               scope_version=scope_version, version=benchmark_version)
