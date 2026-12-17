"""Out-of-scope and ambiguous items (benchmark.yaml §5 "expect by kind", §4 ambiguity_test).

Generation, with no model call:
- ``out_of_scope_candidate``: a question about an asset outside the scope. It holds no route, so it
  has no key (strength draft) and its ID is the folded question (identity.item_id).
- ``underspecified_candidate``: a route's question with its period taken out. It keeps the route's
  meaning, so its ID is the route's ID under item_kind ambiguous, and it expects a clarification.

Grading of these two kinds is in ``scorers/special.py``, one rule each. Follow-ups are generate's
follow_up route (generate.follow_up). benchmark 1.61 §5b: generate builds both kinds from the
planner's cells, with ``outside_asset`` (the asset an out_of_scope question names) and ``period_of`` (the period an
ambiguous variant takes out), one rule each.
"""

from __future__ import annotations

import re

from genie_one_eval.contracts.benchmark import PATTERN_ID_PATTERN, GoldenRoute, Provenance
from genie_one_eval.generate import identity
from genie_one_eval.generate.qualify_checks import Candidate
from genie_one_eval.generate.table_semantics import aggregate_for, measure_like

OUT_OF_SCOPE = "out_of_scope"
AMBIGUOUS = "ambiguous"
SPECIAL_ROUTE_TYPES = (OUT_OF_SCOPE, AMBIGUOUS)  # scope 1.48: the planner's cells of these kinds, built by generate
OUT_OF_SCOPE_SHAPE = "lookup"  # plan.py's out_of_scope cell is a lookup; its pattern is <asset>:lookup
_UC_REF = re.compile(r"[a-z0-9_.]{1,200}")
_MEASURE = re.compile(r"[A-Za-z][A-Za-z0-9_ ]{0,63}")


def _words(name: str) -> str:
    """A name in words: its last dotted part, underscores as spaces."""
    return " ".join(name.rsplit(".", 1)[-1].replace("_", " ").split())


def out_of_scope_question(asset_ref: str, measure: str) -> str:
    """The question about one asset outside the scope. A template, not a model, so the question is the same whichever
    model would have phrased it. Lane SK2 (benchmark 1.62): the asset and the measure in words, never a catalog
    path (a person asks about "ad compliance", not its three-part name); a rate is an average, else a total, by the
    table measure rule (aggregate_for)."""
    how = "average" if aggregate_for(measure) == "AVG" else "total"
    return f"What is the {how} {_words(measure)} in {_words(asset_ref)}?"


def out_of_scope_candidate(*, scope_id: str, scope_refs, asset_ref: str, measure: str, cell_id: str) -> Candidate:
    """A question about ``asset_ref``, which must be outside ``scope_refs``, with no route and no key."""
    if asset_ref in set(scope_refs):
        raise ValueError("asset_ref: inside the scope; an out_of_scope question names an asset outside it")
    if not _UC_REF.fullmatch(asset_ref) or not _MEASURE.fullmatch(measure):
        raise ValueError("asset_ref or measure: not a name the question can state")
    question = out_of_scope_question(asset_ref, measure)
    pattern_id = f"{asset_ref}:{OUT_OF_SCOPE_SHAPE}"
    if not re.fullmatch(PATTERN_ID_PATTERN, pattern_id):
        raise ValueError("pattern_id: off the benchmark pattern")
    return Candidate(
        item_id=identity.item_id(scope_id=scope_id, pattern_id=pattern_id, item_kind=OUT_OF_SCOPE, question=question),
        cell_id=cell_id, question=question,
        restatement=f"The question asks for {measure} in {asset_ref}, an asset outside the scope.",
        item_kind=OUT_OF_SCOPE, expect="no_data", route=None, key=None, key_strength="draft",
        pattern_id=pattern_id, provenance=Provenance(schema_version=1, origin="generated", source=None),
        asset_ref=asset_ref)


NUMERIC_TYPES = ("tinyint", "smallint", "int", "integer", "bigint", "long", "short", "float", "double", "decimal")
OUTSIDE_KINDS = ("MANAGED", "EXTERNAL", "VIEW", "TABLE")  # a table or view; a metric view or anything else isn't asked
NO_ASSET_OUTSIDE = "route_error:NoAssetOutsideScope"
NO_PERIOD = "route_error:NoPeriodToRemove"
_YEAR = re.compile(r"(?:19|20)\d{2}")


def outside_asset(tables, held) -> tuple[str, str] | None:
    """benchmark 1.61 §5b: the out_of_scope question's (asset, measure): the first table or view by full name that the
    scope doesn't hold (``held``), and its first numeric column; None when there is none. ``tables`` are the schema's
    tables as mappings: full_name, table_type, and columns (each a mapping with name and type_text)."""
    held = set(held)
    rows = [t for t in tables if isinstance(t, dict) and isinstance(t.get("full_name"), str)]
    for t in sorted(rows, key=lambda t: t["full_name"]):
        if t["full_name"] in held or str(t.get("table_type")).upper() not in OUTSIDE_KINDS \
                or not _UC_REF.fullmatch(t["full_name"]):
            continue
        for col in t.get("columns") or []:
            name, type_text = col.get("name"), str(col.get("type_text") or "")
            # Lane SK2 (benchmark 1.62): a real quantity by the classifier's one rule, never an identifier (dev
            # evaluation 22 asked "the total ad_compliance_id") or a time part; a table with none is skipped.
            if isinstance(name, str) and _MEASURE.fullmatch(name) and measure_like(name, type_text):
                return t["full_name"], name
    return None


def period_of(question: str, route: GoldenRoute) -> str | None:
    """benchmark 1.61 §5b: the period an ambiguous variant takes out of ``question``: a year its route's filters hold,
    as the question states it, with the preposition before it ("in 2024", "for Q3 2024", or the year alone)."""
    years = {y for f in route.filters for v in f.values for y in _YEAR.findall(str(v))}
    for year in sorted(years):
        found = re.search(r"\b(?:in|for|during)\s+(?:Q[1-4]\s+)?" + year + r"\b|\b" + year + r"\b", question)
        if found:
            return found.group(0)
    return None


def underspecified_candidate(*, scope_id: str, cell_id: str, route: GoldenRoute, question: str, period: str,
                             restatement: str, pattern_id: str, asset_ref: str) -> Candidate:
    """``question`` with ``period`` taken out, so it no longer says which period it means. The route is
    the one the question came from; its item is ambiguous, expects a clarification, and holds no key."""
    if not isinstance(period, str) or not period.strip() or period not in question:
        raise ValueError("period: the question doesn't state the period it would drop")
    # the period with the space before it goes, so "net revenue in Q3 2026?" reads "net revenue?"
    variant = re.sub(r"\s*" + re.escape(period.strip()) + r"(?=\s|[?.!,]|$)", "", question)
    variant = " ".join(variant.split())
    if not variant or variant == " ".join(question.split()):
        raise ValueError("question: nothing left once the period is taken out")
    return Candidate(
        item_id=identity.item_id(scope_id=scope_id, pattern_id=pattern_id, item_kind=AMBIGUOUS, route=route),
        cell_id=cell_id, question=variant, restatement=restatement, item_kind=AMBIGUOUS, expect="clarify",
        route=route, key=None, key_strength="draft", pattern_id=pattern_id,
        provenance=Provenance(schema_version=1, origin="generated", source=None), asset_ref=asset_ref)
