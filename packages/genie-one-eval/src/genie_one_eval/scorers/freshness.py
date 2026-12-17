"""Freshness and definition agreement (design §6.3 "Freshness", §6.5 step 2 "Stale").

``freshness`` (exact, per repeat) reads each cited table and metric view's ``updated_at`` and
description from Unity Catalog, and each cited Page's latest ``pages`` audit change. A cited
asset is **stale** when it changed after the baseline run started, or is older than an expected
source the answer didn't cite; both times are the evidence. ``updated_at`` moves on data writes
as well as comment edits, so a changed description is found by diffing the text against the
baseline's, and the diff is evidence only when the text changed (not its own check).

Fail closed by allow-list: any stale asset (two known times out of order) fails. It passes only
when every cited asset and every expected source has a known time, a baseline exists, and every
comparison was made: each cited asset with the baseline, and with each expected source it didn't
cite, on its own. Otherwise it is not evaluable, ``page_time_unknown`` first when any Page time
is unknown, else the first reason (the cited assets', the expected sources', then the baseline's):
- ``no_baseline``: no earlier run to compare with; the expected-source comparison still runs.
- ``no_metadata_access``: the metadata reader can't look, or there is no Page audit reader.
- ``no_access:app_sp.system_access_audit.select``: ``system.access.audit`` is unreadable.
- ``page_time_unknown``: a cited Page, or an expected one the answer didn't cite, has no ``pages``
  audit change event within the audit's 365-day retention, so its time is unknown (the slice-004
  invariant: unknown is never "fresh").
- ``no_citations``: nothing cited that has a time (only snippets, query results or agents).

The evidence keeps ``{"assets": [{"ref", "kind", "updated_at", "description"}...]}``, so the next
run's ``baseline_from`` reads its descriptions back. Descriptions are capped at 4000 characters.

``definition_agreement`` ("do these sources define the term the same way?") is a quick verdict
with no AI grader by default, so it is ``not_evaluable`` / ``quick_verdict_m3``.
"""

from __future__ import annotations

import difflib
import json
from datetime import datetime, timedelta, timezone

from genie_one_eval.contracts.observation import Observation, errored_reason
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import Baseline, MetadataAccessError, SlotContext

CHECK_ID = "freshness"
GRADER_REF = "exact.freshness@1"
STALE = "stale"
# diagnosis 1.24: an expected source makes a cited asset stale only when it is newer by more than this. A
# gap of seconds is one load (a write, a refresh), not a stale source; the attribution rule reads the same constant.
STALE_GAP = timedelta(hours=24)
NO_BASELINE = "no_baseline"
NO_METADATA_ACCESS = "no_metadata_access"
NO_AUDIT_ACCESS = "no_access:app_sp.system_access_audit.select"
NO_CITATIONS = "no_citations"
PAGE_TIME_UNKNOWN = "page_time_unknown"  # no pages audit change event: the Page's time is unknown
DESCRIPTION_CAP = 4000
DIFF_CAP = 4000
TIMED_KINDS = ("table_or_metric_view", "page")  # the cited kinds with an update time

DEFINITION_CHECK_ID = "definition_agreement"
DEFINITION_REF = "decision.definition_agreement@1"
QUICK_VERDICT_M3 = "quick_verdict_m3"


def _key(kind: str, ref: str) -> tuple[str, str]:
    return ("page" if kind == "page" else "table_or_metric_view", ref.replace("`", "").strip().casefold())


def _iso(at: datetime | None) -> str | None:
    return at.isoformat() if at is not None else None


def _cap(text: str | None) -> str | None:
    return text[:DESCRIPTION_CAP] if text is not None else None


def _read(kind: str, ref: str, ctx: SlotContext) -> dict:
    """One asset as ``{"ref", "kind", "updated_at", "description"}``, plus ``reason`` when its time
    can't be read. ``updated_at`` stays a datetime here; the evidence gets ISO text."""
    _, name = _key(kind, ref)
    if kind == "page":
        asset = {"ref": name, "kind": "page", "updated_at": None, "description": None}
        if ctx.page_audit is None:
            return {**asset, "reason": NO_METADATA_ACCESS}
        try:
            asset["updated_at"] = ctx.page_audit.page_changed_at(ref)
        except PermissionError:
            return {**asset, "reason": NO_AUDIT_ACCESS}
        except OSError:
            return {**asset, "reason": NO_METADATA_ACCESS}
        if asset["updated_at"] is None:
            # No change event in the audit's window: the Page's time is unknown, so no comparison
            # with it is shown, against the baseline or an expected source (slice-004 invariant).
            return {**asset, "reason": PAGE_TIME_UNKNOWN}
        return asset
    asset = {"ref": name, "kind": "table_or_metric_view", "updated_at": None, "description": None}
    if ctx.metadata is None:
        return {**asset, "reason": NO_METADATA_ACCESS}
    try:
        meta = ctx.metadata.table(ref.replace("`", "").strip())
    except MetadataAccessError:
        return {**asset, "reason": NO_METADATA_ACCESS}
    if meta is None or meta.updated_at is None:
        # Missing is source_exists's to report; here it only means no time to compare.
        return {**asset, "reason": NO_METADATA_ACCESS}
    return {**asset, "kind": meta.kind, "updated_at": meta.updated_at, "description": _cap(meta.comment)}


def _diff(before: str | None, after: str | None) -> str:
    lines = difflib.unified_diff((before or "").splitlines(), (after or "").splitlines(), "baseline", "current", lineterm="")
    return "\n".join(lines)[:DIFF_CAP]


def _verdict(question: Question, obs: Observation, ctx: SlotContext, expected: list[dict]) -> Score:
    def score(outcome: str, reason: str | None = None, **evidence) -> Score:
        return Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id=CHECK_ID,
                     outcome=outcome, reason=reason, grader_ref=GRADER_REF, evidence=evidence)

    if obs.status == "error":
        return score("not_evaluable", errored_reason(obs))
    seen, cited = set(), []
    for c in obs.citations:
        if c.kind in TIMED_KINDS and _key(c.kind, c.ref) not in seen:
            seen.add(_key(c.kind, c.ref))
            cited.append(_read(c.kind, c.ref, ctx))
    if not cited:
        return score("not_evaluable", NO_CITATIONS)
    baseline = ctx.baseline
    stale, changes, reasons = [], [], []
    cited_keys = {_key(a["kind"], a["ref"]) for a in cited}
    # Each expected source the answer didn't cite is its own comparison with every cited asset,
    # whether or not the cited asset is itself expected (the allow-list: none is skipped).
    uncited = [e for e in expected if _key(e["kind"], e["ref"]) not in cited_keys]
    for a in cited:
        if "reason" in a:
            reasons.append(a["reason"])
            continue
        if baseline is not None and a["updated_at"] > baseline.started_at:
            stale.append({"ref": a["ref"], "kind": a["kind"], "against": "baseline",
                          "updated_at": _iso(a["updated_at"]), "baseline_started_at": _iso(baseline.started_at),
                          "baseline_run_id": baseline.run_id})
        # A cited asset older than an expected source it didn't cite: the newer one was there to cite.
        for e in uncited:
            if "reason" not in e and a["updated_at"] + STALE_GAP < e["updated_at"]:
                stale.append({"ref": a["ref"], "kind": a["kind"], "against": "expected_source",
                              "updated_at": _iso(a["updated_at"]), "expected_ref": e["ref"],
                              "expected_updated_at": _iso(e["updated_at"])})
        if baseline is not None and a["kind"] != "page" and a["ref"] in baseline.descriptions:
            before = baseline.descriptions[a["ref"]]
            if (before or "") != (a["description"] or ""):
                changes.append({"ref": a["ref"], "before": _cap(before), "after": a["description"],
                                "diff": _diff(before, a["description"])})
    # An uncited expected source of unknown time leaves its comparisons unshown, whatever else is in the set.
    reasons += [e["reason"] for e in uncited if "reason" in e]
    if baseline is None:
        reasons.append(NO_BASELINE)
    evidence = {
        "assets": [{"ref": a["ref"], "kind": a["kind"], "updated_at": _iso(a["updated_at"]),
                    "description": a["description"], **({"reason": a["reason"]} if "reason" in a else {})}
                   for a in cited],
        "baseline": ({"run_id": baseline.run_id, "started_at": _iso(baseline.started_at)} if baseline else None),
        "expected": [{"ref": e["ref"], "kind": e["kind"], "updated_at": _iso(e.get("updated_at")),
                      **({"reason": e["reason"]} if "reason" in e else {})} for e in expected],
    }
    if changes:
        evidence["description_changes"] = changes
    if stale:
        # Two known times shown out of order: stale whatever the unknown ones are (an independent fail).
        return score("fail", STALE, stale=stale, **evidence)
    if reasons:
        # A Page of unknown time names the reason first: the slice-004 finding it guards.
        return score("not_evaluable", PAGE_TIME_UNKNOWN if PAGE_TIME_UNKNOWN in reasons else reasons[0], **evidence)
    return score("pass", **evidence)  # every cited and expected time known, every comparison made


def freshness(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """One row per repeat (a SlotRun). The expected sources are read once per question."""
    # Every expected source is kept, a Page of unknown time included: its reason makes the
    # comparison it would decide not evaluable, never a silent skip.
    expected = [_read(s.kind, s.ref, ctx) for s in question.expected_sources if s.kind in TIMED_KINDS]
    return [_verdict(question, obs, ctx, expected) for obs in sorted(observations, key=lambda o: o.repeat)]


def _as_utc(value) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value:
        try:
            return _as_utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
        except ValueError:
            return None
    return None


def baseline_from(run_row: dict, score_rows: list[dict]) -> Baseline | None:
    """The baseline an earlier run gives: its start, and the descriptions its freshness rows saw.
    None when the run has no freshness rows with assets to read, or no start time."""
    started = _as_utc((run_row or {}).get("started_at"))
    descriptions: dict[str, str | None] = {}
    found = False
    for row in score_rows:
        if row.get("check_id") != CHECK_ID or str(row.get("repeat")) == "0":
            continue
        evidence = row.get("evidence_json") or row.get("evidence") or {}
        if isinstance(evidence, str):
            try:
                evidence = json.loads(evidence)
            except json.JSONDecodeError:
                continue
        for a in evidence.get("assets") or []:
            if not isinstance(a, dict) or a.get("kind") == "page" or not a.get("ref") or a.get("reason"):
                continue
            found = True
            descriptions.setdefault(str(a["ref"]).casefold(), a.get("description"))
    if started is None or not found:
        return None
    return Baseline(run_id=str(run_row["run_id"]), started_at=started, descriptions=descriptions)


def definition_agreement(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """Not evaluable on every repeat until the quick verdict arrives."""
    return [
        Score(run_id=o.run_id, question_id=o.question_id, repeat=o.repeat, check_id=DEFINITION_CHECK_ID,
              outcome="not_evaluable", reason=errored_reason(o) if o.status == "error" else QUICK_VERDICT_M3,
              grader_kind="decision", grader_ref=DEFINITION_REF)
        for o in sorted(observations, key=lambda o: o.repeat)
    ]
