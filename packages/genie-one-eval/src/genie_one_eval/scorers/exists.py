"""Missing versus hidden.

``source_exists`` asks the metadata reader (the app service principal) whether each
expected source exists, and whether the evaluation identity can read it. For each of
the question's ``key_terms`` it looks for an asset cited anywhere in the run that
mentions the term (a metric view's name, a table or metric view's comment, a Page's
title or text) and checks that asset the same way.

- found and readable: no finding;
- found, not readable by the evaluation identity: Hidden from this identity;
- not found (or no non-draft asset mentions a key term): Missing context;
- the reader can't look: not evaluable, no metadata access, with a read-access request,
  and no Hidden or Missing finding at all;
- the reader has no way to read a Page (no Pages read API): that Page alone is unread. The
  other sources still decide; with no finding, the check is not evaluable,
  ``source_text_unreadable``, and asks for no grant. A key term only an unread Page could
  define (one cited in the run, or an expected source, cited or not) is undecided, never
  Missing or Hidden; when its readable definitions are all hidden
  and every finding is Missing, the check still fails but can't be ranked:
  ``hidden_or_missing_undecided``, which no rule places and which holds step 2.

The outcome is decided once per question and written on every repeat; an errored
repeat is ``not_evaluable`` / ``repeat_error``. Every call is a read through
``ctx.metadata``; the check gets no target, so it can't reach Genie One.
"""

from __future__ import annotations

import re

from genie_one_eval.contracts.observation import Observation, errored_reason
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import (
    MetadataAccessError,
    MetadataReader,
    PageMeta,
    SlotContext,
    SourceUnreadable,
    TableMeta,
    missing_privilege,
)

CHECK_ID = "source_exists"
GRADER_REF = "exact.source_exists@1"
HIDDEN = "hidden_from_identity"
MISSING = "missing_context"
UNREADABLE = "source_text_unreadable"
UNDECIDED = "hidden_or_missing_undecided"  # fails, unranked: no rule places it
UC_KINDS = ("table_or_metric_view", "page")  # agent and snippet sources aren't Unity Catalog assets
UNREAD = object()  # a lookup the reader has no way to make


def _ref(ref: str) -> str:
    return ref.replace("`", "").strip()


class _Lookups:
    """The question's reads, each asked once."""

    def __init__(self, reader: MetadataReader, principal: str):
        self.reader = reader
        self.principal = principal
        self._assets: dict[tuple[str, str], TableMeta | PageMeta | object | None] = {}
        self._missing: dict[str, str | None] = {}

    def asset(self, kind: str, ref: str) -> TableMeta | PageMeta | object | None:
        """The asset, None when it doesn't exist, or UNREAD when the reader has no way to read it."""
        key = (kind, ref.casefold())
        if key not in self._assets:
            if kind == "table_or_metric_view":
                self._assets[key] = self.reader.table(ref)
            else:
                try:
                    self._assets[key] = self.reader.page(ref)
                except SourceUnreadable:
                    self._assets[key] = UNREAD
        return self._assets[key]

    def missing_privilege(self, meta: TableMeta) -> str | None:
        key = meta.full_name.casefold()
        if key not in self._missing:
            self._missing[key] = missing_privilege(self.reader, meta.full_name, self.principal)
        return self._missing[key]


def _visibility_finding(lookups: _Lookups, kind: str, ref: str, meta, term: str | None = None) -> dict | None:
    """The finding for one asset, or None when it exists and the evaluation identity can read it."""
    extra = {"term": term} if term is not None else {}
    if meta is None or (isinstance(meta, PageMeta) and meta.draft):
        # A draft Page is visible only to its owner, so it never counts as existing context.
        return {"ref": ref, "kind": kind, "outcome": MISSING, **extra}
    if isinstance(meta, PageMeta):
        return None  # no privilege API for Pages: found and not a draft counts as visible
    lacking = lookups.missing_privilege(meta)
    if lacking is None:
        return None
    return {"ref": meta.full_name, "kind": meta.kind, "outcome": HIDDEN, "missing_privilege": lacking, **extra}


_SEP = re.compile(r"[\s_\-.]+")


def _term_words(term: str) -> list[str]:
    return [w for w in _SEP.split(term.casefold()) if w]


def _in_prose(term: str, text: str | None) -> bool:
    """The whole term in prose, case-insensitive: never inside a longer word ("ARR" isn't in
    "Carriage"), and a multi-word term may be split by spaces, hyphens or underscores."""
    words = _term_words(term)
    if not words or not text:
        return False
    pattern = r"[\s_\-]+".join(re.escape(w) for w in words)
    return re.search(rf"(?<![0-9a-z]){pattern}(?![0-9a-z])", text.casefold()) is not None


def _in_name(term: str, full_name: str) -> bool:
    """The term as whole parts of an object's own name: "churn" in ``mv_churn``, "net revenue" in
    ``mv_net_revenue``, not "arr" in ``mv_carriage``. The catalog and schema don't count."""
    words, parts = _term_words(term), [p for p in _SEP.split(full_name.rsplit(".", 1)[-1].casefold()) if p]
    return bool(words) and any(parts[i:i + len(words)] == words for i in range(len(parts) - len(words) + 1))


def _mentions(meta, term: str) -> bool:
    if isinstance(meta, PageMeta):
        return not meta.draft and (_in_prose(term, meta.title) or _in_prose(term, meta.text))
    if meta.kind == "metric_view" and _in_name(term, meta.full_name):
        return True
    return _in_prose(term, meta.comment)


def _candidates(observations: list[Observation], ctx: SlotContext) -> list[tuple[str, str]]:
    """Table, metric view and Page citations anywhere in the run, first-seen order, once each."""
    out: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for obs in (*ctx.run_observations, *observations):
        for c in obs.citations:
            if c.kind not in UC_KINDS:
                continue
            key = (c.kind, _ref(c.ref).casefold())
            if key not in seen:
                seen.add(key)
                out.append((c.kind, _ref(c.ref)))
    return out


def _findings(question: Question, observations: list[Observation],
              ctx: SlotContext) -> tuple[list[dict], list[dict], list[dict]]:
    """(findings, checked, unread). Raises MetadataAccessError when the reader can't look."""
    lookups = _Lookups(ctx.metadata, ctx.eval_principal)
    findings: list[dict] = []
    checked: list[dict] = []
    unread: list[dict] = []
    unread_seen: set[tuple[str, str]] = set()
    for s in question.expected_sources:
        if s.kind not in UC_KINDS:
            continue
        ref = _ref(s.ref)
        meta = lookups.asset(s.kind, ref)
        if meta is UNREAD:
            if (s.kind, ref.casefold()) not in unread_seen:
                unread_seen.add((s.kind, ref.casefold()))
                unread.append({"ref": ref, "kind": s.kind})
            continue
        checked.append({"ref": ref, "kind": s.kind})
        if (f := _visibility_finding(lookups, s.kind, ref, meta)) is not None:
            findings.append(f)
    if question.key_terms:
        candidates = [(kind, ref, lookups.asset(kind, ref)) for kind, ref in _candidates(observations, ctx)]
        # An unread expected Page may define a term whether or not the answer cited it.
        first_seen: dict[str, str] = {}
        for ref in (*(u["ref"] for u in unread if u["kind"] == "page"),
                    *(ref for _, ref, meta in candidates if meta is UNREAD)):
            first_seen.setdefault(ref.casefold(), ref)
        unread_refs = list(first_seen.values())
        for term in question.key_terms:
            mentioning = [(k, r, m) for k, r, m in candidates
                          if m is not None and m is not UNREAD and _mentions(m, term)]
            checked.append({"term": term, "mentioned_by": [r for _, r, _ in mentioning]})
            # One visible definition satisfies the term; it's hidden only when every one is, and missing
            # only when none exists. An unread Page may hold a visible one, so then it's undecided.
            per_asset = [_visibility_finding(lookups, kind, ref, meta, term) for kind, ref, meta in mentioning]
            if any(f is None for f in per_asset):
                continue
            if unread_refs:
                entry = {"ref": term, "kind": "key_term", "term": term, "unread": unread_refs}
                if mentioning:  # every readable definition is hidden: Hidden unless an unread Page defines it
                    entry["hidden"] = [f["ref"] for f in per_asset]
                unread.append(entry)
            elif mentioning:
                findings += per_asset
            else:
                findings.append({"ref": term, "kind": "key_term", "outcome": MISSING, "term": term})
    return findings, checked, unread


def _verdict(question: Question, observations: list[Observation], ctx: SlotContext) -> tuple[str, str | None, dict]:
    if not any(s.kind in UC_KINDS for s in question.expected_sources) and not question.key_terms:
        return "not_evaluable", "no_expected_sources", {}
    if ctx.metadata is None or ctx.eval_principal is None:
        absent = "metadata_reader" if ctx.metadata is None else "eval_principal"
        return "not_evaluable", "no_metadata_access", {"access_request": None, "unavailable": absent}
    try:
        findings, checked, unread = _findings(question, observations, ctx)
    except MetadataAccessError as exc:
        return "not_evaluable", "no_metadata_access", {"access_request": {"grant_id": exc.grant_id, "object": exc.object}}
    hidden = any(f["outcome"] == HIDDEN for f in findings)
    if findings and (hidden or not any("hidden" in u for u in unread)):
        reason = HIDDEN if hidden else MISSING
        return "fail", reason, {"findings": findings, "checked": checked, **({"unreadable": unread} if unread else {})}
    if findings:
        # The check fails (a source is missing), but an undecided term may be Hidden, which ranks first:
        # Missing would recommend creating context that may exist, so no category is given, and the
        # diagnosis holds step 2 above every placed step-2 category but a proven Hidden (attribution/rules.py).
        return "fail", UNDECIDED, {"checked": checked, "unreadable": unread, "unranked_findings": findings}
    if unread:
        return "not_evaluable", UNREADABLE, {"checked": checked, "unreadable": unread}
    return "pass", None, {"findings": [], "checked": checked}


def source_exists(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """One row per repeat seen (repeat >= 1), every one with the question's single verdict,
    except an errored repeat, which is ``not_evaluable`` / ``repeat_error``."""
    if not observations:
        return []
    outcome, reason, evidence = _verdict(question, observations, ctx)
    rows = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        errored = obs.status == "error"
        rows.append(
            Score(
                run_id=obs.run_id,
                question_id=obs.question_id,
                repeat=obs.repeat,
                check_id=CHECK_ID,
                outcome="not_evaluable" if errored else outcome,
                reason=errored_reason(obs) if errored else reason,
                grader_kind="exact",
                grader_ref=GRADER_REF,
                evidence={} if errored else evidence,
                # No trace_id here: a row is linked to its trace only once its Feedback is logged
                # (scorers/run.py); until then it is null (uc scores.trace_id).
            )
        )
    return rows
