"""View-time redaction (22.3, 22.4, 22.5; api 1.70): one rule, one helper.

Every route that shows a run's question builds one ``Redactor`` for the view and passes what it read through it: the
run detail, the question (its replay), the run's map, the report and a recommendation's artifact. A viewer who owns
the run's scope (the one owner read, genie_one_eval_scope_owners) or is an admin sees it whole, and no read check runs.
Anyone else sees a question redacted when it cites an asset their own read check can't read
(genie_one_eval.scope_ownership.redact_question): the question's text shows, and its answers, citations, links,
queries, path, hand-off, reference SQL, sources, diagnosis and check evidence are withheld; the reason never names the
asset. A run with no scope (a question set's) has no owners this view can read, so only admins see it whole.

The read check is the caller's own (``viewer_can_read``, with the caller's token), one per asset per view. A check
that errors or times out redacts (fail closed, AC-22.4), and the log names the class, never the asset.

Kept apart from the results reader, which imports no engine module.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from itertools import chain

from genie_one_eval.scope_ownership import Viewer, redact_question

from backend.models import (
    CheckScore,
    ObservationView,
    QuestionDetail,
    QuestionResult,
    Recommendation,
    Redaction,
    RepeatResult,
    RunDetail,
    RunMap,
    RunRecommendations,
    RunReport,
    RunReview,
)
from backend.services.genie_one_eval_results import ArtifactProof, QuestionRead, RecommendationsRead, RunRead, agent_names
from backend.services.genie_one_eval_settings import EvalSettings

log = logging.getLogger(__name__)

WITHHELD_ARTIFACT = "withheld: cites an asset you can't read"
# The citation kinds a read check can ask about; any other kind (a Page, a query result, a web page) is checked by none.
CHECKED_KINDS = ("table_or_metric_view", "agent", "dashboard")
# A map node's kind (its ID's prefix) as the citation kind its read check asks about.
NODE_KINDS = {"table": "table_or_metric_view", "view": "table_or_metric_view", "metric_view": "table_or_metric_view",
              "genie_agent": "agent", "agent": "agent", "dashboard": "dashboard"}


def viewer_can_read(kind: str, ref: str) -> bool:
    """Whether the caller's own token reads the asset: a table or metric view (Unity Catalog), a Genie Agent or a
    dashboard. A refusal or a not-found is False; any other failure raises, and the question is redacted."""
    from databricks.sdk.errors import NotFound, PermissionDenied

    from backend.services.auth import get_workspace_client

    ws = get_workspace_client()
    try:
        if kind == "table_or_metric_view":
            ws.tables.get(full_name=ref)
        elif kind == "agent":
            ws.genie.get_space(ref)
        elif kind == "dashboard":
            ws.lakeview.get(ref)
        else:
            return True
    except (PermissionDenied, NotFound):
        return False
    return True


def _owner_view(settings: EvalSettings, run_id: str, viewer: Viewer | None) -> tuple[bool, bool]:
    """(sees the run whole, the owner check was incomplete): an admin, or an owner of the run's scope; under the
    interim rule the domain owners source is out, so a non-owner's check is always incomplete."""
    from backend.services import genie_one_eval_estate as estate
    from backend.services import genie_one_eval_scope_owners as owners

    from backend.services import genie_one_eval_store as store

    if viewer is not None and viewer.is_admin:
        return True, False
    try:
        scope_id = estate.run_scope(settings, run_id)
    except store.StatementError as exc:
        if "UNRESOLVED_COLUMN" not in str(exc):
            raise
        scope_id = None  # a runs table from before uc 1.16 holds no scope's run
    if scope_id is estate.NO_RUN or viewer is None:
        return False, True
    if scope_id is None:
        return _question_set_owner(settings, run_id, viewer), True
    return owners.scope_owner_viewer(settings, scope_id, viewer), True


def _question_set_owner(settings: EvalSettings, run_id: str, viewer: Viewer) -> bool:
    """AC-WI-M3-22.1 (ADR-039 source 1): a run with no scope is owned by its question set's ``owners``, read at this
    view and never cached (AC-22.9).
    - The human's OW-1 (uc 1.55): a run pinned to a YAML version's dataset (a dataset-pinned run, or a
      file run whose prepare pinned one) reads that version's owners, recorded with the version at import.
    - Lane Q16: a file run with no recorded version reads the file's owners, as the app service principal reads the
      volume.
    A dataset no import recorded, or a file that can't be read, grants nothing: only admins see the run whole."""
    import yaml
    from genie_one_eval.scope_ownership import may_see_unredacted, scope_owners

    from backend.services import genie_one_eval_question_sets as question_sets
    from backend.services import genie_one_eval_store as store

    row = store.run_row(settings, run_id) or {}
    ref = row.get("question_set_ref")
    is_file = isinstance(ref, str) and question_sets.is_file_ref(settings, ref)
    dataset = row.get("dataset_ref") or (None if is_file else ref)
    if isinstance(dataset, str) and dataset:
        recorded = store.question_set_version_owners(settings, dataset)
        if recorded is not None:
            listed = tuple(o for o in recorded if isinstance(o, str))
            return may_see_unredacted(viewer, scope_owners(listed, None, generated=False))
    if not is_file:
        return False
    try:  # the volume's one reader, as GET /question-sets reads it
        content = question_sets.get_service_principal_client().files.download(ref).contents.read()
        listed = (yaml.safe_load(content) or {}).get("owners")
    except Exception as exc:  # noqa: BLE001 -- fail closed: an unread file grants nothing
        log.warning("Genie One Eval redaction: the question set's owners weren't read (%s)", type(exc).__name__)
        return False
    if not isinstance(listed, list):
        return False
    return may_see_unredacted(viewer, scope_owners(tuple(listed), None, generated=False))


class Redactor:
    """One view's redaction: the owner check read once, and each asset's read check once."""

    def __init__(self, settings: EvalSettings, run_id: str, viewer: Viewer | None):
        self.unredacted, self._incomplete = _owner_view(settings, run_id, viewer)
        self._viewer = viewer
        self._settings = settings
        self._run_id = run_id
        self._checked: dict[tuple[str, str], bool | Exception] = {}

    def _read(self, key: str) -> bool:
        kind, _, ref = key.partition(":")
        if (kind, ref) not in self._checked:
            try:
                self._checked[(kind, ref)] = viewer_can_read(kind, ref) is True
            except Exception as exc:  # noqa: BLE001 -- kept, and raised again for every question citing it
                self._checked[(kind, ref)] = exc
        result = self._checked[(kind, ref)]
        if isinstance(result, Exception):
            raise result
        return result

    def redaction(self, citations: Iterable) -> Redaction | None:
        """The question's Redaction for this viewer, from its cited assets (each a Citation), or None."""
        if self.unredacted:
            return None
        return self._citation_redaction(citations)

    def _citation_redaction(self, citations: Iterable) -> Redaction | None:
        cited = sorted({f"{c.kind}:{c.ref}" for c in citations if c.kind in CHECKED_KINDS})
        if not cited:
            return None
        failed = False

        def check(key: str) -> bool:
            nonlocal failed
            try:
                return self._read(key)
            except Exception:
                failed = True
                raise

        result = redact_question(cited, unredacted=False, can_read=check)
        if not result.redacted:
            return None
        return Redaction(reason="read_check_failed" if failed else "cites_unreadable_asset",
                         owner_check_incomplete=self._incomplete)

    # --- the surfaces --------------------------------------------------------------------------------------------

    def question_result(self, q: QuestionResult) -> QuestionResult:
        found = self.redaction(c for r in q.repeats for c in r.citations)
        if found is None:
            return q
        repeats = [RepeatResult(repeat=r.repeat, status=r.status, error_code=r.error_code, deep_link=None, citations=[])
                   for r in q.repeats]
        checks = [c.model_copy(update={"object": None}) for c in q.checks]
        # Each other persona's verdict keeps who asked and the outcome; its ground truth and objects go
        # PX2 (api 1.209): the assets it couldn't tell are the question's expected sources too; its code stays
        personas = [p.model_copy(update={"expected": None, "cant_tell": [],
                                         "checks": [c.model_copy(update={"object": None}) for c in p.checks]})
                    for p in q.personas]
        return q.model_copy(update={"redaction": found, "repeats": repeats, "checks": checks, "personas": personas})

    def run_detail(self, detail: RunDetail) -> RunDetail:
        if self.unredacted:
            return detail
        return detail.model_copy(update={"questions": [self.question_result(q) for q in detail.questions]})

    def redacted_ids(self, detail: RunDetail) -> set[str]:
        """The run's questions this viewer sees redacted."""
        if self.unredacted:
            return set()
        return {q.question_id for q in detail.questions if self.question_result(q).redaction is not None}

    def question_detail(self, detail: QuestionDetail) -> QuestionDetail:
        if self.unredacted and (not isinstance(detail, QuestionRead) or detail.group_pins is None):
            return detail
        # lane Q23 (ADR-113 increment 4): a conversation's citations are its turns', so they count too.
        found = detail.redaction or self.redaction(chain(
            (c for r in detail.repeats for c in r.citations),
            (c for t in detail.turns or [] for r in t.repeats for c in r.citations)))
        if found is None:
            links = []
            if isinstance(detail, QuestionRead) and detail.run_id == self._run_id:
                try:
                    proof = detail.peer_citations(self._settings)
                except Exception as exc:  # noqa: BLE001 -- omit shared links, keep the readable answer
                    log.warning("Genie One Eval: shared fix visibility unavailable (%s)", type(exc).__name__)
                    proof = {}
                visible = {qid for qid, citations in proof.items() if self.redaction(citations) is None}
                links = sorted(key for key, peers in detail.link_peers.items() if peers <= visible)
            return detail.model_copy(update={"recommendation_ids": links})
        repeats = [_withheld_repeat(r) for r in detail.repeats]
        turns = None if detail.turns is None else [t.model_copy(update={
            "repeats": [r.model_copy(update={"final_answer": None, "citations": []}) for r in t.repeats],
            "ground_truth": None, "expected_sources": [], "sources": None,  # The turn's sources, as the question's
            "checks": [c.model_copy(update={"object": None}) for c in t.checks]})
            for t in detail.turns]
        # The expected answer is the answer's content, as the answer is
        return detail.model_copy(update={
            "recommendation_ids": [],
            "redaction": found, "review_step": None, "review_findings": None,
            "repeats": repeats, "reference": None, "sources": None, "diagnosis": None,
            "ground_truth": None, "checks": [c.model_copy(update={"object": None}) for c in detail.checks], "turns": turns})

    def _visible_fix_questions(self, detail: RunDetail | None) -> set[str]:
        """A question row alone proves neither that all asks were read nor that none cited a hidden asset."""
        if not isinstance(detail, RunRead) or detail.run.run_id != self._run_id:
            return set()
        return {q.question_id for q in detail.questions
                if q.question_id in detail.observed_questions and q.redaction is None
                and self.redaction(c for r in q.repeats for c in r.citations) is None}

    def _filter_review(self, recs: RunRecommendations, detail: RunDetail | None) -> RunReview | None:
        """Task 3: permission-filter RunReview separately from `_visible_fix_questions`.

        Distinguishes **withheld** (unreadable citation, failed read check, or unproven visibility)
        from **authorized-incomplete** (errored/missing repeat with no unreadable citations):
        - Authorized incomplete items stay counted in `incomplete_count` and visible in `items`.
        - Withheld items are dropped without revealing IDs, reasons, routes, or restricted counts
          (`question_count=None`, `clean_confirmed=False`, `state='partial'` or `'unavailable'`).
        - Missing/mismatched `detail` or missing `review_meta` fails closed to `unavailable`.
        """
        review = recs.review
        if review is None or self.unredacted:
            return review
        if (
            not isinstance(detail, RunRead)
            or detail.run.run_id != self._run_id
            or not isinstance(recs, RecommendationsRead)
            or recs.review_meta is None
        ):
            return RunReview(
                state="unavailable",
                clean_confirmed=False,
                question_count=None,
                incomplete_count=None,
                items=[],
                derived_legacy=review.derived_legacy,
                holdout_present=review.holdout_present,
            )

        meta = recs.review_meta
        detail_by_id = {q.question_id: q for q in detail.questions}
        withheld: set[str] = set()
        for qid in meta.all_question_ids | {item.question_id for item in review.items}:
            q = detail_by_id.get(qid)
            if q is None or qid in meta.unproven_question_ids or qid not in meta.all_question_ids:
                withheld.add(qid)
                continue
            citations = chain(
                (c for r in q.repeats for c in r.citations),
                meta.extra_citations.get(qid, ()),
            )
            if q.redaction is not None or self.redaction(citations) is not None:
                withheld.add(qid)

        if not withheld:
            return review

        authorized_qids = meta.all_question_ids - withheld
        visible_items = [item for item in review.items if item.question_id not in withheld]
        if review.state == "unavailable" or not authorized_qids:
            return RunReview(
                state="unavailable",
                clean_confirmed=False,
                question_count=None,
                incomplete_count=None,
                items=[],
                derived_legacy=review.derived_legacy,
                holdout_present=review.holdout_present,
            )
        authorized_incomplete = len(meta.incomplete_question_ids - withheld)
        return RunReview(
            state="partial",
            clean_confirmed=False,
            question_count=None,
            incomplete_count=authorized_incomplete,
            items=visible_items,
            derived_legacy=review.derived_legacy,
            holdout_present=review.holdout_present,
        )

    def recommendations(self, recs: RunRecommendations, detail: RunDetail | None) -> RunRecommendations:
        """A recommendation whose expected effect names a redacted question shows as its
        artifact downloads, withheld: its proposed content, the asset it targets, its evidence and its link. With no
        run detail to read the redactions from, every recommendation is withheld (fail closed)."""
        comparisons = recs.comparisons if isinstance(recs, RecommendationsRead) else None
        if self.unredacted and comparisons is None:
            return recs
        if (not self.unredacted and isinstance(recs, RecommendationsRead)
                and recs.artifact_proof is not None and not recs.artifact_proof.matches(detail)):
            # Two intact reads of different evidence cannot authorize one another.
            detail = None
        visible = self._visible_fix_questions(detail)
        withheld = False

        def shown(rec: Recommendation) -> Recommendation:
            nonlocal withheld
            if comparisons is not None and rec.verification is not None:
                proof = comparisons.get(rec.recommendation_id)
                # The owner check covers the second run only when it consulted
                # exactly the same source. Otherwise check its citations as the
                # caller, sharing this request's cache, never the baseline's rights.
                if not (proof and self._viewer and self._viewer.user
                        and rec.verification.before_run_id == self._run_id
                        and rec.verification.retest_run_id == proof.retest_run_id
                        and (self.unredacted or set(rec.expected_effect["question_ids"]) <= visible)
                        and self.redaction(proof.before) is None
                        and (self._viewer.is_admin or (self.unredacted and proof.same_owner_source)
                             or self._citation_redaction(proof.after) is None)):
                    rec = rec.model_copy(update={"verification": None, "fix_state": "applied"})
                    withheld = True
            return rec if self.unredacted else _shown_recommendation(rec, visible)

        groups = [g.model_copy(update={"levers": [
            lever.model_copy(update={"recommendations": [shown(r) for r in lever.recommendations]})
            for lever in g.levers]}) for g in recs.groups]
        # Only readable citations can supply labels, including when the run read was partial.
        names = recs.agent_names
        if not self.unredacted:
            names = agent_names(c for q in detail.questions if q.question_id in visible
                                for r in q.repeats for c in r.citations) if detail is not None else {}
        review = self._filter_review(recs, detail)
        if withheld and review is not None:
            review = review.model_copy(update={"clean_confirmed": False})
        return recs.model_copy(update={"groups": groups, "agent_names": names, "review": review})

    def recommendation(self, rec: Recommendation, detail: RunDetail | None) -> Recommendation:
        """Lane M24d (the pre-walk review's 1.3): one recommendation as the list shows it, for the routes that answer
        with one (Mark applied): withheld when its expected effect names a redacted question, and with no run detail
        to read the redactions from (fail closed)."""
        if self.unredacted:
            return rec
        return _shown_recommendation(rec, self._visible_fix_questions(detail))

    def _node_readable(self, node_id: str) -> bool:
        """Whether the viewer may see a graph node: a data asset, Genie Agent or dashboard by
        its read check (a failing check hides it, fail closed); a domain, a Page and any other kind show."""
        kind, _, ref = node_id.partition(":")
        checked = NODE_KINDS.get(kind)
        if checked is None or not ref:
            return True
        try:
            return self._read(f"{checked}:{ref}")
        except Exception:  # noqa: BLE001 -- logged by class in _read's caller; the node is hidden
            log.warning("Genie One Eval redaction: a map node's read check failed")
            return False

    def run_map(self, graph: RunMap, detail: RunDetail | None) -> RunMap:
        """A redacted question's path withheld whole, and every node the viewer can't read
        removed with its edges and its ID from every question's path and missing."""
        if self.unredacted:
            return graph
        # With no run detail to read the redactions from, every question's path is withheld (fail closed)
        hidden = self.redacted_ids(detail) if detail is not None else {q.question_id for q in graph.questions}
        g = graph.graph
        gone = {n.id for n in g.assets.nodes if not self._node_readable(n.id)}
        def keep(ids: list[str] | None, withheld: bool) -> list[str] | None:
            # Expected_ids (and a turn's lists) as path_ids; an older snapshot's absent list stays absent
            return None if ids is None else [] if withheld else [i for i in ids if i not in gone]

        def cut(q, withheld: bool):
            turns = None if q.turns is None else [
                t.model_copy(update={"path_ids": keep(t.path_ids, withheld),
                                     "expected_ids": keep(t.expected_ids, withheld)})
                for t in q.turns]
            return q.model_copy(update={"path_ids": keep(q.path_ids, withheld),
                                        "missing_ids": keep(q.missing_ids, withheld),
                                        "expected_ids": keep(q.expected_ids, withheld), "turns": turns})

        questions = [cut(q, q.question_id in hidden) for q in graph.questions]
        if not gone:
            return graph.model_copy(update={"questions": questions})
        assets = g.assets.model_copy(update={
            "nodes": [n for n in g.assets.nodes if n.id not in gone],
            "edges": [e for e in g.assets.edges if e.src not in gone and e.dst not in gone]})
        domains = g.domains.model_copy(update={
            "edges": [e for e in g.domains.edges if e.src not in gone and e.dst not in gone]})
        dropped_edges = (len(g.assets.edges) - len(assets.edges)) + (len(g.domains.edges) - len(domains.edges))
        root = None if g.root is not None and g.root.id in gone else g.root
        trimmed = g.model_copy(update={
            "assets": assets, "domains": domains, "root": root,
            "node_count": max(0, g.node_count - len(gone)), "edge_count": max(0, g.edge_count - dropped_edges)})
        return graph.model_copy(update={"graph": trimmed, "questions": questions})

    def report(self, report: RunReport, detail: RunDetail | None) -> RunReport:
        """The written report holds every answer and can't be cut per caller: withheld when any question is redacted,
        and for a non-owner with no run detail to read the redactions from (fail closed)."""
        if self.unredacted or (detail is not None and not self.redacted_ids(detail)):
            return report
        return report.model_copy(update={"report": None, "report_ref": None, "withheld": True})

    def artifact_withheld(self, question_ids: Iterable[str], detail: RunDetail | None,
                          proof: ArtifactProof | None = None) -> bool:
        if self.unredacted:
            return False
        if proof is not None and not proof.matches(detail):
            return True
        ids = set(question_ids)
        return not ids or not ids <= self._visible_fix_questions(detail)


def _shown_recommendation(rec: Recommendation, visible: set[str]) -> Recommendation:
    """A non-owner must be able to read every member, including on a partial run read."""
    ids = {q for q in (rec.expected_effect or {}).get("question_ids") or [] if isinstance(q, str)}
    if ids and ids <= visible:
        return rec
    verification = rec.verification
    if verification and verification.detail and verification.detail.direct:
        detail = verification.detail.model_copy(update={"direct": None})
        verification = verification.model_copy(update={"detail": detail})
    # A withheld fix's source questions' texts go with it; its question IDs stay in expected_effect.
    return rec.model_copy(update={"proposed_content": WITHHELD_ARTIFACT, "target_ref": WITHHELD_ARTIFACT,
                                  "evidence": {}, "open_asset_url": None, "source_questions": [],
                                  "expected_effect": {k: v for k, v in rec.expected_effect.items() if k != "check"},
                                  "verification": verification})


def _withheld_repeat(r: ObservationView) -> ObservationView:
    # An error keeps its code and retryable flag; its message is Genie One's own text, which can name the asset
    error = r.error.model_copy(update={"message": WITHHELD_ARTIFACT}) if r.error is not None else None
    return r.model_copy(update={
        "error": error,
        "final_answer": None, "deep_link": None, "citations": [], "query_items": [], "query_results": [], "path": [],
        "route": [], "inventory": [], "handoff": None, "missing": [], "trace_id": None,  # The trace is the answer
        "scores": [CheckScore.model_validate({**s.model_dump(), "evidence": None, "trace_id": None}) for s in r.scores]})
