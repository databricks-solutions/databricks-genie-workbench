"""Guarded staged-then-committed publication writer and committed-only reader (Task 2A, uc 1.84).

Write protocol:
1. Check `runs` for an existing committed `publication_id`:
   - Different `publication_id` -> raise `PublicationConflictError` (never overwrite!).
   - Same `publication_id` -> verify existing committed rows are intact and return idempotent commit fields.
2. Stage `question_evaluation_results` and `run_evaluation_results` via insert-only MERGE in bounded batches.
3. Read back staged rows for `(run_id, publication_id)` and run `verify_publication_integrity`.
   - Any mismatch raises `PublicationError` BEFORE `runs.publication_id` is written, leaving staged rows invisible.
4. Read back the pinned outputs and commit only against the original revision (null at first publish).

Read protocol (`read_committed_publication`):
- Committed `publication_id` present -> read & verify exact rows and integrity digest; return `source="published"`
  when intact, else `source="unavailable"` (never downgrade a committed run to legacy!).
- `publication_id` absent and `publication_required_version` set -> return `source="unavailable"`
  (`reason="publication_missing"`, never downgrade a marked run to legacy!).
- Both absent -> return `source="legacy"` (proven pre-publication run).
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from genie_one_eval.rules.publication_proofs import (
    report_digest,
    report_file,
    verification_proof,
)
from genie_one_eval.rules.published_results import (
    PUBLICATION_SCHEMA_VERSION,
    PublishedRun,
    report_heading,
    verify_publication_integrity,
)
from genie_one_eval.store.ddl import (
    PUBLICATION_RUN_COLUMNS,
    QUESTION_EVALUATION_RESULTS,
    RUN_EVALUATION_RESULTS,
    VERIFICATIONS,
    existing_columns,
    table_name,
)

PUBLICATION_WRITER_ENV = "G1E_PUBLICATION_WRITER_ENABLED"
_TRUTHY = frozenset({"1", "true", "yes", "on"})


class PublicationError(RuntimeError):
    """Raised when a candidate publication cannot be staged or verified whole."""


class PublicationConflictError(PublicationError):
    """Raised when a run already committed a different publication_id."""


class PublicationSchemaIncompatibleError(PublicationError):
    """Raised when required additive publication tables/columns are missing (fail-closed)."""


def publication_writer_enabled(config: Any = None) -> bool:
    """Reader-before-writer rollout gate (Task 2A / Task 8).

    Disabled (False) by default until explicitly enabled via RunConfig.publication_writer_enabled
    or environment variable G1E_PUBLICATION_WRITER_ENABLED=true.
    """
    if config is not None:
        try:
            explicit = config.publication_writer_enabled
        except AttributeError:
            explicit = None
        if explicit is not None:
            return explicit is True
    return os.environ.get(PUBLICATION_WRITER_ENV, "").strip().lower() in _TRUTHY


def check_publication_schema_compatibility(store: Any) -> None:
    """Verify additive publication tables and runs columns exist before marking/staging a run.

    Fails closed with PublicationSchemaIncompatibleError when schema migration has not landed.
    """
    try:
        executor = store.executor
        catalog = store.catalog
        schema = store.schema
    except AttributeError as exc:
        raise PublicationSchemaIncompatibleError("publication_schema_unavailable") from exc
    if executor is None or not catalog or not schema:
        raise PublicationSchemaIncompatibleError("publication_schema_unavailable")
    try:
        run_cols = existing_columns(executor, table_name(catalog, schema, "runs"))
    except Exception as exc:
        raise PublicationSchemaIncompatibleError(f"runs_schema_unreadable: {type(exc)}") from exc
    missing_run = sorted(c.name for c in PUBLICATION_RUN_COLUMNS if c.name not in run_cols)
    if missing_run:
        raise PublicationSchemaIncompatibleError(
            f"runs_missing_publication_columns: {', '.join(missing_run)}"
        )
    if any(run_cols[c.name] != c.type for c in PUBLICATION_RUN_COLUMNS):
        raise PublicationSchemaIncompatibleError("runs_publication_column_type_mismatch")
    for spec in (QUESTION_EVALUATION_RESULTS, RUN_EVALUATION_RESULTS, VERIFICATIONS):
        try:
            cols = existing_columns(executor, table_name(catalog, schema, spec.name))
        except Exception as exc:
            raise PublicationSchemaIncompatibleError(
                f"publication_table_missing:{spec.name}:{type(exc)}"
            ) from exc
        expected = {c.name.lower() for c in spec.columns}
        missing = sorted(expected - set(cols))
        if missing:
            raise PublicationSchemaIncompatibleError(
                f"publication_table_missing_columns:{spec.name}:{','.join(missing)}"
            )
        if any(cols[c.name] != c.type for c in spec.columns):
            raise PublicationSchemaIncompatibleError(f"publication_column_type_mismatch:{spec.name}")


@dataclass(frozen=True)
class CommittedPublication:
    source: Literal["published", "legacy", "unavailable"]
    publication_id: str | None
    policy_version: str | None
    reason: str | None
    question_rows: tuple[dict[str, Any], ...] = ()
    measure_rows: tuple[dict[str, Any], ...] = ()


def staged_revision(store, run_id: str, *, prior: Mapping | None = None) -> tuple[str, datetime] | None:
    """Recover the one interrupted batch's clock, never its decisions or an older revision."""
    previous = prior.get("publication_id") if prior is not None else None
    cutoff = None
    if previous is not None:
        # A publish-only retry of a completed run is never permission to supersede it.
        if prior.get("status") != "running" and not (
            prior.get("status") == "failed" and str(prior.get("error")).startswith("publish: ")
        ):
            return None
        questions = store.question_evaluation_results(run_id, publication_id=previous)
        measures = store.run_evaluation_results(run_id, publication_id=previous)
        ok, reason = verify_publication_integrity(prior, questions, measures, staged=True)
        if not ok:
            raise PublicationError(f"committed_publication_corrupt: {reason}")
        # Only a strictly newer batch can supersede the committed revision. The
        # immediate parent alone cannot identify all earlier immutable batches.
        clocks = {row["published_at"] for row in (*questions, *measures)}
        if len(clocks) != 1 or not isinstance(cutoff := clocks.pop(), datetime):
            raise PublicationError("invalid_committed_publication_clock")
    pins = set()
    for row in store.select(QUESTION_EVALUATION_RESULTS, run_id=run_id):
        revision, at = row["publication_id"], row["published_at"]
        if not revision or not isinstance(at, datetime):
            raise PublicationError("invalid_staged_publication")
        if revision == previous:
            continue
        if cutoff is not None:
            if (at.tzinfo is None) != (cutoff.tzinfo is None) or at == cutoff:
                raise PublicationError("ambiguous_staged_publication")
            if at < cutoff:
                continue
        pins.add((revision, at))
    if not pins:
        if previous is not None:
            raise PublicationError("superseding_publication_not_staged")
        return None
    if len(pins) != 1:
        raise PublicationError("ambiguous_staged_publication")
    return pins.pop()


def measure_revisions(store, run_id: str) -> set[str]:
    """The last table staged for each revision, including uncommitted batches."""
    return {row["publication_id"] for row in store.select(RUN_EVALUATION_RESULTS, run_id=run_id)}


def publication_pending(store, published: PublishedRun, *, expected_publication_id: str | None,
                        prior_batches: set[str]) -> bool:
    """Recheck the destination after staging, before touching any run-scoped output.

    A concurrent delivery may already have committed while the insert-only batches ran.
    A matching commit needs only verification; a different one must not be touched.
    This check is not a lock or a transaction across the volume and Delta.
    """
    batches = measure_revisions(store, published.run_id)
    current = store.get_run(published.run_id) or {}
    actual = current.get("publication_id")
    if actual == published.publication_id and current.get("status") in ("succeeded", "partial", "failed"):
        committed = read_committed_publication(store, published.run_id)
        if committed.source != "published" or committed.publication_id != actual:
            raise PublicationConflictError("publication_commit_unconfirmed")
        return False
    if (actual != expected_publication_id or current.get("phase") != "publish"
            or current.get("status") not in ("running", "failed")
            or type(current.get("publication_required_version")) is not int
            or current["publication_required_version"] != published.schema_version):
        raise PublicationConflictError("publication_target_changed")
    if batches != prior_batches | {published.publication_id}:
        raise PublicationConflictError("ambiguous_staged_publication")
    return True


def verify_outputs(store, run_id: str, header: Mapping, proofs: list[dict]) -> None:
    """Read back this revision's report and entire verdict set, including on a lost acknowledgement."""
    meta = json.loads(header["publication_meta_json"])
    revision = header["publication_id"] if "output_version" in meta else None
    # Historical V2 reports have no digest, but their heading still binds the
    # shared file to the run and decision. Never regenerate or pin it on replay.
    try:
        data = store.files.read_bytes(store.volume_path("raw", run_id, report_file(meta)))
        heading = report_heading(run_id, header["publication_id"]) + "\n"
        if (not isinstance(data, bytes) or not data.startswith(heading.encode())
                or (revision and report_digest(data) != meta["report_sha256"])):
            raise PublicationError("report_readback_mismatch")
    except (KeyError, OSError, ValueError) as exc:
        raise PublicationError("report_readback_failed") from exc
    if not revision and not proofs:
        return
    pins = {p["recommendation_id"]: p for p in proofs}
    where = {"publication_id": revision} if revision else {}
    rows = store.select(VERIFICATIONS, retest_run_id=run_id, **where)
    seen = set()
    for row in rows:
        if row.get("publication_id") != revision:
            if revision:
                raise PublicationError("verification_revision_mismatch")
            continue
        key = row["recommendation_id"]
        if key not in pins:
            if revision:
                raise PublicationError("unexpected_verification")
            continue  # Older headers predate revision keys; their proofs select the subset.
        pin = pins[key]
        try:
            actual = verification_proof(row, pin, pin["before_publication_id"])
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise PublicationError("verification_row_invalid") from exc
        if key in seen or actual != pin:
            raise PublicationError("verification_row_mismatch")
        seen.add(key)
    if seen != pins.keys():
        raise PublicationError("verification_row_missing")


def stage_and_verify_publication(
    store,
    published: PublishedRun,
    *,
    supersede_publication_id: str | None = None,
) -> dict[str, Any]:
    """Stage candidate publication rows insert-only and verify read-back integrity before commit.

    Returns the exact `runs` commit fields (`publication_required_version`, `publication_id`,
    `publication_meta_json`) ready to be written atomically with final run status.

    When `supersede_publication_id` is supplied (explicit re-grade of an already-published run),
    a different candidate `publication_id` is staged immutably alongside the prior committed
    version and records `supersedes_publication_id` in `publication_meta_json`; the prior
    committed version remains live until the atomic compare-and-swap commit succeeds.
    """
    existing = store.get_run(published.run_id)
    if existing is None:
        raise PublicationError(f"run_not_found: {published.run_id}")
    required = existing.get("publication_required_version")
    if (type(required) is not int or required != PUBLICATION_SCHEMA_VERSION
            or type(published.schema_version) is not int or published.schema_version != required):
        raise PublicationError("publication_marker_missing_or_unsupported")

    committed_id = existing.get("publication_id")
    if committed_id is None and existing.get("publication_meta_json") is not None:
        raise PublicationError("publication_marker_inconsistent")
    if committed_id is not None:
        if committed_id == published.publication_id:
            q_rows = store.question_evaluation_results(published.run_id, publication_id=committed_id)
            m_rows = store.run_evaluation_results(published.run_id, publication_id=committed_id)
            ok, reason = verify_publication_integrity(
                existing, q_rows, m_rows, staged=supersede_publication_id == committed_id,
            )
            if not ok:
                raise PublicationError(f"committed_publication_corrupt: {reason}")
            if (json.loads(existing["publication_meta_json"])["publication_status"]
                    != json.loads(published.meta_json)["publication_status"]):
                raise PublicationError("committed_publication_corrupt: publication_status_mismatch")
            return {
                "publication_required_version": PUBLICATION_SCHEMA_VERSION,
                "publication_id": committed_id,
                "publication_meta_json": existing["publication_meta_json"],
            }
        if supersede_publication_id is None or committed_id != supersede_publication_id:
            raise PublicationConflictError(
                f"publication_conflict: run {published.run_id} already committed {committed_id[:12]}"
            )

    # Stage both tables insert-only in bounded batches (MERGE_BATCH); safe under crash/retry.
    store.stage_question_results(list(published.question_rows))
    store.stage_run_measures(list(published.measure_rows))

    meta_json = published.meta_json
    if committed_id is not None and supersede_publication_id == committed_id:
        meta = json.loads(published.meta_json)
        meta["supersedes_publication_id"] = committed_id
        meta_json = json.dumps(meta, sort_keys=True)

    # Read back staged batch and verify exact counts, keys, and integrity digest before commit.
    q_rows = store.question_evaluation_results(published.run_id, publication_id=published.publication_id)
    m_rows = store.run_evaluation_results(published.run_id, publication_id=published.publication_id)
    candidate_run = {
        **existing,
        "run_id": published.run_id,
        "publication_id": published.publication_id,
        "publication_meta_json": meta_json,
    }
    ok, reason = verify_publication_integrity(candidate_run, q_rows, m_rows, staged=True)
    if not ok:
        raise PublicationError(f"staged_publication_invalid: {reason}")

    return {
        "publication_required_version": PUBLICATION_SCHEMA_VERSION,
        "publication_id": published.publication_id,
        "publication_meta_json": meta_json,
    }


def commit_publication(
    store,
    run_id: str,
    commit_fields: Mapping[str, Any],
    *,
    expected_publication_id: str | None = None,
    **extra_run_fields: Any,
) -> None:
    """Conditionally commit `publication_id` on `runs` and verify no concurrent conflict won."""
    expected_id = commit_fields.get("publication_id")
    if not expected_id:
        raise PublicationError("commit_publication requires publication_id")
    fields = commit_fields
    if expected_id == expected_publication_id:
        # A regrade of the same decision only closes the running phase. The ID
        # in the SET list activates the store's CAS; never write the header or cost.
        current = store.get_run(run_id) or {}
        if (current.get("phase") != "publish" or current.get("status") != "running"
                or extra_run_fields.keys() - {"status", "error"}
                or any(current.get(k) != v for k, v in commit_fields.items())):
            raise PublicationConflictError("publication_replay_conflict")
        fields = {"publication_id": expected_id}
    try:
        affected = store.update_run(
            run_id,
            expected_publication_id=expected_publication_id,
            **fields,
            **extra_run_fields,
        )
    except Exception:  # noqa: BLE001 - any connector failure leaves the outcome uncertain
        # The warehouse may have committed before its acknowledgement was lost.
        # Read back once; never replay the update or mark an uncertain commit failed.
        affected = None
    try:
        after = store.get_run(run_id)
    except Exception as exc:
        raise PublicationConflictError("publication_commit_unconfirmed") from exc
    if after is None:
        raise PublicationConflictError(f"run_not_found_after_commit: {run_id}")
    if after.get("status") == "cancelled":
        return
    required = after.get("publication_required_version")
    if type(required) is not int or required != PUBLICATION_SCHEMA_VERSION:
        raise PublicationConflictError("publication_commit_marker_unconfirmed")
    actual_id = after.get("publication_id")
    if actual_id != expected_id or after.get("publication_meta_json") != commit_fields.get("publication_meta_json"):
        raise PublicationConflictError(
            f"publication_conflict: run {run_id} committed {str(actual_id)[:12]} instead of {str(expected_id)[:12]}"
        )
    # A duplicate first delivery may have affected zero rows: the read-back
    # above must prove the *same* complete header, not just the decision ID.
    if ((affected == 0 and expected_publication_id is not None)
            or ("status" in extra_run_fields and after.get("status") != extra_run_fields["status"])):
        raise PublicationConflictError(
            f"publication_conflict: run {run_id} conditional commit did not finalize the run"
        )


def read_committed_publication(store, run_id: str) -> CommittedPublication:
    """Read a run's committed publication, failing closed on missing or broken publications."""
    run = store.get_run(run_id)
    if run is None:
        return CommittedPublication(
            source="unavailable",
            publication_id=None,
            policy_version=None,
            reason="run_not_found",
        )
    pub_id = run.get("publication_id")
    req_ver = run.get("publication_required_version")
    if pub_id is not None:
        q_rows = store.question_evaluation_results(run_id, publication_id=pub_id) if pub_id else []
        m_rows = store.run_evaluation_results(run_id, publication_id=pub_id) if pub_id else []
        ok, reason = verify_publication_integrity({**run, "publication_required_version": req_ver}, q_rows, m_rows)
        if not ok:
            return CommittedPublication(
                source="unavailable",
                publication_id=pub_id if isinstance(pub_id, str) and pub_id else None,
                policy_version=None,
                reason=reason or "publication_corrupt",
            )
        meta = json.loads(run["publication_meta_json"])
        return CommittedPublication(
            source="published",
            publication_id=pub_id,
            policy_version=meta.get("policy_version"),
            reason=None,
            question_rows=tuple(q_rows),
            measure_rows=tuple(m_rows),
        )
    if req_ver is not None or run.get("publication_meta_json") is not None:
        return CommittedPublication(
            source="unavailable",
            publication_id=None,
            policy_version=None,
            reason="publication_missing",
        )
    return CommittedPublication(
        source="legacy",
        publication_id=None,
        policy_version=None,
        reason=None,
    )
