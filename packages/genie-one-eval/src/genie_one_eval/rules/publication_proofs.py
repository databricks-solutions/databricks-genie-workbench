"""UC 1.86: immutable references to replaceable proposals and verification rows.

The application pin is the existing semantic hash. The additional storage pin
uses only SHA-256 of strings so SQL can check it without parsing artifact JSON.
No hash or historical eligibility decision grants access.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.contracts.run import KIND_GROUP, AskingGroup
from genie_one_eval.rules.proposal import proposal_hash

CONTENT_FIELDS = (
    "run_id", "recommendation_id", "lever", "action", "target_ref", "owner_role", "owner_ref",
    "proposed_content", "confidence", "reach", "verification_status", "evidence_json",
    "expected_effect_json", "prerequisites_json",
)
_RESULT_FIELDS = ("recommendation_id", "before_run_id", "retest_run_id", "result",
                  "improved", "regressed", "changed", "p_value")
_DIGEST = re.compile("[0-9a-f]{64}")


def report_file(meta: Mapping) -> str:
    """Resolve the content-addressed output, never treating a broken pin as historical."""
    if "output_version" not in meta and "report_sha256" not in meta:
        return "report.md"
    digest = meta.get("report_sha256")
    if (meta.get("schema_version") != 2 or type(meta.get("output_version")) is not int
            or meta["output_version"] != 1 or not isinstance(digest, str) or not _DIGEST.fullmatch(digest)):
        raise ValueError("invalid_publication_outputs")
    return f"report-{digest}.md"


def report_digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def selected_verification(row: Mapping, run: Mapping) -> bool:
    """Filter physical attempts by the retest header before counting or ordering them."""
    revision = row.get("publication_id")
    if not any(run.get(k) is not None for k in ("publication_id", "publication_required_version", "publication_meta_json")):
        return revision is None
    try:
        meta = json.loads(run["publication_meta_json"], object_pairs_hook=unique_fields)
        if not isinstance(meta, dict) or not _DIGEST.fullmatch(run["publication_id"]):
            return False
        report_file(meta)
        return revision == (run["publication_id"] if "output_version" in meta else None)
    except (KeyError, TypeError, ValueError):
        return False


def _hash(text: str) -> str:
    if not isinstance(text, str) or not text:
        raise ValueError("publication_proof_missing_field")
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def unique_fields(items: list[tuple]) -> dict:
    """Never let JSON consumers disagree over first-key vs last-key wins."""
    obj = dict(items)
    if len(obj) != len(items):
        raise ValueError("publication_duplicate_field")
    return obj


def proposal_proof(row: dict) -> dict:
    """Pin the actual bytes of all variable fields, including merged membership and reach."""
    if row.get("rank_score") is not None or row.get("theme_id") is not None:
        raise ValueError("proposal_fields_unsupported")
    for field in ("evidence_json", "expected_effect_json", "prerequisites_json"):
        json.loads(row[field], object_pairs_hook=unique_fields)
    content = _hash(":".join(_hash(row[k]) for k in CONTENT_FIELDS))
    return {"recommendation_id": row["recommendation_id"], "proposal_hash": proposal_hash(row),
            "content_hash": content, "confidence": row["confidence"]}


def validate_members(rec: Recommendation) -> set[str]:
    ids = rec.expected_effect.question_ids
    if (not ids or not all(q.strip() for q in ids) or len(set(ids)) != len(ids)
            or sorted(ids) != sorted(rec.evidence.question_ids)):
        raise ValueError("proposal_members_invalid")
    return set(ids)


def recorded_confidence(evidence: Mapping) -> str | None:
    """The existing fix-confidence measure counts a miss once if any proposal was Likely."""
    proofs = evidence.get("proposal_proofs")
    if not proofs:
        return None
    return "Likely" if any(p["confidence"] == "Likely" for p in proofs) else "Possible"


def asker_hash(principal: str, name: str) -> str:
    """UC 1.88: prove the recorded base group without copying principal text into results."""
    return _hash(f"{_hash(principal)}:{_hash(name)}")


def recorded_asker_hash(run: Mapping) -> str | None:
    if run.get("eval_identity") != KIND_GROUP:
        return None
    # List readers project these two fields; the writer reads the whole configuration.
    config = run.get("config_json")
    if isinstance(config, str):
        config = json.loads(config, object_pairs_hook=unique_fields)
    fields = run if config is None else config
    if not isinstance(fields, Mapping) or not fields.get("eval_principal") or not fields.get("eval_principal_name"):
        return None
    return asker_hash(fields["eval_principal"], fields["eval_principal_name"])


def validate_question_proofs(row: Mapping, version: int, *, group_hash: str | None = None) -> None:
    evidence = json.loads(row["evidence_refs_json"], object_pairs_hook=unique_fields)
    if (not isinstance(evidence, dict) or type(evidence.get("schema_version")) is not int
            or evidence["schema_version"] != version):
        raise ValueError("publication_evidence_version")
    if "asker_hash" in evidence and (
        version != 2 or row["asker_ref"] != "base" or group_hash is None or evidence["asker_hash"] != group_hash
    ):
        raise ValueError("publication_asker_mismatch")
    if version == 1:
        if "proposal_proofs" in evidence:
            raise ValueError("proposal_version_mismatch")
        return
    proofs = evidence["proposal_proofs"]
    if not isinstance(proofs, list):
        raise TypeError("proposal_proofs_invalid")
    for proof in proofs:
        if (not isinstance(proof, dict)
                or set(proof) != {"recommendation_id", "proposal_hash", "content_hash", "confidence", "eligible"}
                or not all(_DIGEST.fullmatch(proof[k]) for k in ("recommendation_id", "proposal_hash", "content_hash"))
                or proof["confidence"] not in ("Likely", "Possible") or type(proof["eligible"]) is not bool):
            raise ValueError("proposal_proof_invalid")
    ids = [proof["recommendation_id"] for proof in proofs]
    if ids != sorted(set(ids)) or ids != json.loads(row["proposal_ids_json"]):
        raise ValueError("proposal_members_invalid")


def matching_proposals(questions: Sequence[Mapping], records: Sequence[dict]) -> list[dict] | None:
    """After verifying the publication, require the entire recorded set or withhold it.

    V1 proves only empty membership. An absent/replaced member is not a zero.
    Later recommendations outside the publication cannot enter the result.
    """
    if not questions:
        return None
    by_id: dict[str, list[tuple[Mapping, dict]]] = {}
    try:
        for row in questions:
            evidence = json.loads(row["evidence_refs_json"])
            if evidence["schema_version"] != 2 and json.loads(row["proposal_ids_json"]):
                return None
            for pin in evidence.get("proposal_proofs", []):
                by_id.setdefault(pin["recommendation_id"], []).append((row, pin))
        result = []
        for raw in records:
            members = by_id.get(raw["recommendation_id"])
            if not members:
                continue
            rec = Recommendation.from_row(raw)
            ids = validate_members(rec)
            if len(members) != len(ids) or {q["question_id"] for q, _ in members} != ids:
                return None
            pin = dict(proposal_proof(raw), eligible=True)
            for q, expected in members:
                if (q["run_id"] != rec.run_id or pin != expected
                        or (q["asker_ref"] == "base") == (rec.lever == "access_removal")):
                    return None
            result.append(raw)
        if len(result) != len(by_id) or len({r["recommendation_id"] for r in result}) != len(result):
            return None
        return result
    except (KeyError, TypeError, ValueError):
        return None


def base_group(config: Mapping) -> AskingGroup:
    """Require one unambiguous non-persona group matching both recorded principal fields."""
    try:
        groups = [AskingGroup(**entry) for entry in config["asking_groups"]]
        group, = [g for g in groups if g.source != "persona"]
    except (KeyError, TypeError, ValueError):
        raise ValueError("unproven run binding") from None
    if (config.get("eval_principal") != group.group_id or config.get("eval_principal_name") != group.group_name
            or len({g.group_id for g in groups}) != len(groups) or len({g.group_name for g in groups}) != len(groups)):
        raise ValueError("unproven run binding")
    return group


def published_flags(publication) -> dict[str, tuple[str | None, bool]]:
    """Use the sealed level membership, never the latest question text or expectations."""
    weak = {qid for m in publication.measure_rows
            if m["cohort"] == "level:inferred" and m["asker_ref"] == "base" and m["measure_id"] == "answer_accuracy"
            for qid in json.loads(m["member_question_ids_json"])}
    return {q["question_id"]: ("inferred" if q["question_id"] in weak else None, q["held_out"])
            for q in publication.question_rows
            if q["asker_ref"] == "base" and q["inclusion_reason"] in ("included", "excluded_holdout")}


def comparison_observation(row: Mapping) -> Observation:
    """Validate the limited origin and trace fields available on an authorized comparison read."""
    return Observation.model_validate({
        **row["observation"], "asked_at": row["asked_at"], "polls": row["polls"],
        "trace_id": row["trace_id"], "trace_status": row["trace_status"],
    })


def verification_members(questions: Sequence[Mapping], run: Mapping, observations: Sequence[Observation]) -> set[str]:
    """Admit only complete, undisputed pairs. A group attempt must match its sealed trace and actual asker."""
    repeats = run["repeats"]
    if type(repeats) is not int or repeats < 1:
        return set()
    bound: dict[tuple[str, int], str] = {}
    group_run = run["eval_identity"] == KIND_GROUP
    group_hash = None
    if group_run:
        try:
            group = base_group(json.loads(run["config_json"], object_pairs_hook=unique_fields))
        except (KeyError, TypeError, ValueError):
            return set()
        group_hash = asker_hash(group.group_id, group.group_name)
        traces = Counter(o.trace_id for o in observations)
        base = [o for o in observations if o.persona in (None, "base", "default") and o.turn is None]
        keys = Counter((o.question_id, o.repeat) for o in base)
        for o in base:
            key = (o.question_id, o.repeat)
            if (keys[key] == 1 and o.run_id == run["run_id"] and o.status == "completed" and not o.error
                    and o.identity == group.group_id and o.run_as == group.group_name and o.trace_status == "ok"
                    and o.trace_id and o.trace_id.strip() and traces[o.trace_id] == 1):
                bound[key] = o.trace_id
    members = set()
    for q in questions:
        if (q["asker_ref"] != "base" or q["inclusion_reason"] != "included"
                or q["answer_outcome"] not in ("pass", "fail") or q["blocked"] or q["incomplete"]
                or q["coverage"] != "complete" or q["held_out"] or q["no_proposal_reason"] == "disputed_reference"
                or any(r["code"] in ("review_expectation", "clarify_question") for r in json.loads(q["findings_json"]))):
            continue
        evidence = json.loads(q["evidence_refs_json"])
        if evidence.get("asker_hash") != group_hash:
            continue
        attempts = evidence["attempts"]
        if len(attempts) != repeats or not all(
                a["repeat"] == i and not a["turn"] and a["status"] == "completed" and not a["error_code"]
                for i, a in enumerate(attempts, 1)):
            continue
        qid = q["question_id"]
        if group_run and (any(not a["trace_id"] or a["trace_status"] != "ok"
                              or bound.get((qid, a["repeat"])) != a["trace_id"] for a in attempts)
                          or any(c["repeat"] and c["trace_id"] is not None
                                 and bound.get((qid, c["repeat"])) != c["trace_id"] for c in evidence["checks"])):
            continue
        members.add(qid)
    return members


def _timestamp(value: datetime | str) -> datetime:
    ts = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(ts, datetime):
        raise TypeError("verification_timestamp_invalid")
    return ts.astimezone(UTC) if ts.tzinfo else ts.replace(tzinfo=UTC)


def verification_proof(row: Mapping, application: Mapping, before_publication_id: str) -> dict:
    """The retest revision is the enclosing content address, filled in only after sealing."""
    if any(application[k] != row[k] for k in ("recommendation_id", "before_run_id")):
        raise ValueError("verification_application_mismatch")
    return {
        **{k: row[k] for k in _RESULT_FIELDS},
        "before_publication_id": before_publication_id,
        "proposal_hash": application["proposal_hash"],
        "applied_at": _timestamp(application["applied_at"]).isoformat(),
        "verified_at": _timestamp(row["verified_at"]).isoformat(),
        "breaks_hash": _hash(row["must_never_break_breaks"]),
        "detail_hash": _hash(row["detail_json"]),
    }


def verification_payload(proofs: list[dict], run_id: str, publication_id: str | None = None) -> list[dict]:
    """Validate the full list; only the exact parent reference is omitted from its own digest."""
    if not isinstance(proofs, list):
        raise TypeError("verification_proofs_invalid")
    payload = []
    previous = ""
    fields = {*_RESULT_FIELDS, "before_publication_id", "applied_at", "verified_at", "proposal_hash",
              "breaks_hash", "detail_hash"}
    for proof in proofs:
        if not isinstance(proof, dict):
            raise TypeError("verification_proof_invalid")
        pin = dict(proof)
        if publication_id is not None and pin.pop("retest_publication_id") != publication_id:
            raise ValueError("verification_parent_mismatch")
        # The SQL reader decodes JSON probabilities as DOUBLE. Canonicalize
        # integral JSON numbers too, without accepting booleans or strings.
        if type(pin.get("p_value")) is int and pin["p_value"] in (0, 1):
            pin["p_value"] = float(pin["p_value"])
        if (pin.keys() != fields or pin["retest_run_id"] != run_id
                or not isinstance(pin["before_run_id"], str) or not pin["before_run_id"].strip()
                or pin["before_run_id"] == run_id or pin["recommendation_id"] <= previous
                or not all(_DIGEST.fullmatch(pin[k]) for k in (
                    "recommendation_id", "before_publication_id", "proposal_hash", "breaks_hash", "detail_hash"))
                or pin["result"] not in ("verified", "no_effect", "regressed", "not_enough_evidence")
                or any(type(pin[k]) is not int or pin[k] < 0 for k in ("improved", "regressed", "changed"))
                or pin["changed"] != pin["improved"] + pin["regressed"]
                or (pin["p_value"] is not None
                    and (type(pin["p_value"]) is not float or not 0 <= pin["p_value"] <= 1))
                or _timestamp(pin["verified_at"]) <= _timestamp(pin["applied_at"])):
            raise ValueError("verification_proof_invalid")
        previous = pin["recommendation_id"]
        payload.append(pin)
    return payload


def matches_verification(row: Mapping, application: Mapping, before: Mapping, after: Mapping) -> bool:
    """Call only with integrity-checked commits. Never substitute a newer before or after revision."""
    try:
        if (not selected_verification(row, after)
                or before["publication_required_version"] != 2 or after["publication_required_version"] != 2
                or before["status"] not in ("succeeded", "partial") or after["status"] not in ("succeeded", "partial")
                or before["run_id"] != row["before_run_id"] or after["run_id"] != row["retest_run_id"]
                or before["repeats"] != after["repeats"] or before["eval_identity"] != after["eval_identity"]
                or recorded_asker_hash(before) != recorded_asker_hash(after)
                or not before["question_set_version"] or before["question_set_version"] != after["question_set_version"]
                or not _timestamp(application["applied_at"]) < _timestamp(after["started_at"]) <= _timestamp(row["verified_at"])):
            return False
        pin = verification_proof(row, application, before["publication_id"])
        verification_payload([pin], after["run_id"])
        pin["retest_publication_id"] = after["publication_id"]
        return pin in json.loads(after["publication_meta_json"])["verification_proofs"]
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
