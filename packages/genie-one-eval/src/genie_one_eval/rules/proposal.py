"""Internal application and verification pins, shared by the app and the job (uc 1.83)."""

import hashlib
import json
from datetime import UTC, datetime

from genie_one_eval.contracts.recommendation import Prediction


def _fingerprint(payload: list) -> str:
    data = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode()).hexdigest()


def proposal_hash(row: dict) -> str:
    """The stable row key deliberately survives a regrade. An application must not."""
    effect = json.loads(row["expected_effect_json"])
    if "prediction" in effect:
        # Canonicalize attempt order the same way on the app and job sides.
        effect["prediction"] = Prediction.model_validate(effect["prediction"]).model_dump(mode="json")
    return _fingerprint([
        "proposal:1", row["run_id"], row["recommendation_id"], row["lever"], row["action"],
        row["target_ref"], row["owner_role"], row["owner_ref"], row["proposed_content"],
        row["confidence"], json.loads(row["evidence_json"]), effect, json.loads(row["prerequisites_json"]),
    ])


def pair_hash(proposal: str, applied_at: datetime, before: str, retest: str, direct: dict) -> str:
    """Bind even equal-sized comparisons to their own immutable observation and pair."""
    if applied_at.tzinfo is None:
        raise ValueError("application time must be timezone-aware")
    return _fingerprint(["pair:1", proposal, applied_at.astimezone(UTC).isoformat(), before, retest, direct])
