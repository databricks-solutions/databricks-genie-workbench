"""The run-start exclusion shared by the benchmark scorecard and recommendation selection."""

import json


def excluded_questions(run: dict) -> tuple[set[str], set[str]]:
    """Question IDs and asset references recorded by prepare (uc 1.29). Never guess a damaged record is clean."""
    record = json.loads(run.get("config_json") or "{}").get("contaminated")
    if record is None:  # historical runs and curated sets
        return set(), set()
    fields = {"question_id", "asset_ref"}
    if not isinstance(record, list) or not all(
        isinstance(entry, dict) and entry.keys() == fields
        and all(isinstance(value, str) and value for value in entry.values())
        for entry in record
    ):
        raise ValueError("runs.config_json.contaminated is off its contract")
    return {entry["question_id"] for entry in record}, {entry["asset_ref"] for entry in record}
