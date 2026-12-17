"""Each diagnosis rule a seed relies on, broken once, must turn a named wi_m3g_23 test
red on an assertion. Run by path, from the worktree (see plantkit):

    env -u G1E_JOB_ID uv run --frozen --extra dev python packages/genie-one-eval/tests/unit/plants_wi_m3g_23.py --scratch <new dir>

The seed tests replay the catalog's answers (seeded_defects.py); a plant that breaks a rule makes the replayed
seed's diagnosis, owner, asset or lever differ from the catalog, and the test's assertion says which."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

T = "tests/unit/test_wi_m3g_23_seeded_defects.py::"
RULES = "src/genie_one_eval/attribution/rules.py"
REVIEW = "src/genie_one_eval/rules/review.py"
EXISTS = "src/genie_one_eval/scorers/exists.py"
LEVERS = "src/genie_one_eval/recommend/levers/__init__.py"


def seed(test: str, case: str) -> str:
    return f"{T}{test}[{case}]"


T2 = "test_wi_m3g_23_2_seeded_answers_get_the_catalog_diagnosis_and_lever"
T3 = T + "test_wi_m3g_23_3_the_clean_fixture_gets_no_seeded_category"

PLANTS = [
    Plant("the hidden-from-identity finding is no longer read (rule: hidden_from_identity)", RULES,
          'if x.get("outcome") == "hidden_from_identity"]',
          'if x.get("outcome") == "hidden_from_identityX"]',
          seed(T2, "hidden_from_identity")),
    Plant("hidden from identity owned by a curator, not the platform admin (OWNER)", RULES,
          '"hidden_from_identity": "platform_admin",',
          '"hidden_from_identity": "curator",',
          seed(T2, "hidden_from_identity")),
    Plant("the missing-source finding is no longer read (rule: missing_context)", RULES,
          'if x.get("outcome") == "missing_context"]',
          'if x.get("outcome") == "missing_contextX"]',
          seed(T2, "missing_context")),
    Plant("the stale citation is no longer read (rule: freshness stale)", RULES,
          'stale = [e for e in (s.evidence.get("stale") or [])',
          'stale = [e for e in (s.evidence.get("staleX") or [])',
          seed(T2, "stale_context")),
    Plant("stale ranked after conflicting definitions in step 2 (STEP_2_ORDER)", RULES,
          '"uncertified_source", "stale_context",',
          '"uncertified_source", "conflicting_definitions", "stale_context",',
          seed(T2, "stale_context")),
    Plant("conflicting definitions owned by a source owner, not a curator (OWNER)", RULES,
          '"conflicting_definitions": "curator",',
          '"conflicting_definitions": "source_owner",',
          seed(T2, "conflicting_definitions")),
    Plant("a cited source the expected one doesn't match is read as no conflict (rule: expected_source_not_cited)",
          RULES,
          '    if exists is None or exists.outcome != "pass" or f.obs is None or f.off_route:',
          '    if exists is None or exists.outcome == "pass" or f.obs is None or f.off_route:',
          seed(T2, "conflicting_definitions")),
    Plant("a vague context whose citation passed is read as no finding (rule: context_sufficiency fail)", RULES,
          '    if cited is None or cited.outcome != "pass":',
          '    if cited is None or cited.outcome == "pass":',
          seed(T2, "vague_context")),
    Plant("the vague context's lever is a page, not a comment (levers: context)", LEVERS,
          "        return comment.build(d, ctx) or page.build(members, ctx)",
          "        return page.build(members, ctx)",
          seed(T2, "vague_context")),
    Plant("the stale context's lever is a page, not a comment (levers: context)", LEVERS,
          "        return comment.build(d, ctx) or page.build(members, ctx)",
          "        return page.build(members, ctx)",
          seed(T2, "stale_context")),
    Plant("rows that differ are placed by no rule (rule: rows_match rows_differ)", REVIEW,
          'ROWS_FAIL_REASONS = ("column_count", "row_count", "rows_differ")',
          'ROWS_FAIL_REASONS = ("column_count", "row_count")',
          seed(T2, "wrong_query_in_agent")),
    Plant("rows that differ are placed by no rule, for the benchmark fix (rule: rows_match rows_differ)", REVIEW,
          'ROWS_FAIL_REASONS = ("column_count", "row_count", "rows_differ")',
          'ROWS_FAIL_REASONS = ("column_count", "row_count")',
          seed(T2, "benchmark_fix")),
    Plant("the reference_wrong pick read as the wrong query, not the benchmark fix (rule: reference_wrong)", RULES,
          'and pick.evidence.get("pick") == "reference_wrong"):',
          'and pick.evidence.get("pick") == "reference_right"):',
          seed(T2, "benchmark_fix")),
    Plant("the agent a wrong query ran in is not read (rule: wrong_query_in_agent asset)", RULES,
          'if {c.ref for c in obs.citations if c.kind == "agent"} != {handoff.agent_id}:',
          'if {c.ref for c in obs.citations if c.kind == "agentX"} != {handoff.agent_id}:',
          seed(T2, "wrong_query_in_agent")),
    Plant("the expected value an answer misses is not read (rule: facts_match expected_value_missing)", RULES,
          'values = s.evidence.get("missing_values") or []',
          'values = s.evidence.get("missing_valuesX") or []',
          seed(T2, "unsupported_claim_text")),
    Plant("a visible table read as hidden on the clean run (rule: source_exists visibility)", EXISTS,
          "    if lacking is None:\n        return None",
          "    if lacking is None and False:\n        return None",
          T3),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
