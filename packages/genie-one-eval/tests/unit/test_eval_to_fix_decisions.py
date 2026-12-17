"""E9. Development diagnostics on the T1 replays, not a customer metric or a release decision."""

import json
from collections import Counter
from dataclasses import replace
from hashlib import sha256

import pytest
from genie_one_eval.scorers.prompts import REFERENCE_WRONG

from . import seeded_defects as sd
from ._eval_quality import ratio
from .test_eval_to_fix import (
    CASES,
    FIXTURE,
    SUITE,
    _actual,
    _proposal,
    _reading,
    replay,
)


def test_public_arms_cover_the_frozen_development_split_only():
    assert (SUITE["version"], SUITE["split"], SUITE["reviewers"]) == (1, "development", [])
    assert set(SUITE) == {
        "version",
        "split",
        "reviewers",
        "reference_cases",
        "cases",
        "authored_flight",
        "structural_edge_cases",
    }
    # The pure Python YAML reader needs quotes around a question in a flow mapping, and the
    # authored_flight / structural_edge_cases sections sit strictly after the frozen financial split.
    # Keep the original byte pin on the financial split after undoing *only* that syntax fix, and
    # independently pin every parsed value of the financial split to the original libyaml replay.
    quoted = b'"How much did we sell last quarter?"'
    marker = b"\n# Separate authored-flight and structural edge-case development fixtures.\n"
    source = FIXTURE.read_bytes()
    assert source.count(marker) == 1
    financial_bytes = source.split(marker, 1)[0] + b"\n"
    assert financial_bytes.count(quoted) == 1
    original = financial_bytes.replace(quoted, quoted[1:-1])
    assert sha256(original).hexdigest() == "0819d971f12888bbfe76c68bdea97e5591e12df686193d0c2eea6dcc92fd056f"
    financial_suite = {k: SUITE[k] for k in ("version", "split", "reviewers", "reference_cases", "cases")}
    assert sha256(json.dumps(financial_suite, sort_keys=True).encode()).hexdigest() == (
        "4e41cc41f30b83dab1df05e98fbb9b8ab9ed143421f2e63329630edad8f36b42")
    members = sorted((kind, row["id"], SUITE["split"])
                     for kind in ("cases", "reference_cases") for row in SUITE[kind])
    assert len(members) == len({name for _, name, _ in members}) == 27
    assert sha256(json.dumps(members).encode()).hexdigest() == (
        "31c5b36108487fa36b2fa09f08ccdbfad8fb4d1bbc2bdade7bb221d693cb2613")


def _measure(case, run):
    """One independently actionable *slot* per public example; people have not certified these labels."""
    _, _, checks = _reading(run)
    flags = {k for k in ("rows_match", "citation_match") if checks[k].outcome == "fail"}
    label = case["expect"]
    causes = [d.category for d in run.diagnoses]
    observed, expected = _actual(run), _proposal(case)
    members_match = all(p.expected_effect.question_ids == p.evidence.question_ids for p in run.proposals)
    exact = bool(expected) and observed == expected and members_match
    return Counter(
        cases=1, issues=int(bool(label["business_cause"])),
        detections=len(flags), correctly_detected=int(label["failed_check"] in flags),
        causes=len(causes), correct_cause=int(bool(causes) and causes == [label["supported_cause"]]),
        secondary=sum(len(d.secondary) for d in run.diagnoses),
        reference_calls=sum(ref == REFERENCE_WRONG.ref for ref, _ in run.packets),
        reference_unavailable=int("rows_match" in flags and checks["reference_wrong"].outcome == "not_evaluable"),
        errors=len(run.errors), refusals=len(run.refusals),
        proposals=len({p.recommendation_id for p in run.proposals}), correct_proposals=int(exact),
        actionable=int(bool(expected)), useful=int(exact and not run.errors and not run.refusals),
        justified_abstentions=int(not expected and not observed and not run.errors and not run.refusals),
        # The current expected effect carries IDs, not a prediction, direct test or measurement window.
        unmeasured_predictions=sum(set(p.expected_effect.model_dump()) == {"schema_version", "question_ids"}
                                   for p in run.proposals),
    )


@pytest.mark.parametrize("mutation", ["owner", "target", "wrong_member", "lost_member", "duplicate", "suppressed"])
def test_the_right_lever_alone_is_not_success(mutation):
    case = CASES["refunds_omitted_in_agent"]
    run = replay(case["given"], case["simulate"])
    proposal, = run.proposals
    wrong = {
        "owner": (proposal.model_copy(update={"owner_role": "curator"}),),
        "target": (proposal.model_copy(update={"target_ref": "agent:other"}),),
        "wrong_member": (proposal.model_copy(update={
            "evidence": proposal.evidence.model_copy(update={"question_ids": ["other"]})}),),
        "lost_member": (proposal.model_copy(update={
            "expected_effect": proposal.expected_effect.model_copy(update={"question_ids": []})}),),
        "duplicate": (proposal, proposal),
        "suppressed": (),
    }[mutation]
    counts = _measure(case, replace(run, proposals=wrong))
    assert counts["useful"] == 0 and counts["actionable"] == 1
    assert counts["proposals"] == int(bool(wrong))
    assert counts["correct_cause"] == 1


def test_per_family_counts_and_cost_of_suppressing_every_judge():
    observed = {k: replay(c["given"], c.get("simulate")) for k, c in CASES.items()}
    without = {k: sd.run_case(r.case, faulted=True, answer="wrong", judge_enabled=False) for k, r in observed.items()}
    # Family · cases, business issues, detected, actionable, valid opinions, invalid/absent replies.
    expected = {
        "sources": (4, 3, 3, 0, 0, 0),
        "sales": (5, 4, 3, 1, 3, 0),
        "dispute": (7, 7, 7, 1, 5, 2),
        "subscriptions": (2, 1, 1, 0, 1, 0),
        "delivery": (2, 1, 1, 0, 1, 0),
    }
    assert {case["family"] for case in CASES.values()} == expected.keys()
    for family, (n, issues, detected, actions, valid, errors) in expected.items():
        keys = [k for k, case in CASES.items() if case["family"] == family]
        for arm in (observed, without):
            current = arm is observed
            counts = sum((_measure(CASES[k], arm[k]) for k in keys), Counter())
            assert counts["cases"] == len(keys) == n and counts["issues"] == issues
            assert counts["detections"] == counts["correctly_detected"] == detected
            assert counts["actionable"] == actions
            assert counts["causes"] == counts["correct_cause"] == counts["useful"] == (actions if current else 0)
            assert counts["secondary"] == counts["errors"] == counts["refusals"] == 0
            assert counts["proposals"] == counts["correct_proposals"] == counts["useful"]
            assert counts["justified_abstentions"] == n - actions
            assert counts["reference_calls"] == (valid + errors if current else 0)
            assert counts["reference_unavailable"] == (errors if current else errors + valid)
            assert counts["unmeasured_predictions"] == counts["proposals"]
            # A missing denominator is never a perfect score. Keeping both planned positives matters.
            assert ratio(counts["correct_proposals"], counts["proposals"]) == (1 if current and actions else None)
            assert ratio(counts["useful"], counts["actionable"]) == (int(current) if actions else None)
            print(f"{family} {'simulated' if current else 'no judge'}: {dict(sorted(counts.items()))}")
