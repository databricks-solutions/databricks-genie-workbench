""": each GraderPrompt version's SHA-256 is pinned (MLflow practices §7).

Changing a prompt's text without bumping its version fails here. Bump the version, add its
hash below, and say in the report that calibration reopens for that grader.
"""

import dataclasses

import pytest

from genie_one_eval.scorers.prompts import PROMPTS, GraderPrompt

PINNED = {
    ("context_sufficiency", 1): "2b89fe46953e283a3d547f92aefea3b7c4aeebac5248b762162cc9b0d735221e",
    ("groundedness", 1): "ab35901f1acfa544b48a213bc3e4646f8ade1c654058422b854515a50b632f7c",
    ("correctness", 1): "3142c121672f4022f6d1adbe2d2594ddb4075e058b3e6ed6bd7b4b4ad9b5feb2",
    # v2: the judges' texts, with make_judge's {{ inputs }} field; calibration reopens for all three.
    ("context_sufficiency", 2): "d5c64dda331b55ba6dfd100cb352710f9787212cde7a2b127dcb6d17875d0ffe",
    ("groundedness", 2): "9046f126ed77ef53a8e2ea23e3b0133bf405a225c470591150893e30e2a35d3d",
    ("correctness", 2): "090fccbce99b3dc17f40e25b788e7aaa23e313c29abd06e6fb0a6d2854aeee78",
    # v3 ( phase 2a): MLflow's built-in Correctness instructions re-templated, expected_response too.
    ("correctness", 3): "c293eebd20cd447143385542dd868c4b9575384ae598eda9f7d27b2485580dba",
    # v3 (JR-1 P1-6): the judges' texts with the untrusted-data frame before {{ inputs }}.
    ("context_sufficiency", 3): "c069b1bfd44159847439688b73576f921d82d6aa9973b55d03cf6765b8339d98",
    ("groundedness", 3): "224c331e301e85702c6ebdf1d509b129985329eb559ce5fbd117f0681cadace8",
    # v4 (JR-1 P1-6): correctness and reference_wrong, with the frame.
    ("correctness", 4): "ddff06ddd94efcd275a56172d438b979621873eb0b40d256633b1d130372239e",
    ("reference_wrong", 4): "3c6fcf49d6806c530cc520e2aa6c0f9f7fda25bbee9f06ee7f3a5e2819e531cc",
    # v4 (JR-2 fence): context_sufficiency with its own frame (<context>, <result_rows>); calibration reopens.
    ("context_sufficiency", 4): "8041404c7c84c13940f3dd612b46b05a1da051ca907199f95a26ecb1885a3773",
    # v5 (JR-2 fence): reference_wrong with its own frame (<answer>, <cited_sources>, <row_match>); calibration reopens.
    ("reference_wrong", 5): "c0f77650c4bab95ca4ce48b179623164bf53788375367dbcdbc858ac91a0c53b",
    # v6 (the human, 2026-12-22): the holistic Correctness judge, facts strictly and the expected response by
    # meaning, its expected response fenced. Version 5 is Task 7's candidate (experiments), never pinned.
    ("correctness", 6): "9cda764d841005c63b0cc411411ef2ce30828ddf8eb6f5a1b51d4ee93050cb96",
}


def drift(prompts=PROMPTS, pinned=PINNED) -> list[str]:
    out = []
    for p in prompts:
        key = (p.id, p.version)
        if key not in pinned:
            out.append(f"{p.ref}: no pinned hash; pin it")
        elif pinned[key] != p.sha256:
            out.append(f"{p.ref}: the text changed without a version bump")
    return out


def test_wi_m2_06_every_prompt_version_matches_its_pinned_hash():
    assert drift() == []
    assert len({p.ref for p in PROMPTS}) == len(PROMPTS)


@pytest.mark.parametrize("prompt", PROMPTS, ids=lambda p: p.ref)
def test_wi_m2_06_changing_a_prompts_text_without_a_version_bump_fails(prompt):
    edited = dataclasses.replace(prompt, text=prompt.text + " Be strict.")
    assert drift((edited,)) == [f"{prompt.ref}: the text changed without a version bump"]
    bumped = dataclasses.replace(edited, version=max(v for i, v in PINNED if i == prompt.id) + 1)
    assert drift((bumped,)) == [f"{bumped.ref}: no pinned hash; pin it"]


def test_wi_m2_06_the_hash_is_the_sha256_of_the_text():
    p = GraderPrompt("x", 1, "abc")
    assert p.sha256 == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" and p.ref == "x@1"
