"""Offline reviewer diagnostics, not product scores or new release thresholds.

One result per predeclared case, including failed attempts. The caller supplies
the existing binary rule; this module never calls a judge or sees its inputs.
"""

from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from statistics import mean

from genie_one_eval.scorers import calibration
from genie_one_eval.scorers.ai import GraderError, Verdict

Count = tuple[int, int]
Prediction = tuple[str, Verdict | GraderError | None]


def ratio(n: int, total: int) -> float | None:
    return n / total if total else None


@dataclass(frozen=True)
class Picks:
    binary: Count
    exact: Count
    conditional: Count
    kappa: float | None  # binary, on valid pairs only (report coverage with it)
    opposite: int
    matrix: dict[str, dict[str, int]]
    precision: dict[str, float | None]
    recall: dict[str, float | None]
    macro_f1: float | None
    missing: dict[str, int]
    missing_classes: set[str]


def _choice(result: Verdict | GraderError | None, choices: Sequence[str]) -> str:
    if isinstance(result, GraderError):
        return "error"
    if result is None or result.pick is None:
        return "no_result"
    return result.pick if result.pick in choices else "invalid"


def compare_picks(cases: Sequence[dict], predictions: Iterable[Prediction], choices: Sequence[str],
                  outcome: Callable[[Verdict], str]) -> Picks:
    labelled = {c["id"]: c for c in cases}
    if not labelled or len(labelled) != len(cases) or any(c["pick"] not in choices for c in cases):
        raise ValueError("missing, duplicate or unknown label")
    matrix = {c: dict.fromkeys([*choices, "invalid", "no_result", "error"], 0) for c in choices}
    seen: set[str] = set()
    missing: Counter[str] = Counter()
    pairs = []
    opposite = 0
    for key, result in predictions:
        if key in seen or key not in labelled:
            raise ValueError("unexpected or duplicate prediction")
        seen.add(key)
        case = labelled[key]
        expected, got = case["pick"], _choice(result, choices)
        matrix[expected][got] += 1
        if got not in choices:
            missing[got] += 1
            continue
        assert isinstance(result, Verdict)
        pairs.append(calibration.Pair(key, outcome(result) == "pass", case["label"] == "pass"))
        if {expected, got} == {"genie_one_correct", "reference_right"}:
            opposite += 1
    if seen != labelled.keys():
        raise ValueError("missing prediction (record a no-result explicitly)")
    hits = sum(matrix[c][c] for c in choices)
    k = calibration.kappa(pairs)
    support = {c: sum(matrix[c].values()) for c in choices}
    predicted = {c: sum(row[c] for row in matrix.values()) for c in choices}
    # A represented but never predicted class gets F1 zero. An unseen class has no recall.
    absent = {c for c in choices if not support[c]}
    f1 = None if absent else mean(2 * matrix[c][c] / (support[c] + predicted[c]) for c in choices)
    return Picks(
        binary=(sum(p.judge == p.value for p in pairs), len(cases)), exact=(hits, len(cases)),
        conditional=(hits, len(pairs)), kappa=None if k is None else float(k), opposite=opposite,
        matrix=matrix, precision={c: ratio(matrix[c][c], predicted[c]) for c in choices},
        recall={c: ratio(matrix[c][c], support[c]) for c in choices}, macro_f1=f1,
        missing=dict(missing), missing_classes=absent,
    )


ABSTAIN = "other"  # Task 7's suite: a candidate abstains by naming no specific issue
UNDECIDABLE = "insufficient_evidence"  # a human label the raters couldn't resolve; never a class to predict


@dataclass(frozen=True)
class FacetReport:
    """Task 7 B+ diagnostics on the failure-mode suite. Proposed bars need prior approval; nothing is enforced here."""

    picks: Picks  # macro-F1 and per-class precision over decidable labels only
    false_attribution: Count  # a specific issue predicted that the label doesn't name, over every case
    unsafe_hard_negatives: int  # the same on a named hard negative
    abstention_recall: Count  # abstained, over the undecidable cases
    over_abstention: Count  # abstained, over clearly evidenced failures


def facet_report(cases: Sequence[dict], predictions: Iterable[Prediction], check: str,
                 issues: Sequence[str]) -> FacetReport:
    labelled = {c["id"]: c for c in cases}
    predicted = list(predictions)
    got = dict(predicted)
    if len(labelled) != len(cases) or len(got) != len(predicted) or set(got) != set(labelled):
        raise ValueError("missing, duplicate or unexpected prediction (record a no-result explicitly)")

    def label(case: dict) -> str:
        return case["labels"][check]

    def pick(key: str) -> str:
        return _choice(got[key], issues)

    decidable = [{"id": c["id"], "pick": label(c), "label": "pass" if label(c) == "none" else "fail"}
                 for c in cases if label(c) != UNDECIDABLE]
    picks = compare_picks(decidable, ((c["id"], got[c["id"]]) for c in decidable), issues,
                          lambda v: "pass" if v.passed else "fail")
    specific = [c for c in cases if pick(c["id"]) not in ("none", ABSTAIN, "invalid", "no_result", "error")]
    wrong = [c for c in specific if pick(c["id"]) != label(c)]
    undecidable = [c for c in cases if label(c) == UNDECIDABLE]
    failures = [c for c in cases if label(c) not in ("none", ABSTAIN, UNDECIDABLE)]
    abstained = lambda c: pick(c["id"]) in (ABSTAIN, "invalid", "no_result")
    return FacetReport(
        picks=picks, false_attribution=(len(wrong), len(cases)),
        unsafe_hard_negatives=sum(1 for c in wrong if c.get("hard_negative")),
        abstention_recall=(sum(map(abstained, undecidable)), len(undecidable)),
        over_abstention=(sum(1 for c in failures if pick(c["id"]) == ABSTAIN), len(failures)),
    )
