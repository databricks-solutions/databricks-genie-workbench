"""The run's Markdown report (design §2 publish, AC-WI-M2-12.1 to 12.6).

Written by publish to ``/Volumes/<catalog>/<schema>/raw/<run_id>/report.md`` (uc ``raw`` volume),
the path the API's ``report_ref`` reads by the run's ID. Built from ``report/scorecard.py``'s
measures and ``report/layers.py``'s misses, the run's diagnoses, recommendations, cost and history
record. A pure function: it reads the rows it's given and writes nothing.

What it may carry: IDs, check and reason codes, counts, the engine's own
sentences (each diagnosis's reason), owner roles, and an owner principal only when it holds no
``@``. Never question text, answers, rows, SQL, a host, a URL, a token or an email; ``scan``
refuses a finished text that holds any of the last four, so such a report is never written.
"""

from __future__ import annotations

import json
import re
from collections import Counter

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.report import cost as costs
from genie_one_eval.report.layers import CATEGORY_LAYER, LAYERS, misses_by_layer
from genie_one_eval.report.scorecard import compute_measures, measures_from_published
from genie_one_eval.rules.publication_proofs import (
    matching_proposals,
    recorded_confidence,
    report_file,
)
from genie_one_eval.rules.published_results import (
    PublishedRun,
    is_miss_check,
    published_diagnostics,
    report_heading,
)
from genie_one_eval.store.reader import RETEST

REPORT_FILE = report_file({})
PROVISIONAL = ("Every diagnosis is provisional: steps 1 (Understanding the question) and 6 (Keeping track) "
               "aren't evaluated yet.")
RETEST_NOTE = ("Answer impact: this retest covers selected questions, not the full benchmark. "
               "Better answers don't prove a particular change worked. Held-out results show this run only, not improvement.")
FIX_COVERAGE_NOTE = ("Fix confidence: the share of diagnosed questions with a Likely suggestion, "
                     "not the probability that a fix will work.")
NOT_RUN = "not run"
NO_EVALUABLE = "No evaluable questions"
# What a report must never hold: an email, a URL, a workspace host, a token.
_LEAKS = (
    ("email", re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+")),
    ("url", re.compile(r"(?i)\b(?:https?|wss?)://")),
    ("host", re.compile(r"(?i)\b[\w-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com|databricks\.com)\b")),
    ("token", re.compile(r"\b(?:dapi|dkea|dose|doa)[0-9a-f]{16,}\b|\beyJ[\w-]{10,}\.[\w-]{10,}")),
)


class ReportLeak(ValueError):
    """The finished report holds what it must never hold; ``args[0]`` names the kind only."""


def scan(text: str) -> None:
    for kind, pattern in _LEAKS:
        if pattern.search(text):
            raise ReportLeak(kind)


def _pct(value: float) -> str:
    return f"{value * 100:.0f}%"


# A benchmark run's headline (the Report tab's lead line) counts the Certified or Defined questions not
# held out; this row counts every question asked. Its name says so, in the Summary's own words (its Answer quality
# note, frontend v2/results/blocks.tsx AnswersCard: "every question asked ..., held-out ones included").
BENCHMARK_ACCURACY_LABEL = "Answer accuracy, every question asked (held-out ones included)"


def _measure_row(m: dict, *, benchmark: bool = False) -> str:
    label = BENCHMARK_ACCURACY_LABEL if benchmark and m.get("id") == "answer_accuracy" else m["label"]
    if m["status"] == "not_run":
        return f"| {label} | {NOT_RUN} | {NOT_RUN} |"
    if m["status"] == "no_evaluable" or not m["evaluable"]:
        return f"| {label} | {NO_EVALUABLE} | 0 of {m['total']} evaluable |"
    return f"| {label} | {_pct(m['value'])} | {m['evaluable']} of {m['total']} evaluable |"


def _scope_words(run: dict, scope_name: str | None) -> str:
    """The scope by its name where the run's scope has one, else its key, labelled as its key. A name the
    leak scan would refuse is left out (the key stands), so a scope's name never stops its report being written."""
    name = " ".join(str(scope_name or "").split())
    if name and not any(pattern.search(name) for _, pattern in _LEAKS):
        return f"Scope {name}"
    return f"Scope key `{run.get('scope') or 'unknown'}`"


def _owner(rec: Recommendation | None, d: Diagnosis) -> str:
    role = (rec.owner_role if rec is not None else d.owner_role).replace("_", " ")
    ref = rec.owner_ref if rec is not None else None
    if not ref or "@" in ref or ref.startswith("platform_admin:"):
        return role  # a person is named by role only (A-37); the admin fallback by role
    return f"{role} ({ref})"


def _history(record) -> str:
    if not isinstance(record, dict):
        return "History: no history record for this run."
    status, reason = record.get("status"), record.get("reason")
    if status == "cleared":
        n = record.get("deleted")
        return f"History: cleared, {n if isinstance(n, int) and not isinstance(n, bool) else 'an unknown number of'} earlier conversations deleted."
    if status == "skipped":
        return "History: not cleared, opted out (`clear_history` false)."
    if status == "not_cleared":
        return f"History: not cleared, reason `{reason if isinstance(reason, str) else 'unknown'}`."
    return "History: the run's history record isn't in a known form."


ACTUAL_LABEL = "Job compute and Genie One"  # the ux-spec's "Run cost" rule: never "Total"
PART_NAMES = {costs.JOB_COMPUTE: "Job compute", costs.GENIE: "Genie One"}
NOT_TIED = "not evaluable: can't be tied to one run"
TOKENS_LABEL = "Model tokens by purpose (counted, not priced)"
JUDGE_TOKENS = " (the gateway's usage rows hold a judge's calls)"


def _amount(part: dict | None) -> str:
    """A joined amount, or its status and reason; never a 0 for what isn't joined."""
    if not isinstance(part, dict) or part.get("status") not in (costs.JOINED, costs.PENDING, costs.NOT_EVALUABLE):
        return "not evaluable (`component_missing`)"
    if part["status"] == costs.JOINED:
        price = (f"{part['list_cost_usd']:.2f} USD at list price" if part["list_cost_usd"] is not None
                 else f"list price not evaluable (`{part['reason']}`)")
        return f"{part['dbus']:.3f} DBUs, {price}"
    if part["reason"] == costs.NOT_ATTRIBUTABLE:
        return NOT_TIED
    word = "pending" if part["status"] == costs.PENDING else "not evaluable"
    return f"{word} (`{part['reason']}`)"


def _tokens_line(cost: dict) -> str:
    """uc 1.24 ``tokens`` by purpose beside the call counts: counted, never priced. An older row has none."""
    tokens = cost.get("tokens")
    if not tokens:
        return f"- {TOKENS_LABEL}: {'not recorded' if cost['grader_calls'] else 'none'}"
    parts = []
    for purpose, value in tokens.items():
        if value != costs.TOKENS_UNKNOWN:
            parts.append(f"{purpose} {value['total_tokens']} (input {value['input_tokens']}, "
                         f"output {value['output_tokens']})")
        else:
            parts.append(f"{purpose} unknown" + (JUDGE_TOKENS if purpose == "judge" else ""))
    return f"- {TOKENS_LABEL}: {'; '.join(parts)}"


def _cost_lines(cost: dict) -> list[str]:
    """The counts, ``actual`` labelled as what it is, and each component (uc 1.15 ``components``;
    absent on an older row: warehouse and graders are then said not to be tied to one run)."""
    parts = cost.get("components") if isinstance(cost.get("components"), dict) else {}
    calls = ", ".join(f"{k} {n}" for k, n in cost["grader_calls"].items()) or "none"
    unattributed = {"status": costs.NOT_EVALUABLE, "reason": costs.NOT_ATTRIBUTABLE, "dbus": None, "list_cost_usd": None}
    lines = [f"- Genie calls: {cost['genie_calls']} (one per question per repeat)",
             (f"- Warehouse statements: {cost['warehouse_statements']}; cost "
              f"{_amount(parts.get(costs.WAREHOUSE, unattributed))}"),
             (f"- Grader calls by kind (model calls sent; a judge call counts once, MLflow's retries inside it; "
              f"other retries included): {calls}; cost "
              f"{_amount(parts.get(costs.GRADERS, unattributed))}"),
             _tokens_line(cost),
             f"- {ACTUAL_LABEL}: {_amount(cost['actual'])}"]
    for name in costs.IN_ACTUAL if parts else ():
        lines.append(f"  - {PART_NAMES[name]}: {_amount(parts.get(name))}")
    return lines


def _failed_check(row: dict) -> bool:
    return (row.get("repeat") == 0 and not row.get("turn") and row.get("outcome") == "fail"
            and is_miss_check(row["check_id"], row.get("reason")))


def _published_sections(published: PublishedRun, categories: dict[str, str], *,
                        proposals_available: bool) -> tuple[list[str], list[str], list[str]]:
    """V2 pins member confidence; V1 supports only what can be proven from the totals."""
    confidence = next(m for m in published.measure_rows if m["cohort"] == "overall"
                      and m["asker_ref"] == "base" and m["measure_id"] == "fix_confidence")
    members = set(json.loads(confidence["member_question_ids_json"]))
    placed, review, unchecked = [], [], []
    for row in sorted(published.question_rows, key=lambda r: r["question_id"]):
        if row["asker_ref"] != "base" or row["inclusion_reason"] != "included":
            continue
        qid = row["question_id"]
        category = categories.get(qid)
        links = json.loads(row["proposal_ids_json"])
        evidence = json.loads(row["evidence_refs_json"])
        checks = sorted({c["check_id"] for c in evidence["checks"] if _failed_check(c)})
        findings = sorted({f["code"] for f in json.loads(row["findings_json"])})
        if row["non_verdict_reason"] == "no_expectation":
            unchecked.append(f"- `{qid}`: answer unchecked (`no_ground_truth`).")
        line = f"- `{qid}`: "
        if category:
            line += f"Recorded diagnosis: `{category}`. "
        if links and not proposals_available:
            line += "Suggestion unavailable: the evidence could not be confirmed for every member."
            section = review
        elif links and category:
            label = "confidence unavailable"
            if published.schema_version == 2:
                label = recorded_confidence(evidence) or label
                if label == "Likely" and len(links) > 1:
                    label = "at least one Likely"
            elif qid in members and confidence["status"] == "computed":
                # A miss counts once if ANY suggestion is Likely. Never assign that to a specific
                # suggestion when there is more than one, or guess from a partial numerator.
                if confidence["numerator"] == 0:
                    label = "Possible"
                elif confidence["numerator"] == len(members):
                    label = "Likely" if len(links) == 1 else "at least one Likely"
            line += f"Owner: unavailable. Recommendation: {label}."
            section = placed
        elif (category or links or checks or row["answer_outcome"] == "fail" or row["all_checks_outcome"] == "fail"
              or set(findings) - {"add_expectation"}):
            reason = row["no_proposal_reason"] or "reason_unavailable"
            line += "Proposal recorded without a placed diagnosis." if links else f"Reason: `{reason}`."
            section = review
        else:
            continue
        if checks:
            line += " Failed checks: " + ", ".join(f"`{c}`" for c in checks) + "."
        if findings:
            line += " Findings: " + ", ".join(f"`{code}`" for code in findings) + "."
        section.append(line)
    return placed, review, unchecked


def _legacy_sections(questions, scores, diagnoses, recommendations, answer_checks, measures):
    by_q = {d.question_id: d for d in diagnoses}
    rec_of = {q: r for r in recommendations for q in r.expected_effect.question_ids if r.lever != "access_removal"}
    failing = {q for m in measures for q in m["failed_question_ids"]} | set(by_q)
    checks = {}
    for score in scores:
        row = score if isinstance(score, dict) else score.model_dump()
        if _failed_check(row):
            checks.setdefault(row["question_id"], set()).add(row["check_id"])
    placed, review = [], []
    for qid in sorted(failing | set(checks)):
        diagnosis, rec = by_q.get(qid), rec_of.get(qid)
        if diagnosis:
            label = rec.confidence if rec else "no recommendation"
            line = f"- `{qid}`: {diagnosis.reason} Owner: {_owner(rec, diagnosis)}. Recommendation: {label}."
            (placed if rec else review).append(line)
        else:
            line = (f"- `{qid}`: failed; no rule placed it in the recorded diagnoses." if qid in failing
                    else f"- `{qid}`: review the recorded checks.")
            review.append(line)
        if qid in checks and not (diagnosis and rec):
            review[-1] += " Failed checks: " + ", ".join(f"`{c}`" for c in sorted(checks[qid])) + "."
    unchecked = [f"- `{q}`: unchecked (`no_ground_truth`)." for q in sorted(questions) if answer_checks.get(q) is None]
    return placed, review, unchecked


def render(*, run: dict, questions: list[str], repeats: int, observations: list, scores: list,
           diagnoses: list[Diagnosis], recommendations: list[Recommendation], cost: dict,
           answer_checks: dict[str, str | None], judge_trusted: bool, scope_name: str | None = None,
           published: PublishedRun | None = None, proposal_records: list[dict] | None = None) -> str:
    """The report's Markdown. ``questions`` are the run's question IDs; ``cost`` is ``cost_json``,
    its ``components`` included (uc 1.15); ``answer_checks`` is each question's answer check (CD2f);
    ``judge_trusted`` is the run's Correctness judge trust (CD2g, rules/answer.py); ``scope_name`` is the run's scope's
    name, where its scope version has one.

    When ``published`` (a verified ``PublishedRun``) is provided, measures, failing questions, review
    findings, and unchecked questions are read authoritatively from the publication rather than
    recomputed from raw scores, with main cohort and holdout cohort explicitly separated.
    Pass the exact proposal records used to build the publication when publishing from stored rows."""
    if published is not None:
        if published.run_id != run["run_id"]:
            raise ValueError("report_publication_run_mismatch")
        # Validate the entire set before filtering out held-out or non-base members.
        # The writer supplies the original serialized rows, not re-encoded JSON.
        proposals_available = published.schema_version == 1 or matching_proposals(
            published.question_rows, proposal_records if proposal_records is not None else [r.to_row() for r in recommendations],
        ) is not None
        measures = measures_from_published(published.measure_rows, published.question_rows, cohort="overall", asker_ref="base")
        holdout_acc = next(
            (r for r in published.measure_rows
             if r.get("cohort") == "holdout" and r.get("asker_ref") == "base" and r.get("measure_id") == "answer_accuracy"),
            None,
        )
        base = [r for r in published.question_rows if r["asker_ref"] == "base"]
        count = len(base)
        expected = count * repeats
        completed = {
            (row["question_id"], a["repeat"])
            for row in base for a in json.loads(row["evidence_refs_json"])["attempts"]
            if not a.get("turn") and a["status"] == "completed" and 1 <= a["repeat"] <= repeats
        }
        errored = expected - len(completed)
        categories, earlier = published_diagnostics(published.question_rows)
        layer_counts = Counter(CATEGORY_LAYER.get(category) for category in categories.values())
        layers = [{"layer": layer, "sublayer": None, "count": layer_counts[layer]}
                  for layer in LAYERS if layer_counts[layer]]
        placed, review, unchecked = _published_sections(published, categories, proposals_available=proposals_available)
        incomplete = sorted(
            r["question_id"] for r in base if r["inclusion_reason"] == "included"
            and (r["incomplete"] or r["coverage"] != "complete")
        )
    else:
        measures = compute_measures(scores, recommendations, questions, diagnoses=diagnoses, answer_checks=answer_checks,
                                    judge_trusted=judge_trusted)
        count = len(questions)
        expected = count * repeats
        errored = sum(1 for o in observations if o.status == "error") + max(0, expected - len(observations))
        earlier = sum(1 for s in scores if _get(s, "check_id") == "earlier_conversation"
                      and _get(s, "repeat") != 0 and _get(s, "outcome") == "fail")
        layers = misses_by_layer(diagnoses)
        placed, review, unchecked = _legacy_sections(questions, scores, diagnoses, recommendations, answer_checks, measures)
    config = json.loads(run.get("config_json") or "{}") if isinstance(run.get("config_json"), str) else {}
    history = (config.get("preflight") or {}).get("genie_one_history") if isinstance(config, dict) else None

    out = [report_heading(run["run_id"], published.publication_id if published is not None else None), ""]
    if published is not None:
        out.append("Measures cover the main cohort. Held-out answers are reported separately.")
        out.append("Diagnostics and earlier-conversation counts cover the main cohort. Run size includes all base questions.")
    out.append(f"{_scope_words(run, scope_name)}, {count} questions, {repeats} repeats each.")
    if errored:
        out.append(f"{errored} of {expected} repeats errored. Measures use the rest.")
    if isinstance(config, dict) and RETEST in config:
        # The shared file cannot assume access to the earlier run. The viewer's Report
        # and exports join the authorized historical comparison at read time.
        out += ["", RETEST_NOTE, "Open Report in the app for the comparisons you can view."]
    out += ["", PROVISIONAL, "", "## Measures", "", "| Measure | Result | Evaluable |", "|---|---|---|"]
    benchmark = run.get("benchmark_version") is not None
    if published is not None:
        # Published overall cohort explicitly represents the non-holdout main cohort.
        for measure in measures:
            if measure["id"] == "fix_confidence" and not proposals_available:
                out.append(f"| {measure['label']} | Unavailable | Suggestion evidence unconfirmed |")
            else:
                out.append(_measure_row(measure))
        if holdout_acc is not None and int(holdout_acc.get("total") or 0) > 0:
            hm = {
                "id": "holdout_answer_accuracy",
                "label": "Holdout answer accuracy (separate holdout cohort)",
                "status": holdout_acc["status"],
                "value": holdout_acc["value"],
                "evaluable": int(holdout_acc["denominator"]),
                "total": int(holdout_acc["total"]),
            }
            out.append(_measure_row(hm, benchmark=False))
    else:
        out += [_measure_row(m, benchmark=benchmark) for m in measures]
    out += ["", FIX_COVERAGE_NOTE]

    out += ["", "## Misses by layer", ""]
    if layers:
        out += ["| Layer | Misses |", "|---|---|"]
        out += [f"| {e['layer']}{' / ' + e['sublayer'] if e['sublayer'] else ''} | {e['count']} |" for e in layers]
    else:
        out.append("No placed misses.")

    out += ["", "## Failing questions", ""]
    out += ["### Placed diagnoses with fixes", "", *(placed or ["None."])]
    out += ["", "### Failed checks needing review", "", *(review or ["None."])]
    out += ["", "### Unchecked (no ground truth)", "", *(unchecked or ["None."])]
    if published is not None and incomplete:
        out += ["", "### Incomplete evidence", ""]
        out += [f"- `{qid}`: incomplete grading evidence. Not all required checks could be confirmed." for qid in incomplete]

    out += ["", "## History", "", _history(history),
            f"Answers citing an earlier conversation: {earlier}.", "", "## Cost", ""]
    out += _cost_lines(cost)
    text = "\n".join(out) + "\n"
    scan(text)
    return text


def _get(score, key):
    """A field of a ``scores`` row (as the store returns it) or of a Score."""
    return (score if isinstance(score, dict) else score.model_dump()).get(key)


def write(store, run_id: str, text: str, meta: dict | None = None) -> str:
    """Historical reports use report.md. New reports include their revision in the hashed bytes."""
    from genie_one_eval.store.writer import contained

    scan(text)
    path = store.volume_path("raw", run_id, report_file(meta if meta is not None else {}))
    store.files.write_bytes(contained(path, store.volume_root("raw")), text.encode())
    return path
