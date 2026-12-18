"""Task 6A.4: Closed-intent validation, server-rendered official facts, fail-closed fallback & strict SSE filter.

Architecture (Section 6 / Task 6A.4):
1. The model selects ONLY a closed `intent` and authorized evidence/guide references
   (`evidence_refs`, `guide_refs`, optional `next` / `next_steps`, optional `publication_id`).
2. The server validates every handle, guide retrieval/compatibility/volume-access, publication
   freshness, focus binding, proposal eligibility and retest evidence. Optional text fields
   must match server templates exactly; they are never passed to the renderer.
3. The SERVER renders ALL factual counts, verdicts, reasons, ownership, status, and typed UI
   destinations directly from Task 3 official facts (`AdvisorEvidencePacket`). Arbitrary model
   prose is NEVER accepted as verified factual content!
4. Omit unverified guide attribution from independently supported results. Otherwise on failure
   return the approved evidence-only fallback:
   `"I can show the recorded finding, but couldn't verify that explanation."`
   with `verified: False` (NEVER a verified badge!) and `"View evidence"` UI destination(s) ONLY.
5. Pre-wire SSE filter (`filter_review_sse_event`) strictly allows ONLY `session`, `activity`,
   `heartbeat`, one validated `message`, `error`, and `done`.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from backend.models import ReviewChatMessage
from backend.services.genie_one_eval_chat.review_context import (
    AdvisorEvidencePacket,
    EvidenceEntry,
    question_handle,
)

UNVERIFIED_FALLBACK_TEXT = "I can show the recorded finding, but couldn't verify that explanation."

# Only these selections can stand on recorded facts alone if requested guide support is missing.
_RESULT_INTENTS = frozenset({
    "explain_run_summary",
    "explain_no_fixes",
    "explain_question_finding",
    "explain_suggested_fix",
    "explain_retest_outcome",
})
CLOSED_ADVISOR_INTENTS: frozenset[str] = _RESULT_INTENTS | frozenset({
    "explain_what_to_check_first",
    "explain_policy_guidance",
    "ask_clarification",
    "suggest_question_wording",
})

ALLOWED_REVIEW_SSE_EVENTS: frozenset[str] = frozenset({
    "session",
    "activity",
    "heartbeat",
    "message",
    "error",
    "done",
})

ALLOWED_ACTIVITY_LABELS: frozenset[str] = frozenset({
    "Checking saved results...",
    "Reviewing evidence...",
    "Verifying explanation...",
    "Stopping...",
})

_ALLOWED_DEST_KINDS: frozenset[str] = frozenset({"answer", "sources", "ground_truth", "suggestion"})
_CANDIDATE_FIELDS = frozenset({
    "intent", "evidence_refs", "guide_refs", "publication_id", "next", "next_steps",
    "summary", "clarification_question", "suggested_wording", "note",
})
_CLARIFICATION = "Which part of the saved result would you like to check?"
_WORDING = "What is [measure] for [period], including [items to count] and excluding [exceptions]?"
_ACCESS_REASON_CODES: frozenset[str] = frozenset({"fix_access", "access_denied", "blocked_access"})

_FALSE_CLEAN_RE = re.compile(
    r"(?i)\b(?:all\s+(?:checked\s+)?answers\s+(?:are\s+right|passed|were\s+correct)|everything\s+passed|clean\s+run|no\s+issues\s+found|100%\s+pass)\b"
)
_UNSUPPORTED_ACCESS_RE = re.compile(
    r"(?i)\b(?:access\s+problem|missing\s+(?:table\s+)?permission|lacks?\s+access|table\s+(?:was|is)\s+inaccessible|grant\s+table\s+access\s+first|request\s+access\s+first)\b"
)
_FORBIDDEN_LEAK_RE = re.compile(
    r"(?i)(?:```sql\b|\bSELECT\s+.+\s+FROM\s+|<script\b|javascript:|https?://|[\w.+-]+@[\w-]+\.[\w-]+|\bdapi[0-9a-f]{16,}\b|\btrace_id\s*[:=])"
)
_GENIE_CHANGE_ADVICE_RE = re.compile(
    r"(?i)\b(?:update\s+genie\s+instructions?|add\s+a\s+genie\s+(?:instruction|fix)|apply\s+(?:this\s+)?genie\s+fix|optimize\s+genie\s+for\s+(?:this\s+)?(?:holdout|held[- ]out|disputed))\b"
)
_ANSWER_RATIO_RE = re.compile(
    r"(?i)\b(\d+)\s*(?:/|out\s+of|of)\s*(\d+)\b(?:\s+(?:checked\s+)?(?:answers?|questions?|were|was|passed|correct))?"
)
_FIX_COUNT_RE = re.compile(
    r"(?i)\b(\d+)\s+(?:suggested\s+fix(?:es)?|fix(?:es)?\s+suggested|fix\s+proposals?|proposals?)\b"
)
_REVIEW_COUNT_RE = re.compile(
    r"(?i)\b(\d+)\s+(?:questions?\s+need(?:s|ing)?\s+review|review\s+items?|items?\s+to\s+review)\b"
)
_FALSE_RETEST_IMPROVE_RE = re.compile(
    r"(?i)\b(?:verified\s+(?:and\s+)?improved|confirmed\s+(?:the\s+)?(?:fix\s+)?(?:verified|improvement)|improved\s+accuracy|retest\s+verified\s+the\s+fix|fix\s+worked)\b"
)

_REASON_DESCRIPTIONS: dict[str, str] = {
    "add_expectation": "no saved expected answer or expected facts were recorded to check the total against",
    "review_expectation": "the saved reference answer is disputed and should be reviewed before changing Genie One",
    "clarify_question": "the question wording allows more than one valid interpretation and should be clarified",
    "check_answer_difference": "the answer check found a difference from the saved expectation",
    "check_definition": "the stated definition or measure should be compared against the benchmark expectation",
    "check_headline_mismatch": "the headline figure in the response differed from the linked SQL query result",
    "compare_sources": "the citation check failed; compare the expected and cited sources",
    "verify_claims": "the supporting-claims (groundedness) check failed on statements in the response",
    "check_calculation": "the calculation check failed; compare the results with the saved reference",
    "judge_disagreement": "repeated judgments of comparable answers disagreed",
    "saved_grade_difference": "a saved human grade disagreed with this run's verdict",
    "review_failed_check": "an applicable evaluation check failed and needs inspection",
    # Legacy dict aliases
    "narrow_requirements": "the benchmark expectations should be reviewed and narrowed",
    "check_expectation": "the saved benchmark expectation should be checked",
}

# A diagnosis category's cause, in words (package/diagnosis.yaml categories), for a fix and the questions it covers.
_CAUSE_SENTENCES: dict[str, str] = {
    "misunderstood_question": "Genie One misread what the question asked",
    "hidden_from_identity": "the asking group couldn't see an asset the answer needed",
    "missing_context": "the context Genie One needed for this answer was missing",
    "uncertified_source": "the answer cited a less certified source than the expected one",
    "stale_context": "a source the answer cited changed after the baseline run, so its context may be out of date",
    "conflicting_definitions": "the sources define the measure in conflicting ways",
    "vague_context": "the context for this question is too vague to answer it reliably",
    "wrong_agent": "Genie One asked the wrong agent",
    "wrong_query_in_agent": "the agent Genie One asked ran the wrong query",
    "benchmark_fix": "the benchmark's own expectation needs fixing",
    "unsupported_claim": "the answer states something its evidence doesn't support",
    "lost_track": "Genie One lost track of the conversation",
    "access_alert": "the run recorded an access alert",
    "out_of_scope_source": "the answer used a source outside the scope",
    "out_of_scope_agent": "Genie One handed the question to an agent outside the scope",
    "too_much_access": "the asking group could see an asset outside its scope",
    "ambiguous_repeatable": "Genie One gave different answers when asked again",
}
# A fix's title verb, by action, as the Fixes card words it (frontend lib/genie-one-eval.ts ACTION_TEXT).
_ACTION_TEXT: dict[str, str] = {
    "extend_comment": "Extend the comment on",
    "add_comment": "Add a comment to",
    "create_page": "Create a Page for",
    "update_page": "Update the Page",
    "consolidate_pages": "Consolidate the Pages behind",
    "point_to_certified": "Point to the certified source for",
    "assign_domain": "Assign a domain to",
    "create_subdomain": "Create a subdomain for",
    "grant_access": "Grant access to",
    "confirm_intent": "Confirm access is intentional for",
    "seed_benchmark": "Seed Auto-Optimize benchmarks for",
    "fix_reference": "Fix the reference for",
    "revoke_access": "Revoke access to",
    "update_instruction_section": "Hand off the instructions of",
    "review_repeatability": "Review the repeatability of",
}
_OWNER_WORDS: dict[str, str] = {
    "curator": "a curator",
    "metric_view_author": "the metric view's author",
    "domain_curator": "the domain's curator",
    "source_owner": "the source's owner",
    "platform_admin": "a platform admin",
    "agent_author": "the agent's author",
    "question_set_author": "the benchmark's author",
    "admin": "an admin",
}
_QUESTION_TEXT_MAX = 140

_RETEST_RESULT_DESCRIPTIONS: dict[str, str] = {
    "verified": "the recorded answer-recovery check passed",
    "no_effect": "no measurable effect",
    "regressed": "regression detected",
    "not_enough_evidence": "not enough evidence to confirm an effect",
}


@dataclass(frozen=True)
class _RenderedContent:
    """The two views share these server-authored parts. Never reconstruct them from saved prose."""

    headline: tuple[str, ...]
    run_handles: tuple[str, ...]
    findings: tuple[tuple[str, str], ...]
    checks: tuple[str, ...]
    binding: dict[str, Any] | None
    suggested_wording: str | None

    def legacy(self) -> str:
        lines = [*self.headline, *(text for _, text in self.findings)]
        return "This run: " + " ".join(lines) + "\n\nWhat to check: " + " ".join(self.checks)

    def blocks(self) -> dict[str, Any]:
        lead, *rest = self.headline
        lines = []
        if self.run_handles:
            lines.extend({"text": text, "handles": list(self.run_handles)} for text in rest)
        elif rest:
# Focused replies need not cite the run. Keep all counts in the lead;
            # never attach them to a question or manufacture an extra citation.
            lead = "; ".join(clause.removesuffix(".") for clause in self.headline) + "."
        lines.extend({"text": text, "handles": [handle]} for handle, text in self.findings)
        check: dict[str, Any] = {"text": self.checks[0]}
        if self.binding is not None:
            check["binding"] = self.binding
        blocks: dict[str, Any] = {"lead": lead, "this_run": lines, "next": check}
        if self.suggested_wording is not None:
            blocks["suggested_wording"] = self.suggested_wording
        return blocks


@dataclass(frozen=True)
class VerifiedReviewReply:
    verified: bool
    failure_reasons: tuple[str, ...]
    message: dict[str, Any]
    evidence_handles_used: tuple[str, ...]
    parts: _RenderedContent | None = None

    def project(self, legacy: Mapping[str, Any]) -> dict[str, Any]:
        """Only after independent disclosure checks. The persisted message stays legacy."""
        if self.message != legacy or "blocks" in legacy:
            raise ValueError("Mismatched review projection")
        data = dict(legacy)
        if self.parts is not None:
            data["blocks"] = self.parts.blocks()
        ReviewChatMessage.model_validate(data, strict=True)
        return data


def _parse_candidate_json(raw_text: str) -> dict[str, Any] | None:
    def unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError("duplicate candidate field")
        return fields

    text = (raw_text or "").strip()
    if not text or not (text.startswith("{") and text.endswith("}")):
        return None
    try:
        obj = json.loads(text, object_pairs_hook=unique_fields)
    except (ValueError, RecursionError):
        return None
    return obj if isinstance(obj, dict) else None


def _packet_has_access_finding(packet: AdvisorEvidencePacket) -> bool:
    for entry in packet.entries.values():
        reasons = entry.facts.get("reasons") or entry.facts.get("review_reasons") or ()
        for r in reasons:
            if isinstance(r, Mapping) and str(r.get("code") or "") in _ACCESS_REASON_CODES:
                return True
    return False


def _plural(n: int, singular: str, plural: str) -> str:
    return f"{n} {singular if n == 1 else plural}"


def _build_fallback(
    packet: AdvisorEvidencePacket,
    *,
    turn_id: str,
    reasons: list[str],
    preferred_handles: Sequence[str] = (),
) -> VerifiedReviewReply:
    """Deterministic fail-closed fallback pointing directly to server-verified evidence (verified=False)."""
    chosen_handles: list[str] = []
    if packet.focus_recommendation_id:
        preferred_handles = [f"ev:fix:{packet.focus_recommendation_id}"]
    elif packet.focus_question_id:
        preferred_handles = [question_handle("question", packet.focus_question_id)]
    for h in preferred_handles:
        if h in packet.entries and h not in chosen_handles:
            chosen_handles.append(h)
    if packet.identity_digest and not (packet.focus_question_id or packet.focus_recommendation_id):
        # An unscoped rejection must not turn into a guess about which question or fix to open.
        targets = [h for h in chosen_handles if packet.entries[h].kind != "run"]
        if not targets:
            targets = [h for h, entry in packet.entries.items() if entry.kind != "run"]
        if len(targets) != 1:
            chosen_handles = [f"ev:run:{packet.run_id}"]
        elif targets[0] not in chosen_handles:
            chosen_handles.append(targets[0])
    if not chosen_handles:
        for kind in ("question", "review", "fix", "run"):
            for h, entry in packet.entries.items():
                if entry.kind == kind:
                    chosen_handles.append(h)
                    break
            if chosen_handles:
                break

    # A fallback offers just one evidence link, never model-selected actions.
    candidates = [packet.entries[h] for h in chosen_handles]
    if not packet.identity_digest and all(e.kind == "run" for e in candidates):
        candidates = list(packet.entries.values())
    target = next((e for e in candidates if not e.is_holdout and e.destinations), None)
    ui_elements = []
    if target is not None:
        ui_elements.append({**target.destinations[0], "label": "View evidence"})
        if target.handle not in chosen_handles:
            chosen_handles.append(target.handle)
    evidence_citations = [{"handle": h, "label": packet.entries[h].label} for h in chosen_handles]
    return _unverified(turn_id, reasons, evidence_citations, ui_elements)


def _unverified(
    turn_id: str, reasons: list[str], evidence_citations: list[dict[str, str]], ui_elements: list[dict[str, Any]],
) -> VerifiedReviewReply:
    return VerifiedReviewReply(
        verified=False,
        failure_reasons=tuple(reasons),
        message={
            "role": "assistant",
            "turn_id": turn_id,
            "content": UNVERIFIED_FALLBACK_TEXT,
            "verified": False,
            "evidence_citations": evidence_citations,
            "guide_citations": [],
            "ui_elements": ui_elements,
        },
        evidence_handles_used=tuple(c["handle"] for c in evidence_citations),
    )


def _legacy_no_fix_summary(entries: Sequence[EvidenceEntry]) -> str | None:
    """Recognize the old structured benchmark-review summary only for its cited findings."""
    clauses = []
    for entry in entries:
        if entry.kind != "review" or entry.is_holdout:
            return None
        codes = {r["code"] for r in entry.facts["reasons"]}
        if "narrow_requirements" in codes:
            clause = "needs narrower benchmark requirements"
        elif "add_expectation" in codes:
            clause = "has no ground truth yet"
        else:
            return None
        clauses.append(f"{entry.facts['question_id']} {clause}")
    return "No Genie fix was placed because " + " and ".join(clauses) + "." if clauses else None


def _check_prose_contradictions(
    text: str,
    *,
    packet: AdvisorEvidencePacket,
    cited_entries: Sequence[EvidenceEntry],
) -> list[str]:
    """Explain a rejected candidate. Absence of a recognized contradiction never certifies prose."""
    reasons: list[str] = []
    if _FORBIDDEN_LEAK_RE.search(text):
        reasons.append("forbidden_markup_or_leak")

    if not packet.clean_confirmed and _FALSE_CLEAN_RE.search(text):
        reasons.append("contradicts_review_state")

    if not _packet_has_access_finding(packet) and _UNSUPPORTED_ACCESS_RE.search(text):
        reasons.append("unsupported_access_claim")

    if any(e.is_holdout or e.is_disputed for e in cited_entries) and _GENIE_CHANGE_ADVICE_RE.search(text):
        reasons.append("forbidden_holdout_or_dispute_optimization")

    # Numeric ratio contradictions ("1 of 1", "2/2", "1 out of 2")
    for m in _ANSWER_RATIO_RE.finditer(text):
        num = int(m.group(1))
        den = int(m.group(2))
        if packet.restricted_present or packet.correct_count is None or packet.evaluable_count is None:
            reasons.append("fabricated_restricted_totals")
            break
        valid_pairs = {(packet.correct_count, packet.evaluable_count)}
        if packet.total_questions is not None and packet.total_questions == packet.evaluable_count:
            valid_pairs.add((packet.correct_count, packet.total_questions))
        if (num, den) not in valid_pairs:
            reasons.append(f"contradicts_answer_counts:{num}_of_{den}")
            break

    # Fix count contradictions ("3 suggested fixes")
    for m in _FIX_COUNT_RE.finditer(text):
        claimed_fixes = int(m.group(1))
        if claimed_fixes != packet.fix_count:
            reasons.append(f"contradicts_fix_count:{claimed_fixes}_vs_{packet.fix_count}")
            break

    # Review question count contradictions ("5 questions need review")
    for m in _REVIEW_COUNT_RE.finditer(text):
        claimed_rev = int(m.group(1))
        if packet.review_question_count is None or claimed_rev != packet.review_question_count:
            reasons.append(f"contradicts_review_count:{claimed_rev}")
            break

    # Retest outcome contradictions (claiming improvement when committed verification did not verify!)
    for e in cited_entries:
        if e.kind == "fix":
            ver = e.facts.get("verification")
            if isinstance(ver, Mapping):
                res = str(ver.get("result") or "")
                if res != "verified" and _FALSE_RETEST_IMPROVE_RE.search(text):
                    reasons.append(f"contradicts_retest_outcome:{res}")
                    break
            elif _FALSE_RETEST_IMPROVE_RE.search(text):
                reasons.append("contradicts_retest_outcome:no_committed_retest")
                break

    return reasons


NOTE_MAX = 280
_NOTE_INTENTS = frozenset({
    "explain_run_summary", "explain_what_to_check_first", "explain_question_finding", "explain_suggested_fix",
    "explain_no_fixes", "explain_retest_outcome",
})
_NOTE_SENTENCE_END = re.compile(r"[.!?](?:\s|$)")
# A note names things only in words: no markup, links, code, identifiers (a.b, snake_case) or quoted text.
_NOTE_REFUSED = re.compile(r"[`*_#<>{}\[\]|\\\"]|://|\w\.\w|\b\w+_\w+\b")
_NOTE_QUESTION = re.compile(r"(?i)\bquestions?\s*#?\s*(\d+)")


def _verified_note(note: object, *, intent: str, packet: AdvisorEvidencePacket,
                   cited_entries: Sequence[EvidenceEntry]) -> str | None:
    """The Agent's own note, kept only when it can't state anything the evidence doesn't: one or two plain sentences,
    every number one of the run's own counts or a cited question's number, every question it names cited, no
    identifier, code or markup, and no recorded fact contradicting it. Anything else drops the note, never the reply."""
    if intent not in _NOTE_INTENTS or not isinstance(note, str):
        return None
    text = " ".join(note.split())
    if not text or len(text) > NOTE_MAX or len(_NOTE_SENTENCE_END.findall(text)) > 2 or _NOTE_REFUSED.search(text):
        return None
    if _check_prose_contradictions(text, packet=packet, cited_entries=cited_entries):
        return None
    if packet.restricted_present and re.search(r"\d", text):
        return None
    cited_numbers = {m.group(1) for e in cited_entries for m in re.finditer(r"Question (\d+)", e.label)}
    for m in _NOTE_QUESTION.finditer(text):
        if m.group(1) not in cited_numbers:
            return None
    counts = {packet.correct_count, packet.evaluable_count, packet.total_questions, packet.review_question_count,
              packet.fix_count, packet.known_incomplete_count}
    allowed = {str(n) for n in counts if isinstance(n, int)} | cited_numbers
    if any(n not in allowed for n in re.findall(r"\d+", text)):
        return None
    return text


def _finding_codes(entry: EvidenceEntry) -> set[str]:
    """Both scopes support guidance, but only the selected scope describes the attempt."""
    return {
        reason["code"]
        for key in ("reasons", "review_reasons", "question_level_reasons")
        for reason in entry.facts.get(key) or ()
        if isinstance(reason, Mapping) and isinstance(reason.get("code"), str)
    }


def _describe_reasons(reasons: Sequence[Mapping[str, Any]]) -> str:
    phrases: list[str] = []
    seen_codes: set[str] = set()
    for reason in reasons:
        if not isinstance(reason, Mapping):
            continue
        code = str(reason.get("code") or "")
        if not code or code in seen_codes:
            continue
        seen_codes.add(code)
        desc = _REASON_DESCRIPTIONS.get(code, f"recorded finding `{code}`")
        if reason.get("repeat") is not None:
            desc = f"{desc} (attempt {reason['repeat']})"
        if reason.get("turn") is not None:
            desc = f"{desc} (turn {reason['turn']})"
        phrases.append(desc)
    return "; ".join(phrases)


def _question_name(entry: EvidenceEntry) -> str:
    """'Question 2 ("How many trips ...?")': the label, and the question's visible text when the read carried it."""
    text = " ".join((entry.display.get("question_text") or "").split())
    if not text or entry.is_holdout:
        return entry.label
    if len(text) > _QUESTION_TEXT_MAX:
        text = text[:_QUESTION_TEXT_MAX - 1].rstrip() + "…"
    return f'{entry.label} ("{text}")'


def _fix_title(entry: EvidenceEntry) -> str | None:
    """The Fixes card's title, for example 'Add a comment to trips'; None when the action or target is unknown."""
    verb = _ACTION_TEXT.get(entry.display.get("action") or "")
    target = entry.display.get("target_ref") or ""
    name = target.split(":", 1)[-1].rsplit(".", 1)[-1] if target else ""
    return f"{verb} {name}" if verb and name else None


def _linked_fixes(entry: EvidenceEntry, packet: AdvisorEvidencePacket | None) -> list[EvidenceEntry]:
    """The packet's suggested fixes whose expected effect names this question."""
    if packet is None:
        return []
    qid = entry.facts.get("question_id")
    return [e for e in packet.entries.values()
            if e.kind == "fix" and qid and qid in (e.facts.get("question_ids") or ())]


def _describe_entry_facts(entry: EvidenceEntry, packet: AdvisorEvidencePacket | None = None) -> str:
    """Server-render one authorized evidence entry strictly from official closed facts."""
    if entry.kind in ("review", "question"):
        reasons = entry.facts.get("reasons") or entry.facts.get("review_reasons") or ()
        if entry.is_holdout:
            if any(str(r.get("direction") or "") == "improve_benchmark" for r in reasons if isinstance(r, Mapping)):
                return (
                    f"{entry.label} (held-out benchmark item): recorded benchmark-quality review needed; "
                    "held-out answer details are withheld from optimization advice."
                )
            return f"{entry.label} (held-out benchmark item): held-out details are withheld."
        parts: list[str] = []
        verdict = entry.facts.get("answer_verdict")
        if verdict == "pass":
            parts.append("answer verdict passed")
        elif verdict == "fail":
            parts.append("answer verdict failed")
        elif entry.facts.get("repeat") or entry.facts.get("turn"):
            parts.append("the combined answer verdict does not grade this selection separately")
        elif entry.kind == "question":
            parts.append("no answer verdict was recorded")
        if entry.is_disputed:
            parts.append("benchmark reference is disputed")
        if findings := _describe_reasons(reasons):
            parts.append(findings)
        for fix in _linked_fixes(entry, packet):
            cause = _CAUSE_SENTENCES.get(str(fix.facts.get("category") or ""))
            title = _fix_title(fix)
            if cause and title:
                parts.append(f'suggested fix "{title}" covers it: {cause}')
            elif cause:
                parts.append(f"the suggested fix covers it: {cause}")
        detail_str = "; ".join(parts) if parts else "recorded review item"
        description = f"{_question_name(entry)}: {detail_str}."
        if question_level := _describe_reasons(entry.facts.get("question_level_reasons") or ()):
            description += f" Question-level findings: {question_level}."
        return description

    if entry.kind == "fix":
        rid = str(entry.facts.get("recommendation_id") or "")[:8]
        lever = str(entry.facts.get("lever") or "change")
        owner = str(entry.facts.get("owner_role") or "owner")
        conf = str(entry.facts.get("confidence") or "recorded")
        status = str(entry.facts.get("outcome_status") or "proposed")
        ver = entry.facts.get("verification")
        title = _fix_title(entry)
        cause = _CAUSE_SENTENCES.get(str(entry.facts.get("category") or ""))
        who = _OWNER_WORDS.get(owner, owner)
        base = (f'Suggested fix "{title}" for {who}' if title else f"Suggested fix {rid} ({lever}) for {who}")
        if cause:
            base += f": {cause}"
        base += f" (confidence: {conf}, status: {status})"
        if isinstance(ver, Mapping) and ver.get("retest_run_id"):
            res = str(ver.get("result") or "unknown")
            res_desc = _RETEST_RESULT_DESCRIPTIONS.get(res, res)
            imp = ver.get("improved")
            reg = ver.get("regressed")
            chg = ver.get("changed")
            counts = (
                f" ({imp} improved, {reg} regressed, {chg} changed on committed retest)"
                if imp is not None and reg is not None and chg is not None
                else ""
            )
            return f"{base}. Retest outcome: {res_desc}{counts}. This comparison does not establish the cause."
        return f"{base}. No separate retest result was verified for this selection."

    return entry.label


def _headline_sentences(packet: AdvisorEvidencePacket) -> list[str]:
    """Server-render authoritative run-level counts strictly from Task 3 facts (unknown is NEVER 0)."""
    fix_phrase = (_plural(packet.fix_count, "suggested fix", "suggested fixes")
                  if packet.fix_count is not None else "suggested fix count unavailable")
    if packet.asker != "base":
        return ["This selection is for one persona.", "The run's overall counts are not persona counts."]
    if packet.restricted_present:
        return [
            ("Some items in this run are restricted for your access, so overall totals are unavailable "
             f"({fix_phrase} visible to you).")
        ]
    if packet.review_state == "unavailable":
        return [f"Saved review coverage for this run is unavailable ({fix_phrase})."]

    parts: list[str] = []
    if packet.correct_count is not None and packet.evaluable_count is not None:
        verb = "was" if packet.evaluable_count == 1 else "were"
        checked = _plural(packet.evaluable_count, "checked answer", "checked answers")
        parts.append(f"{packet.correct_count} of {checked} {verb} correct")
    else:
        parts.append("checked answer counts are unavailable")

    if packet.clean_confirmed:
        parts.append("0 questions need review (clean confirmed)")
    elif packet.review_question_count is not None:
        verb_q = "needs" if packet.review_question_count == 1 else "need"
        parts.append(f"{_plural(packet.review_question_count, 'question', 'questions')} {verb_q} review")
    else:
        parts.append("review count is unavailable")

    parts.append(fix_phrase)
    if (packet.correct_count is not None and packet.evaluable_count and packet.correct_count == packet.evaluable_count
            and packet.review_question_count and not packet.clean_confirmed):
        # Every checked answer was right, yet questions are flagged: say why both are true.
        flagged = "it" if packet.review_question_count == 1 else "them"
        parts.append(f"The answers were correct, but other checks flagged {flagged} for review")
    if packet.known_incomplete_count is not None and packet.known_incomplete_count > 0:
        parts.append(f"{packet.known_incomplete_count} incomplete")
    if packet.review_state == "partial":
        parts.insert(0, "Only part of this run could be reviewed")
    return [part + "." for part in parts]


def _question_guidance(codes: set[str]) -> tuple[str, str]:
    """Questions and optional examples, never answers or a claim about a source's use."""
    if "add_expectation" in codes:
        return (
            "What expected answer or checkable facts should the benchmark use for this question?",
            ("What is [measure] for [period]? Show the evidence for each claim. "
             "Save the expected answer separately as ground truth after checking it."),
        )
    if codes & {"review_expectation", "clarify_question", "check_definition", "check_calculation"}:
        return (
            "Which definition and calculation should the benchmark use for this measure?",
            "Using [definition], calculate [measure] for [period]. State what you included and excluded.",
        )
    if "compare_sources" in codes:
        return (
            "Would you like to compare the answer or review the expected source citation first?",
            "What is [measure] for [period]? Cite the source for the result and explain how you calculated it.",
        )
    if "verify_claims" in codes:
        return (
            "Which statement would you like to compare with its supporting evidence?",
            "What is [measure] for [period]? Separate the result from any explanation and cite evidence for each.",
        )
    return _CLARIFICATION, _WORDING


def _binding(
    packet: AdvisorEvidencePacket, handles: Sequence[str], destinations: Sequence[dict[str, Any]],
) -> dict[str, Any] | None:
    """Bind only the unique, cited server-side owner of the exact control, never a sibling or a label."""
    if len(destinations) != 1:
        return None
    (dest,) = destinations
    owners = [entry for entry in packet.entries.values() if dest in entry.destinations]
    if len(owners) != 1:
        return None
    (owner,) = owners
    if owner.is_holdout or owner.handle not in handles:
        return None
    if dest["kind"] == "suggestion":
        fix = dest.get("recommendation_id")
        if owner.kind != "fix" or owner.facts.get("recommendation_id") != fix:
            return None
        if packet.focus_recommendation_id not in (None, fix):
            return None
    else:
        question = dest.get("question_id")
        if owner.kind not in ("review", "question") or owner.facts.get("question_id") != question:
            return None
        if packet.focus_recommendation_id or packet.focus_question_id not in (None, question):
            return None
        if packet.focus_question_id and any(
            packet.selection.get(f"focus_{key}") != dest.get(key) for key in ("repeat_num", "turn_num")
        ):
            return None
    return {"handle": owner.handle, "destination": dict(dest)}


def _render_verified_content(
    *,
    intent: str,
    packet: AdvisorEvidencePacket,
    valid_handles: Sequence[str],
    verified_guides: Sequence[Mapping[str, str]],
    destinations: Sequence[dict[str, Any]],
) -> _RenderedContent:
    """Server-render 100% of factual claims directly from Task 3 official facts (NEVER arbitrary model prose)."""
    cited_entries = [packet.entries[h] for h in valid_handles]
    non_run_entries = [e for e in cited_entries if e.kind != "run"]

    if intent == "explain_policy_guidance":
        labels = ", ".join(g["citation_label"] for g in verified_guides)
        headline = [f"Compatible evaluation guidance ({labels}) applies to policy version {packet.policy_version}."]
    else:
        headline = _headline_sentences(packet)
        if intent == "explain_no_fixes" and packet.fix_count == 0:
            headline.append("No eligible Genie One fix was recorded for this run.")

    findings = {
        entry.handle: _finding_codes(entry)
        for entry in non_run_entries if not entry.is_holdout and entry.kind in ("question", "review")
    }
    clarification, wording = _question_guidance(set().union(*findings.values()))
    supporting_handles = valid_handles
    check_lines: list[str] = []
    if intent == "ask_clarification":
        check_lines.append(f"Clarifying question: {clarification}")
    elif intent == "explain_suggested_fix":
        check_lines.append("Review the linked suggested fix card and its recorded evidence before making any change.")
    elif intent == "explain_retest_outcome":
        check_lines.append(
            "Compare the committed before-run and retest-run verdicts on the same scope, asking group, and benchmark version."
        )
    elif intent == "explain_policy_guidance":
        check_lines.append("Use the compatible guide section above alongside the saved run evidence.")
    else:
        ground_truth = [
            h for h, codes in findings.items()
            if codes & {"add_expectation", "review_expectation", "clarify_question", "narrow_requirements"}
        ]
        sources = [h for h, codes in findings.items() if "compare_sources" in codes]
        if packet.clean_confirmed:
            check_lines.append("No follow-up review actions are required for this run.")
        elif ground_truth and sources:
            check_lines.append(
                "Review the missing or disputed benchmark ground truth first, and compare the cited sources against expected sources."
            )
        elif ground_truth:
            check_lines.append(
                "Confirm or narrow the saved benchmark ground truth before treating this as a Genie One defect."
            )
        elif sources:
            check_lines.append("Compare the recorded answer and cited sources against the expected sources.")
        else:
            flagged_fixes = [f for f in packet.entries.values() if f.kind == "fix" and any(
                packet.entries[h].facts.get("question_id") in (f.facts.get("question_ids") or ()) for h in findings)]
            title = _fix_title(flagged_fixes[0]) if len(flagged_fixes) == 1 else None
            if title:
                who = _OWNER_WORDS.get(str(flagged_fixes[0].facts.get("owner_role") or ""), "its owner")
                check_lines.append(f'Start with the suggested fix "{title}" for {who}. Once it is applied, run the '
                                   "benchmark again to see whether the flagged questions recover.")
            else:
                check_lines.append("Inspect the recorded answer evidence for each flagged question.")

        # A unique control need not support the first check. Resolve its finding
        # before narrowing the UI to one destination, independent of citation order.
        if packet.clean_confirmed:
            supporting_handles = ()
        elif ground_truth or sources:
            supporting_handles = ground_truth or sources
            kind = "ground_truth" if ground_truth else "sources"
            destinations = [d for d in destinations if d["kind"] == kind] if len(supporting_handles) == 1 else []
        elif len({packet.entries[h].facts["question_id"] for h in findings}) > 1:
            supporting_handles = ()

    if verified_guides and intent != "explain_policy_guidance":
        labels = ", ".join(g["citation_label"] for g in verified_guides)
        check_lines.append(f"Reference guidance: {labels}.")

    if intent == "suggest_question_wording":
        check_lines.append(f"Suggested wording (not applied): {wording} Nothing has been changed.")

    return _RenderedContent(
        headline=tuple(headline),
        run_handles=tuple(e.handle for e in cited_entries if e.kind == "run"),
        findings=tuple((e.handle, _describe_entry_facts(e, packet)) for e in non_run_entries),
        checks=tuple(check_lines),
        binding=_binding(packet, supporting_handles, destinations),
        suggested_wording=wording if intent == "suggest_question_wording" else None,
    )


def verify_advisor_reply(
    *,
    raw_text: str,
    turn_id: str,
    packet: AdvisorEvidencePacket,
    retrieved_guide_ids: Sequence[str],
) -> VerifiedReviewReply:
    """Verify a closed selection against official facts and independently qualified citation IDs.

    ``retrieved_guide_ids`` must come from the service's proof check, never raw stream metadata.
    """
    if any(handle != entry.handle for handle, entry in packet.entries.items()):
        # The index cannot prove even a fallback link if the entries have been crossed.
        return _unverified(turn_id, ["mismatched_evidence_handle"], [], [])
    candidate = _parse_candidate_json(raw_text)
    if candidate is None:
        return _build_fallback(packet, turn_id=turn_id, reasons=["invalid_structured_json"])

    intent = candidate.get("intent")
    evidence_refs = candidate.get("evidence_refs")
    guide_refs = candidate.get("guide_refs", [])
    summary = candidate.get("summary")
    note = candidate.get("note")
    next_kind = candidate.get("next")
    next_steps = candidate.get("next_steps", [])
    cand_pub_id = candidate.get("publication_id")
    clarification_q = candidate.get("clarification_question")
    suggested_wording = candidate.get("suggested_wording")

    errors: list[str] = []
    if not isinstance(intent, str) or intent not in CLOSED_ADVISOR_INTENTS:
        errors.append("unknown_intent")
    if not isinstance(evidence_refs, list) or not all(isinstance(x, str) for x in evidence_refs):
        errors.append("invalid_evidence_refs")
    if not isinstance(guide_refs, list) or not all(isinstance(x, str) for x in guide_refs):
        errors.append("invalid_guide_refs")
    if summary is not None and (not isinstance(summary, str) or len(summary) > 3000):
        errors.append("invalid_summary")
    if next_kind is not None and (not isinstance(next_kind, str) or next_kind not in _ALLOWED_DEST_KINDS):
        errors.append("invalid_next_destination")
    if not isinstance(next_steps, list):
        errors.append("invalid_next_steps")
    if cand_pub_id is not None and (not isinstance(cand_pub_id, str) or not cand_pub_id.strip()):
        errors.append("invalid_publication_id")
    if errors:
        return _build_fallback(packet, turn_id=turn_id, reasons=errors)

    assert isinstance(intent, str)
    assert isinstance(evidence_refs, list)
    assert isinstance(guide_refs, list)

    # 0. Stale publication guard
    if cand_pub_id is not None and cand_pub_id != packet.publication_id:
        return _build_fallback(packet, turn_id=turn_id, reasons=["stale_publication"])

    # 1. Evidence ref authorization check (EVERY cited handle MUST exist in caller's packet)
    valid_handles: list[str] = []
    for ref in evidence_refs:
        if ref not in packet.entries:
            return _build_fallback(
                packet, turn_id=turn_id, reasons=[f"unauthorized_or_unknown_evidence_ref:{ref}"]
            )
        if ref not in valid_handles:
            valid_handles.append(ref)

    if not valid_handles:
        return _build_fallback(packet, turn_id=turn_id, reasons=["missing_citations"])

    # 2. Never present an incomplete set of citations as support for a guide-dependent explanation.
    retrieved_set = set(retrieved_guide_ids)
    verified_guides: list[dict[str, str]] = []
    guide_error = None
    for gid in dict.fromkeys(guide_refs):
        if not packet.guidance_available:
            guide_error = f"guidance_unavailable:{packet.guidance_unavailable_reason}"
            break
        sec = packet.compatible_guides.get(gid)
        if sec is None:
            guide_error = f"incompatible_or_unknown_guide_ref:{gid}"
            break
        if gid not in retrieved_set:
            guide_error = f"unretrieved_guide_ref:{gid}"
            break
        verified_guides.append({
            "section_id": sec["section_id"],
            "citation_label": sec["citation_label"],
            "bundle_revision": sec["bundle_revision"],
        })
    if guide_error:
        verified_guides.clear()
        if intent not in _RESULT_INTENTS:
            return _build_fallback(
                packet, turn_id=turn_id, reasons=[guide_error], preferred_handles=valid_handles,
            )

    # 3. Intent & relationship verification against authoritative Task 3 facts
    cited_entries = [packet.entries[h] for h in valid_handles]
    cited_fix_entries = [e for e in cited_entries if e.kind == "fix"]
    cited_q_entries = [e for e in cited_entries if e.kind in ("question", "review")]
    cited_qids = {entry.facts["question_id"] for entry in cited_q_entries}

    if packet.identity_digest:
        # Every intent, including clarification and the fallback, is scoped to the original selection.
        qid, rid = packet.focus_question_id, packet.focus_recommendation_id
        if (qid and not rid and cited_qids != {qid}) or (qid and cited_qids - {qid}):
            return _build_fallback(packet, turn_id=turn_id, reasons=["focus_question_mismatch"])
        if rid and (len(cited_fix_entries) != 1 or cited_fix_entries[0].facts["recommendation_id"] != rid):
            return _build_fallback(packet, turn_id=turn_id, reasons=["focus_fix_mismatch"])
        if cited_fix_entries and (
                len(cited_fix_entries) != 1 or intent not in ("explain_suggested_fix", "explain_retest_outcome")
                or cited_qids - set(cited_fix_entries[0].facts["question_ids"])):
            return _build_fallback(packet, turn_id=turn_id, reasons=["unrelated_fix"])
        if intent == "explain_question_finding" and not any(
                _finding_codes(e) or e.facts.get("answer_verdict") for e in cited_q_entries):
            return _build_fallback(packet, turn_id=turn_id, reasons=["missing_question_finding"])
        if intent == "ask_clarification" and not qid and not rid:
            # A clarification on the run is not a selection of any one of its questions.
            valid_handles = [f"ev:run:{packet.run_id}"]

    if intent == "explain_no_fixes":
        if not valid_handles:
            return _build_fallback(packet, turn_id=turn_id, reasons=["missing_evidence_for_intent"])
        if packet.fix_count is None:
            return _build_fallback(packet, turn_id=turn_id, reasons=["fix_count_unavailable"])
        if packet.fix_count > 0:
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["omitted_eligible_fix"],
                preferred_handles=valid_handles,
            )

    elif intent == "explain_suggested_fix":
        if not packet.fix_count or not cited_fix_entries:
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["missing_authorized_fix_ref"],
                preferred_handles=valid_handles,
            )
        if (
            packet.focus_recommendation_id
            and f"ev:fix:{packet.focus_recommendation_id}" in packet.entries
            and f"ev:fix:{packet.focus_recommendation_id}" not in valid_handles
        ):
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["focus_fix_mismatch"],
                preferred_handles=[f"ev:fix:{packet.focus_recommendation_id}"],
            )

    elif intent == "explain_retest_outcome":
        if not cited_fix_entries:
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["missing_retest_fix_ref"],
                preferred_handles=valid_handles,
            )
        if not packet.selection.get("focus_retest_run_id") or not all(
            e.facts.get("has_retest") and isinstance(e.facts.get("verification"), Mapping)
            for e in cited_fix_entries
        ):
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["missing_retest_evidence"],
                preferred_handles=valid_handles,
            )
        if (
            packet.focus_recommendation_id
            and f"ev:fix:{packet.focus_recommendation_id}" in packet.entries
            and f"ev:fix:{packet.focus_recommendation_id}" not in valid_handles
        ):
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["focus_fix_mismatch"],
                preferred_handles=[f"ev:fix:{packet.focus_recommendation_id}"],
            )

    elif intent in ("explain_question_finding", "suggest_question_wording"):
        if not cited_q_entries:
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["missing_question_ref"],
                preferred_handles=valid_handles,
            )
        if intent == "suggest_question_wording" and any(e.is_holdout for e in cited_q_entries):
            return _build_fallback(packet, turn_id=turn_id, reasons=["held_out_question"], preferred_handles=valid_handles)
        if len(cited_qids) > 1:
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["swapped_question_reference"],
                preferred_handles=valid_handles,
            )
        if packet.focus_question_id:
            focus_handles = [
                h
                for h in (question_handle("question", packet.focus_question_id), question_handle("review", packet.focus_question_id))
                if h in packet.entries
            ]
            if focus_handles and packet.focus_question_id not in cited_qids:
                return _build_fallback(
                    packet,
                    turn_id=turn_id,
                    reasons=["focus_question_mismatch"],
                    preferred_handles=focus_handles,
                )

    elif intent == "explain_policy_guidance":
        if not verified_guides:
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["missing_guide_citations"],
                preferred_handles=valid_handles,
            )

    else:
        if not valid_handles:
            return _build_fallback(packet, turn_id=turn_id, reasons=["missing_evidence_for_intent"])

    # 4. Legacy next_steps may select a kind, never a label, URL or another target.
    for step in next_steps:
        if isinstance(step, Mapping) and "url" in step:
            return _build_fallback(
                packet,
                turn_id=turn_id,
                reasons=["unverified_external_url_in_next_steps"],
                preferred_handles=valid_handles,
            )
        if (not isinstance(step, Mapping) or set(step) != {"kind"}
                or not isinstance(step["kind"], str) or step["kind"] not in _ALLOWED_DEST_KINDS):
            return _build_fallback(packet, turn_id=turn_id, reasons=["invalid_next_steps"], preferred_handles=valid_handles)

    # 5. Bind any fallback to the authorized selection, not an unrelated first question.
    if candidate.keys() - _CANDIDATE_FIELDS:
        errors.append("unknown_candidate_field")
    if clarification_q is not None and (intent != "ask_clarification" or clarification_q != _CLARIFICATION):
        errors.append("invalid_clarification_question")
    if suggested_wording is not None and (intent != "suggest_question_wording" or suggested_wording != _WORDING):
        errors.append("invalid_suggested_wording")
    # Accept only a server-reproducible summary. Regexes explain rejections, never approve them.
    if summary and summary != " ".join(_headline_sentences(packet)) and not (
        intent == "explain_no_fixes" and not packet.identity_digest and not packet.restricted_present
        and summary == _legacy_no_fix_summary(cited_entries)
    ):
        reasons = _check_prose_contradictions(summary, packet=packet, cited_entries=cited_entries)
        errors.extend(reasons or ["unverified_summary"])
    if errors:
        if guide_error:
            errors.append(guide_error)
        return _build_fallback(packet, turn_id=turn_id, reasons=errors, preferred_handles=valid_handles)

    # 6. Server-resolved citations & typed UI destinations (NEVER trusting model-generated links!)
    evidence_citations = [
        {"handle": h, "label": packet.entries[h].label}
        for h in valid_handles
    ]
    ui_elements: list[dict[str, Any]] = []
    seen_dests: set[tuple[str, str | None, str | None]] = set()
    for h in valid_handles:
        entry = packet.entries[h]
        if entry.is_holdout:
            continue
        for d in entry.destinations:
            key = (str(d["kind"]), d.get("question_id"), d.get("recommendation_id"))
            if key not in seen_dests:
                seen_dests.add(key)
                ui_elements.append(dict(d))

    # Promote candidate's requested `next` kind to primary position ONLY if it is in our authorized destinations
    requested = ([next_kind] if next_kind else []) + [step["kind"] for step in next_steps]
    if set(requested) - {d["kind"] for d in ui_elements}:
        return _build_fallback(packet, turn_id=turn_id, reasons=["invalid_next_destination"], preferred_handles=valid_handles)
    if requested:
        ui_elements.sort(key=lambda d: d["kind"] != requested[0])
    if packet.identity_digest and cited_fix_entries:
        if set(requested) - {"suggestion"}:
            return _build_fallback(packet, turn_id=turn_id, reasons=["invalid_next_destination"])
        ui_elements = [d for d in ui_elements if d["kind"] == "suggestion"]
    if (packet.identity_digest and requested) or intent in ("ask_clarification", "suggest_question_wording"):
        ui_elements = ui_elements[:1]

    # 7. Server-render ALL factual content directly from Task 3 official facts!
    rendered_content = _render_verified_content(
        intent=intent,
        packet=packet,
        valid_handles=valid_handles,
        verified_guides=verified_guides,
        destinations=ui_elements,
    )
    if packet.identity_digest:
        binding = rendered_content.binding
        ui_elements = [binding["destination"]] if binding else ui_elements[:1]

    message = {
        "role": "assistant",
        "turn_id": turn_id,
        "content": rendered_content.legacy(),
        "verified": True,
        "evidence_citations": evidence_citations,
        "guide_citations": verified_guides,
        "ui_elements": ui_elements,
    }
    kept_note = _verified_note(note, intent=intent, packet=packet, cited_entries=cited_entries)
    if kept_note is not None:
        message["note"] = kept_note
    return VerifiedReviewReply(
        verified=True,
        failure_reasons=(),
        message=message,
        evidence_handles_used=tuple(valid_handles),
        # A clarification has no independent next check; never invent one for layout.
        parts=None if intent == "ask_clarification" else rendered_content,
    )


def filter_review_sse_event(
    event: Mapping[str, Any], *, projection: VerifiedReviewReply | None = None,
) -> dict[str, Any] | None:
    """Strict pre-wire SSE event allowlist filter.

    ONLY allows: ``session``, ``activity``, ``heartbeat``, one validated ``message``, ``error``, ``done``.
    DROPS raw model deltas (``message_delta``), ``thinking``, ``reasoning``, ``tool_call``, ``tool_result``,
    raw SQL, tables, and any unexpected keys before bytes hit the wire!
    """
    etype = str(event.get("event") or "")
    data = event.get("data")
    if etype not in ALLOWED_REVIEW_SSE_EVENTS or not isinstance(data, Mapping):
        return None

    if etype == "session":
        sid = data.get("session_id")
        return {"event": "session", "data": {"session_id": str(sid)}} if sid else None

    if etype == "activity":
        label = str(data.get("label") or "")
        if label not in ALLOWED_ACTIVITY_LABELS:
            return None
        return {"event": "activity", "data": {"label": label}}

    if etype == "heartbeat":
        return {"event": "heartbeat", "data": {"status": "waiting"}}

    if etype == "message":
        if "blocks" in data:
            return None
        allowed_fields = {
            "role",
            "turn_id",
            "content",
            "verified",
            "evidence_citations",
            "guide_citations",
            "ui_elements",
            "note",
        }
        cleaned = {k: data[k] for k in allowed_fields if k in data}
        if cleaned.get("role") != "assistant" or "content" not in cleaned or "turn_id" not in cleaned:
            return None
        if projection is not None:
            try:
                cleaned = projection.project(cleaned)
            except ValueError:
                return None
        return {"event": "message", "data": cleaned}

    if etype == "error":
        return {
            "event": "error",
            "data": {
                "code": str(data.get("code") or "advisor_error"),
                "message": str(data.get("message") or "The review assistant couldn't complete this request."),
            },
        }

    if etype == "done":
        return {
            "event": "done",
            "data": {
                "turn_id": str(data.get("turn_id") or ""),
                "status": str(data.get("status") or "completed"),
                "needs_continuation": False,
            },
        }

    return None
