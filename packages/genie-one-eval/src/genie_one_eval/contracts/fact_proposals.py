"""Facts proposed from an answer graded Right.

A Right answer's whole text became the question's expected answer, and the correctness judge then required every
sentence of it, incidental ones included. These proposals let the author keep a few checkable facts instead. They
are deterministic and make no model call:

- Only the answer's lead: its headline and the prose before the first table, list or labelled section ("Things to
  check:", "What this covers:"). Table rows are never read.
- A sentence is a candidate when facts_match can check it (contracts/checkable.py) through a value it states: a number
  that isn't part of a word such as Q3 or 7-Eleven, or a non-blank double-quoted value. Offers, refusals and
  questions are skipped. An answer that corrects itself proposes nothing.
- The headline first, then explicit comparisons, then the rest in order; each must add a value not yet covered; at
  most four. Each proposal is the sentence's own text without Markdown emphasis: nothing is reworded or invented.

Nothing is saved here. The author confirms, edits or removes each proposal.
"""

from __future__ import annotations

import re

from genie_one_eval.contracts.checkable import NUMBER, QUOTED, checkable_fact

MAX_PROPOSALS = 4
FACT_MAX_CHARS = 1000

_SELF_CORRECTION = re.compile(r"\bcorrection\b|\bsorry\b|\bi mean\b|\bi meant\b|\bactually,? (?:it|they|that)\b", re.IGNORECASE)
_SKIP = re.compile(r"\bif you (?:meant|want|need|prefer)\b|\btell me\b|\blet me know\b|\bwould you like\b|\bi can\b|"
                   r"\bi could\b|\bi'll\b|\bi will\b|\bi can['’]?t\b|\bi cannot\b|\bi couldn['’]?t\b|\bunable to\b",
                   re.IGNORECASE)
_COMPARISON = re.compile(r"\b(?:than|versus|vs\.?|compared|higher|lower|up|down|increase[ds]?|decrease[ds]?|grew|"
                         r"fell|rose|change[ds]?|same (?:dates|period|quarter|month))\b|%", re.IGNORECASE)
_SECTION = re.compile(r"^(?:[-*+]\s|\d+[.)]\s|\|)|^\*\*[^*]+:\*\*|^[A-Z][^.!?]{0,40}:\s*$")
_EMPHASIS = re.compile(r"\*\*|__|`")
_SENTENCE = re.compile(r"(?<=[.!?])\s+(?=[\"“(A-Z0-9$€£¥+−-])")


def _lead(answer: str) -> list[str]:
    """The headline and the prose before the first table, list or labelled section, one cleaned line each."""
    lines: list[str] = []
    for raw in answer.splitlines():
        line = raw.strip()
        if not line:
            continue
        if _SECTION.match(line):
            break
        heading = line.startswith("#")
        if heading and lines:
            break
        lines.append(_EMPHASIS.sub("", line.lstrip("#").strip()))
    return lines


def _values(text: str) -> set[str]:
    """The values a sentence states: numbers that stand alone (not part of a word), and quoted values."""
    found = {q.strip() for q in QUOTED.findall(text) if q.strip()}
    bare = QUOTED.sub(" ", text)
    for match in NUMBER.finditer(bare):
        before = bare[match.start() - 1] if match.start() > 0 else " "
        after = bare[match.end():match.end() + 2]
        if before.isalpha() or (after[:1] == "-" and after[1:2].isalpha()) or after[:1].isalpha():
            continue
        found.add(match.group(0).strip())
    return found


def propose_facts(answer: str) -> list[str]:
    """Up to MAX_PROPOSALS checkable facts drawn from the answer's own sentences, best first; [] when none qualify."""
    text = answer or ""
    if _SELF_CORRECTION.search(text):
        return []
    sentences = [s.strip() for line in _lead(text) for s in _SENTENCE.split(line) if s.strip()]
    candidates = [
        (index, s) for index, s in enumerate(sentences)
        if len(s) <= FACT_MAX_CHARS and not s.endswith("?") and not _SKIP.search(s) and checkable_fact(s) and _values(s)
    ]
    ranked = sorted(candidates, key=lambda item: (item[0] != 0, not _COMPARISON.search(item[1]), item[0]))
    chosen: list[str] = []
    covered: set[str] = set()
    for _, sentence in ranked:
        values = _values(sentence)
        if values <= covered:
            continue
        chosen.append(sentence)
        covered |= values
        if len(chosen) == MAX_PROPOSALS:
            break
    order = {s: i for i, s in candidates}
    return sorted(chosen, key=lambda s: (s != ranked[0][1] if ranked else False, order[s]))
