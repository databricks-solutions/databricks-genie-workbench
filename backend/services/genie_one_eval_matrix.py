"""The persona x domain matrix, read from the stored persona outcomes.

The outcome of each persona's ask is the engine's rule (scorers/persona.py), stored as the persona_outcome check
(repeat 0, keyed on persona, uc 1.41). This module never re-judges an answer: it counts those rows into cells. A
question counts in each column of its domains, and in the cross-domain cell when it has more than one domain. A
persona whose question names no expectation for it isn't counted there at all.

Computed from Delta by the backend without importing the engine; the check ID is mirrored from the engine and
a backend test keeps the two equal.
"""

from __future__ import annotations

import json
from collections.abc import Iterable

from backend.models import MatrixCell, MatrixRow, PersonaMatrix
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_results import READY_STATUSES, run_personas
from backend.services.genie_one_eval_settings import EvalSettings

BASE = "base"  # the evaluation identity's own asks; a run with no personas has one row, this one
EVALUABLE = frozenset({"pass", "fail"})
QuestionSpec = tuple[str, tuple[str, ...], tuple[str, ...]]  # (question_id, domains, personas that expect it)


def question_spec(question_id: str, expectations_json: str | None) -> QuestionSpec:
    """A question's domains and the personas its expectations name, read from its stored document."""
    doc = json.loads(expectations_json or "{}")
    domains = tuple(dict.fromkeys(doc.get("domains") or []))
    personas = tuple((doc.get("personas") or {}).keys())
    return question_id, domains, personas


def _cell(persona: str, domain: str | None, question_ids: list[str], outcomes: dict[tuple[str, str], str]) -> MatrixCell:
    evaluable = [q for q in question_ids if outcomes.get((q, persona)) in EVALUABLE]
    if not evaluable:
        return MatrixCell(persona=persona, domain=domain, status="no_evaluable", value=None, evaluable=0,
                          total=len(question_ids))
    passed = sum(1 for q in evaluable if outcomes[(q, persona)] == "pass")
    return MatrixCell(persona=persona, domain=domain, status="computed", value=passed / len(evaluable),
                      evaluable=len(evaluable), total=len(question_ids))


def _asked(specs: list[QuestionSpec], outcomes: dict[tuple[str, str], str]) -> list[QuestionSpec]:
    """api 1.209: each question's personas: those its document names and those that asked it (a persona_outcome
    row keyed on it; benchmark 1.68 asks every question as every registered persona, and its questions name none)."""
    asked: dict[str, list[str]] = {}
    for question_id, persona in outcomes:
        if persona != BASE:
            asked.setdefault(question_id, []).append(persona)
    return [(q, ds, tuple(dict.fromkeys([*ps, *sorted(asked.get(q, []))]))) for q, ds, ps in specs]


def build(run_id: str, status: str, ready: bool, questions: Iterable[QuestionSpec],
          outcomes: dict[tuple[str, str], str], reasons: dict[tuple[str, str], str | None] | None = None,
          access_reasons: dict[str, str | None] | None = None) -> PersonaMatrix:
    """The matrix from the questions and the persona outcomes (question_id, persona) -> outcome. Pure: the reads are
    the caller's. Until grading finishes, ready is false and the matrix is empty. PX2 (api 1.209): ``reasons`` are the
    outcome rows' reasons (a not evaluable row's are counted on its persona's row) and ``access_reasons`` each persona's
    access code (RunPersona.access_reason)."""
    if not ready:
        return PersonaMatrix(run_id=run_id, status=status, ready=False, domains=[], rows=[], cross_domain=[])
    specs = _asked(list(questions), outcomes)
    reasons = reasons or {}
    access_reasons = access_reasons or {}
    # A question with two or more domains
    # counts in each domain column it touches and in the cross-domain cell, once per cell. The cross-domain cells are
    # one per persona (api 1.86), shown as a trailing column.
    domains = sorted({d for _, ds, _ in specs for d in ds})
    persona_ids = sorted({p for _, _, ps in specs for p in ps}) or [BASE]
    rows: list[MatrixRow] = []
    cross: list[MatrixCell] = []
    overall: list[MatrixCell] = []
    for persona in persona_ids:
        mine = [q for q, _, ps in specs if persona in ps]
        cells = [_cell(persona, d, [q for q, ds, ps in specs if d in ds and persona in ps], outcomes)
                 for d in domains]
        cross_cell = _cell(persona, None, [q for q, ds, ps in specs if len(ds) > 1 and persona in ps], outcomes)
        all_cell = _cell(persona, None, mine, outcomes)  # Every question, so a set with no domains still shows
        cross.append(cross_cell)
        overall.append(all_cell)
        why: dict[str, int] = {}
        for q in mine:
            if outcomes.get((q, persona)) not in EVALUABLE:
                reason = reasons.get((q, persona)) or "not_graded"
                why[reason] = why.get(reason, 0) + 1
        rows.append(MatrixRow(persona=persona, not_evaluable=all(c.evaluable == 0 for c in [*cells, cross_cell, all_cell]),
                              cells=cells, access_reason=access_reasons.get(persona), not_evaluable_reasons=why))
    return PersonaMatrix(run_id=run_id, status=status, ready=True, domains=domains, rows=rows, cross_domain=cross,
                         overall=overall)


def run_matrix(settings: EvalSettings, run_id: str) -> PersonaMatrix | None:
    """GET /runs/{run_id}/matrix: the run's persona x domain matrix, or None for an unknown run."""
    row = store.run_row(settings, run_id)
    if row is None:
        return None
    ready = row["status"] in READY_STATUSES
    if not ready:
        return build(run_id, row["status"], False, [], {})
    specs = [question_spec(r["question_id"], r.get("expectations_json")) for r in store.question_expectations(settings, run_id)]
    found = store.persona_outcome_rows(settings, run_id)
    outcomes = {(r["question_id"], r["persona"]): r["outcome"] for r in found}
    reasons = {(r["question_id"], r["persona"]): r.get("reason") for r in found}
    persona_ids = sorted({p for _, p in outcomes if p != BASE})
    access = {p.persona_id: p.access_reason for p in run_personas(settings, row, persona_ids)}
    return build(run_id, row["status"], True, specs, outcomes, reasons, access)
