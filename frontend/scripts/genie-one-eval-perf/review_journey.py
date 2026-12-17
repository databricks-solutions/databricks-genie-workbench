"""Task 8 / Section 11: Offline Chrome two-flight diagnosis & safe benchmark repair journey.

Compiled UI (`frontend/dist`), offline Chrome (`--host-resolver-rules=MAP * ~NOTFOUND`,
`offline=True`), synthetic API replies only. Rejects any unexpected API request or WebSocket.

From the repo root:
  python3 -B frontend/scripts/genie-one-eval-perf/review_journey.py \\
    --dist frontend/dist --out /tmp/g1e-review-journey --verify

For the two-attempt engine → FastAPI journey, run ./scripts/test.sh tests/journeys/test_review_journey.py
first, then add --recorded legacy or --recorded published to the Chrome command.
"""

import argparse
import asyncio
import json
import mimetypes
from hashlib import sha256
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit
from uuid import UUID

import fixtures as fx
import measure
from playwright.async_api import Error, async_playwright, expect

RUN = str(UUID(int=42, version=4))
CTRL_RUN = str(UUID(int=43, version=4))
DRAFT_ID = "00000000000040008000000000000042"
Q1_ID = "q_flight_y1"
Q2_ID = "q_flight_y2"
Q1_TEXT = "How many flights departed in Year 1?"
Q2_TEXT = "What was total Year 2 flight revenue?"
CTRL_FIX_ID = sha256(b"flight net revenue fix").hexdigest()
CTRL_TARGET = f"page:{UUID(int=202, version=4)}"
BENCH_ID = "flights"
DATASET = "demo.lab.benchmark_flights__b1"
STAMP = "2026-12-14T10:00:00Z"
GROUP = "Flights Analysts"
HOME = "/?view=genie-one-eval"

FLIGHT_LAYOUTS = ("two_flight", "phone", "short_phone", "tablet", "zoom_layout")
CASES = (*FLIGHT_LAYOUTS, "supported_fix_removed", "dark_narrow", "withheld", "unavailable")


class ReviewStory:
    """Deterministic intercepted API story for the two-flight & control journeys."""

    def __init__(self, case: str, *, recorded: dict | None = None) -> None:
        self.case = case
        self.recorded = recorded
        self.replayed: set[str] = set()
        self.calls: list[tuple[str, str, int]] = []
        self.release_benchmarks = asyncio.Event()
        self.release_benchmarks.set()
        self.draft_revision = 1
        self.saved_version = 1
        self.evidence_removed = False
        self.q2_draft_answer = ""
        self.q2_draft_facts: list[str] = []

    def _flights_review(self) -> dict:
        return {
            "state": "complete",
            "clean_confirmed": False,
            "question_count": 2,
            "incomplete_count": 0,
            "items": [
                {
                    "question_id": Q1_ID,
                    "question_label": Q1_TEXT,
                    "primary": "investigate",
                    "reasons": [
                        {
                            "direction": "investigate",
                            "code": "check_answer_difference",
                            "check_id": "correctness",
                            "asker_ref": "base",
                        },
                        {
                            "direction": "investigate",
                            "code": "compare_sources",
                            "check_id": "citation_match",
                            "asker_ref": "base",
                            "answer_passed": False,
                        },
                    ],
                },
                {
                    "question_id": Q2_ID,
                    "question_label": Q2_TEXT,
                    "primary": "improve_benchmark",
                    "reasons": [
                        {
                            "direction": "improve_benchmark",
                            "code": "add_expectation",
                            "check_id": "facts_match",
                            "asker_ref": "base",
                        },
                        {
                            "direction": "investigate",
                            "code": "verify_claims",
                            "check_id": "groundedness",
                            "asker_ref": "base",
                        },
                    ],
                },
            ],
        }

    def _flights_run(self) -> dict:
        accuracy = {"value": 0.0, "evaluable": 1, "total": 2}
        headline = {
            **accuracy,
            "right": 0,
            "partial": False,
            "reason": None,
            "consistent": 1,
            "consistency_evaluable": 1,
            "not_evaluable": 1,
            "not_evaluable_by_reason": {"no_expected_answer": 1},
            "wrong_question_ids": [Q1_ID],
        }
        return {
            "run_id": RUN,
            "status": "succeeded",
            "phase": "publish",
            "benchmark_id": BENCH_ID,
            "dataset_ref": DATASET,
            "question_set_ref": DATASET,
            "question_set_name": "Flights Q1-Q2 · v1",
            "question_set_version": "v1",
            "set_kind": "target",
            "started_at": STAMP,
            "finished_at": "2026-12-14T10:02:00Z",
            "triggered_by": GROUP,
            "eval_identity": "group",
            "eval_principal_name": GROUP,
            "personas": [],
            "repeats": 1,
            "questions_total": 2,
            "questions_passed": 0,
            "questions_evaluable": 1,
            "asks_completed": 2,
            "asks_failed": 0,
            "answer_accuracy": accuracy,
            "headline": headline,
            "vs_baseline": None,
            "fixes_waiting": {"curator": 0},
        }

    def _ctrl_run(self) -> dict:
        accuracy = {"value": 0.5, "evaluable": 2, "total": 2}
        headline = {
            **accuracy,
            "right": 1,
            "partial": False,
            "reason": None,
            "consistent": 1,
            "consistency_evaluable": 1,
            "not_evaluable": 0,
            "not_evaluable_by_reason": {},
            "wrong_question_ids": [Q1_ID],
        }
        return {
            **self._flights_run(),
            "run_id": CTRL_RUN,
            "questions_passed": 1,
            "questions_evaluable": 2,
            "answer_accuracy": accuracy,
            "headline": headline,
            "fixes_waiting": {"curator": 0 if self.evidence_removed else 1},
        }

    def _ctrl_rec(self) -> dict:
        effect = {"schema_version": 1, "question_ids": [Q1_ID]}
        return {
            "recommendation_id": CTRL_FIX_ID,
            "run_id": CTRL_RUN,
            "theme_id": None,
            "category": "conflicting_definitions",
            "lever": "page",
            "action": "consolidate_pages",
            "target_ref": CTRL_TARGET,
            "owner_role": "curator",
            "owner_ref": GROUP,
            "fix_state": "proposed",
            "confidence": "Likely",
            "proposed_content": "# Net flight revenue\n\nExclude cancelled legs.",
            "evidence": {
                **effect,
                "category": "conflicting_definitions",
                "step": 2,
                "items": [{"kind": "citation", "ref": CTRL_TARGET, "detail": "Conflicting definition"}],
            },
            "expected_effect": effect,
            "reach": "asset",
            "prerequisites": {"schema_version": 1, "items": []},
            "verification_status": "pending",
            "rank_score": None,
            "open_asset_url": None,
            "artifact": {"media_type": "text/markdown", "filename": f"page-{CTRL_FIX_ID[:12]}.md"},
            "source_questions": [
                {"question_id": Q1_ID, "text": Q1_TEXT, "run_id": CTRL_RUN, "run_started_at": STAMP}
            ],
        }

    def _q1_detail(self) -> dict:
        trace = "tr-" + "1" * 32
        obs = {
            "repeat": 1,
            "status": "completed",
            "deep_link": None,
            "citations": [{"kind": "table", "ref": "demo.aviation.flights_summary", "name": "flights_summary"}],
            "error_code": None,
            "final_answer": "Year 1 had 12,400 departures from the summary view.",
            "asked_at": STAMP,
            "latency_ms": 950,
            "error": None,
            "observed": True,
            "handoff": None,
            "query_items": [],
            "scores": [
                {
                    "check_id": "correctness",
                    "outcome": "fail",
                    "reason": "Expected source table was not cited.",
                    "repeat": 1,
                    "grader_kind": "ai",
                    "grader_ref": "correctness@1",
                    "probability": None,
                    "evidence": None,
                    "trace_id": trace,
                },
                {
                    "check_id": "citation_match",
                    "outcome": "fail",
                    "reason": "Expected canonical flights table.",
                    "repeat": 1,
                    "grader_kind": "deterministic",
                    "grader_ref": "citation_match@1",
                    "probability": None,
                    "evidence": None,
                    "trace_id": trace,
                },
            ],
            "trace_id": trace,
            "trace_status": "ok",
            "path": [],
            "path_reasons": [],
            "missing": [],
        }
        return {
            "run_id": RUN,
            "question_id": Q1_ID,
            "question": Q1_TEXT,
            "kind": "target",
            "outcome": "fail",
            "answer_outcome": "fail",
            "inconsistent": False,
            "repeats_errored": 0,
            "persona": "base",
            "checks": [
                {"check_id": "correctness", "outcome": "fail", "reason": None},
                {"check_id": "citation_match", "outcome": "fail", "reason": None},
            ],
            "repeats": [obs],
            "diagnosis": None,
            "ground_truth": {
                "expected_answer": "12,400 departures in Year 1.",
                "expected_facts": ["12,400 departures in Year 1"],
                "expected_sources": [{"kind": "table", "ref": "demo.aviation.flights_canonical", "name": "flights_canonical"}],
            },
            "recommendation_ids": [],
            "not_evaluable_reason": None,
            "review_findings": self._flights_review()["items"][0]["reasons"],
        }

    def _q2_detail(self) -> dict:
        trace = "tr-" + "2" * 32
        obs = {
            "repeat": 1,
            "status": "completed",
            "deep_link": None,
            "citations": [],
            "error_code": None,
            "final_answer": "Year 2 flight revenue was approximately $8.4M across all domestic routes.",
            "asked_at": STAMP,
            "latency_ms": 1050,
            "error": None,
            "observed": True,
            "handoff": None,
            "query_items": [],
            "scores": [
                {
                    "check_id": "groundedness",
                    "outcome": "fail",
                    "reason": "Supporting claims could not be verified.",
                    "repeat": 1,
                    "grader_kind": "ai",
                    "grader_ref": "groundedness@1",
                    "probability": None,
                    "evidence": None,
                    "trace_id": trace,
                },
            ],
            "trace_id": trace,
            "trace_status": "ok",
            "path": [],
            "path_reasons": [],
            "missing": [],
        }
        return {
            "run_id": RUN,
            "question_id": Q2_ID,
            "question": Q2_TEXT,
            "kind": "target",
            "outcome": "not_evaluable",
            "answer_outcome": None,
            "inconsistent": False,
            "repeats_errored": 0,
            "persona": "base",
            "checks": [
                {"check_id": "groundedness", "outcome": "fail", "reason": None},
            ],
            "repeats": [obs],
            "diagnosis": None,
            "ground_truth": {"expected_answer": None, "expected_facts": [], "expected_sources": []},
            "recommendation_ids": [],
            "not_evaluable_reason": "no_ground_truth",
            "review_findings": self._flights_review()["items"][1]["reasons"],
        }

    def _draft_doc(self) -> dict:
        return {
            "draft_id": DRAFT_ID,
            "name": "Flights Q1-Q2",
            "benchmark_id": BENCH_ID,
            "source_ref": DATASET,
            "revision": self.draft_revision,
            "updated_at": STAMP,
            "items": [
                {
                    "question_id": Q1_ID,
                    "question": Q1_TEXT,
                    "expected_answer": "12,400 departures in Year 1.",
                    "expected_facts": ["12,400 departures in Year 1"],
                    "expected_sources": [],
                },
                {
                    "question_id": Q2_ID,
                    "question": Q2_TEXT,
                    "expected_answer": self.q2_draft_answer or None,
                    "expected_facts": list(self.q2_draft_facts),
                    "expected_sources": [],
                },
            ],
        }

    def reply(self, method: str, url: str, raw: str | None, assets: dict):
        if not url.startswith(fx.ORIGIN + "/"):
            raise ValueError("blocked_origin")
        u = urlsplit(url)
        path = u.path
        query = dict(parse_qsl(u.query, keep_blank_values=True))

        # Static assets and HTML shell
        if method == "GET" and not path.startswith("/api/"):
            if path in assets:
                return 200, assets[path]
            if measure.FONT.fullmatch(path):
                return 404, None
            if path == "/":
                return 200, assets["/index.html"]
            raise ValueError(f"unhandled_asset:{path}")

        resource = path + (f"?{u.query}" if u.query else "")
        if self.recorded is not None and path.startswith(f"{fx.API}/runs/"):
            suffix = resource.removeprefix(f"{fx.API}/runs/{RUN}")
            if method != "GET" or suffix not in self.recorded:
                raise ValueError(f"unrecorded_run_request:{resource}")
            self.replayed.add(suffix)
            status, body = 200, self.recorded[suffix]
        else:
            status, body = self._api(method, path, query, raw)
        self.calls.append((method, resource, status))
        return status, body

    def _api(self, method: str, path: str, query: dict, raw: str | None):
        api = fx.API
        if method == "GET":
            if path == "/api/auth/me":
                return 200, {"email": "reviewer@example.invalid", "is_admin": False, "auth_source": "obo", "groups": [GROUP]}
            if path == "/api/settings":
                return 200, {}
            if path == "/api/models":
                return 200, [{"name": "default-model", "displayName": "Default model", "isDefault": True}]
            if path == api + "/availability":
                return 200, {"enabled": True, "configured": True}
            if path == api + "/config":
                return 200, {
                    "enabled": True,
                    "configured": True,
                    "catalog": "demo",
                    "schema": "genie_one_eval",
                    "job_id": 1,
                    "can_start": True,
                    "group_configured": True,
                    "grants": [],
                }
            if path == api + "/scopes":
                return 200, []
            if path == api + "/owners":
                return 200, {"domains": []}

            bench = {
                "benchmark_id": BENCH_ID,
                "name": "Flights Q1-Q2",
                "source": "authored",
                "origin": "chat",
                "scope_id": None,
                "owner": GROUP,
                "question_set_ref": DATASET,
                "latest_version": self.saved_version,
                "created_at": STAMP,
                "saved_at": STAMP,
            }
            latest = {
                "run_id": RUN,
                "started_at": STAMP,
                "status": "succeeded",
                "headline": {"value": 0.0, "evaluable": 1, "total": 2},
                "fixes_waiting": 0,
            }
            if path == api + "/benchmarks":
                return 200, [bench] if query == {"runs": "false"} else [{**bench, "latest_run": latest}]
            if path == f"{api}/benchmarks/{BENCH_ID}/versions":
                return 200, [
                    {
                        "benchmark_id": BENCH_ID,
                        "version": v,
                        "item_count": 2,
                        "dataset_ref": f"demo.lab.benchmark_flights__b{v}",
                        "created_at": STAMP,
                    }
                    for v in range(1, self.saved_version + 1)
                ]
            if path == f"{api}/benchmarks/{BENCH_ID}/versions/{self.saved_version}/items":
                return 200, self._draft_doc()["items"]
            if path == api + "/question-sets":
                return 200, [
                    {
                        "name": "Flights Q1-Q2 · v1",
                        "ref": DATASET,
                        "source": "dataset",
                        "scope": None,
                        "version": "v1",
                        "kind": "target",
                        "question_count": 2,
                        "error": None,
                    }
                ]
            if path == api + "/runs":
                if self.recorded is not None:
                    return 200, [self.recorded[""]["run"]]
                return 200, [self._flights_run()] if self.case != "supported_fix_removed" else [self._ctrl_run()]

            # Flights run endpoints
            if path == f"{api}/runs/{RUN}":
                rows = [
                    {
                        "question_id": Q1_ID,
                        "question": Q1_TEXT,
                        "kind": "target",
                        "outcome": "fail",
                        "answer_outcome": "fail",
                        "inconsistent": False,
                        "repeats_errored": 0,
                        "repeats": [{"repeat": 1, "status": "completed", "deep_link": None, "citations": [], "error_code": None}],
                        "checks": [{"check_id": "correctness", "outcome": "fail", "reason": None}],
                    },
                    {
                        "question_id": Q2_ID,
                        "question": Q2_TEXT,
                        "kind": "target",
                        "outcome": "not_evaluable",
                        "answer_outcome": None,
                        "inconsistent": False,
                        "repeats_errored": 0,
                        "repeats": [{"repeat": 1, "status": "completed", "deep_link": None, "citations": [], "error_code": None}],
                        "checks": [{"check_id": "groundedness", "outcome": "fail", "reason": None}],
                    },
                ]
                return 200, {"run": self._flights_run(), "questions": rows, "asks_failed": 0, "job_run_url": None, "error": None}
            if path == f"{api}/runs/{RUN}/scorecard":
                return 200, {
                    "run_id": RUN,
                    "status": "succeeded",
                    "ready": True,
                    "provisional": False,
                    "uncalibrated_questions": 0,
                    "misses_total": 1,
                    "measures": [
                        {
                            "id": "answer_accuracy",
                            "label": "Answer accuracy",
                            "unit": "questions",
                            "value": 0.0,
                            "evaluable": 1,
                            "total": 2,
                            "status": "computed",
                            "failed_question_ids": [Q1_ID],
                        }
                    ],
                    "misses_by_layer": [],
                    "cost": {
                        "genie_calls": 2,
                        "warehouse_statements": 0,
                        "grader_calls": {"ai": 2},
                        "actual_status": "pending",
                        "actual_reason": "Pending",
                        "dbus": None,
                        "list_cost_usd": None,
                    },
                }
            if path == f"{api}/runs/{RUN}/recommendations":
                base = {
                    "run_id": RUN,
                    "status": "succeeded",
                    "ready": True,
                    "groups": [],
                }
                if query.get("include_review") == "true":
                    base["review"] = self._flights_review()
                    if self.case in ("withheld", "unavailable"):
                        review = base["review"]
                        review.update(state="partial" if self.case == "withheld" else "unavailable",
                                      items=review["items"][:1] if self.case == "withheld" else [],
                                      incomplete_count=None, question_count=None)
                return 200, base
            if path == f"{api}/runs/{RUN}/verdicts":
                return 200, {
                    "run_id": RUN,
                    "verdicts": [
                        {"ref": f"{RUN}:{Q1_ID}:1", "verdict": None, "assessment_id": None, "trace_id": "tr-" + "1" * 32},
                        {"ref": f"{RUN}:{Q2_ID}:1", "verdict": None, "assessment_id": None, "trace_id": "tr-" + "2" * 32},
                    ],
                }
            if path == f"{api}/runs/{RUN}/questions/{Q1_ID}":
                return 200, self._q1_detail()
            if path == f"{api}/runs/{RUN}/questions/{Q2_ID}":
                return 200, self._q2_detail()

            # Control run endpoints (supported fix -> evidence removed -> concern remains)
            if path == f"{api}/runs/{CTRL_RUN}":
                return 200, {
                    "run": self._ctrl_run(),
                    "questions": [
                        {
                            "question_id": Q1_ID,
                            "question": Q1_TEXT,
                            "kind": "target",
                            "outcome": "fail",
                            "answer_outcome": "fail",
                            "inconsistent": False,
                            "repeats_errored": 0,
                            "repeats": [{"repeat": 1, "status": "completed", "deep_link": None, "citations": [], "error_code": None}],
                            "checks": [{"check_id": "correctness", "outcome": "fail", "reason": None}],
                        }
                    ],
                    "asks_failed": 0,
                    "job_run_url": None,
                    "error": None,
                }
            if path == f"{api}/runs/{CTRL_RUN}/scorecard":
                return 200, {
                    "run_id": CTRL_RUN,
                    "status": "succeeded",
                    "ready": True,
                    "provisional": False,
                    "uncalibrated_questions": 0,
                    "misses_total": 1,
                    "measures": [],
                    "misses_by_layer": [],
                    "cost": None,
                }
            if path == f"{api}/runs/{CTRL_RUN}/recommendations":
                groups = (
                    []
                    if self.evidence_removed
                    else [
                        {
                            "owner_role": "curator",
                            "owner_ref": GROUP,
                            "levers": [{"lever": "page", "recommendations": [self._ctrl_rec()]}],
                        }
                    ]
                )
                review = {
                    "state": "complete",
                    "clean_confirmed": False,
                    "question_count": 1 if self.evidence_removed else 0,
                    "incomplete_count": 0,
                    "items": [self._flights_review()["items"][0]] if self.evidence_removed else [],
                }
                base = {
                    "run_id": CTRL_RUN,
                    "status": "succeeded",
                    "ready": True,
                    "agent_names": {CTRL_TARGET.removeprefix("page:"): "Net flight revenue"},
                    "groups": groups,
                }
                if query.get("include_review") == "true":
                    base["review"] = review
                return 200, base

            # Ground-truth draft endpoints
            if path == f"{api}/question-sets/drafts":
                return 200, {"drafts": []}
            if path == f"{api}/question-sets/drafts/{DRAFT_ID}":
                return 200, self._draft_doc()

        if method == "POST":
            payload = json.loads(raw) if raw else {}
            if path == f"{api}/question-sets/drafts":
                return 201, self._draft_doc()
            if path == f"{api}/question-sets/drafts/{DRAFT_ID}/edits":
                self.draft_revision += 1
                edits = payload.get("edits") or [payload]
                for ed in edits:
                    if ed.get("question_id") == Q2_ID or ed.get("op") in ("update_ground_truth", "edit_item", "replace_item"):
                        if "expected_answer" in ed:
                            self.q2_draft_answer = ed["expected_answer"] or ""
                        if "expected_facts" in ed and isinstance(ed["expected_facts"], list):
                            self.q2_draft_facts = list(ed["expected_facts"])
                return 200, self._draft_doc()
            if path == f"{api}/question-sets/drafts/{DRAFT_ID}/save":
                self.saved_version += 1
                return 200, {
                    "benchmark_id": BENCH_ID,
                    "version": self.saved_version,
                    "dataset_ref": f"demo.lab.benchmark_flights__b{self.saved_version}",
                }

        raise ValueError(f"unhandled_api:{method}:{path}?{query}")


def timing_response(path, query):
    """The timing lab permits only the specific GETs for the Q2 detour; no drafts or control run."""
    run = f"{fx.API}/runs/{RUN}"
    versions = f"{fx.API}/benchmarks/{BENCH_ID}/versions"
    plain = {"/api/auth/me", "/api/settings", "/api/models", versions, versions + "/1/items",
             run, run + "/scorecard", run + "/verdicts", run + "/questions/" + Q2_ID}
    plain.update(fx.API + "/" + name for name in ("config", "availability", "scopes", "owners", "question-sets"))
    allowed = {
        fx.API + "/benchmarks": ({}, {"runs": "false"}),
        fx.API + "/runs": ({"limit": "100", "question_set_ref": DATASET}, {"per_set": "true"}, {"limit": "100"}),
        run + "/recommendations": ({"include_review": "true"},),
    }
    if query not in allowed.get(path, ({},) if path in plain else ()):
        raise ValueError("unhandled_api")
    status, data = ReviewStory("two_flight")._api("GET", path, query, None)
    if status != 200:
        raise ValueError("unhandled_api")
    return data


def timing_probe():
    return "const [flightRun, q2, title] = " + json.dumps([RUN, Q2_ID, Q2_TEXT]) + r"""
      const action = () => document.querySelector(`[data-question-id="${q2}"] [data-action=ground_truth]`)
      const origin = location.href
      const queue = () => location.href === origin && visible(action()) && !action().disabled
        && has('g1e-benchmark-panel-fixes', '0 suggested fixes · 2 questions need review')
        && action().closest('[data-question-id]').innerText.includes(title)
      const detail = () => new URLSearchParams(location.search).get('run') === flightRun
        && has('g1e-ws-title', title) && ready('g1e-ws-add-ground-truth') && ready('g1e-ws-back')
      Object.assign(checks, {authored_fixes:queue, first_q2:detail, first_back:queue, warm_q2:detail, warm_back:queue})
      lab.feedback = {}
      lab.restored = {}
      const sample = lab.sample
      lab.sample = t => {
        sample(t)
        for (const key of active) {
          const back = key.endsWith('_back')
          if (back && lab.marks[key]) lab.restored[key] = document.activeElement === action()
          const cue = back ? has('g1e-benchmark-tab-fixes') : has('g1e-ws-back')
            || [...document.querySelectorAll('[role=status]')].some(el => visible(el) && /^Opening (run|question)/.test(el.innerText))
          if (cue || prior[key]) lab.feedback[key] ??= t
        }
      }
    """


async def screenshot(page, out: Path, case: str, name: str, report: dict) -> None:
    path = out / f"{case}-{name}.png"
    if path.is_symlink():
        raise ValueError("refusing screenshot symlink")
    await page.evaluate(
        "async () => { await document.fonts.ready; "
        "await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r))); }"
    )
    overflow = await page.evaluate("document.documentElement.scrollWidth - innerWidth")
    if overflow > 1:
        report["overflow_px"][name] = overflow
    await page.screenshot(path=path, full_page=True, animations="disabled")
    report["screenshots"].append(path.name)


async def open_with_slow_benchmark_list(page, story: ReviewStory, question: str) -> None:
    """The run header and editor need the same list. The answer must not wait for it."""
    before = len(story.calls)
    story.release_benchmarks.clear()
    try:
        await page.keyboard.press("Enter")
        await expect(page.get_by_test_id("g1e-ws-title")).to_have_text(question)
        await expect(page.get_by_test_id("g1e-ws-ground-truth-resolving")).to_be_visible()
        await page.evaluate("() => new Promise(ok => requestAnimationFrame(() => requestAnimationFrame(ok)))")
        reads = sum(path == f"{fx.API}/benchmarks?runs=false" for _, path, _ in story.calls[before:])
    finally:
        story.release_benchmarks.set()
    await expect(page.get_by_test_id("g1e-ws-add-ground-truth")).to_be_visible()
    if reads != 1:
        raise AssertionError(f"Expected one in-flight benchmark list read, got {reads}")


async def walk_two_flight(page, story: ReviewStory, out: Path, report: dict) -> None:
    def ui(name: str):
        return page.locator(f'[data-testid="g1e-{name}"]')

    first, second = Q1_TEXT, Q2_TEXT
    if story.recorded is not None:
        first = "How many flights operated in the first year?"
        second = "How many flights operated in the following year?"

    # 1. Benchmarks home -> open Flights benchmark
    await page.goto(fx.ORIGIN + HOME, wait_until="domcontentloaded")
    open_btn = ui("benchmarks-open").filter(has_text="Flights Q1-Q2")
    await expect(open_btn).to_be_visible()
    await open_btn.click()

    # 2. Overview: must agree with Fixes (2 questions need review, NEVER 1!), ZERO dead Advisor button
    await expect(ui("causes-review-note")).to_contain_text("2 questions still need review.")
    await expect(ui("fixes-waiting-review-note")).to_contain_text("2 questions still need review.")
    await expect(ui("headline-count")).to_have_text("0 of 1 right")
    await expect(ui("benchmark-ask-about-run")).to_have_count(0)
    await screenshot(page, out, story.case, "overview", report)

    # Confirm Overview made ZERO per-question detail calls (no waterfall!)
    q_calls = [p for _, p, _ in story.calls if f"/runs/{RUN}/questions/" in p]
    if q_calls:
        raise AssertionError(f"Overview caused question waterfall: {q_calls}")

    # 3. Fixes tab: 0 suggested fixes · 2 questions need review
    await ui("benchmark-tab-fixes").click()
    await expect(ui("review-queue")).to_be_visible()
    await expect(ui("review-partial")).to_have_count(0)
    await expect(ui("review-unavailable")).to_have_count(0)
    await expect(page.locator('[data-testid="g1e-benchmark-panel-fixes"]')).to_contain_text(
        "0 suggested fixes · 2 questions need review"
    )

    items = ui("review-item")
    await expect(items).to_have_count(2)

    # Investigate, meaningful label, Why no fix?, Compare answer + Review sources, ZERO Mark applied/Retest
    q1 = items.nth(0)
    await expect(q1).to_contain_text(first)
    await expect(q1).to_contain_text("Investigate")
    await expect(q1).to_contain_text("Compare answer")
    await expect(q1).to_contain_text("Review sources")
    await expect(q1).to_contain_text("matching numbers alone did not establish correctness")
    await expect(q1).to_contain_text("expected citation was missing")
    await q1.get_by_test_id("g1e-review-why-no-fix").click()
    await expect(q1.get_by_test_id("g1e-review-why-no-fix-body")).to_be_visible()

    # Improve benchmark, meaningful label, Review ground truth
    q2 = items.nth(1)
    await expect(q2).to_contain_text(second)
    await expect(q2).to_contain_text("Improve benchmark")
    await expect(q2).to_contain_text("Review ground truth")
    await expect(q2).to_contain_text("No saved expected answer")
    await expect(q2).to_contain_text("supporting-claims check failed")

    # Strict privilege check: review items NEVER acquire Mark applied or Retest
    panel_text = await page.locator('[data-testid="g1e-benchmark-panel-fixes"]').inner_text()
    for forbidden in ("Mark applied", "Retest"):
        if forbidden in panel_text:
            raise AssertionError(f"Forbidden fix action leaked onto ReviewQueue: {forbidden}")
    await screenshot(page, out, story.case, "fixes", report)

    # Both primary actions and the secondary action must survive a full page remount.
    for item, label, question, name in (
        (q1, "Compare answer", first, "q1-workspace"),
        (q1, "Review sources", first, "q1-sources"),
        (q2, "Review ground truth", second, "q2-ground-truth"),
    ):
        trigger = item.get_by_role("button", name=label, exact=True)
        await trigger.focus()
        await trigger.scroll_into_view_if_needed()
        start = await page.evaluate("({y: scrollY, href: location.href})")
        before = len(story.calls)
        if question == second and story.case == "two_flight":
            await open_with_slow_benchmark_list(page, story, question)
        else:
            await page.keyboard.press("Enter")
        await expect(ui("ws-title")).to_contain_text(question)
        if story.recorded is not None:
            await expect(ui("ws-repeat")).to_have_count(2)
        if question == first:
            if story.recorded is None:
                await expect(ui("ws-answered-text")).to_contain_text("12,400 departures")
            else:
                await expect(ui("ws-answered-text")).to_contain_text(
                    "10 scheduled flights in the first year, including 2 cancelled and 8 operated"
                )
                await expect(ui("ws-expected-answer")).to_contain_text("8 flights operated in the first year")
                await expect(ui("ws-expected-facts").locator("li")).to_have_text([
                    "8 flights operated in the first year.",
                    "10 flights were scheduled in the first year.",
                    "2 flights were cancelled in the first year.",
                ])
            if label == "Review sources":
                sources = page.locator("[data-testid=g1e-ws-repeat]:not([hidden]) [data-testid=g1e-ws-sources-details]")
                await expect(sources).to_be_visible()
                await expect(sources).to_have_js_property("open", True)
        else:
            await expect(ui("ws-add-ground-truth")).to_be_visible()
            if story.recorded is not None:
                await expect(ui("ws-answered-text")).to_contain_text(
                    "11 flights operated in the following year (12 scheduled, 1 cancelled)"
                )
                mode = story.recorded["/recommendations?include_review=true"]["publication"]["source"]
                rating = "right" if mode == "legacy" else "wrong"
                active = page.locator("[data-testid=g1e-ws-repeat]:not([hidden])")
                await expect(active).to_have_attribute("data-repeat", "1")
                await expect(active).not_to_contain_text("against the expected facts")
                await expect(active.get_by_test_id("g1e-reference-review")).to_contain_text("Review ground truth")
                await expect(active.get_by_test_id(f"g1e-live-{rating}")).to_have_attribute("aria-pressed", "true")
                await expect(ui("ws-answer")).to_have_attribute("data-decided-by", "you")
                await expect(ui("ws-answer-judges")).to_have_text("This run: Not evaluable")
        await screenshot(page, out, story.case, name, report)
        if label == "Review sources":
            await page.go_back()
        else:
            await ui("ws-back").press("Enter")
        await expect(ui("review-queue")).to_be_visible()
        await expect(page).to_have_url(start["href"])
        await expect(trigger).to_be_focused(timeout=2000)
        await expect(trigger).to_be_in_viewport()
        await page.wait_for_function("y => Math.abs(scrollY - y) <= 2", arg=start["y"], timeout=2000)
        await expect(q1.get_by_test_id("g1e-review-why-no-fix-body")).to_be_visible()
        details = [urlsplit(p).path for _, p, _ in story.calls[before:] if f"/runs/{RUN}/questions/" in p]
        expected = Q1_ID if question == first else Q2_ID
        if details != [f"{fx.API}/runs/{RUN}/questions/{expected}"]:
            raise AssertionError(f"Expected one selected question read for {label}: {details}")

    # A run's own Fixes tab stays mounted, unlike the benchmark's Fixes page.
    # A temporary review selection must not replace the existing Questions filters.
    if story.case == "two_flight":
        origin = f"{fx.ORIGIN}{HOME}&run={RUN}&tab=recommendations&filter=is%3Awrong&sort=id"
        await page.goto(origin, wait_until="domcontentloaded")
        for item, question, browser_back in ((q1, first, False), (q2, second, True)):
            trigger = item.get_by_test_id("g1e-review-open")
            await trigger.focus()
            await trigger.scroll_into_view_if_needed()
            start_y = await page.evaluate("scrollY")
            await trigger.press("Enter")
            await expect(ui("ws-title")).to_have_text(question)
            if browser_back:
                await page.go_back()
            else:
                await ui("ws-back").press("Enter")
            await expect(page).to_have_url(origin)
            await expect(trigger).to_be_focused(timeout=2000)
            await page.wait_for_function("y => Math.abs(scrollY - y) <= 2", arg=start_y, timeout=2000)


async def walk_limited(page, story: ReviewStory, out: Path, report: dict) -> None:
    await page.goto(f"{fx.ORIGIN}{HOME}&run={RUN}&tab=recommendations", wait_until="domcontentloaded")
    withheld = story.case == "withheld"
    banner = page.get_by_test_id("g1e-review-partial" if withheld else "g1e-review-unavailable")
    await expect(banner).to_be_visible()
    if withheld:
        await expect(banner).to_have_attribute("data-incomplete-count", "unknown")
    await expect(page.get_by_test_id("g1e-review-item")).to_have_count(1 if withheld else 0)
    await expect(page.get_by_test_id("g1e-fix-card")).to_have_count(0)
    await expect(page.locator("main")).not_to_contain_text(Q2_TEXT)
    await expect(page.locator("main")).not_to_contain_text("0 questions need review")
    await screenshot(page, out, story.case, "limits", report)


async def walk_supported_fix_removed(page, story: ReviewStory, out: Path, report: dict) -> None:
    def ui(name: str):
        return page.locator(f'[data-testid="g1e-{name}"]')

    # Before: supported fix is present
    await page.goto(f"{fx.ORIGIN}{HOME}&run={CTRL_RUN}&tab=recommendations", wait_until="domcontentloaded")
    await expect(ui("fix-card")).to_have_count(1)
    await screenshot(page, out, story.case, "before", report)

    # Remove supporting evidence and reopen -> suggested fix disappears, review concern remains!
    story.evidence_removed = True
    await page.goto(f"{fx.ORIGIN}{HOME}&run={CTRL_RUN}&tab=recommendations", wait_until="domcontentloaded")
    await expect(ui("fix-card")).to_have_count(0)
    await expect(ui("review-queue")).to_be_visible()
    await expect(ui("review-item")).to_have_count(1)
    await expect(ui("review-item").first).to_contain_text(Q1_TEXT)
    await screenshot(page, out, story.case, "after", report)


async def walk_dark_narrow(page, story: ReviewStory, out: Path, report: dict) -> None:
    def ui(name: str):
        return page.locator(f'[data-testid="g1e-{name}"]')

    await page.goto(f"{fx.ORIGIN}{HOME}&run={RUN}&tab=recommendations", wait_until="domcontentloaded")
    await expect(ui("review-queue")).to_be_visible()
    await expect(ui("review-item")).to_have_count(2)
    await screenshot(page, out, story.case, "fixes", report)


async def attempt(browser, assets: dict, base_profile: dict, case: str, out: Path, verify: bool,
                  *, recorded: dict | None = None) -> dict:
    profile = dict(base_profile)
    if case == "dark_narrow":
        profile["viewport"] = {"width": 480, "height": 800}
        profile["color_scheme"] = "dark"
    elif case in ("phone", "short_phone"):
        profile.update(viewport={"width": 390, "height": 844 if case == "phone" else 470},
                       color_scheme="dark" if case == "phone" else "light")
    elif case == "tablet":
        profile.update(viewport={"width": 768, "height": 1024})
    elif case == "zoom_layout":
        # Equivalent CSS layout of a 1366 × 768 window at 200%, not a native browser zoom test.
        profile.update(viewport={"width": 683, "height": 384}, device_scale_factor=2)
    ctx = await browser.new_context(**profile)
    story = ReviewStory(case, recorded=recorded)
    errors: list[str] = []
    report = {"case": case, "screenshots": [], "overflow_px": {}, "errors": errors}

    async def intercept(route):
        req = route.request
        try:
            status, body = story.reply(req.method, req.url, req.post_data, assets)
            if req.url == f"{fx.ORIGIN}{fx.API}/benchmarks?runs=false":
                await story.release_benchmarks.wait()
            if isinstance(body, bytes):
                mime = mimetypes.guess_type(urlsplit(req.url).path)[0] or "text/html; charset=utf-8"
                return await route.fulfill(status=status, body=body, content_type=mime)
            if body is None:
                return await route.fulfill(status=status)
            await route.fulfill(status=status, json=body)
        except (Error, ValueError, TypeError, KeyError) as exc:
            path = req.url[len(fx.ORIGIN):] if req.url.startswith(fx.ORIGIN + "/") else "off-origin"
            errors.append(f"{req.method} {path}: {exc}")
            await route.abort("blockedbyclient")

    async def block_ws(ws):
        errors.append("websocket_blocked")
        await ws.close()

    try:
        await ctx.route("**/*", intercept)
        await ctx.route_web_socket("**/*", block_ws)
        await ctx.add_init_script(f"localStorage.setItem('genierx-theme','{profile['color_scheme']}')")
        page = await ctx.new_page()
        page.on("pageerror", lambda exc: errors.append(f"pageerror: {exc}"))
        page.on("crash", lambda _: errors.append("page_crashed"))
        page.set_default_timeout(6000)

        if case in FLIGHT_LAYOUTS:
            await walk_two_flight(page, story, out, report)
        elif case in ("withheld", "unavailable"):
            await walk_limited(page, story, out, report)
        elif case == "supported_fix_removed":
            await walk_supported_fix_removed(page, story, out, report)
        elif case == "dark_narrow":
            await walk_dark_narrow(page, story, out, report)

        if verify and report["overflow_px"]:
            errors.append(f"horizontal_overflow:{report['overflow_px']}")
        if any(method != "GET" or status != 200 for method, _, status in story.calls):
            errors.append("unexpected_api_write_or_failure")
        if recorded is not None and story.replayed != set(recorded):
            errors.append(f"unused_route_replies:{sorted(set(recorded) - story.replayed)}")
    except (Error, AssertionError, ValueError) as exc:
        errors.append(str(exc))
    finally:
        await ctx.close()
    return report | {"requests": len(story.calls)}


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="screenshot directory outside checkout and dist")
    parser.add_argument("--scenarios", nargs="+", choices=CASES)
    parser.add_argument("--recorded", choices=("legacy", "published"), help="Replay the authored-flight HTTP journey")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()

    out = args.out.resolve()
    if out.is_relative_to(Path(__file__).resolve().parents[3]) or out.is_relative_to(args.dist.resolve()):
        parser.error("--out must be outside the checkout and dist")
    recorded = None
    scenarios = args.scenarios or (FLIGHT_LAYOUTS if args.recorded else CASES)
    if args.recorded:
        if set(scenarios) - set(FLIGHT_LAYOUTS):
            parser.error("only two-flight layouts support recorded routes")
        path = Path(__file__).resolve().parents[3] / "tests/journeys/.out" / f"review-{args.recorded}.json"
        if not path.is_file() or path.is_symlink():
            parser.error("run ./scripts/test.sh tests/journeys/test_review_journey.py first")
        recorded = json.loads(path.read_text())
        if recorded["/recommendations?include_review=true"]["publication"]["source"] != args.recorded:
            parser.error("wrong publication source in recorded replies")
    assets, build = measure.build(args.dist)
    out.mkdir(parents=True, exist_ok=True)

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(channel="chrome", headless=True, args=measure.CHROME_ARGS)
        measure.emit(kind="profile", chrome=browser.version, recorded=args.recorded, **measure.PROFILE, **build)
        failed = False
        for case in scenarios:
            res = await attempt(browser, assets, measure.PROFILE, case, out, args.verify, recorded=recorded)
            measure.emit(kind="review_journey", **res)
            failed |= bool(res["errors"])
        try:
            await asyncio.wait_for(browser.close(), timeout=15)
        except TimeoutError:
            raise SystemExit("Timed out closing Chrome") from None
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
