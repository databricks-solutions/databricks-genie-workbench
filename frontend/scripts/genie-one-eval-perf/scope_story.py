"""Synthetic scope for scope_journey.py. No server, clients or evaluation code.

Four planned, three kept, two asked after approval. The simulated run compares
rows, not human wording. Its result stays on b1 after a draft writes b2
and a second generation carries one of those questions into b3.
"""

import json
from urllib.parse import quote
from uuid import UUID

import fixtures as fx
import measure

HOME = "/?view=genie-one-eval"
SCOPES = fx.API + "/scopes"
SCOPE = "quarterly-sales"
BASE = SCOPES + "/" + SCOPE
KEY = SCOPE.replace("-", "_")
ESTIMATE_PATH = BASE + "/estimate?plan_version=1"
LATEST = BASE + "/generate/latest"
RUN = fx.API + fx.PATH
DRAFTS = fx.API + "/question-sets/drafts"
DRAFT_ID = UUID(int=3, version=4).hex
DRAFT = DRAFTS + "/" + DRAFT_ID
GEN = {"generate_run_id": str(UUID(int=2, version=4)), "job_run_id": 2, "job_run_url": None}
REGEN = GEN | {"generate_run_id": str(UUID(int=4, version=4)), "job_run_id": 4}
USER = fx.GET["/api/auth/me"]["email"]
STAMP = fx.STAMP
NOW = "2026-12-01T10:03:00Z"
Q1, Q2, Q3, ASIDE = (f"g-{i:016x}" for i in range(1, 5))
QUESTION_LINK = f"{HOME}&run={fx.RUN}&tab=questions&q={Q1}"
TABLES = [{"kind": "table", "ref": f"demo.retail.{name}"} for name in ("net_sales_orders", "store_sales_by_day")]
SALES_MATCHES = [
    t | {"name": t["ref"].split(".")[-1]} for t in TABLES
] + [
    {"kind": "table", "name": f"sales_{2018 + n // 12}_{1 + n % 12:02}",
     "ref": f"demo.snapshots.sales_{2018 + n // 12}_{1 + n % 12:02}"} for n in range(98)
]
SOURCES = [[{"kind": "table_or_metric_view", "ref": t["ref"]}] for t in TABLES]
NEW_ANSWER = "$4.2 million after refunds."


def dataset(version):
    return f"demo.genie_one_eval.benchmark_{KEY}__b{version}"


ASKING_PATH = fx.API + "/asking-group?question_set_ref="
ASKING = ASKING_PATH + dataset(1)
CREATE = {"scope_id": SCOPE, "definition": {"name": fx.NAME, "domains": [], "assets": TABLES, "user_timezone": "UTC"}}
REF = {"scope_id": SCOPE, "version": 1}
VERSION = {"scope_id": SCOPE, "scope_version": 1}
AUTHOR = {"created_at": STAMP, "created_by": USER}
CHECK = {
    "verdict": "thin", "refusal": None,
    "forecast": {"questions": 3, "held_out": 0, "inferred_questions": 1, "not_built": 0,
                 "certified": 0, "defined": 2 / 3, "inferred": 1 / 3, "strong": 2 / 3},
    "reasons": [{"code": "few_questions", "number": 3, "actions": []},
                {"code": "small_holdout", "number": 0, "actions": []}],
    "thresholds": {"questions": 25, "held_out": 5, "strong_share": 0.6, "label": "Proposed"},
}
VERDICT = {"verdict": CHECK["verdict"], "reasons": [r["code"] for r in CHECK["reasons"]]}
RESOLVED = REF | {
    "resolution": VERSION | {
        "schema_version": 1, "resolved_at": STAMP, "excluded": [], "error": None,
        "assets": [t | {"status": "ok", "included_because": [{"via": "explicit", "ref": t["ref"]}],
                        "read_as": "app_sp", "certification": {"status": "unknown", "source": None},
                        "has_comment": True, "use_30d": None} for t in TABLES],
    },
    "readiness": VERSION | {
        "schema_version": 1, "assets": 2, "no_metadata_access": 0, "certified_metric_views": 0,
        "tables_with_comments": 2, "pages": None, "agents": 0, "curated_sql": 0, "scope_check": CHECK,
        "forecast_governed_or_trusted_share": {"value": CHECK["forecast"]["strong"], "label": "Proposed"},
    },
}
DEFINITION = CREATE["definition"] | REF | AUTHOR | {
    "schema_version": 1, "excludes": [], "personas": [], "owners": [], "rubric_items": [],
    "asset_cap": 500, "cost_cap": {"asks": 2000, "model_calls": 5000},
}
ACCESS = VERSION | {
    "checked_at": STAMP, "identity": "observed", "asking_group": {"name": fx.GROUP},
    "assets": [t | {"owner": fx.GROUP, "owner_kind": "group", "status": "readable",
                    "missing": [], "grant_sql": [], "app_read": None} for t in TABLES],
}


def cell(n, table, measure_name, level):
    return {
        "cell_id": f"c-{n:016x}", "asset_ref": TABLES[table]["ref"], "shape": "aggregation", "route_type": "table_sql",
        "measure": measure_name, "group_by": [], "filters": [], "time_grain": None, "target_count": 1,
        "forecast_strength": level, "weight": {"use": 0.5, "centrality": 0.1, "centrality_source": "degree"}, "seeds": [],
    }


CELLS = [cell(1, 0, "net_sales", "defined"), cell(2, 1, "store_count", "defined"), cell(3, 1, "units", "inferred")]
PLAN_INPUT = {"source": "edited", "brief": None, "rubric_items": [], "imported_sets": None,
              "cells": [CELLS[0] | {"target_count": 2}, *CELLS[1:]]}
PLAN = VERSION | AUTHOR | PLAN_INPUT | {"schema_version": 1, "plan_version": 1, "not_planned": []}
DEFAULT = PLAN | {"source": "default", "plan_version": None, "cells": CELLS}
ESTIMATE = VERSION | {
    "plan_version": 1, "questions": 4, "repeats": 1, "personas": 0, "asks": 4, "over_cap": False,
    "model_calls": {"planning": 0, "phrasing": 4, "corroboration": 2, "round_trip": 4, "quality": 4,
                    "repair": 12, "rubric": 0},
    "estimated_cost": {"amount": None, "unit": None, "label": "Proposed"},
}
QUESTIONS = [fx.QUESTION, fx.items[1]["question"], "How many units were sold?"]
SQL = f"SELECT SUM(sales - refunds) AS net_sales FROM {TABLES[0]['ref']}"


def card(i, value, reason=None):
    c = CELLS[i]
    ref, name = c["asset_ref"], c["measure"]
    return {
        "pattern_id": f"{ref.split('.')[-1]}.{name}:aggregation",
        "question": QUESTIONS[i], "restatement": ["Sales less refunds", "Distinct stores", "Units sold"][i],
        "key_preview": {"columns": [{"name": name, "type_text": "BIGINT"}], "row_count": 1, "rows_sample": [[value]],
                        "rows_hash": "0" * 64, "executed_at": STAMP},
        "expected_path": [{"kind": "table", "ref": ref}], "item_count": 1, "key_strength": c["forecast_strength"],
        "decision": None, "section": "needs_approval" if reason else "ready", "approval_reasons": [reason] if reason else [],
        "checks": [{"check": "round_trip", "outcome": "pass", "reason": None}], "domains": [], "cross_asset": False,
    }


SALES = card(0, 4200000, "repaired:round_trip") | {"expected_inventory": [{
    "kind": "query", "ref": None, "asset_kind": None, "columns": [], "row_count": None, "sql": SQL,
    "measure": "net_sales", "group_by": [], "time_grain": None, "behaviour": None,
}]}
STORES = card(1, 15)
UNITS = card(2, 120, "inferred")
EXCLUDED = {"item_id": ASIDE, "question": "What was total net sales?", "reason": "duplicate:duplicate_of",
            "assets": [TABLES[0]], "cross_asset": False}
DECISION = {"scope_id": SCOPE, "pattern_id": SALES["pattern_id"], "decision": "approve", "reason": None,
            "decided_by": USER, "decided_at": STAMP}


def corrected_items():
    """The corrected v2 keeps its generation preview and original calculation. Only the first item was edited."""
    rows = []
    queries = [SQL, f"SELECT COUNT(DISTINCT store_id) AS store_count FROM {TABLES[1]['ref']}",
               f"SELECT SUM(units) AS units FROM {TABLES[1]['ref']}"]
    for qid, pattern, cell, sql in zip((Q1, Q2, Q3), (SALES, STORES, UNITS), CELLS, queries, strict=True):
        repaired = qid == Q1
        rows.append(VERSION | {
            "benchmark_version": 2, "item_id": qid, "pattern_id": pattern["pattern_id"],
            "question": pattern["question"], "restatement": pattern["restatement"], "item_kind": "keyed",
            "expect": "answer", "turns": [], "personas": {}, "key_strength": pattern["key_strength"],
            "golden_route": {
                "schema_version": 1, "kind": cell["route_type"], "sql": sql, "measure": cell["measure"],
                "group_by": [], "filters": [], "time_grain": None, "as_of": None, "timezone": "UTC", "run_as": "app_sp",
                "asset_refs": pattern["expected_path"], "accepted_sources": pattern["expected_path"],
                "curated": None, "corroboration": None, "agent": None,
            },
            "provenance": {"schema_version": 1, "origin": "generated", "source": None},
            "qualification": {
                "schema_version": 1, "state": "qualified", "reasons": [], "key_at_generate": pattern["key_preview"],
                "checks": [check | {"detail": {}} for check in pattern["checks"]],
                "repair": {"attempted": repaired, "failed_before": ["round_trip"] if repaired else [],
                           "outcome": "repaired" if repaired else None},
            },
            "holdout": False, "review": "reviewed" if repaired else "auto_qualified", "retired_reason": None,
            "correction": {"expected_answer": NEW_ANSWER, "expected_facts": [], "expected_sources": SOURCES[0],
                           "corrected_by": USER, "corrected_at": NOW} if qid == Q1 else None,
        })
    return rows


# Ordered, exact, one-shot writes. Only the next explicitly armed click can cause one.
WRITES = {
    "create": ("POST", SCOPES, CREATE),
    "resolve": ("POST", BASE + "/resolve", None),
    "plan": ("PUT", BASE + "/plan", PLAN_INPUT),
    "generate": ("POST", BASE + "/generate", {"plan_version": 1}),
    "approve": ("PUT", BASE + "/patterns/" + quote(SALES["pattern_id"]) + "/decision",
                {"decision": "approve", "reason": None, "benchmark_version": 1}),
    "run": ("POST", fx.API + "/runs", {"question_set_ref": dataset(1), "repeats": 1, "clear_history": True,
                                      "asking_group": fx.GROUP}),
    "draft": ("POST", DRAFTS, {"name": fx.NAME, "benchmark_id": KEY}),
    "edit": ("POST", DRAFT + "/edits", {"revision": 1, "edits": [
        {"op": "edit", "question_id": Q1, "expected_answer": NEW_ANSWER, "expected_facts": [], "expected_sources": SOURCES[0]}]}),
    "save": ("POST", DRAFT + "/save", {"revision": 2}),
    "regenerate": ("POST", BASE + "/generate", {"plan_version": 1}),
}


def results():
    """Use the lab's wrong/right pair and fix, with generated IDs, per-level coverage and a recorded SQL comparison."""
    ids = VERSION | {"benchmark_version": 1}
    levels = ["certified", "defined"]
    run = fx.run | ids | {
        "benchmark_id": KEY, "dataset_ref": dataset(1), "question_set_ref": dataset(1),
        "question_set_name": fx.NAME + " · v1", "question_set_version": "v1", "triggered_by": USER,
        "headline": fx.headline | {"levels": levels, "wrong_question_ids": [Q1]},
        "questions_left_out": {"awaiting_approval": 1, "rejected": 0, "retired": 0},
    }
    rows = [row | {"question_id": q, "checks": [row["checks"][0] | {"check_id": "rows_match"}]}
            for row, q in zip(fx.rows, (Q1, Q2), strict=True)]
    page = fx.target.removeprefix("page:")
    citation = {"kind": "page", "ref": page, "label": "Net sales", "url": f"{fx.ORIGIN}/one/discover/pages/{page}"}
    rows[0]["repeats"] = [fx.repeat | {"citations": [citation]}]
    score = fx.score | {"check_id": "rows_match", "grader_kind": "exact", "grader_ref": "exact.rows_match@1"}
    reference = {"columns": ["net_sales"], "row_count": 1, "rows": [[4200000]], "rows_cut": False}
    observation = fx.observation | {
        "scores": [score], "citations": [citation],
        "query_items": [{"item_id": "sale", "sql": SQL.replace("sales - refunds", "sales"), "source": "mcp"}],
        "query_results": [reference | {"item_id": "sale", "rows": [[4500000]]}],
    }
    expected = [SOURCES[0][0] | {"label": "Sales"}]
    cited = [{"kind": "page", "ref": page, "label": "Net sales"}]
    detail = fx.detail | rows[0] | {
        "repeats": [observation], "diagnosis": fx.diagnosis | {"question_id": Q1},
        "sources": {"repeat": 1, "outcome": "fail", "answer_status": "checked",
                    "expected": expected, "cited": cited, "missing": expected, "extra": cited},
        "reference": {"sql": SQL, "result": reference}, "ground_truth": {"expected_answer": None, "expected_facts": []},
    }
    rec = fx.rec | {
        "evidence": fx.rec["evidence"] | {"question_ids": [Q1]}, "expected_effect": fx.effect | {"question_ids": [Q1]},
        "source_questions": [fx.rec["source_questions"][0] | {"question_id": Q1}],
    }
    scorecard = fx.GET[RUN + "/scorecard"]
    return {
        RUN: fx.GET[RUN] | ids | {"run": run, "questions": rows},
        RUN + "/verdicts": {"run_id": fx.RUN, "verdicts": [{"ref": f"{fx.RUN}:{q}:1", "verdict": None} for q in (Q1, Q2)]},
        RUN + "/questions/" + Q1: detail,
        RUN + "/recommendations": fx.GET[RUN + "/recommendations"] | {"groups": [
            {"owner_role": "curator", "owner_ref": fx.GROUP, "levers": [{"lever": "page", "recommendations": [rec]}]}]},
        RUN + "/recommendations?include_review=true": fx.GET[RUN + "/recommendations"] | {"groups": [
            {"owner_role": "curator", "owner_ref": fx.GROUP, "levers": [{"lever": "page", "recommendations": [rec]}]}]},
        RUN + "/scorecard": scorecard | {
            "cost": None, "measures": [scorecard["measures"][0] | {"failed_question_ids": [Q1]}],
            "misses_by_layer": [scorecard["misses_by_layer"][0] | {"question_ids": [Q1]}],
        },
        RUN + "/scorecard/by-level": fx.ready | ids | {
            "headline": fx.accuracy | {"levels": levels, "interval": None, "indicative": True},
            "by_level": [fx.accuracy | {"level": "defined", "interval": None}], "held_out": {"by_level": [], "too_few": True},
            "contaminated": {"count": 0, "asset_refs": []}, "route_and_relay": None, "answer_quality": None, "safety": None,
            "judge_trust": [], "review": {"auto_qualified": 1, "reviewed": 1}, "scope_verdict": VERDICT,
            "coverage": {"cells_planned": 3, "cells_run": 2, "items_planned": 4, "items_run": 2, "items_excluded": 1,
                         "excluded_by_reason": {EXCLUDED["reason"]: 1}, "items_retired": 0,
                         "items_awaiting_approval": 1, "items_rejected": 0},
        },
    }


RESULTS = results()
ASSETS = SCOPES + "/assets"
ALL_ASSETS = ASSETS + "?limit=100"
DOMAIN_KEY = "Commerce/Retail"
DOMAINS = [
    {"kind": "domain", "source": "domains_api", "ref": "Commerce", "name": "Commerce", "domain_id": "parent"},
    {"kind": "domain", "source": "domains_api", "ref": DOMAIN_KEY, "name": "Retail", "domain_id": "child",
     "parent_ref": "Commerce"},
]
# The picker lists an ID but saves the tag key alone. Both tables inherit the schema tag.
DOMAIN_PICK = {"domains": [{"domain_id": None, "tag_key": DOMAIN_KEY, "name": "Retail"}], "assets": []}
DOMAIN_READS = {
    ASSETS + "?kind=domain&limit=100": DOMAINS,
    ASSETS + "?under=domain%3ACommerce&limit=100": [DOMAINS[1], {"kind": "table", "ref": "demo.other.orders", "name": "orders"}],
    ASSETS + "?under=domain%3ACommerce%2FRetail&limit=100": SALES_MATCHES[:2],
}
SHARED_READS = {
    "/api/auth/me", "/api/settings", "/api/models", fx.API + "/availability", fx.API + "/config",
    ALL_ASSETS, ASSETS + "?kind=catalog&limit=100",
}


def unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field")
    return obj


class Story:
    """One isolated browser context. Only a matching request advances the story."""

    def __init__(self, case, *, legacy_launch=False):
        self.case = case
        self.legacy_launch = legacy_launch
        self.pending = []
        self.done = []
        self.calls = []
        self.finish_on_poll = False
        self.version = None
        self.offers_domains = case in ("domain", "domain-opt-out")
        self.definition, self.resolved = DEFINITION, RESOLVED
        if case == "domain":
            self.definition = DEFINITION | DOMAIN_PICK
            resolution = RESOLVED["resolution"]
            reason = {"via": "domain", "ref": DOMAIN_KEY, "level": "schema"}
            self.resolved = RESOLVED | {"resolution": resolution | {
                "assets": [asset | {"included_because": [reason]} for asset in resolution["assets"]]}}

    def headers(self, path):
        if self.case == "domain-unavailable" and path == ALL_ASSETS:
            return {"X-G1E-Unlisted-Kinds": "domain"}
        return {}

    @property
    def running(self):
        return self.case == "run" and "generate" in self.done and self.version is None

    def check(self):
        if self.pending:
            raise AssertionError(f"missing writes: {self.pending}")

    def arm(self, *events):
        self.check()
        start = len(self.done)
        if events != tuple(WRITES)[start:start + len(events)]:
            raise AssertionError(f"out of order: {events}")
        self.pending = list(events)

    def reply(self, method, url, raw, assets):
        if not url.startswith(fx.ORIGIN + "/"):
            raise ValueError("blocked origin")
        path = url[len(fx.ORIGIN):]
        if method == "GET" and raw is None:
            back = path == QUESTION_LINK and "run" in self.done
            if path == HOME or back or path in assets or measure.FONT.fullmatch(path):
                body = measure.resolve(method, url, assets)
                return (404 if body is None else 200), body
            status, body = self._read(path)
        else:
            status, body = self._write(method, path, raw)
        self.calls.append((method, path, status))
        return status, body

    def _write(self, method, path, raw):
        if not self.pending:
            raise ValueError("unexpected write")
        event = self.pending[0]
        verb, route, expected = WRITES[event]
        if event == "create" and self.case == "domain":
            expected = CREATE | {"definition": CREATE["definition"] | DOMAIN_PICK}
        # Frozen before build: its exact unpinned launch is never accepted from the candidate.
        if event == "run" and self.legacy_launch:
            expected = {k: v for k, v in expected.items() if k != "asking_group"}
        if event == "approve" and self.legacy_launch:
            expected = {k: v for k, v in expected.items() if k != "benchmark_version"}
        if method != verb or path != route or (raw is None) != (expected is None):
            raise ValueError(f"expected {event}")
        if raw is not None:
            actual = json.loads(raw, object_pairs_hook=unique_fields)
            # Compare canonical JSON: Python equality alone would accept true as version 1.
            if json.dumps(actual, sort_keys=True, allow_nan=False) != json.dumps(expected, sort_keys=True):
                raise ValueError(f"incorrect {event} payload")
        if event == "generate" and (self.case == "stale" or ("GET", ESTIMATE_PATH, 200) not in self.calls):
            raise ValueError("generate without current estimate")
        if event == "regenerate" and (self.version != 2 or ("GET", ESTIMATE_PATH, 200) not in self.calls[self.after_save:]):
            raise ValueError("regeneration needs a fresh estimate after saving v2")
        if event in ("approve", "run") and self.version != 1:
            raise ValueError(f"{event} without the reviewed version")
        if event == "run" and (self.case not in ("run", "domain") or ("GET", ASKING, 200) not in self.calls):
            raise ValueError("start without confirming who asks for this dataset")
        self.pending.pop(0)
        if event == "create" and self.case == "limited" and ("POST", SCOPES, 422) not in self.calls:
            return 422, {"detail": "Save failed"}
        if event == "approve" and self.case == "unconfirmed":
            return 200, DECISION | {"pattern_id": UNITS["pattern_id"]}
        self.done.append(event)
        if event == "generate" and self.case not in ("run", "aside"):
            self.version = 1
        if event in ("draft", "edit"):
            return (201 if event == "draft" else 200), self._draft()
        if event == "save":
            self.version = 2
            self.after_save = len(self.calls)
        if event == "regenerate":
            self.version = 3
        return {
            "create": (201, REF), "resolve": (200, self.resolved), "plan": (200, PLAN), "generate": (202, GEN),
            "approve": (200, DECISION), "run": (200, {"run_id": fx.RUN, "job_run_id": 1}),
            "save": (200, {"version": 2, "benchmark_id": KEY, "question_set_ref": dataset(2), "skipped": 0}),
            "regenerate": (202, REGEN),
        }[event]

    def _draft(self):
        edited = "edit" in self.done
        return {
            "draft_id": DRAFT_ID, "name": fx.NAME, "owner": USER, "created_at": NOW, "updated_at": NOW,
            "benchmark_id": KEY, "base_version": self.version, "revision": 2 if edited else 1,
            "questions": [
                {"id": q, "question": QUESTIONS[i], "origin": "generated", "expected_facts": [],
                 "expected_sources": SOURCES[0 if i == 0 else 1], "expected_answer": NEW_ANSWER if edited and i == 0 else None}
                for i, q in enumerate((Q1, Q2, Q3))
            ],
        }

    def _generation(self, version):
        attempt = (REGEN if version == 3 else GEN) | VERSION | {
            "plan_version": 1, "triggered_by": USER, "started_at": STAMP, "error": None,
            "benchmark_version": version, "finished_at": None, "summary": None,
        }
        if self.running:
            return attempt | {"status": "running", "phase": "qualify", "progress": {
                "schema_version": 1, "planned": 4, "generated": 1, "ready": 1, "set_aside": 0, "seconds_left": 10,
                "stop_reason": None, "updated_at": STAMP}}
        aside, partial = self.case == "aside", self.case == "partial"
        status = "failed" if aside else "partial" if partial else "succeeded"
        excluded = {"quality:judged_ambiguous": 4} if aside else {EXCLUDED["reason"]: 1}
        summary = {
            "schema_version": 1, "status": status, "planned": 4, "qualified": 0 if aside else 3, "scope_verdict": VERDICT,
            "excluded_by_reason": {} if partial else excluded,
            "strength_split": {} if aside else {"defined": 2, "inferred": 1},
            "carried": {"count": 0, "strength_split": {}},
            "holdout_count": 0, "retired_count": 0, "holdout_seed": 7, "holdout_share": 0.2,
        }
        if version == 3:
            summary.update(qualified=2, strength_split={"defined": 1, "inferred": 1},
                           carried={"count": 1, "strength_split": {"defined": 1}},
                           excluded_by_reason={EXCLUDED["reason"]: 2})
        return attempt | {"status": status, "phase": "store", "summary": summary, "finished_at": STAMP,
                          "error": "store: none_qualified" if aside else "store: model_call_cap" if partial else None}

    def _published(self):
        """Both version lists describe the same datasets. A curated save never moves a run to v2."""
        benchmark = fx.benchmark | {
            "benchmark_id": KEY, "scope_id": SCOPE, "owner": USER, "source": "generated", "origin": "generated",
            "latest_version": self.version, "question_set_ref": dataset(self.version), "saved_at": STAMP if self.version == 1 else NOW,
        }
        latest = fx.latest | {"finished_at": fx.run["finished_at"], "triggered_by": USER,
                              "certified": None, "defined": fx.accuracy, "change_pts": None}
        sales = SALES | {"section": "ready", "decision": DECISION} if "approve" in self.done else SALES
        patterns = {"scope_id": SCOPE, "benchmark_version": self.version, "patterns": [sales, STORES, UNITS],
                    "set_aside": [EXCLUDED] if self.version == 1 and self.case != "partial" else []}
        if self.case == "domain":
            patterns["patterns"] = [card | {"domains": [DOMAIN_KEY]} for card in patterns["patterns"]]
        versions, scoped = [], []
        for v in range(self.version, 0, -1):
            ref = {"dataset_ref": dataset(v), "item_count": 3, "created_at": STAMP if v == 1 else NOW}
            versions.append(ref | {"version": v, "benchmark_id": KEY})
            scoped.append(ref | VERSION | {
                "benchmark_version": v, "plan_version": 1 if v != 2 else None,
                "generate_run_id": self._generation(v)["generate_run_id"] if v != 2 else None,
                "summary": self._generation(v)["summary"] if v != 2 else None,
            })
        return {
            fx.API + "/benchmarks?runs=false": [benchmark],
            fx.API + "/benchmarks": [benchmark | {
                "latest_run": latest if "run" in self.done and self.version == 1 else None,
                "earlier_run": {"version": 1, "run_id": fx.RUN, "started_at": STAMP} if self.version > 1 else None,
            }],
            f"{fx.API}/benchmarks/{KEY}/versions": versions,
            BASE + "/benchmarks": scoped,
            BASE + "/patterns": patterns,
            BASE + f"/patterns?benchmark_version={self.version}": patterns,
            fx.API + "/runs?limit=100&scope_id=" + SCOPE: [RESULTS[RUN]["run"]] if "run" in self.done else [],
            ASKING_PATH + dataset(self.version): {"name": fx.GROUP, "group_id": None, "source": "default"},
        }

    def _read(self, path):
        if self.offers_domains and path in DOMAIN_READS:
            return 200, DOMAIN_READS[path]
        if path in SHARED_READS:
            data = measure.resolve("GET", fx.ORIGIN + path, {})
            if self.offers_domains and path == ALL_ASSETS:
                data = [*DOMAINS, *SALES_MATCHES[:2], *data]
            return 200, data
        if path == ASSETS + "?q=sales&limit=100":
            return 200, SALES_MATCHES
        if path == ASSETS + "?q=empty&limit=100" and self.case == "limited":
            return 200, []
        if self.running and self.finish_on_poll and path == LATEST:
            self.version = 1
        saved = "plan" in self.done
        active = {"kind": "generate", "run_id": GEN["generate_run_id"], "started_at": STAMP} if self.running else None
        listing = REF | AUTHOR | {"name": fx.NAME, "resolved": "resolve" in self.done, "plan_version": 1 if saved else None,
                                  "benchmark_version": self.version, "active": active,
                                  "benchmark_items": len(QUESTIONS) if self.version else None}
        if self.case == "domain":
            listing["domains"] = [{"tag_key": DOMAIN_KEY, "name": "Retail"}]
        routes = {SCOPES: [listing] if "create" in self.done else [], fx.API + "/question-sets": [],
                  fx.API + "/benchmarks": [], fx.API + "/benchmarks?runs=false": []}
        if "resolve" in self.done:
            listing["asset_counts"] = {"scope_version": 1, "table": len(TABLES), "view": 0, "metric_view": 0,
                                       "genie_agent": 0, "dashboard": 0}
            listing["scope_check"] = {"verdict": CHECK["verdict"], "refusal": CHECK["refusal"],
                                      "questions": CHECK["forecast"]["questions"], "held_out": CHECK["forecast"]["held_out"]}
            scope = self.resolved | AUTHOR | {"definition": self.definition, "plan": PLAN if saved else None}
            routes[BASE] = routes[BASE + "?version=1"] = scope
            routes[BASE + "/access"] = ACCESS if self.case != "limited" else ACCESS | {
                "assets": [ACCESS["assets"][0], ACCESS["assets"][1] | {
                    "owner": "Retail data owners", "status": "missing", "missing": ["SELECT"],
                    "grant_sql": [f"GRANT SELECT ON TABLE `demo`.`retail`.`store_sales_by_day` TO `{fx.GROUP}`;"],
                }]}
            routes[BASE + "/personas"] = {"scope_id": SCOPE, "personas": []}
            routes[BASE + "/persona-suggestions"] = {"scope_id": SCOPE, "suggestions": []}
            routes[BASE + "/plan"] = PLAN if saved else DEFAULT
            routes[BASE + "/benchmarks"] = []
            if path == LATEST:
                version = 1 if self.version == 2 else self.version
                return (200, self._generation(version)) if "generate" in self.done else (404, {"detail": "Not Found"})
            if saved and path == ESTIMATE_PATH:
                return 200, ESTIMATE | {"plan_version": 2} if self.case == "stale" else ESTIMATE
        # The baseline reads review before the first version exists. Never invent cards for it.
        if "generate" in self.done and not self.version and path == BASE + "/patterns":
            return 404, {"detail": "Not Found"}
        if self.version:
            routes.update(self._published())
        if self.version == 2 and path == BASE + "/benchmarks/2/items":
            return 200, corrected_items()
        if "run" in self.done:
            routes.update(RESULTS)
            routes[fx.API + "/runs?per_set=true"] = [RESULTS[RUN]["run"]]
            routes[ASSETS + "?kind=dashboard"] = routes[ASSETS + "?kind=genie_agent"] = []
            routes[DRAFTS + "?limit=20"] = []
        if "draft" in self.done:
            routes[DRAFT] = self._draft()
        if path not in routes:
            raise ValueError("unexpected read")
        return 200, routes[path]
