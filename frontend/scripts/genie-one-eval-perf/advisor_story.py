"""Task 8, Advisor only. Synthetic result GETs plus one explicitly armed review exchange at a time."""

import json
import mimetypes
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from urllib.parse import quote
from uuid import UUID, uuid4

import fixtures as fx
import generated
import measure
import review_journey as flights
import scope_story as scope

HOME = flights.HOME
REVIEW = fx.API + "/chat/review/"
TURN = REVIEW + "turn"
SESSIONS = REVIEW + "sessions/"
RUNS = fx.API + "/runs/"
RECS = "/recommendations?include_review=true"
ROOT = Path(__file__).resolve().parents[3]


def recording(name):
    path = ROOT / "tests/journeys/.out" / f"review-{name}.json"
    if path.is_symlink() or not path.is_file():
        raise SystemExit("Missing fixtures: run ./scripts/test.sh tests/journeys/test_review_wire.py "
                         "tests/journeys/test_review_journey.py first")
    return json.loads(path.read_bytes())


def request(run, publication, message, *, question=None, repeat=None, fix=None, session=None):
    return {
        "run_id": run["run_id"], "publication_id": publication, "asker": "base",
        "benchmark_id": run.get("benchmark_id"), "benchmark_version": run.get("benchmark_version"),
        "focus_question_id": question, "focus_repeat_num": repeat, "focus_turn_num": None,
        "focus_recommendation_id": fix, "focus_retest_run_id": None, "message": message,
        "session_id": session, "turn_id": str(uuid4()),
    }


class Story:
    """Never pass a write to a shared fixture, even if that fixture has a write handler."""

    def __init__(self, routes, document, *, advisor_enabled=None):
        if advisor_enabled is not None:
            if type(advisor_enabled) is not bool:
                raise ValueError("Expected an explicit boolean capability")
            key = fx.API + "/config"
            routes = routes | {key: routes[key] | {"advisor_enabled": advisor_enabled}}
        self.routes = routes
        self.document = document
        self.pending = None
        self.calls = []
        self.turns = {}

    def check(self):
        if self.pending:
            raise AssertionError(f"Missing {self.pending[:2]}")

    def send(self, expected, body, status=200, content_type="text/event-stream"):
        self.check()
        self.pending = "POST", TURN, expected, {"status": status, "content_type": content_type, "body": body}

    def restore(self, sid, body, status=200):
        self.check()
        self.pending = "GET", SESSIONS + sid, None, {"status": status, "content_type": "application/json", "body": body}

    def stop(self, sid):
        self.check()
        tid = next(reversed(self.turns.values()))
        result = {"session_id": sid, "turn_id": tid, "confirmed": True, "status": "cancelled"}
        self.pending = "POST", f"{SESSIONS}{sid}/turns/{tid}/cancel", None, {"json": result}

    def _review(self, method, path, raw):
        if not self.pending or (method, path) != self.pending[:2]:
            raise ValueError("unarmed review request")
        _, _, expected, response = self.pending
        if expected:
            actual = json.loads(raw or "", object_pairs_hook=scope.unique_fields)
            tid = actual.get("turn_id") if isinstance(actual, dict) else None
            if not isinstance(tid, str) or str(UUID(tid, version=4)) != tid or tid in self.turns.values():
                raise ValueError("invalid or repeated client turn id")
            if json.dumps(actual, sort_keys=True) != json.dumps(expected | {"turn_id": tid}, sort_keys=True):
                raise ValueError("unexpected review payload")
            self.turns[expected["turn_id"]] = tid
        elif raw is not None:
            raise ValueError("unexpected request body")
        # Keep Chrome's UUID, substituting only this correlation field in FastAPI's serialized bytes.
        if "body" in response:
            for placeholder, actual_id in self.turns.items():
                response["body"] = response["body"].replace(placeholder, actual_id)
        self.pending = None
        return response

    def reply(self, method, url, raw, assets):
        if not url.startswith(fx.ORIGIN + "/"):
            raise ValueError("blocked origin")
        path = url[len(fx.ORIGIN):]
        if path.startswith(REVIEW):
            response = self._review(method, path, raw)
        elif method != "GET" or raw is not None:
            raise ValueError("blocked write")
        elif path in self.routes:
            response = {"json": self.routes[path]}
        elif path == self.document or path in assets or measure.FONT.fullmatch(path):
            data = measure.resolve(method, url, assets)
            mime = mimetypes.guess_type(path)[0] or "text/html"
            return {"status": 404} if data is None else {"body": data, "content_type": mime}
        else:
            raise ValueError("unexpected read")
        self.calls.append((method, path))
        return response


class Thread:
    """Scripted safe SSE and a separate session readback. No client, inference or upstream data."""

    def __init__(self, story, rid):
        self.story = story
        detail = story.routes[RUNS + rid]
        self.run = detail["run"]
        self.sid = uuid4().hex
        self.session = {
            "session_id": self.sid, "run_id": rid, "publication_id": detail["publication"]["publication_id"],
            "asker": "base", "active_turn_id": None, "messages": [],
        }

    def answer(self, message, content, target, *, guide=False, **focus):
        history = self.session["messages"]
        req = request(self.run, self.session["publication_id"], message, session=self.sid if history else None, **focus)
        user = {
            "role": "user", "turn_id": req["turn_id"], "content": message, "verified": True,
            "evidence_citations": [], "guide_citations": [], "ui_elements": [],
        }
        reply = user | {
            "role": "assistant", "content": content, "ui_elements": [target],
            "evidence_citations": [{"handle": "ev:run", "label": "Run findings"}],
        }
        if guide:
            reply["guide_citations"] = [
                {"section_id": "cause-to-fix", "citation_label": "Guide: Supported remedies", "bundle_revision": "guide-v1"}
            ]
        history.extend([user, reply])
        events = [
            ("session", {"session_id": self.sid}), ("activity", {"label": "Reviewing evidence..."}),
            ("message", reply), ("done", {"turn_id": req["turn_id"], "status": "completed", "needs_continuation": False}),
        ]
        self.story.send(req, "".join(f"event: {kind}\ndata: {json.dumps(data)}\n\n" for kind, data in events))

    def restore(self):
        self.story.restore(self.sid, json.dumps(self.session))


def reads():
    return {key: fx.GET[key] for key in scope.SHARED_READS if key in fx.GET}


def group_attempts(detail, group):
    detail.update(persona="base", held_out=False)
    for attempt in detail["repeats"]:
        attempt.update(persona="base", run_as=group)


def authoring_draft(story):
    """A previously saved Chat session binding, independent of the new review."""
    sid = uuid4().hex
    owner = story.routes["/api/auth/me"]["email"]
    draft = {
        "draft_id": flights.DRAFT_ID, "owner": owner, "revision": 2, "name": "Unpublished questions",
        "created_at": flights.STAMP, "updated_at": flights.STAMP,
        "questions": [{"id": "q1", "question": "How many seats were available?", "expected_answer": None,
                       "expected_facts": [], "expected_sources": []}],
    }
    story.routes[fx.API + "/chat/sessions/" + sid] = {
        "session_id": sid, "draft_id": flights.DRAFT_ID, "run_ids": [], "history": [], "saved": None,
    }
    story.routes[scope.DRAFTS + "/" + flights.DRAFT_ID] = draft
    return [f"genie-one-eval.chat-session.{owner}", sid]


def authored():
    # Reuse the two-attempt engine publication. Its old app identity and unset version are
    # deliberately ineligible, so model a group reader of the same recorded findings.
    data = recording("published")
    base = RUNS + flights.RUN
    publication = data[""]["publication"]
    if publication["source"] != "published" or any(
        data[key]["publication"] != publication for key in
        (RECS, "/scorecard", "/questions/" + flights.Q1_ID, "/questions/" + flights.Q2_ID)
    ):
        raise ValueError("mismatched two-flight publication")
    run = data[""]["run"]
    run.update(eval_identity="group", eval_principal="flights-group", eval_principal_name=flights.GROUP,
               benchmark_version=1, question_set_name="Flights Q1-Q2")
    data[""]["benchmark_version"] = 1
    for q in data[""]["questions"]:
        group_attempts(data["/questions/" + q["question_id"]], flights.GROUP)
        q["persona"] = "base"
    levels = scope.results()[scope.RUN + "/scorecard/by-level"]
    acc = run["answer_accuracy"]
    data["/scorecard/by-level"] = levels | {
        "run_id": flights.RUN, "publication": publication, "scope_id": None, "scope_version": None,
        "headline": levels["headline"] | acc, "by_level": [acc | {"level": "defined"}],
        "coverage": None, "scope_verdict": None,
    }
    routes = {base + suffix: body for suffix, body in data.items()}
    for suffix, query in (
        ("/benchmarks", {}), ("/benchmarks", {"runs": "false"}), ("/benchmarks/flights/versions", {}),
        ("/benchmarks/flights/versions/1/items", {}), ("/question-sets", {}), ("/scopes", {}), ("/owners", {}),
    ):
        path = fx.API + suffix
        key = path + ("?runs=false" if query else "")
        routes[key] = flights.timing_response(path, query)
    routes["/api/auth/me"] = flights.timing_response("/api/auth/me", {})
    for item in routes[fx.API + "/benchmarks/flights/versions/1/items"]:
        detail = data["/questions/" + item["question_id"]]
        item.update(question=detail["question"], **detail["ground_truth"])
    for query in ("per_set=true", "limit=100", "limit=100&question_set_ref=" + flights.DATASET):
        routes[fx.API + "/runs?" + query] = [run]
    return Story(reads() | routes, HOME)


def imported():
    """A volume-file benchmark with no authored run ID or version to borrow."""
    story = authored()
    routes = story.routes
    ref = "/Volumes/main/demo/question_sets/flight_target.yaml"
    key = "set_" + sha256(ref.encode()).hexdigest()[:12]
    for extra in ("", "?runs=false"):
        item, = routes[fx.API + "/benchmarks" + extra]
        item.update(benchmark_id=key, source="imported", origin="imported", question_set_ref=ref,
                    owner="", kind="target", latest_version=1)
    question_set, = routes[fx.API + "/question-sets"]
    question_set.update(name="Flights Q1-Q2", source="volume", ref=ref, version="acbd1234" * 8)
    by_ref = fx.API + "/runs?limit=100&question_set_ref="
    routes[by_ref + quote(ref, safe="")] = routes.pop(by_ref + flights.DATASET)
    for path in list(routes):
        if "/benchmarks/flights/" in path:
            del routes[path]
    detail = routes[RUNS + flights.RUN]
    detail["benchmark_version"] = None
    detail["run"].update(benchmark_id=None, benchmark_version=None, dataset_ref=None,
                         question_set_ref=ref, question_set_version=question_set["version"])
    return story


def recorded_question(wire):
    """Serve the very same Task 3 responses used to authorize the recorded turn."""
    req = wire["request"]
    rid = req["run_id"]
    base = RUNS + rid
    summary, detail = wire["run_detail"], wire["question_detail"]
    if (summary["run"]["run_id"] != rid or detail["run_id"] != rid
            or detail["question_id"] != req["focus_question_id"] or detail["question_id"] != "q1"
            or summary["publication"] != detail["publication"]
            or summary["publication"]["publication_id"] != req["publication_id"]):
        raise ValueError("Unbound recorded attempt")
    return Story(reads() | {
        "/api/auth/me": fx.GET["/api/auth/me"] | {"groups": ["base-group"]},
        fx.API + "/benchmarks?runs=false": [],
        base: summary,
        base + "/verdicts": {"run_id": rid, "verdicts": [{"ref": f"{rid}:q1:1", "verdict": None}]},
        base + "/questions/q1": detail,
    }, f"{HOME}&run={rid}&tab=questions&q=q1&qpage=1")


def generated_run(*, earlier=False):
    routes = deepcopy(generated.routes())
    if not earlier:
        benchmark, = routes[fx.API + "/benchmarks?runs=false"]
        benchmark.update(latest_version=1, question_set_ref=scope.dataset(1))
        routes[scope.SCOPES][0]["benchmark_version"] = 1
        routes[scope.BASE + "/benchmarks"] = routes[scope.BASE + "/benchmarks"][-1:]
    publication = {"source": "published", "policy_version": "1.0", "publication_id": sha256(b"generated v1").hexdigest()}
    detail = routes[scope.RUN]
    detail["run"].update(eval_principal="sales-group")
    for suffix in ("", "/scorecard", "/scorecard/by-level", "/questions/" + scope.Q1, "/recommendations"):
        routes[scope.RUN + suffix]["publication"] = publication
    group_attempts(routes[scope.RUN + "/questions/" + scope.Q1], fx.GROUP)
    routes[scope.RUN + RECS] = routes[scope.RUN + "/recommendations"] | {
        "review": {"state": "complete", "question_count": 0, "incomplete_count": 0, "items": [], "clean_confirmed": False}
    }
    return Story(routes, HOME + "&benchmark=" + scope.KEY)


def two_benchmarks():
    routes = authored().routes
    sales = generated_run().routes
    both = sales | routes
    both["/api/auth/me"]["groups"].append(fx.GROUP)
    both[scope.SCOPES] = sales[scope.SCOPES]
    listing = fx.API + "/benchmarks"
    for suffix in ("", "?runs=false"):
        both[listing + suffix] = routes[listing + suffix] + sales[listing + "?runs=false"]
    both[fx.API + "/runs?per_set=true"] += sales[fx.API + "/runs?per_set=true"]
    return Story(both, HOME)


def remove_evidence(story):
    """The permitted view loses the target, not the other proposals or the review concern."""
    recs = story.routes[scope.RUN + RECS]
    cards = recs["groups"][0]["levers"][0]["recommendations"]
    cards[:] = [card for card in cards if card["recommendation_id"] != fx.FIX]
    story.routes[scope.RUN]["run"]["fixes_waiting"] = {"curator": len(cards)}
    detail = story.routes[scope.RUN + "/questions/" + scope.Q1]
    detail["recommendation_ids"] = []
    detail["review_findings"] = [{"direction": "investigate", "code": "check_answer_difference",
                                  "check_id": "rows_match", "asker_ref": "base", "repeat": 1}]
    recs["review"].update(question_count=1, items=[{
        "question_id": scope.Q1, "question_label": fx.QUESTION, "primary": "investigate",
        "reasons": detail["review_findings"],
    }])
