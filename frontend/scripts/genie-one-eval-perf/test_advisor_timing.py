"""python3 -B frontend/scripts/genie-one-eval-perf/test_advisor_timing.py"""

import json
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import advisor_story as a
import advisor_timing as lab
import fixtures as fx
import measure


class TimingTests(unittest.TestCase):
    def test_smoke_is_never_counted_and_pair_order_is_balanced(self):
        self.assertEqual(lab.COHORTS, {"native": (1, 0), "constrained": (2, 80)})
        smoke = [(0, ("off", "enabled"))]
        self.assertEqual(list(lab.schedule(1)), smoke)
        self.assertEqual(
            list(lab.schedule(20)),
            smoke + [(i, ("off", "enabled") if i % 2 else ("enabled", "off")) for i in range(1, 21)],
        )
        for invalid in (0, 2, 19, 21):
            with self.assertRaises(ValueError):
                list(lab.schedule(invalid))

    def test_missing_or_invalid_times_never_become_filtered_percentiles(self):
        values = list(range(1, 20)) + [5000]
        summary = lab.distribution(values)
        self.assertEqual(
            (summary["median"], summary["p75"], summary["p95"], summary["maximum"]), (10.5, 15, 19, 5000)
        )
        for short in (values[:-1], values + [1], [*values[:-1], None], [*values[:-1], -1]):
            incomplete = lab.distribution(short)
            self.assertFalse(incomplete["complete"])
            self.assertIsNone(incomplete["median"])
            self.assertIsNone(incomplete["p95"])

    def test_summary_uses_each_paired_iteration_once_and_flags_both_regression_conditions(self):
        rows = []
        for i, order in lab.schedule(20):
            for arm in order:
                times = {"home": 100, "overview": 1000}
                if arm == "enabled":
                    times = {"home": 151, "overview": 1051}
                rows.append(
                    {
                        "iteration": i,
                        "arm": arm,
                        "journey": "benchmark",
                        "errors": [],
                        "ms": times if i else {"home": 9999, "overview": 9999},
                        "cls": 0.11 if i == 2 else 0,
                        "initial_js_decoded_bytes": 100,
                    }
                )
        result = lab.summarize(rows)["benchmark"]
        self.assertEqual(result["closed_p95_regressions"], ["home"])
        self.assertEqual(result["arms"]["off"]["ms"]["home"]["maximum"], 100)
        self.assertEqual(result["arms"]["enabled"]["cls_over_bar"], [2])
        rows[-1]["iteration"] = 1
        with self.assertRaises(ValueError):
            lab.summarize(rows)

    def test_event_clocks_start_at_delivery_not_dispatch_and_never_infer_missing_status(self):
        row = {"journey": "question", "arm": "enabled", "back_state": {"focused": False}}
        data = {
            "marks": {
                "question": {"start": 0, "end": 1},
                "send_feedback": {"start": 10, "end": 40},
                "send_answer": {"start": 10, "end": 240},
                "send_completion": {"start": 10, "end": 250},
                "back_ready": {"start": 300, "end": 331},
                "back": {"start": 300, "end": 332},
            },
            "received": {"activity": 30, "message": 220, "done": 220},
            "entries": [],
            "tasks": [],
            "shifts": [],
        }
        lab.record(row, data, [], 0)
        times = row["ms"]
        self.assertEqual(
            (times["send_feedback"], times["send_answer"], times["send_completion"]), (30, 230, 240)
        )
        self.assertEqual((times["message_to_paint"], times["done_to_paint"]), (20, 30))
        self.assertIsNone(times["activity_to_paint"])
        self.assertIsNone(times["send_status"])
        self.assertEqual(times["back_ready"], 31)
        self.assertIsNone(times["back"])
        self.assertEqual(data["marks"]["back"]["end"], 332)
        self.assertIsNone(row["initial_js_decoded_bytes"])

    def test_closed_reads_compare_exact_multisets_without_paths_or_ids(self):
        run = a.RUNS + fx.RUN
        reads = [("GET", run), ("GET", run), ("GET", "/api/settings?value=private")]
        closed = lab.closed_reads(reads + [("GET", "/assets/app.js")])
        self.assertEqual(closed, lab.closed_reads(reads[::-1]))
        self.assertEqual(closed["count"], 3)
        self.assertNotEqual(closed, lab.closed_reads(reads[1:]))
        self.assertNotEqual(closed, lab.closed_reads([*reads[:2], ("GET", "/api/settings?value=other")]))
        for marker in (fx.RUN, "private", "/api/"):
            self.assertNotIn(marker, json.dumps(closed))
        for row in (("POST", run), ("POST", a.TURN), ("GET", a.SESSIONS + "x")):
            with self.assertRaises(ValueError):
                lab.closed_reads([*reads, row])

    def test_incomplete_api_timings_or_missing_throttle_invalidate_attempt(self):
        calls = [("GET", "/api/settings")]
        entry = {"name": fx.ORIGIN + calls[0][1], "startTime": 4, "responseEnd": 84, "responseStatus": 200}
        lab.check_api(calls, [entry], 80)
        for entries in ([], [entry, entry], [entry | {"responseEnd": 14}], [entry | {"responseStatus": 403}]):
            with self.assertRaises(ValueError):
                lab.check_api(calls, entries, 80)

    def test_cls_uses_max_session_window_and_excludes_recent_input(self):
        shifts = [[0, 0.01, False], [500, 0.6, True], [850, 0.03, False], [2000, 0.02, False]]
        self.assertAlmostEqual(lab.cls(shifts), 0.04)
        self.assertAlmostEqual(lab.cls([[i * 900, 0.01, False] for i in range(7)]), 0.06)

    def test_output_cannot_be_in_checkout_even_through_symlink(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base / "link").symlink_to(a.ROOT, target_is_directory=True)
            for invalid in (a.ROOT, base / "link" / "reports"):
                with self.assertRaises(ValueError):
                    lab.output_dir(invalid)
            out = lab.output_dir(base)
            self.assertEqual(out.parent, base.resolve())
            self.assertFalse(out.stat().st_mode & 0o077)

    def test_only_review_story_can_consume_one_armed_turn(self):
        req = a.request(fx.run, "a" * 64, "Why?", question="q1", repeat=1)
        sid = "a" * 32
        reply = {
            "role": "assistant",
            "turn_id": req["turn_id"],
            "content": "Recorded ✓",
            "verified": True,
            "evidence_citations": [{"label": "Evidence"}],
            "ui_elements": [{"kind": "answer"}],
        }
        session = {"session_id": sid, "messages": [{"content": req["message"]}, reply]}
        frames = [
            ("session", {"session_id": sid}),
            ("activity", {"label": "Verifying explanation..."}),
            ("message", reply),
            ("done", {"turn_id": req["turn_id"], "status": "completed"}),
        ]
        body = "".join(f"event: {kind}\ndata: {json.dumps(data)}\n\n" for kind, data in frames)
        stream = {"status": 200, "path": a.TURN, "headers": {"content-type": "text/event-stream"}, "body": body}
        restored = {"status": 200, "path": a.SESSIONS + sid, "body": json.dumps(session)}
        wire = {"request": req, "stream": stream, "restored": restored}
        story = a.Story({}, a.HOME)
        url = fx.ORIGIN + a.TURN
        actual = json.dumps(req | {"turn_id": str(uuid4())})
        with self.assertRaises(ValueError):
            measure.resolve("POST", url, {})
        with self.assertRaises(ValueError):
            story.reply("POST", url, actual, {})
        lab.arm_turn(story, wire)
        with self.assertRaises(ValueError):
            story.reply("POST", fx.ORIGIN + fx.API + "/runs", actual, {})
        self.assertIn("event: message", story.reply("POST", url, actual, {})["body"])
        with self.assertRaises(ValueError):
            story.reply("POST", url, actual, {})
        for broken in (
            stream | {"path": fx.API + "/runs"},
            stream | {"body": body.split("event: done")[0]},
            stream | {"body": body.replace('"verified": true', '"verified": false')},
        ):
            with self.assertRaises(ValueError):
                lab.arm_turn(story, wire | {"stream": broken})
        crossed = deepcopy(session)
        crossed["messages"][1]["content"] = "Other reply"
        with self.assertRaises(ValueError):
            lab.arm_turn(story, wire | {"restored": restored | {"body": json.dumps(crossed)}})
        story.check()


if __name__ == "__main__":
    unittest.main()
