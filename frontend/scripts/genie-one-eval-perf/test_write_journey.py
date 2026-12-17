"""Offline guards: python3 -B frontend/scripts/genie-one-eval-perf/test_write_journey.py"""

import json
import unittest

import fixtures as fx
import write_journey as w


class WriteStoryTests(unittest.TestCase):
    def setUp(self):
        self.story = w.WriteStory()

    def reply(self, method, path, raw=None):
        return self.story.reply(method, fx.ORIGIN + path, raw, {})

    def test_closed_until_armed_including_speculative_reads(self):
        for method, path in (
            ("POST", w.TURN),
            ("GET", w.DRAFT),
            ("GET", w.ITEMS),
            ("POST", w.LIVE),
            ("POST", w.VERDICT),
            ("POST", w.DRAFT + "/save"),
            ("GET", fx.API + "/runs"),
            ("GET", fx.API + "/chat/sessions/" + w.SID),
            ("GET", "/api/models?extra=1"),
            ("POST", fx.API + "/chat/review/turn"),
        ):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.reply(method, path)
        with self.assertRaises(ValueError):
            self.story.reply("GET", fx.ORIGIN + ".example/api/models", None, {})
        self.reply("GET", "/api/models")
        with self.assertRaises(ValueError):
            self.reply("GET", "/api/models")

    def test_exact_one_shot_turn_and_its_single_fresh_draft(self):
        self.story.change(2)
        for path in (w.DRAFT, "/api/settings"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.reply("GET", path)
        expected = {"message": w.FIRST, "session_id": None, "notes": []}
        for raw in (
            "{}",
            '{"notes":[],' + json.dumps(expected)[1:],
            json.dumps(expected | {"message": "unrelated"}),
            json.dumps(expected | {"model": "unexpected"}),
            json.dumps(expected | {"session_id": w.SID}),
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.reply("POST", w.TURN, raw)
        turn = self.reply("POST", w.TURN, json.dumps(expected))
        self.assertEqual(turn["content_type"], "text/event-stream")
        self.assertIn("event: draft_changed", turn["body"])
        with self.assertRaises(ValueError):
            self.reply("POST", w.TURN, json.dumps(expected))
        with self.assertRaises(AssertionError):
            self.story.check()
        doc = self.reply("GET", w.DRAFT)["json"]
        self.assertEqual(doc["questions"][2]["question"], w.ORIGINAL)
        self.reply("GET", "/api/settings")
        with self.assertRaises(ValueError):
            self.reply("GET", "/api/settings")
        with self.assertRaises(ValueError):
            self.reply("GET", w.DRAFT)
        self.story.check()

    def test_save_does_not_allow_early_reads_or_duplicate_writes(self):
        self.story.save()
        path = w.DRAFT + "/save"
        body = json.dumps({"revision": 4, "name": w.NAME})
        with self.assertRaises(ValueError):
            self.reply("GET", w.ITEMS)
        with self.assertRaises(ValueError):
            self.reply("POST", path, json.dumps({"revision": 3, "name": w.NAME}))
        self.assertEqual(self.reply("POST", path, body)["json"]["version"], 1)
        with self.assertRaises(ValueError):
            self.reply("POST", path, body)
        self.assertEqual(len(self.reply("GET", w.ITEMS)["json"]), 5)

    def test_grade_cannot_edit_another_row_or_revision(self):
        self.story.grade()
        self.reply("POST", w.VERDICT, '{"verdict":"right"}')
        edit = {"op": "accept_answer", "question_id": "q3", "observation_ref": w.REF}
        for rev, patch in (
            (True, {}),
            (2, {}),
            (3, {"question_id": "q2"}),
            (3, {"observation_ref": "other"}),
        ):
            with self.subTest(rev=rev, patch=patch), self.assertRaises(ValueError):
                self.reply(
                    "POST",
                    w.DRAFT + "/edits",
                    json.dumps({"revision": rev, "edits": [edit | patch]}),
                )
        result = self.reply(
            "POST", w.DRAFT + "/edits", json.dumps({"revision": 3, "edits": [edit]})
        )
        self.assertEqual(result["json"]["questions"][2]["expected_answer"], w.ANSWER)
        self.assertEqual(result["json"]["revision"], 4)
        with self.assertRaises(ValueError):
            self.reply("POST", w.DRAFT + "/save", '{"revision":4}')


if __name__ == "__main__":
    unittest.main()
