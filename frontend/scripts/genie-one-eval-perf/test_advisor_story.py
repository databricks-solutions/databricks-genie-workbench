"""Offline fixture guards: python3 -B frontend/scripts/genie-one-eval-perf/test_advisor_story.py"""

import json
import unittest
from uuid import uuid4

import advisor_story as a
import fixtures as fx
import scope_story as scope


class AdvisorStoryTests(unittest.TestCase):
    def setUp(self):
        self.story = a.Story({"/api/settings": {}}, a.HOME)
        self.turn = a.request(fx.run, "a" * 64, "Why?", question="q1", repeat=1)
        self.actual = self.turn | {"turn_id": str(uuid4())}
        self.body = json.dumps(self.actual)

    def reply(self, method, path, body=None):
        return self.story.reply(method, fx.ORIGIN + path, body, {})

    def test_only_the_served_config_differs_between_arms(self):
        key = fx.API + "/config"
        shared = a.reads()
        off, on = (a.Story(shared, a.HOME, advisor_enabled=value) for value in (False, True))
        self.assertIs(off.routes[key]["advisor_enabled"], False)
        self.assertIs(on.routes[key]["advisor_enabled"], True)
        self.assertEqual(on.routes, off.routes | {key: off.routes[key] | {"advisor_enabled": True}})
        self.assertEqual(shared, a.reads())
        with self.assertRaises(ValueError):
            a.Story(shared, a.HOME, advisor_enabled="true")

    def test_closed_by_default_including_review_routes(self):
        for method, path, body in (
            ("POST", a.TURN, self.body), ("POST", fx.API + "/runs", "{}"),
            ("POST", fx.API + "/chat/turn", "{}"), ("PUT", "/api/settings", "{}"),
            ("GET", "/api/settings?extra=1", None), ("GET", "/api/settings", "{}"),
            ("GET", a.SESSIONS + "0" * 32, None), ("GET", a.HOME + "&extra=1", None),
        ):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.reply(method, path, body)
        for origin in ("http://eval.invalid", fx.ORIGIN + ":123", fx.ORIGIN + ".example"):
            with self.assertRaises(ValueError):
                self.story.reply("GET", origin + "/api/settings", None, {})
        self.assertEqual(self.reply("GET", "/api/settings")["json"], {})

    def test_send_is_one_exact_request_including_selection_and_fresh_uuid(self):
        self.story.send(self.turn, self.turn["turn_id"])
        for change in (
            {"publication_id": "b" * 64}, {"asker": "persona:other"}, {"focus_repeat_num": True},
            {"focus_question_id": "q2"}, {"message": "retry"}, {"turn_id": "bad"}, {"extra": None},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.reply("POST", a.TURN, json.dumps(self.actual | change))
        with self.assertRaises(ValueError):
            self.reply("POST", a.TURN, '{"message":"first",' + self.body[1:])
        for path in (a.TURN + "?x=1", fx.API + "/question-sets/drafts", fx.API + "/runs"):
            with self.assertRaises(ValueError):
                self.reply("POST", path, self.body)
        with self.assertRaises(AssertionError):
            self.story.check()
        self.assertEqual(self.reply("POST", a.TURN, self.body)["body"], self.actual["turn_id"])
        self.story.check()
        with self.assertRaises(ValueError):
            self.reply("POST", a.TURN, self.body)
        self.story.send(self.turn, "")
        with self.assertRaises(ValueError):
            self.reply("POST", a.TURN, self.body)

    def test_restore_and_stop_cannot_be_replayed_or_crossed(self):
        sid = "a" * 32
        session = a.SESSIONS + sid
        self.story.send(self.turn, "")
        self.reply("POST", a.TURN, self.body)
        self.story.restore(sid, self.turn["turn_id"])
        with self.assertRaises(ValueError):
            self.reply("GET", a.SESSIONS + "b" * 32)
        self.assertEqual(self.reply("GET", session)["body"], self.actual["turn_id"])
        with self.assertRaises(ValueError):
            self.reply("GET", session)
        self.story.stop(sid)
        cancel = session + "/turns/" + self.actual["turn_id"] + "/cancel"
        for path, body in ((cancel, "{}"), (cancel.replace(sid, "c" * 32), None),
                           (cancel.replace(self.actual["turn_id"], str(uuid4())), None)):
            with self.assertRaises(ValueError):
                self.reply("POST", path, body)
        self.assertTrue(self.reply("POST", cancel)["json"]["confirmed"])
        with self.assertRaises(ValueError):
            self.reply("POST", cancel)

    def test_generated_reads_share_one_selection_without_mutating_the_lab(self):
        story = a.generated_run()
        detail = story.routes[scope.RUN]
        publication = detail["publication"]
        self.assertEqual(publication["source"], "published")
        self.assertTrue(detail["run"]["eval_principal"])
        self.assertGreater(len(detail["questions"]), 50)
        question = story.routes[scope.RUN + "/questions/" + scope.Q1]
        self.assertEqual(question["repeats"][0]["run_as"], detail["run"]["eval_principal_name"])
        for suffix in (a.RECS, "/scorecard", "/scorecard/by-level", "/questions/" + scope.Q1):
            self.assertEqual(story.routes[scope.RUN + suffix]["publication"], publication)
        a.remove_evidence(story)
        self.assertFalse(question["recommendation_ids"])
        self.assertEqual(story.routes[scope.RUN + a.RECS]["review"]["items"][0]["question_id"], scope.Q1)
        untouched = a.generated_run().routes[scope.RUN + "/questions/" + scope.Q1]
        self.assertEqual(untouched["recommendation_ids"], [fx.FIX])


if __name__ == "__main__":
    unittest.main()
