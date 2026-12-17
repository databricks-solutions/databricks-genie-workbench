"""Offline fixture checks: python3 -B frontend/scripts/genie-one-eval-perf/test_scope_journey.py"""

import json
import unittest

import fixtures as fx
import scope_story as s


class StoryTests(unittest.TestCase):
    def setUp(self):
        self.story = s.Story("run")

    def get(self, path):
        return self.story.reply("GET", fx.ORIGIN + path, None, {})

    def write(self, *events):
        self.story.arm(*events)
        for event in events:
            method, path, payload = s.WRITES[event]
            data = None if payload is None else json.dumps(payload)
            self.story.reply(method, fx.ORIGIN + path, data, {})
        self.story.check()

    def test_exact_origin_routes_and_payloads_only(self):
        self.story.arm("create")
        valid = json.dumps(s.CREATE)
        for method, url, body in [
            ("GET", fx.ORIGIN + s.SCOPES + "?x=1", None),
            ("GET", fx.ORIGIN + s.SCOPES + "/assets?q=sales&q=sales&limit=100", None),
            ("GET", "http://eval.invalid" + s.SCOPES, None),
            ("GET", fx.ORIGIN + ".example" + s.SCOPES, None),
            ("GET", fx.ORIGIN + ":4040" + s.SCOPES, None),
            ("GET", fx.ORIGIN + "@example.invalid" + s.SCOPES, None),
            ("GET", fx.ORIGIN + "/assets/%2e%2e/other.js", None),
            ("GET", fx.ORIGIN + s.QUESTION_LINK, None),
            ("GET", fx.ORIGIN + fx.API + "/benchmarks/sales/versions", None),
            ("POST", fx.ORIGIN + ".example" + s.SCOPES, valid),
            ("POST", fx.ORIGIN + s.BASE + "/access/grants/run", "{}"),
            ("POST", fx.ORIGIN + s.SCOPES + "?version=1", valid),
            ("POST", fx.ORIGIN + s.SCOPES, json.dumps(s.CREATE | {"scope_id": "different"})),
            ("PUT", fx.ORIGIN + s.SCOPES, valid),
        ]:
            with self.subTest(method=method, url=url), self.assertRaises(ValueError):
                self.story.reply(method, url, body, {})
        with self.assertRaises(AssertionError):
            self.story.check()  # no rejected request may consume the armed save

    def test_domain_requires_the_selected_child_key_not_its_parent_id_or_tables(self):
        self.story = s.Story("domain")
        self.story.arm("create")
        with self.assertRaisesRegex(ValueError, "incorrect create"):
            self.story.reply("POST", fx.ORIGIN + s.SCOPES, json.dumps(s.CREATE), {})
        parent, child = self.get(s.ASSETS + "?kind=domain&limit=100")[1]
        self.assertEqual(child["parent_ref"], parent["ref"])
        domain = {"tag_key": "Commerce/Retail", "name": "Retail", "domain_id": None}
        definition = s.CREATE["definition"] | {"assets": [], "domains": [domain]}
        for wrong in (domain | {"tag_key": parent["ref"]}, domain | {"domain_id": child["domain_id"]}):
            bad = s.CREATE | {"definition": definition | {"domains": [wrong]}}
            with self.assertRaisesRegex(ValueError, "incorrect create"):
                self.story.reply("POST", fx.ORIGIN + s.SCOPES, json.dumps(bad), {})
        self.story.reply("POST", fx.ORIGIN + s.SCOPES, json.dumps(s.CREATE | {"definition": definition}), {})
        self.write("resolve")
        scope = self.get(s.BASE)[1]
        self.assertEqual(scope["definition"]["domains"], [domain])
        self.assertEqual(scope["definition"]["assets"], [])
        for asset in scope["resolution"]["assets"]:
            self.assertEqual(asset["included_because"], [{"via": "domain", "ref": child["ref"], "level": "schema"}])

    def test_unavailable_domains_are_not_an_empty_list_or_a_guess_from_catalog(self):
        self.story = s.Story("domain-unavailable")
        path = s.ASSETS + "?limit=100"
        self.assertEqual(self.story.headers(path), {"X-G1E-Unlisted-Kinds": "domain"})
        self.assertEqual(s.Story("run").headers(path), {})
        self.assertFalse(any(row["kind"] == "domain" for row in self.get(path)[1]))
        with self.assertRaises(ValueError):
            self.get(s.ASSETS + "?kind=domain&limit=100")
        self.write("create", "resolve")
        self.assertEqual(self.get(s.BASE)[1]["definition"]["domains"], [])

    def test_generation_requires_saved_estimate_and_only_a_poll_publishes(self):
        self.write("create", "resolve", "plan")
        self.story.arm("generate")
        start = fx.ORIGIN + s.BASE + "/generate"
        with self.assertRaises(ValueError):
            self.story.reply("POST", start, '{"plan_version":1}', {})
        self.get(s.ESTIMATE_PATH)
        for body in ('{"plan_version":2}', '{"plan_version":true}', '{"plan_version":2,"plan_version":1}'):
            with self.assertRaises(ValueError):
                self.story.reply("POST", start, body, {})
        self.story.reply("POST", start, '{"plan_version":1}', {})
        with self.assertRaises(ValueError):
            self.story.reply("POST", start, '{"plan_version":1}', {})
        self.assertEqual(self.get(s.LATEST)[1]["status"], "running")
        active, = self.get(s.SCOPES)[1]
        self.assertEqual(active["active"]["kind"], "generate")
        self.assertEqual(active["asset_counts"]["table"], len(s.RESOLVED["resolution"]["assets"]))
        self.assertEqual(active["scope_check"]["verdict"], "thin")
        self.assertIsNone(active["benchmark_items"])
        self.assertEqual(self.get(s.BASE + "/benchmarks")[1], [])
        self.assertEqual(self.get(s.BASE + "/patterns")[0], 404)
        self.story.finish_on_poll = True
        self.assertEqual(self.get(s.LATEST)[1]["benchmark_version"], 1)
        self.assertEqual(self.get(s.LATEST)[1]["summary"]["carried"], {"count": 0, "strength_split": {}})
        self.assertEqual(self.get(s.SCOPES)[1][0]["benchmark_items"], 3)
        self.assertEqual(self.get(s.BASE + "/patterns?benchmark_version=1")[1]["benchmark_version"], 1)
        with self.assertRaises(ValueError):
            self.get(s.BASE + "/patterns?benchmark_version=2")

    def test_mismatched_decision_leaves_pending_patterns_unchanged(self):
        self.story = s.Story("unconfirmed")
        self.write("create", "resolve", "plan")
        self.get(s.ESTIMATE_PATH)
        self.write("generate")
        path = s.BASE + "/patterns?benchmark_version=1"
        before = self.get(path)
        self.write("approve")
        self.assertEqual(self.get(path), before)

    def test_run_does_not_include_pending_or_follow_curated_version(self):
        self.write("create", "resolve", "plan")
        self.get(s.ESTIMATE_PATH)
        self.write("generate")
        self.story.finish_on_poll = True
        self.get(s.LATEST)
        self.get(s.BASE + "/patterns")
        self.write("approve")
        cards = self.get(s.BASE + "/patterns")[1]["patterns"]
        self.assertEqual([c["question"] for c in cards if c["section"] == "ready"], s.QUESTIONS[:2])
        self.get(s.BASE + "/benchmarks")
        self.get(s.ASKING)
        self.story.arm("run")
        method, path, body = s.WRITES["run"]
        self.assertEqual(body.get("asking_group"), fx.GROUP)
        for bad in ({k: v for k, v in body.items() if k != "asking_group"}, body | {"asking_group": "Other"}):
            with self.assertRaises(ValueError):
                self.story.reply(method, fx.ORIGIN + path, json.dumps(bad), {})
        with self.assertRaises(ValueError):
            self.story.reply(method, fx.ORIGIN + path, json.dumps(body | {"question_set_ref": s.dataset(2)}), {})
        self.story.reply(method, fx.ORIGIN + path, json.dumps(body), {})
        before = self.get(s.RUN)[1]
        self.assertEqual(before["benchmark_version"], 1)
        self.assertEqual(before["run"]["questions_left_out"]["awaiting_approval"], 1)
        self.assertEqual([q["question_id"] for q in before["questions"]], [s.Q1, s.Q2])
        self.assertEqual(before["questions"][0]["checks"][0]["check_id"], "rows_match")
        self.write("draft", "edit", "save")
        self.assertEqual(self.get(s.BASE + "/benchmarks")[1][0]["dataset_ref"], s.dataset(2))
        self.assertEqual(self.get(s.LATEST)[1]["benchmark_version"], 1)
        self.assertEqual(self.get(s.DRAFT)[1]["questions"][0]["expected_answer"], s.NEW_ANSWER)
        self.assertEqual(self.get(s.RUN)[1]["run"]["dataset_ref"], s.dataset(1))
        rows = self.get(s.BASE + "/benchmarks/2/items")[1]
        self.assertEqual([item["item_id"] for item in rows], [s.Q1, s.Q2, s.Q3])
        self.assertTrue(all(item["benchmark_version"] == 2 and item["scope_id"] == s.SCOPE for item in rows))
        self.assertEqual(rows[0]["correction"]["expected_answer"], s.NEW_ANSWER)
        self.assertEqual(rows[0]["golden_route"]["sql"], s.SQL)
        self.assertEqual([r["review"] for r in rows], ["reviewed", "auto_qualified", "auto_qualified"])
        with self.assertRaises(ValueError):
            self.get(s.BASE + "/benchmarks/3/items")
        with self.assertRaises(ValueError):
            self.get(s.ASKING)  # The v1 group lookup is no longer the active version's.
        question = self.get(s.RUN + "/questions/" + s.Q1)[1]
        self.assertIsNone(question["ground_truth"]["expected_answer"])
        self.assertEqual(question["reference"]["result"]["rows"], [[4200000]])
        self.assertEqual(question["repeats"][0]["query_results"][0]["rows"], [[4500000]])
        self.assertEqual(question["sources"]["answer_status"], "checked")
        self.assertEqual(question["sources"]["expected"][0]["ref"], s.TABLES[0]["ref"])

        # A new generation uses a new estimate and attempt, and must not relabel the original run.
        self.story.arm("regenerate")
        with self.assertRaises(ValueError):
            self.story.reply("POST", fx.ORIGIN + s.BASE + "/generate", '{"plan_version":1}', {})
        self.get(s.ESTIMATE_PATH)
        self.story.reply("POST", fx.ORIGIN + s.BASE + "/generate", '{"plan_version":1}', {})
        latest = self.get(s.LATEST)[1]
        self.assertEqual(latest["benchmark_version"], 3)
        self.assertNotEqual(latest["generate_run_id"], s.GEN["generate_run_id"])
        self.assertEqual(latest["summary"]["carried"]["count"], 1)
        versions = self.get(s.BASE + "/benchmarks")[1]
        self.assertEqual([v["dataset_ref"] for v in versions], [s.dataset(i) for i in (3, 2, 1)])
        self.assertIsNone(versions[1]["generate_run_id"])
        self.assertEqual(versions[2]["generate_run_id"], s.GEN["generate_run_id"])
        self.assertEqual(versions[2]["summary"]["carried"], {"count": 0, "strength_split": {}})
        self.assertEqual(self.get(s.RUN)[1], before)

    def test_search_returns_the_two_planned_sales_sources_among_realistic_alternatives(self):
        rows = self.get(s.ASSETS + "?q=sales&limit=100")[1]
        self.assertEqual(len({r["ref"] for r in rows}), 100)
        self.assertEqual([r["name"] for r in rows[:2]], ["net_sales_orders", "store_sales_by_day"])
        self.assertEqual([r["ref"] for r in rows[:2]], [t["ref"] for t in s.TABLES])
        self.assertTrue(all("sales" in r["name"] for r in rows))

    def test_limited_access_distinguishes_the_owner_from_the_group_needing_select(self):
        self.story = s.Story("limited")
        self.write("create")
        self.write("create", "resolve")
        row = self.get(s.BASE + "/access")[1]["assets"][1]
        self.assertEqual(row["missing"], ["SELECT"])
        self.assertNotEqual(row["owner"], fx.GROUP)
        self.assertEqual(row["grant_sql"], [
            f"GRANT SELECT ON TABLE `demo`.`retail`.`store_sales_by_day` TO `{fx.GROUP}`;"])
        self.assertFalse(any("grants" in path for _, path, _ in self.story.calls))

    def test_forecast_shares_and_one_ask_per_question_without_personas(self):
        forecast = s.CHECK["forecast"]
        self.assertAlmostEqual(sum(forecast[k] for k in ("certified", "defined", "inferred")), 1)
        self.assertEqual(s.ESTIMATE["model_calls"]["corroboration"], 2 * forecast["inferred_questions"])
        self.assertEqual(s.ESTIMATE["personas"], 0)
        self.assertEqual(s.ESTIMATE["asks"], sum(c["target_count"] for c in s.PLAN["cells"]))


if __name__ == "__main__":
    unittest.main()
