"""Focused checks: python3 -B frontend/scripts/genie-one-eval-perf/test_measure.py"""

import unittest
from contextlib import contextmanager

import fixtures
import measure
import scope_story as s


class RecorderTests(unittest.TestCase):
    def test_recorded_flights_require_exact_route_and_no_synthetic_run_fallback(self):
        import review_journey as story

        run = fixtures.ORIGIN + fixtures.API + "/runs/" + story.RUN
        suffix = "/recommendations?include_review=true"
        recorded = {suffix: {"groups": [], "review": {"question_count": 2}}}
        replay = story.ReviewStory("two_flight", recorded=recorded)
        self.assertEqual(replay.reply("GET", run + suffix, None, {}), (200, recorded[suffix]))
        for method, path in [
            ("GET", "/recommendations"), ("GET", suffix + "&include_review=true"),
            ("GET", "/scorecard"), ("GET", "/questions/" + story.Q2_ID), ("POST", suffix),
        ]:
            with self.subTest(path=path), self.assertRaises(ValueError):
                replay.reply(method, run + path, None, {})

    def test_authored_read_only_focus_and_scope(self):
        import review_journey as story

        def get(suffix, method="GET"):
            return measure.resolve(method, fixtures.ORIGIN + fixtures.API + suffix, {}, "authored_review")

        run = "/runs/" + story.RUN
        result = get(run + "/recommendations?include_review=true")
        self.assertEqual(result["groups"], [])
        self.assertEqual([i["question_id"] for i in result["review"]["items"]], [story.Q1_ID, story.Q2_ID])
        self.assertEqual(get(run + "/questions/" + story.Q2_ID)["question"], story.Q2_TEXT)
        self.assertIsNone(get(run + "/questions/" + story.Q2_ID)["answer_outcome"])
        self.assertIsNone(next(q["answer_outcome"] for q in get(run)["questions"] if q["question_id"] == story.Q2_ID))
        for suffix, method in [
            (run + "/recommendations?include_review=true&include_review=false", "GET"),
            (run + "/recommendations?include_review=maybe", "GET"),
            (run + "/questions/" + story.Q1_ID, "GET"),
            ("/runs/" + story.CTRL_RUN, "GET"),
            ("/question-sets/drafts", "POST"),
        ]:
            with self.subTest(path=suffix), self.assertRaises(ValueError):
                get(suffix, method)

    def test_constrained_requires_measured_api_latency_not_a_profile_label(self):
        data = {"stale": False, "tasks": [], "shifts": [], "starts": {"summary": 0}, "marks": {"summary": 152},
                "entries": [{"name": fixtures.ORIGIN + fixtures.API + "/availability", "startTime": 5,
                             "responseStart": 20, "responseEnd": 22, "decodedBodySize": 4, "responseStatus": 200}]}
        result = {"journey": "summary", "errors": [], "counts": {"/availability": 1}, "markers": {}, "api_delay_ms": 80}
        measure.record(result, data)
        self.assertIn("missing_api_delay", result["errors"])
        data["entries"][0].update(responseStart=86, responseEnd=88)
        result["errors"].clear()
        measure.record(result, data)
        self.assertFalse(result["errors"])

    def test_dispatch_follows_the_requested_answer_not_an_unrelated_breadcrumb(self):
        marker = dict(ms=450, js_decoded_bytes=110, requests=[
            dict(family="/benchmarks", dispatch_ms=1),
            dict(family="/runs/:run", dispatch_ms=305),
        ])
        report = measure.scorecard("incorrect", [marker] * 20, 20)
        self.assertEqual(report["dispatch_p75_ms"], 305)
        self.assertEqual(report["median_js_bytes"], 110)
        self.assertIsNone(measure.scorecard("detail", [marker] * 20, 20)["dispatch_p75_ms"])
        failed = measure.scorecard("incorrect", [marker] * 19 + [None], 20)
        self.assertEqual(failed["failed"], 1)
        self.assertIsNone(failed["dispatch_p75_ms"])

    def test_nearest_rank_and_insufficient_samples(self):
        result = measure.summary(list(range(20, 0, -1)))
        self.assertEqual((result["median"], result["p75"], result["p95"]), (10.5, 15, 19))
        self.assertTrue(result["complete"])
        self.assertFalse(measure.summary([1] * 20, requested=21)["complete"])
        for values in ([], [None], [1] * 19 + [None]):
            result = measure.summary(values)
            self.assertIsNone(result["p95"])
            self.assertEqual(result["failed"], values.count(None))
            self.assertFalse(result["complete"])

    def test_missing_marker_denial_or_unmatched_request_invalidates_attempt(self):
        data = dict(stale=False, entries=[], tasks=[], shifts=[], starts={"summary": 0}, marks={})
        result = dict(journey="summary", errors=[], counts={"/availability": 1}, markers={})
        measure.record(result, data)
        self.assertIn("missing:summary", result["errors"])
        self.assertIn("incomplete_request_timing", result["errors"])
        self.assertEqual(result["markers"], {})
        result["errors"].clear()
        data["entries"].append(dict(name=fixtures.ORIGIN + fixtures.API + "/availability", startTime=10,
                                    responseStart=15, responseEnd=18, decodedBodySize=4, responseStatus=403))
        data["marks"]["summary"] = 816
        measure.record(result, data)
        self.assertEqual(result["errors"], ["api_failure"])

    def test_no_writes_remote_urls_unknown_reads_or_asset_escape(self):
        home = fixtures.ORIGIN + fixtures.API + "/benchmarks"
        for method, url in [
            ("POST", home), ("GET", home.replace(".invalid", ".invalid.example")),
            ("GET", home + "/unknown"), ("GET", home + "?runs=maybe"),
            ("GET", fixtures.ORIGIN + "/assets/%2e%2e/other.js"),
        ]:
            with self.subTest(url=url), self.assertRaises(ValueError):
                measure.resolve(method, url, {})

    def test_lean_and_enriched_are_distinct(self):
        home = fixtures.ORIGIN + fixtures.API + "/benchmarks"
        self.assertNotIn("latest_run", measure.resolve("GET", home + "?runs=false", {})[0])
        self.assertIn("latest_run", measure.resolve("GET", home, {})[0])

    def test_dispatch_windows_do_not_sum_parallel_reads_or_count_consumers(self):
        rows = [
            dict(name=fixtures.ORIGIN + fixtures.API + path, startTime=start,
                 responseStart=start + 10, responseEnd=start + 50, decodedBodySize=100)
            for path, start in [("/config", 20), ("/availability", 170), ("/benchmarks?runs=false", 180)]
        ]
        stats = measure.window(rows, 150, 210)
        self.assertEqual(stats["first_dispatch_ms"], 20)
        self.assertEqual(sum(stats["counts"].values()), 2)
        self.assertEqual(stats["requests"][1]["body_ms"], 80)
        self.assertNotIn("false", str(stats))
        self.assertIsNone(measure.window(rows, 220, 250)["first_dispatch_ms"])

    def test_generated_reads_are_opt_in_get_only_and_version_pinned(self):
        self.assertEqual(tuple(measure.STEPS), ("review", "summary", "scope", "chat"))
        path = fixtures.ORIGIN + s.BASE + "/benchmarks/1/items"

        def read(url, method="GET"):
            return measure.resolve(method, url, {}, journey="generated_benchmark")

        old, new = read(path), read(path.replace("/1/", "/2/"))
        self.assertEqual((old[0]["benchmark_version"], new[0]["benchmark_version"]), (1, 2))
        self.assertEqual(old[0]["item_id"], s.Q1)
        self.assertIsNone(old[0]["correction"])
        self.assertTrue(new[0]["correction"])
        with self.assertRaises(ValueError):
            measure.resolve("GET", path, {})
        for url, method in [(path, "POST"), (path + "?holdout=false", "GET"),
                            (path.replace(".invalid", ".example"), "GET"),
                            (path.replace("/1/", "/3/"), "GET"),
                            (fixtures.ORIGIN + s.BASE + "/patterns?benchmark_version=2&benchmark_version=1", "GET")]:
            with self.subTest(url=url, method=method), self.assertRaises(ValueError):
                read(url, method)
        self.assertEqual(measure.resolve("GET", fixtures.ORIGIN + s.RUN, {})["run"], fixtures.run)
        run = read(fixtures.ORIGIN + s.RUN)
        self.assertEqual(run["run"]["benchmark_version"], 1)
        recs = read(fixtures.ORIGIN + s.RUN + "/recommendations")["groups"][0]["levers"][0]["recommendations"]
        self.assertEqual(len({r["recommendation_id"] for r in recs}), 50)
        self.assertEqual(recs[-1]["recommendation_id"], fixtures.FIX)
        self.assertNotEqual(recs[0]["recommendation_id"], fixtures.FIX)
        self.assertEqual({r["source_questions"][0]["question_id"] for r in recs},
                         set(run["run"]["headline"]["wrong_question_ids"]))
        self.assertEqual(read(fixtures.ORIGIN + s.LATEST)["benchmark_version"], 1)

    def test_generated_timing_keeps_distinct_versions_and_rejects_overlapping_same_read(self):
        def entry(path, start, end):
            return {"name": fixtures.ORIGIN + path, "startTime": start, "responseStart": end, "responseEnd": end,
                    "decodedBodySize": 80, "responseStatus": 200}

        def record(entries):
            counts = measure.window(entries, 0, 200, "generated_run")["counts"]
            result = {"journey": "generated_run", "markers": {}, "counts": counts, "errors": []}
            measure.record(result, {"entries": entries, "stale": False, "tasks": [], "shifts": [],
                                    "starts": {"run_questions": 0, "run_fixes": 100},
                                    "feedback": {"run_fixes": 112}, "marks": {"run_questions": 80, "run_fixes": 180}})
            return result

        patterns = s.BASE + "/patterns?benchmark_version="
        entries = [entry(s.RUN, 1, 30), entry(patterns + "1", 2, 30), entry(patterns + "2", 3, 32),
                   entry(s.RUN + "/recommendations", 105, 130)]
        result = record(entries)
        self.assertFalse(result["errors"])
        self.assertEqual(result["markers"]["run_fixes"]["feedback_ms"], 12)
        self.assertEqual(result["markers"]["run_fixes"]["reply_to_render_ms"], 50)
        self.assertIn("overlapping_read", record([*entries, entry(patterns + "2", 10, 40)])["errors"])
        self.assertFalse(record([*entries, entry(patterns + "2", 45, 60)])["errors"])
        pending = record([*entries[:-1], entry(s.RUN + "/recommendations", 105, 195)])
        self.assertIsNone(pending["markers"]["run_fixes"]["reply_to_render_ms"])

    def test_scope_fixes_reads_ten_distinct_runs_without_loading_any_review(self):
        def read(path):
            return measure.resolve("GET", fixtures.ORIGIN + fixtures.API + path, {}, "scope_fixes")

        runs = read("/runs?limit=100&scope_id=" + s.SCOPE)
        self.assertEqual(len({r["run_id"] for r in runs}), 10)
        for run in runs:
            self.assertEqual((run["scope_id"], run["status"]), (s.SCOPE, "succeeded"))
            path = f"/runs/{run['run_id']}/recommendations"
            self.assertEqual(read(path)["run_id"], run["run_id"])
            with self.assertRaises(ValueError):
                read(path + "?include_review=true")
        self.assertEqual(len(measure.resolve("GET", fixtures.ORIGIN + fixtures.API +
                                            "/runs?limit=100&scope_id=" + s.SCOPE, {}, "generated_benchmark")), 1)


class FrameTests(unittest.TestCase):
    def test_authored_revisit_is_distinct_and_wrong_question_or_disabled_action_is_not_ready(self):
        import review_journey as story

        with self.offline_frame("authored_review", "benchmark=flights&tab=fixes") as page:
            marks = page.evaluate("""([run,id,title]) => {
              const tick = t => {lab.sample(t); lab.sample(t+1)}
              const queue = `<div data-testid="g1e-benchmark-panel-fixes">
                0 suggested fixes · 2 questions need review
                <div data-question-id="${id}">${title}
                  <button data-testid="g1e-review-open" data-action="ground_truth">Review ground truth</button>
                </div></div>`
              const home = location.href
              document.body.innerHTML = queue
              tick(10)
              for (const t of [20, 120]) {
                document.querySelector('button').click()
                history.replaceState({}, '', '?run='+run)
                document.body.innerHTML = `<h1 data-testid="g1e-ws-title">Stale</h1>
                  <button data-testid="g1e-ws-back">Back</button>
                  <button data-testid="g1e-ws-add-ground-truth">Add ground truth</button>`
                tick(t)
                document.querySelector('h1').textContent = title
                document.querySelector('button:last-child').disabled = true
                tick(t+10)
                document.querySelector('button:last-child').disabled = false
                tick(t+20)
                document.querySelector('button').click()
                history.replaceState({}, '', home)
                document.body.innerHTML = queue
                if (t>100) document.querySelector('button').focus()
                tick(t+30)
              }
              return [lab.marks,lab.restored,lab.stale]
            }""", [story.RUN, story.Q2_ID, story.Q2_TEXT])
            self.assertEqual(marks, [
                {"authored_fixes": 11, "first_q2": 41, "first_back": 51, "warm_q2": 141, "warm_back": 151},
                {"first_back": False, "warm_back": True}, False,
            ])

    def test_generated_frames_require_exact_version_and_actionable_first_item(self):
        with self.offline_frame("generated_benchmark", f"benchmark={s.KEY}&tab=questions") as page:
            marks = page.evaluate("""qid => {
              document.body.innerHTML = `
                <button data-testid="g1e-benchmark-tab-questions" aria-selected="true"></button>
                <div data-testid="g1e-benchmark-panel-questions">
                  <select data-testid="g1e-bench-version"><option value="1">v1</option><option value="2">v2 (current)</option></select>
                  <div data-testid="g1e-bench-question">
                    <button data-testid="g1e-bench-question-open" data-item-id="${qid}">What were net sales?</button>
                    <div data-testid="g1e-bench-question-corrected">Corrected</div>
                  </div>
                </div>`
              document.querySelector('button').click()
              const select = document.querySelector('select'), item = document.querySelector('[data-item-id]')
              lab.sample(10); lab.sample(20)
              select.value = '2'; item.dataset.itemId = 'other'
              lab.sample(30); lab.sample(40)
              item.dataset.itemId = qid; item.disabled = true
              lab.sample(50); lab.sample(60)
              item.disabled = false
              lab.sample(70); lab.sample(80)
              select.value = '1'
              lab.sample(90)
              return [lab.marks.benchmark_questions, lab.stale]
            }""", s.Q1)
            self.assertEqual(marks, [80, True])

    def test_related_fix_and_return_reject_unrelated_card_hidden_answer_and_lost_focus(self):
        with self.offline_frame("generated_review", f"run={fixtures.RUN}&tab=questions&q={s.Q1}&qpage=1&filter=selection:abc") as page:
            marks = page.evaluate("""([qid, fix, href]) => {
              document.body.innerHTML = `
                <div id="answer">
                  <button data-testid="g1e-ws-list-row" data-question-id="${qid}" aria-current="true"></button>
                  <h1 data-testid="g1e-ws-title">What were net sales?</h1>
                  <span data-testid="g1e-ws-answer">Wrong</span>
                  <div data-testid="g1e-answer-pair">net_sales: 4200000<p data-testid="g1e-ws-answered-text">$4.5 million</p></div>
                  <button id="open" data-testid="g1e-ws-open-fix">Review suggested fix</button>
                </div>
                <button data-testid="g1e-detail-tab-recommendations" aria-selected="true"></button>
                <div data-testid="g1e-detail-panel-recommendations">
                  <article data-testid="g1e-fix-card" data-recommendation-id="unrelated" data-state="proposed">
                    <h3 tabindex="-1" data-testid="g1e-fix-title">Related suggestion · Net sales</h3>
                    <p data-testid="g1e-fix-owner">Owner: Curator · Sales operations</p>
                    <a data-testid="g1e-fix-question-link" href="${href}">What were net sales?</a>
                    <details open data-testid="g1e-fix-change"><summary>Review proposed change</summary>Subtract refunds.</details>
                    <button data-testid="g1e-fixes-back">Back to question</button>
                  </article>
                </div>`
              const answer = document.querySelector('#answer'), open = document.querySelector('#open')
              const card = document.querySelector('article'), title = card.querySelector('h3'), link = card.querySelector('a')
              const url = location.href
              open.focus(); open.click(); answer.hidden = true
              history.replaceState({}, '', url.split('&tab=')[0] + '&tab=recommendations')
              title.focus()
              lab.sample(10); lab.sample(20)
              card.dataset.recommendationId = fix; link.href = href + '9'
              lab.sample(30); lab.sample(40)
              link.href = href; title.blur()
              lab.sample(50); lab.sample(60)
              title.focus()
              lab.sample(70); lab.sample(80)
              card.querySelector('button').click()
              history.replaceState({}, '', url)
              lab.sample(90); lab.sample(100)
              answer.hidden = false; card.parentElement.hidden = true
              lab.sample(110); lab.sample(120)
              open.focus(); history.replaceState({}, '', url.replace('selection:abc', 'selection:other'))
              lab.sample(130); lab.sample(140)
              history.replaceState({}, '', url)
              lab.sample(150); lab.sample(160)
              return [lab.marks.related_fix, lab.marks.return_question, lab.stale]
            }""", [s.Q1, fixtures.FIX, s.QUESTION_LINK])
            self.assertEqual(marks, [80, 160, False])

    def test_return_list_rejects_reordered_members_even_if_count_and_first_row_match(self):
        run = measure.resolve("GET", fixtures.ORIGIN + s.RUN, {}, journey="generated_review")["run"]
        with self.offline_frame("generated_review", f"run={fixtures.RUN}&tab=questions&filter=selection:abc") as page:
            mark = page.evaluate("""ids => {
              document.body.innerHTML = `
                <button data-testid="g1e-detail-tab-questions" aria-selected="true"></button>
                <div data-testid="g1e-detail-panel-questions">
                  <div data-testid="g1e-q-ids-pill">Wrong in this run: 50 questions</div>
                  <div data-testid="g1e-q-shown">50 of 50 shown</div>
                  <div data-testid="g1e-q-scroll">${ids.map(id => `
                    <div data-testid="g1e-q-row" data-question-id="${id}" data-state="wrong">
                      <button data-testid="g1e-q-open">What were net sales?</button>
                      <span data-testid="g1e-q-outcome">Wrong</span>
                    </div>`).join('')}</div>
                </div>
                <button data-testid="g1e-ws-back">Back</button>`
              const rows = document.querySelectorAll('[data-question-id]')
              const first = rows[0].querySelector('button')
              first.click()
              document.querySelector('[data-testid=g1e-ws-back]').click()
              first.focus()
              rows[1].before(rows[2])
              lab.sample(10); lab.sample(20)
              rows[2].before(rows[1])
              lab.sample(30); lab.sample(40)
              return lab.marks.return_list
            }""", run["headline"]["wrong_question_ids"])
            self.assertEqual(mark, 40)

    @staticmethod
    @contextmanager
    def offline_frame(journey, route):
        from playwright.sync_api import sync_playwright

        with sync_playwright() as pw:
            browser = pw.chromium.launch(channel="chrome", args=measure.CHROME_ARGS)
            page = browser.new_page(offline=True, service_workers="block")
            page.route("**/*", lambda route: route.fulfill(body="<body></body>", content_type="text/html"))
            page.goto(fixtures.ORIGIN + s.HOME + "&" + route)
            page.evaluate(measure.probe(journey))
            yield page
            browser.close()

    def test_semantic_frame_recheck_and_stale_result(self):
        # Only a blank JS realm; no navigation, compiled app or network needed.
        from playwright.sync_api import sync_playwright

        with sync_playwright() as pw:
            browser = pw.chromium.launch(channel="chrome", args=measure.CHROME_ARGS)
            page = browser.new_page(offline=True, service_workers="block")
            page.evaluate(measure.probe("review"))
            page.evaluate("""() => {
              window.tick = t => lab.sample(t)
              document.body.innerHTML = '<div data-testid="g1e-benchmarks-row" data-benchmark-id="sales">' +
                '<span data-testid="g1e-benchmarks-version">4</span>' +
                '<button data-testid="g1e-benchmarks-open" disabled>Quarterly sales</button></div>'
              const button = document.querySelector('button')
              tick(50)
              button.disabled = false
              tick(100)
              button.hidden = true
              tick(116)
              button.hidden = false
              tick(800)
              tick(816)
              document.body.insertAdjacentHTML('beforeend','<span data-testid="g1e-benchmarks-result">50% 1 of 2</span>')
              tick(3000)
              tick(3016)
              button.textContent = 'Stale benchmark'
              tick(3032)
            }""")
            self.assertEqual(page.evaluate("lab.marks.home_open"), 816)
            self.assertEqual(page.evaluate("lab.marks.home_result"), 3016)
            self.assertTrue(page.evaluate("lab.stale"))
            browser.close()


if __name__ == "__main__":
    unittest.main()
