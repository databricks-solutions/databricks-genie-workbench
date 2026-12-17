"""Synthetic checks only. No browser, bundles, recordings, timing collection or network."""

import asyncio
import json
import subprocess
import unittest
from hashlib import sha256
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import advisor_story as a
import chat_timing as chat
import fixtures as fx
import write_journey as w


class FixtureTests(unittest.TestCase):
    def test_restored_write_workload_has_paired_messages_card_and_distinct_rows(self):
        session, draft = chat.workload()
        history = session["history"]
        self.assertEqual([m["role"] for m in history], ["user", "assistant"] * 50)
        self.assertEqual(session["draft_id"], draft["draft_id"])
        self.assertEqual(len(draft["questions"]), 100)
        self.assertEqual(len({q["id"] for q in draft["questions"]}), 100)
        self.assertEqual(history[-1]["steps"][0]["result"]["confirm"], {
            "action": "save", "draft_id": draft["draft_id"], "revision": draft["revision"]
        })

    def test_write_is_one_exact_post_with_200_individually_deliverable_updates(self):
        story = w.WriteStory()
        chat.arm_write(story, loaded=True)
        path = fx.ORIGIN + w.TURN
        req = {"message": chat.PROMPT, "session_id": w.SID, "notes": []}
        for bad in ({}, req | {"session_id": None}, req | {"notes": [{}]}):
            with self.assertRaises(ValueError):
                story.reply("POST", path, json.dumps(bad), {})
        body = story.reply("POST", path, json.dumps(req), {})["body"]
        frames = [frame.split("\ndata: ") for frame in body.strip().split("\n\n")]
        deltas = [json.loads(data)["content"] for event, data in frames if event == "event: message_delta"]
        self.assertEqual(len(deltas), 200)
        self.assertIn(w.ANSWER, deltas[0])
        self.assertEqual("".join(deltas), json.loads(frames[-2][1])["content"])
        self.assertEqual(frames[-1][0], "event: done")
        with self.assertRaises(ValueError):
            story.reply("POST", path, json.dumps(req), {})

    def test_advisor_only_replays_verified_turns_up_to_twelve(self):
        story = a.Story({}, a.HOME)
        request = {"message": "Why?", "turn_id": str(UUID(int=42, version=4)), "session_id": None}
        session = {"session_id": w.SID, "messages": [{}, {"verified": True, "content": w.ANSWER}]}
        for index in range(2, 13):
            expected = chat.arm_followup(story, request, session, index)
            actual = expected | {"turn_id": str(UUID(int=index + 100, version=4))}
            self.assertEqual(actual["session_id"], w.SID)
            body = story.reply("POST", fx.ORIGIN + a.TURN, json.dumps(actual), {})["body"]
            self.assertIn(actual["turn_id"], body)
            self.assertNotIn("message_delta", body)
        for index in (1, 13):
            with self.assertRaises(ValueError):
                chat.arm_followup(story, request, session, index)
        session["messages"][-1]["verified"] = False
        with self.assertRaises(ValueError):
            chat.arm_followup(story, request, session, 2)

    def test_closed_budget_is_predeclared_one_shot_and_sealed_while_typing(self):
        code = "/assets/main.js"
        assets = {code: b"app", "/assets/extra.js": b"lazy"}
        guard = chat.Traffic(w.WriteStory(), assets, ["/api/auth/me"], [sha256(b"app").hexdigest()])
        for method, path in (("GET", "/api/models"), ("GET", "/assets/extra.js"),
                             ("GET", a.SESSIONS + w.SID), ("POST", w.TURN)):
            with self.assertRaises(ValueError):
                guard.reply(method, fx.ORIGIN + path, None)
        with self.assertRaises(ValueError):
            guard.reply("GET", "https://other.invalid" + code, None)
        with self.assertRaises(ValueError):
            guard.open()
        for path in (code, "/api/auth/me"):
            guard.reply("GET", fx.ORIGIN + path, None)
            with self.assertRaises(ValueError):
                guard.reply("GET", fx.ORIGIN + path, None)
        guard.open()
        with self.assertRaises(ValueError):
            guard.reply("GET", fx.ORIGIN + "/api/models", None)
        guard.sealed = True
        with self.assertRaises(ValueError):
            guard.reply("GET", fx.ORIGIN + "/assets/extra.js", None)

    def test_restore_requires_its_exact_session_before_the_draft(self):
        story = w.WriteStory()
        traffic = chat.Traffic(story, {}, [], [])
        traffic.open()
        session, draft = chat.workload()
        story.pending["GET", chat.SESSION] = None, {"json": session}
        story.pending["GET", w.DRAFT] = None, {"json": draft}
        with self.assertRaises(ValueError):
            traffic.reply("GET", fx.ORIGIN + w.DRAFT, None)
        for path in (chat.SESSION, w.DRAFT):
            traffic.reply("GET", fx.ORIGIN + path, None)
            with self.assertRaises(ValueError):
                traffic.reply("GET", fx.ORIGIN + path, None)
        traffic.check()

    def test_frame_markers_reject_stale_echo_spinner_fallback_and_untyped_value(self):
        # Exercise the same predicates as the page with a fake frame, not a browser or timer.
        subprocess.run(["node", "-e", f"""
          const assert = require('node:assert/strict')
          const check = ({chat.MARKERS})
          const frame = {{echo:true, placeholder:true, newTurn:true, useful:true, verified:true,
            evidence:true, message:true, done:true, complete:true, typed:true, focused:true, matches:true}}
          const good = check(frame, true)
          for (const key of ['ack','useful','validated','completion','typing']) assert.ok(good[key])
          for (const key of ['echo','placeholder','newTurn']) assert.ok(!check({{...frame,[key]:false}},true).ack)
          for (const key of ['verified','message','done','evidence','useful'])
            assert.ok(!check({{...frame,[key]:false}},true).validated)
          assert.ok(check({{...frame,evidence:false}},true).useful)
          assert.ok(!check({{...frame,verified:false}},true).useful)
          for (const key of ['typed','focused','matches']) assert.ok(!check({{...frame,[key]:false}},true).typing)
          assert.ok(!check({{...frame,useful:false}},false).useful)
          assert.ok(!check({{...frame,complete:false}},false).completion)
          void ({chat.PROBE})
          void ({chat.WRITE_REPLAY})
        """], check=True)

    def test_advisor_restore_matches_answer_not_badge_and_keeps_focus_distinct(self):
        # Synchronous synthetic frames only. The old badge is a <p>, the new one a <summary>.
        script = r"""
          const assert = require('node:assert/strict')
          const {JSDOM} = require('jsdom')
          function restore({legacy=false, attempt=1, text='answer', inputFocus=legacy, home=false}) {
            const {window} = new JSDOM(`
              <button data-testid="g1e-ws-explain-answer">Explain</button>
              <button data-testid="g1e-ws-back">Back</button>
              <div data-testid="g1e-ws-title">Question q1?</div>
              <div data-testid="g1e-ws-repeat" data-repeat="1"></div>
              <div data-testid="g1e-run-assistant" data-run-id="run">
                <span data-testid="g1e-assistant-context">Question q1? ${legacy ? `(Try ${attempt})` : `· Attempt ${attempt}`}</span>
                <textarea data-testid="g1e-assistant-input">unsent</textarea>
                <div data-testid="g1e-assistant-msg-assistant" data-verified="true">
                  <p>First</p><p>${text}</p>
                  ${legacy ? '<p data-testid="g1e-assistant-verified-badge">Verified against saved results</p>'
                           : '<summary data-testid="g1e-assistant-verified-badge">From saved results</summary>'}
                  <span data-testid="g1e-assistant-evidence-cites">Source</span>
                  <button data-testid="g1e-assistant-dest-answer">Compare</button>
                </div>
              </div>`, {url:'https://local.invalid/?run=run'})
            const {document, location} = window
            let hit, frame, click
            const proto = window.HTMLElement.prototype
            proto.checkVisibility = () => true
            proto.getBoundingClientRect = function() { hit=this; return {top:0,left:0,right:64,bottom:32,width:64,height:32} }
            Object.defineProperty(proto, 'innerText', {get(){return this.textContent}})
            document.elementFromPoint = () => hit
            const addEventListener = (name,fn) => { if(name==='click') click=fn }
            const requestAnimationFrame = fn => {frame=fn}
            const performance = {setResourceTimingBufferSize(){}, now:()=>8, getEntriesByType:()=>[]}
            class PerformanceObserver {
              static supportedEntryTypes = ['longtask','layout-shift']
              observe(){} takeRecords(){return []}
            }
            const probe = (PROBE)
            probe({advisor:!home, run:'run', answer:'First answer', citation:'Source'})
            const target = name => document.querySelector(`[data-testid="g1e-${name}"]`)
            const panel = target('run-assistant')
            if (home) {
              document.body.innerHTML = '<button data-testid="g1e-benchmarks-open">Flights Q1-Q2</button>'
              frame(); frame()
              assert.equal(window.lab.marks.initial,undefined)
              document.body.innerHTML += '<div data-testid="g1e-benchmarks-result">0% · 0 of 1</div>'
              frame(); frame()
              return window.lab.snapshot().first
            }
            frame(); frame()
            assert.equal(window.lab.marks.initial,undefined) // Panel must still be closed.
            panel.remove()
            target('ws-back').disabled = true
            frame(); frame()
            assert.equal(window.lab.marks.initial,undefined)
            target('ws-back').disabled = false
            frame(); frame()
            assert.equal(window.lab.marks.initial,8)
            document.body.append(panel)
            for (const [name,id] of [['open','ws-explain-answer'],['back','ws-back']]) {
              window.lab.arm(name)
              click({target:target(id),isTrusted:true,timeStamp:1})
            }
            if (legacy) {
              const button = document.createElement('button')
              button.dataset.testid='g1e-assistant-restore'
              document.body.append(button)
              window.lab.arm('restore')
              click({target:button,isTrusted:true,timeStamp:3})
              button.remove()
            }
            target(inputFocus ? 'assistant-input' : 'assistant-dest-answer').focus()
            frame(); frame()
            return window.lab.snapshot().first
          }
          assert.equal(restore({home:true}).paint.initial,8)
          const original = restore({legacy:true})
          assert.equal(original.paint.restore,8)
          assert.equal(original.back,1)
          assert.equal(original.destinationFocused,false)
          assert.equal(restore({}).destinationFocused,true)
          assert.equal(restore({inputFocus:true}).paint.restore,undefined)
          assert.equal(restore({attempt:2}).paint.restore,undefined)
          assert.equal(restore({legacy:true,text:'wrong'}).paint.restore,undefined)
        """
        subprocess.run(["node", "-"], input=script.replace("PROBE", chat.PROBE), text=True, check=True,
                       cwd=Path(__file__).resolve().parents[2])

    def test_original_write_draft_needs_an_explicit_reveal_after_the_rows_attach(self):
        toggle = AsyncMock()
        rows = MagicMock()
        rows.nth.return_value.wait_for = AsyncMock()
        controls = {"g1e-chat-workspace-toggle": toggle, "g1e-chat-draft-question": rows}
        toggle.get_attribute.return_value = "false"
        self.assertTrue(asyncio.run(chat.reveal_draft(controls.get, "before")))
        rows.nth.assert_called_once_with(99)
        rows.nth.return_value.wait_for.assert_awaited_once_with(state="attached")
        toggle.click.assert_awaited_once()
        with self.assertRaises(ValueError):
            asyncio.run(chat.reveal_draft(controls.get, "after"))
        toggle.get_attribute.return_value = "true"
        self.assertFalse(asyncio.run(chat.reveal_draft(controls.get, "after")))
        toggle.click.assert_awaited_once()

    def test_limit_requires_twelve_replies_and_the_shared_limit_notice(self):
        panel, replies = MagicMock(), AsyncMock()
        panel.get_by_text.return_value.wait_for = AsyncMock()
        replies.count.return_value = 12
        asyncio.run(chat.check_limit(panel, replies))
        panel.get_by_text.assert_called_once_with("Start a new review to ask another question.")
        replies.count.return_value = 11
        with self.assertRaises(ValueError):
            asyncio.run(chat.check_limit(panel, replies))


class Measurements(unittest.TestCase):
    def test_freeze_binds_builds_inputs_order_and_read_budgets(self):
        builds = {"before": {"/index.html": b"v1"}, "after": {"/index.html": b"v2"}}
        policy = {j: {"closed": ["/api/auth/me"], "code": {arm: ["a" * 64] for arm in builds}}
                  for j in ("write", "advisor")}
        wire = {"fixture": "synthetic"}
        with self.assertRaises(ValueError):
            chat.freeze(builds, wire, policy, 20)
        policy["chrome"] = "123.0.4567.89"
        frozen = chat.freeze(builds, wire, policy, 20)
        self.assertEqual(frozen["chrome"], policy["chrome"])
        with self.assertRaises(ValueError):
            chat.check_browser(frozen, "123.0.4567.90")
        chat.check_browser(frozen, policy["chrome"])
        self.assertEqual(frozen, chat.freeze(builds, wire, policy, 20))
        self.assertNotEqual(frozen, chat.freeze(builds, wire, policy, 21))
        self.assertNotEqual(frozen, chat.freeze(builds, {}, policy, 20))
        policy["write"]["closed"].append("/api/models")
        self.assertNotEqual(frozen, chat.freeze(builds, wire, policy, 20))
        builds["after"]["/index.html"] = b"v3"
        self.assertNotEqual(frozen["builds"], chat.freeze(builds, wire, policy, 20)["builds"])
        with self.assertRaises(ValueError):
            chat.freeze(builds | {"after": builds["before"]}, wire, policy, 20)

    def test_raw_metrics_retain_late_resources_exclude_them_from_initial_and_refuse_missing_updates(self):
        raw = {"open": 5, "send": 7, "back": 500, "key": 200, "stop": 700, "firstJoint": True,
               "received": {"activity": 10, "message": 30, "done": 300, "updates": list(range(30, 230))},
               "paint": {"initial": 4, "composer": 6, "ack": 11, "status": 19, "useful": 53,
                         "completion": 310, "typing": 212, "cancel": 720, "restore": 570, "return": 540},
               "frames": [[11, 1, 5, 520], [310, 1, 5, 520]], "settled": 340}
        entries = [{"name": fx.ORIGIN + path, "decodedBodySize": size, "startTime": t}
                   for path, size, t in [("/", 10, 0), ("/assets/a.js", 100, 1), ("/assets/b.js", 40, 15)]]
        data = {"first": raw, "loaded": raw, "errors": [], "shifts": [], "tasks": [[60, 51]], "entries": entries}
        row = {"journey": "write", "errors": []}
        chat.record(row, data, [], 0)
        self.assertEqual((row["bytes"], row["total_bytes"], row["long_task_ms"]), (110, 150, 51))
        self.assertIsNone(row["transfer"])
        self.assertEqual(len(row["raw"]["entries"]), 3)
        self.assertEqual(row["raw"]["loaded"]["received"]["updates"], list(range(30, 230)))
        self.assertNotIn(fx.ORIGIN, json.dumps(row))
        self.assertFalse(row["errors"])
        del raw["paint"]["status"]
        chat.record(row, data, [], 0)
        self.assertIn("missing_marker", row["errors"])
        raw["received"]["updates"].pop()
        with self.assertRaises(ValueError):
            chat.record(row, data, [], 0)

    def test_send_and_delivery_clocks_are_distinct_missing_is_unknown(self):
        raw = {"send": 10, "key": 500, "stop": 700,
               "received": {"activity": 30, "message": 110, "done": 145},
               "paint": {"ack": 29, "status": 48, "useful": 162, "validated": 166,
                         "completion": 175, "typing": 526, "cancel": 740}}
        ms = chat.durations(raw)
        self.assertEqual((ms["ack"], ms["status"], ms["useful"], ms["validated"]), (19, 38, 152, 156))
        self.assertEqual((ms["completion"], ms["typing"], ms["cancel"]), (165, 26, 40))
        self.assertEqual((ms["activity_to_paint"], ms["message_to_paint"], ms["done_to_paint"]), (18, 52, 30))
        del raw["paint"]["ack"]
        raw["received"]["message"] = 164
        self.assertIsNone(chat.durations(raw)["ack"])
        self.assertIsNone(chat.durations(raw)["message_to_paint"])

    def test_page_and_stream_windows_are_distinct_and_offsets_catch_masked_jumps(self):
        shifts = [[1, .12, False], [800, .6, True], [900, .01, False],
                  [1000, .009, False], [2000, .02, False], [2201, .9, False]]
        frames = [[900, 4, 8, 600], [1200, 4, 8, 600], [2200, 4, 8, 600]]
        result = chat.layout(shifts, 800, 2200, frames)
        self.assertAlmostEqual(result["page_cls"], .92)
        self.assertAlmostEqual(result["stream_cls"], .02)
        self.assertFalse(result["jump"])
        for moved in ([1200, 4, 11, 600], [1200, 5, 8, 600], [1200, 4, 8, 550]):
            self.assertTrue(chat.layout(shifts, 800, 2200, [frames[0], moved, frames[-1]])["jump"])
        lost = [frames[0], [1200, -1, None, 600], frames[-1]]
        self.assertTrue(chat.layout(shifts, 800, 2200, lost)["jump"])
        self.assertAlmostEqual(chat.layout([[i * 900, .01, False] for i in range(7)],
                                           0, 6000, frames)["stream_cls"], .06)
        for missing in ([], [[900, None, None, 600]]):
            with self.assertRaises(ValueError):
                chat.layout([], 800, 2200, missing)

    def test_complete_frozen_schedule_only_no_pooling_skips_or_reordering(self):
        for bad in (1, 19, True, 20.5):
            with self.assertRaises(ValueError):
                list(chat.schedule(bad))
        plan = list(chat.schedule(22))
        self.assertEqual(len(plan), 22 * 2 * 3 * 2)
        self.assertEqual({s["cohort"] for s in plan}, {"cold", "warm", "constrained"})
        self.assertEqual([s["arm"] for s in plan[:4]], ["before", "after", "after", "before"])
        rows = [s | {"errors": [], "ms": {"ack": 151 if s["arm"] == "after" else 100,
                                         "typing": 51, "useful": 1000 if s["arm"] == "before" else 1051},
                     "bytes": 1051 if s["arm"] == "after" else 1000,
                     "transfer": None, "requests": 6, "tasks": [], "jump": False,
                     "stream_cls": .02, "page_cls": .1} for s in plan]
        report = chat.summarize(rows, 22)
        warm = report["warm"]["write"]
        self.assertEqual(warm["p95_regressions"], ["ack"])
        self.assertEqual(warm["after"]["ms"]["ack"]["p75"], 151)
        self.assertIn("typing", warm["after"]["over_bar"])
        self.assertIsNone(warm["transfer_regression"])
        self.assertTrue(warm["decoded_regression"])
        self.assertIn("restore", warm["after"]["unknown"])
        self.assertIn("validated", report["cold"]["advisor"]["after"]["unknown"])
        self.assertNotIn("validated", warm["after"]["unknown"])
        for broken in (rows[1:], rows[::-1], [rows[1], *rows[1:]]):
            with self.assertRaises(ValueError):
                chat.summarize(broken, 22)

    def test_survivors_never_make_a_complete_distribution(self):
        self.assertEqual(chat.distribution(list(range(1, 21)), 20)["median"], 10.5)
        for bad in (None, True, -1, float("nan"), float("inf")):
            summary = chat.distribution([1] * 20 + [bad], 21)
            self.assertFalse(summary["complete"])
            for key in ("median", "p75", "p95"):
                self.assertIsNone(summary[key])


if __name__ == "__main__":
    unittest.main()
