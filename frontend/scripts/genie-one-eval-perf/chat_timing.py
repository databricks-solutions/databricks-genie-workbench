"""Intercepted Chat only. No CLI, build, live host, profile or implicit collection.

For a separately approved comparison, review freeze() before passing its digest to
compare(). Both builds share the exact GET budgets by journey and phase; closed
JS/CSS content hashes are reviewed per build. Never learn budgets from a run.
Warm = reopen in the same document, not an HTTP cache (routing disables it).
Paint is a visible DOM frame confirmed on the next frame, not field INP.
"""

import asyncio
import json
import math
import re
from collections import Counter
from hashlib import sha256
from pathlib import Path
from uuid import UUID

import advisor_story as a
import advisor_timing as lab
import fixtures as fx
import measure
import write_journey as w
from playwright.async_api import Error, async_playwright

COHORTS = {"cold": lab.COHORTS["native"], "warm": lab.COHORTS["native"],
           "constrained": lab.COHORTS["constrained"]}
ARMS = ("before", "after")
JOURNEYS = ("write", "advisor")
PROMPT = "Compare scheduled and operated flights."
SESSION = fx.API + "/chat/sessions/" + w.SID
LIMIT = 12  # review_session.MAX_HISTORY_TURNS; also check against the rendered count.
DELTA_MS = 16
DELTAS = [w.ANSWER + "\n\n| Flight | Status |\n|---|---|\n",
          *(f"| {i} | Operated |\n" for i in range(1, 200))]
STREAM_METRICS = {"ack", "status", "useful", "completion", "activity_to_paint", "message_to_paint", "done_to_paint"}
COMMON = STREAM_METRICS | {"initial", "composer", "typing", "restore", "return"}
METRICS = {
    "advisor": COMMON | {"validated", "cancel"},
    "write": COMMON | {"local_stop"} | {"loaded_" + name for name in STREAM_METRICS},
}


def workload():
    """Synthetic returning session, through the normal session and draft GETs."""
    draft = w.draft(2)
    questions = draft["questions"]
    for i in range(len(questions) + 1, 101):
        questions.append(questions[0] | {"id": f"q{i}", "question": f"How many flights on route {i}?"})
    history = []
    for i in range(1, 51):
        history.extend([{"role": "user", "content": f"Check route {i}."},
                        {"role": "assistant", "content": f"Route {i} has ten scheduled flights."}])
    confirm = {"action": "save", "draft_id": draft["draft_id"], "revision": draft["revision"]}
    history[-1]["steps"] = [{"tool": "ask_to_save", "result": {"confirm": confirm}}]
    return {"session_id": w.SID, "draft_id": draft["draft_id"], "history": history,
            "run_ids": [], "saved": None}, draft


def arm_write(story, *, loaded=False, cancel=False):
    story.check()
    req = {"message": PROMPT, "session_id": w.SID if loaded else None, "notes": []}
    events = [("session", {"session_id": w.SID}), ("step", {"label": "Preparing questions…"})]
    if not cancel:
        events.extend(("message_delta", {"content": text}) for text in DELTAS)
        events.extend([("message", {"content": "".join(DELTAS)}), ("done", {"needs_continuation": False})])
    story.pending["POST", w.TURN] = req, w.stream(*events)


def arm_followup(story, request, session, index):
    """Repeat just the synthetic authorized reply, never send unverified deltas to Advisor."""
    reply = session["messages"][-1]
    if not 2 <= index <= LIMIT or reply["verified"] is not True:
        raise ValueError("Unexpected Advisor follow-up")
    tid = str(UUID(int=index, version=4))
    req = request | {"turn_id": tid, "message": f"Review attempt one again ({index}).",
                     "session_id": session["session_id"]}
    stream = w.stream(("session", {"session_id": session["session_id"]}),
                      ("message", reply | {"turn_id": tid}),
                      ("done", {"turn_id": tid, "status": "completed", "needs_continuation": False}))
    story.send(req, stream["body"])
    return req


class Traffic:
    """The existing stories validate bodies. Also seal their general GETs between actions."""

    def __init__(self, story, assets, reads, code):
        self.story, self.assets = story, assets
        self.code = Counter(code)
        self.initial = story.initial.copy() if isinstance(story, w.WriteStory) else {}
        self.reads = Counter(reads)
        self.closed = True
        self.sealed = False

    def check(self):
        self.story.check()
        if +self.reads or +self.code:
            raise ValueError("Incomplete request budget")

    def open(self):
        self.check()
        self.closed = False

    def allow(self, reads):
        self.check()
        self.reads = Counter(reads)
        for path in self.reads:
            if path in self.initial:
                self.story.initial[path] = self.initial[path]

    def reply(self, method, url, raw):
        if self.sealed or not url.startswith(fx.ORIGIN + "/"):
            raise ValueError("Unexpected request")
        path = url[len(fx.ORIGIN):]
        if isinstance(self.story, a.Story) and path == self.story.document and self.story.calls:
            raise ValueError("Unexpected reload")
        if self.closed and path.endswith((".js", ".css")):
            digest = sha256(self.assets[path]).hexdigest()
            if self.code[digest] <= 0:
                raise ValueError("Unexpected closed code")
            self.code[digest] -= 1
        if path.startswith("/api/"):
            explicit = path.startswith(a.REVIEW) or path in (w.TURN, SESSION, w.DRAFT)
            if self.closed and (method != "GET" or explicit):
                raise ValueError("Chat traffic while closed")
            if path == w.DRAFT and isinstance(self.story, w.WriteStory) and ("GET", SESSION) in self.story.pending:
                raise ValueError("Premature draft read")
            if not explicit:
                if method != "GET" or self.reads[path] <= 0:
                    raise ValueError("Unexpected API call")
                self.reads[path] -= 1
        return self.story.reply(method, url, raw, self.assets)


def schedule(samples):
    if type(samples) is not int or samples < 20:
        raise ValueError("At least twenty paired observations required")
    for cohort in COHORTS:
        for journey in JOURNEYS:
            for i in range(1, samples + 1):
                for arm in ARMS if i % 2 else ARMS[::-1]:
                    yield {"cohort": cohort, "journey": journey, "iteration": i, "arm": arm}


def number(x):
    return type(x) in (int, float) and math.isfinite(x)


def distribution(values, samples):
    valid = sum(number(x) and x >= 0 for x in values)
    if valid == len(values) == samples and samples >= 20:
        return measure.summary(values, samples)
    return measure.summary([]) | {"attempted": len(values), "successful": valid, "failed": len(values) - valid}


def durations(raw):
    paint, received = raw["paint"], raw["received"]

    def elapsed(start, end):
        finish = paint.get(end)
        return finish - start if number(start) and number(finish) and finish > start >= 0 else None

    times = {k: elapsed(raw.get("send"), k) for k in ("ack", "status", "useful", "validated", "completion")}
    for event, key in (("activity", "status"), ("message", "useful"), ("done", "completion")):
        times[event + "_to_paint"] = elapsed(received.get(event), key)
    for start, key in (("open", "composer"), ("key", "typing"), ("stop", "cancel"),
                       ("back", "return"), ("back", "restore")):
        times[key] = elapsed(raw.get(start), key)
    return times


def layout(shifts, start, end, frames):
    """Frames begin at the deliberate Send pin. No scroll is requested after it."""
    if not (number(start) and number(end) and 0 <= start < end and len(frames) >= 2):
        raise ValueError("Missing reading window")
    previous = start
    jump = False
    for i, (t, turn, offset, composer) in enumerate(frames):
        if not (number(t) and number(composer) and previous <= t <= end):
            raise ValueError("Missing frame time or composer position")
        previous = t
        if i and turn == -1 and offset is None:
            jump = True  # A previously visible turn disappeared without a scroll request.
        elif type(turn) is not int or turn < 0 or not number(offset):
            raise ValueError("Missing visible turn or offset")
        else:
            jump |= (turn, offset, composer) != tuple(frames[0][1:])
    previous = 0
    for t, value, recent in shifts:
        if not (number(t) and number(value) and t >= previous and value >= 0 and type(recent) is bool):
            raise ValueError("Invalid layout shift")
        previous = t
    return {"page_cls": lab.cls(shifts), "stream_cls": lab.cls([s for s in shifts if start <= s[0] <= end]),
            "jump": jump}


def summarize(rows, samples):
    plan = list(schedule(samples))
    if len(rows) != len(plan) or any(any(row.get(k) != v for k, v in slot.items())
                                     for row, slot in zip(rows, plan, strict=True)):
        raise ValueError("Missing, duplicated or reordered observation")
    report = {}
    for cohort in COHORTS:
        report[cohort] = {}
        for journey in JOURNEYS:
            group = [r for r in rows if (r["cohort"], r["journey"]) == (cohort, journey)]
            keys = sorted(METRICS[journey])
            bars = {"ack": 100, "typing": 50, "loaded_ack": 100}
            if cohort == "warm":
                bars.update({"composer": 1000, "restore": 2000, "return": 300})
                bars.update({key: 100 for key in keys if key.endswith("_to_paint")})
            result = report[cohort][journey] = {}
            for arm in ARMS:
                part = [r for r in group if r["arm"] == arm]
                ms = {k: distribution([None if r["errors"] else r.get("ms", {}).get(k) for r in part], samples)
                      for k in keys}
                result[arm] = dict(
                    ms=ms, unknown=[k for k in keys if not ms[k]["complete"]],
                    over_bar=[k for k in keys if k in bars and ms[k]["complete"] and ms[k]["p75"] > bars[k]],
                    layout_failures=[r["iteration"] for r in part if not r["errors"] and
                                     (r["jump"] or r["stream_cls"] > .02 or r["page_cls"] > .1)],
                    failed=[r["iteration"] for r in part if r["errors"]],
                    **{k: distribution([r.get(k) if not r["errors"] else None for r in part], samples)
                       for k in ("bytes", "transfer", "requests", "long_task_ms", "total_bytes", "app_reads")},
                )
            before, after = result["before"], result["after"]
            flags = result["p95_regressions"] = []
            for key in keys:
                x, y = (arm["ms"][key]["p95"] for arm in (before, after))
                if x is not None and y is not None and y > x * 1.1 and y - x > 50:
                    flags.append(key)
            for field, label in (("bytes", "decoded"), ("transfer", "transfer")):
                x, y = (arm[field]["median"] for arm in (before, after))
                result[label + "_regression"] = y > x * 1.05 if x and y is not None else None
    return report


# Playwright fulfills a whole response. Split only this one already-intercepted Write
# response; timestamp each delivery on reader demand, including all 200 deltas.
WRITE_REPLAY = r"""({url, gap, delta}) => {
  const original = window.fetch
  window.fetch = (input, options) => {
    const pending = original(input, options)
    if (new URL(input, location.href).href !== url || options?.method !== 'POST') return pending
    window.fetch = original
    return pending.then(async response => {
      const events = (await response.text()).match(/[\s\S]*?\n\n/g)
      if (events?.length !== 204) throw Error('Unexpected Write frames')
      const encoder = new TextEncoder()
      const chunks = [events.slice(0,2).join(''), ...events.slice(2,-2), events.slice(-2).join('')]
        .map(text => encoder.encode(text))
      let i = 0
      return new Response(new ReadableStream({
        async pull(controller) {
          if (i) await new Promise(resolve => setTimeout(resolve, i === 1 ? gap : delta))
          const t = performance.now()
          if (!i) lab.received.activity = t
          else if (i === chunks.length-1) lab.received.done = t
          else {
            if (i === 1) lab.received.message = t
            lab.received.updates.push(t)
          }
          controller.enqueue(chunks[i++])
          if (i === chunks.length) controller.close()
        }
      }, {highWaterMark:0}), {headers:response.headers, status:response.status})
    })
  }
}"""


MARKERS = r"""(f, advisor) => {
  const useful = f.newTurn && f.message && f.useful && (!advisor || (f.verified && f.done))
  const validated = useful && f.evidence
  return {
    ack: f.newTurn && f.echo && f.placeholder,
    useful,
    validated: advisor && validated,
    completion: f.done && f.complete && (advisor ? validated : useful),
    typing: f.typed && f.focused && f.matches
  }
}"""


PROBE = r"""({advisor, prompt, answer, citation, run}) => {
  const check = (MARKERS)
  const data = {first:{received:{updates:[]}, paint:{}, frames:[]}, tasks:[], shifts:[], errors:[]}
  const lab = window.lab = {marks:{}, received:data.first.received}
  const observers = []
  performance.setResourceTimingBufferSize(2000)
  performance.onresourcetimingbufferfull = () => data.errors.push('resource_overflow')
  for (const type of ['longtask','layout-shift']) {
    if (!PerformanceObserver.supportedEntryTypes.includes(type)) throw Error('Missing observer')
    const take = entries => {
      for (const e of entries) {
        if (type === 'longtask') data.tasks.push([e.startTime,e.duration])
        else data.shifts.push([e.startTime,e.value,e.hadRecentInput])
      }
    }
    const observer = new PerformanceObserver(list => take(list.getEntries()))
    observer.observe({type, buffered:true})
    observers.push(() => take(observer.takeRecords()))
  }
  lab.snapshot = () => {
    observers.forEach(flush => flush())
    return {...data, entries:['navigation','resource'].flatMap(type =>
      performance.getEntriesByType(type).map(e => e.toJSON()))}
  }
  const all = (id, root=document) => [...root.querySelectorAll(`[data-testid="${id}"]`)]
  const find = (id, root) => all(id,root).at(-1)
  const id = kind => (advisor ? 'g1e-assistant-' : 'chat-') + kind
  const box = () => find(id('input'))
  const visible = el => {
    if (!el?.checkVisibility({opacityProperty:true,visibilityProperty:true}) || el.closest('[inert]')) return false
    const r = el.getBoundingClientRect()
    const x = Math.max(0,r.left)+Math.min(12,r.width/2), y = Math.max(0,r.top)+Math.min(8,r.height/2)
    return x < r.right && y < r.bottom && el.contains(document.elementFromPoint(x,y))
  }
  const ready = el => visible(el) && !el.matches(':disabled,[aria-disabled=true],[readonly]')
  const norm = s => s.replace(/\s+/g,' ').trim()
  const users = () => all(advisor ? 'g1e-assistant-msg-user' : 'chat-user-message')
  const replies = () => all(advisor ? 'g1e-assistant-msg-assistant' : 'chat-assistant-message')
  const question = () => find('g1e-ws-title')?.textContent.includes('Question q1?')
    && find('g1e-ws-repeat')?.dataset.repeat === '1' && new URLSearchParams(location.search).get('run') === run
  // Match the original closed-panel landmarks, not a lean row or an already open panel.
  const initial = () => {
    if (find('g1e-run-assistant')) return false
    if (advisor) return question() && visible(find('g1e-ws-title')) && ready(find('g1e-ws-back'))
      && ready(find('g1e-ws-explain-answer'))
    const open = find('g1e-benchmarks-open'), result = find('g1e-benchmarks-result')
    return ready(open) && open.innerText.includes('Flights Q1-Q2') && !find('g1e-benchmark-ask-about-run')
      && visible(result) && /\b0%/.test(result.innerText) && /\b0 of 1\b/.test(result.innerText)
  }
  const editable = () => ready(box()) && (advisor ?
    find('g1e-run-assistant')?.dataset.runId === run &&
    ['Question q1? (Try 1)', 'Question q1? · Attempt 1'].includes(find('g1e-assistant-context')?.textContent.trim()) :
    visible(find('chat-send')) && /assistant/i.test(find('chat-send').innerText))
  // The original verification badge was a paragraph, not part of the answer.
  const verified = reply => reply?.dataset.verified === 'true' &&
    norm([...reply.querySelectorAll('p:not([data-testid="g1e-assistant-verified-badge"])')]
      .map(p => p.innerText).join(' ')) === norm(answer)
  const evidence = reply => reply &&
    find('g1e-assistant-evidence-cites', reply)?.textContent.includes(citation) &&
    visible(find('g1e-assistant-verified-badge',reply)) && ready(find('g1e-assistant-dest-answer',reply))
  const first = data.first
  let turn = first, prior = {}, active = false, before = 0, action, originalURL
  const mark = (key, condition, target=turn) => {
    if (target.paint[key] != null) return
    const name = (target === first ? '' : 'loaded_') + key
    if (condition && prior[name]) lab.marks[name] = target.paint[key] = performance.now()
    prior[name] = !!condition
  }
  lab.arm = next => {
    if (next === 'loaded') {
      turn = data.loaded = {paint:{},received:{updates:[]},frames:[]}
      lab.received = turn.received
    }
    action = next
  }
  addEventListener('click', e => {
    const button = e.target.closest('button[data-testid]')
    if (!action || !e.isTrusted || !ready(button)) return
    const name = button.dataset.testid
    if (action === 'open' && name === (advisor ? 'g1e-ws-explain-answer' : 'g1e-face-chat')) {
      first.open = e.timeStamp
      originalURL = location.href
    } else if (['send','loaded'].includes(action) && name === id('send') && box().value === prompt) {
      before = users().length
      turn.send = e.timeStamp
      active = true
    } else if (action === 'back' && name === (advisor ? 'g1e-ws-back' : 'g1e-face-chat')) {
      first.back = e.timeStamp
    } else if (action === 'restore' && name === 'g1e-assistant-restore' && first.back) {
      first.manualRestore = e.timeStamp
    } else if (action === 'stop' && name === id('stop')) first.stop = e.timeStamp
    else return
    action = null
  }, true)
  let cards, typed = false
  lab.type = () => {
    cards = [...replies().slice(0,advisor ? 12 : 50), ...all('chat-card'),
      ...all('g1e-chat-message-action'), ...all('g1e-assistant-destinations')]
    if (cards.length < (advisor ? 12 : 51) || box().value) throw Error('Missing completed cards or empty input')
  }
  addEventListener('keydown', e => {
    if (cards && e.isTrusted && e.target === box() && e.key === 'x' && !e.repeat && !e.isComposing)
      first.key = e.timeStamp
  }, true)
  addEventListener('input', e => {
    if (first.key != null && e.isTrusted && e.target === box() && e.data === 'x' && box().value === 'x')
      typed = true
  }, true)
  lab.endType = () => {
    if (!typed || cards.some(el => !el.isConnected) || box().value !== 'x') data.errors.push('remount_or_lost_key')
    cards = null
  }
  function stream() {
    const list = users(), user = list.at(-1), reply = replies().at(-1)
    const newTurn = list.length === before + 1
    const echo = newTurn && visible(user) && user.innerText.includes(prompt)
    const status = find(advisor ? 'g1e-assistant-activity' : 'g1e-chat-status')
    const placeholder = visible(status) && ready(find(id('stop'))) && !!status.innerText.trim()
    const received = turn.received
    const ok = check({
      echo, placeholder, newTurn, message:received.message != null, done:received.done != null,
      useful:reply && visible(reply) && norm(reply.innerText).includes(norm(answer)),
      verified:advisor && verified(reply), evidence:advisor && evidence(reply),
      complete:!find(id('stop')) && !status && (advisor ?
        ready(find('g1e-assistant-reset')) && find('g1e-run-assistant').textContent.includes('Review answer available.') :
        !!find('chat-copy',reply) && reply?.querySelectorAll('tbody tr').length === 199)
    },advisor)
    if (turn.firstJoint == null && (echo || placeholder)) turn.firstJoint = !!ok.ack
    mark('ack', ok.ack && turn.firstJoint)
    mark('status', received.activity != null && placeholder &&
      status.innerText.includes(advisor ? 'Verifying explanation...' : 'Preparing questions'))
    for (const key of ['useful','validated','completion']) mark(key,ok[key])
    if (!echo && !turn.frames.length) return
    let pane = advisor ? user?.parentElement : find('chat-pane')
    while (advisor && pane && !['scroll','auto'].includes(getComputedStyle(pane).overflowY)) pane = pane.parentElement
    const top = pane?.getBoundingClientRect().top
    const index = list.findIndex(el => el.getBoundingClientRect().bottom > top && visible(el))
    turn.frames.push([performance.now(),index,index < 0 ? null : list[index].getBoundingClientRect().top-top,
      box()?.getBoundingClientRect().top])
  }
  lab.settle = async () => {
    await document.fonts.ready
    await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))
    active = false
    turn.settled = performance.now()
  }
  requestAnimationFrame(function frame() {
    if (!first.paint.initial) mark('initial',initial(),first)
    if (first.open && !first.paint.composer) mark('composer',editable(),first)
    if (active) stream()
    if (cards) mark('typing', check({typed,focused:document.activeElement === box(),
      matches:visible(box()) && box().value === 'x' && box().selectionEnd === 1}, advisor).typing,first)
    if (first.back && !first.paint.restore) {
      const reply = replies().at(-1)
      const destination = document.activeElement === find('g1e-assistant-dest-answer')
      const manual = first.manualRestore && document.activeElement === box() && !!reply
      const returned = location.href === originalURL && editable() && (!advisor ||
        question() && box().value === 'unsent' && (destination || manual))
      mark('return', returned,first)
      mark('restore', returned && (advisor ? verified(reply) && evidence(reply) && !find('g1e-assistant-restore') :
        users().length === 50 && replies().length === 50 && all('g1e-chat-draft-question').length === 100
        && visible(find('g1e-chat-draft-list')) && users().some(visible)),first)
      if (advisor && first.paint.restore) first.destinationFocused = destination
    }
    if (first.stop) mark('cancel', !find(id('stop')) && editable() && (advisor ?
      find('g1e-assistant-status-notice')?.innerText === 'Stopped.' && box().value === prompt &&
      !replies().length && ready(find(id('send'))) : !!find('chat-send') && !find('g1e-chat-status')),first)
    requestAnimationFrame(frame)
  })
}""".replace("MARKERS", MARKERS)


def freeze(builds, wire, policy, samples):
    """Inputs are in-memory measure.build assets, the synthetic wire, and reviewed budgets.

    policy["chrome"] is the approved full version. policy[journey] has closed (GET paths), code[arm] (closed JS/CSS digests),
    and optional exact GET lists for open, reopen, screens, evidence and back.
    """
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+){3}", str(policy.get("chrome"))):
        raise ValueError("Missing exact Chrome version")
    hashes = {arm: measure.fingerprint(builds[arm]) for arm in ARMS}
    if hashes["before"] == hashes["after"]:
        raise ValueError("Expected two distinct frozen builds")
    for journey in JOURNEYS:
        spec = policy[journey]
        if not spec["closed"] or any(not spec["code"][arm] for arm in ARMS):
            raise ValueError("Missing reviewed closed-panel budget")
    modules = (Path(__file__), *(Path(m.__file__) for m in (a, a.scope, a.generated, lab, fx, measure, w, w.flights)))
    return {
        "builds": hashes, "samples": samples, "order": lab.digest(list(schedule(samples))),
        "sources": measure.fingerprint({p.name: p.read_bytes() for p in modules}),
        "fixture": lab.digest([wire, workload(), DELTAS, w.WriteStory().initial]),
        "policy": lab.digest(policy), "chrome": policy["chrome"], "profile": measure.PROFILE, "cohorts": COHORTS,
        "activity_gap_ms": lab.GAP_MS, "delta_ms": DELTA_MS,
    }


def check_browser(manifest, version):
    if version != manifest["chrome"]:
        raise ValueError("Chrome differs from the approved version")


def retain(row, data):
    # Preserve every timing and resource, but not URLs, session IDs, prompts or bodies.
    entries = []
    for e in data["entries"]:
        entries.append({"resource": lab.digest(e["name"])} | {
            k: e[k] for k in ("entryType", "initiatorType", "startTime", "responseStart", "responseEnd",
                              "responseStatus", "transferSize", "encodedBodySize", "decodedBodySize") if k in e
        })
    row["raw"] = data | {"entries": entries}


def record(row, data, calls, delay):
    retain(row, data)
    lab.check_api(calls, data["entries"], delay)
    first = data["first"]
    times = durations(first)
    times["initial"] = initial = first["paint"]["initial"]
    result = layout(data["shifts"], first["send"], first["settled"], first["frames"])
    row.update(result)
    row["errors"].extend(data["errors"])
    if not first.get("firstJoint"):
        row["errors"].append("split_ack")
    if row["journey"] == "write":
        # Write does not validate an Advisor reply or confirm upstream cancellation.
        del times["validated"]
        times["local_stop"] = times.pop("cancel")
        loaded = data["loaded"]
        for turn in (first, loaded):
            updates = turn["received"]["updates"]
            if len(updates) != 200 or updates != sorted(updates) or updates[0] != turn["received"]["message"]:
                raise ValueError("Incomplete Write stream")
        if not loaded.get("firstJoint") or not loaded["received"]["message"] <= first["key"] < loaded["received"]["done"]:
            row["errors"].append("split_ack_or_key_outside_stream")
        extra = layout(data["shifts"], loaded["send"], loaded["settled"], loaded["frames"])
        row["stream_cls"] = max(result["stream_cls"], extra["stream_cls"])
        row["jump"] |= extra["jump"]
        row["windows"] = [result, extra]
        loaded_ms = durations(loaded)
        times.update({"loaded_" + k: loaded_ms[k] for k in STREAM_METRICS})
    if any(not number(times.get(k)) or times[k] <= 0 for k in METRICS[row["journey"]]):
        row["errors"].append("missing_marker")
    entries = data["entries"]
    row.update(ms=times, requests=len(calls), app_reads=sum(m == "GET" and p.startswith("/api/") for m, p in calls),
               bytes=sum(e["decodedBodySize"] for e in entries if e["startTime"] < initial) or None,
               total_bytes=sum(e["decodedBodySize"] for e in entries) or None,
               transfer=None, long_task_ms=sum(duration for _, duration in data["tasks"]))


async def reveal_draft(ui, arm):
    # Both mount the rows; only the original needs the extra press. Keep the clock running from Back.
    await ui("g1e-chat-draft-question").nth(99).wait_for(state="attached")
    toggle = ui("g1e-chat-workspace-toggle")
    expanded = await toggle.get_attribute("aria-expanded")
    if expanded == "true":
        return False
    if arm != "before" or expanded != "false":
        raise ValueError("Draft did not open")
    await toggle.click()
    return True


async def check_limit(panel, replies):
    # Only the candidate has a numeric counter. Both expose this notice and disable Send.
    await panel.get_by_text("Start a new review to ask another question.").wait_for()
    if await replies.count() != LIMIT:
        raise ValueError("Wrong Advisor history length")


async def interact(page, traffic, wire, spec, row):
    story = traffic.story
    advisor = row["journey"] == "advisor"
    ui = page.get_by_test_id
    opener = ui("g1e-ws-explain-answer" if advisor else "g1e-face-chat")
    prefix = "g1e-assistant-" if advisor else "chat-"
    box, send = ui(prefix + "input"), ui(prefix + "send")
    prompt = wire["request"]["message"] if advisor else PROMPT
    url = fx.ORIGIN + (a.TURN if advisor else w.TURN)

    async def click(control, action):
        row["stage"] = action
        await page.evaluate("name => lab.arm(name)", action)
        await control.click()

    async def screens():
        traffic.allow(spec.get("screens", []))
        traffic.closed = True
        await ui("g1e-face-screens").click()
        await ui("g1e-benchmarks-open").first.wait_for()
        await page.wait_for_load_state("networkidle")
        traffic.open()

    async def write_send(loaded):
        await box.fill(PROMPT)
        arm_write(story, loaded=loaded)
        await page.evaluate(WRITE_REPLAY, {"url": url, "gap": lab.GAP_MS, "delta": DELTA_MS})
        await click(send, "loaded" if loaded else "send")

    traffic.open()
    if row["cohort"] == "warm":
        traffic.allow(spec.get("open", []))
        await opener.click()
        await box.wait_for()
        await box.focus()
        await page.wait_for_load_state("networkidle")
        if advisor:
            await page.keyboard.press("Escape")
            await box.wait_for(state="detached")
        else:
            await screens()
    traffic.allow(spec.get("reopen" if row["cohort"] == "warm" else "open", []))
    await click(opener, "open")
    await lab.wait(page, "composer")
    await page.wait_for_load_state("networkidle")
    traffic.check()
    if advisor:
        await box.fill(prompt)
        session = lab.arm_turn(story, wire)
        split = len(wire["stream"]["body"].partition("event: message")[0].encode())
        await page.evaluate(lab.REPLAY, {"url": url, "gap": lab.GAP_MS, "split": split})
        await click(send, "send")
    else:
        await write_send(False)
    await lab.wait(page, "completion")
    await page.evaluate("() => lab.settle()")
    traffic.check()
    if advisor:
        row["stage"] = "evidence"
        await box.fill("unsent")
        traffic.allow(spec.get("evidence", []))
        story.restore(session["session_id"], wire["restored"]["body"])
        await ui(prefix + "dest-answer").click()
        await ui("g1e-run-assistant").wait_for(state="detached")
        await ui("g1e-ws-back").wait_for()
        await page.wait_for_load_state("networkidle")
        traffic.allow(spec.get("back", []))
        story.restore(session["session_id"], wire["restored"]["body"])
        await click(ui("g1e-ws-back"), "back")
        # The clock always starts at Back, including any extra click on the old build.
        restore = ui(prefix + "restore")
        await restore.or_(ui(prefix + "msg-assistant")).first.wait_for()
        row["manual_restore"] = await restore.is_visible()
        if row["manual_restore"]:
            if row["arm"] != "before":
                raise ValueError("Advisor did not restore automatically")
            await click(restore, "restore")
        await lab.wait(page, "restore")
        traffic.check()
        for i in range(2, LIMIT + 1):
            row["stage"] = "history"
            expected = arm_followup(story, wire["request"], session, i)
            await box.fill(expected["message"])
            await send.click()
            await ui(prefix + "verified-badge").nth(i - 1).wait_for()
            traffic.check()
        await check_limit(ui("g1e-run-assistant"), ui(prefix + "msg-assistant"))
    else:
        await screens()
        traffic.allow(spec.get("back", []))
        session, draft = workload()
        story.pending["GET", SESSION] = None, {"json": session}
        story.pending["GET", w.DRAFT] = None, {"json": draft}
        await click(opener, "back")
        row["manual_reveal"] = await reveal_draft(ui, row["arm"])
        await lab.wait(page, "restore")
        traffic.check()
        await write_send(True)
        await lab.wait(page, "loaded_useful")

    row["stage"] = "typing"
    traffic.sealed = True
    await box.focus()
    await page.evaluate("() => lab.type()")
    await page.keyboard.press("x")
    await lab.wait(page, "typing")
    await page.evaluate("() => lab.endType()")
    if advisor:
        if not await send.is_disabled():
            raise ValueError("Thirteenth Send is enabled")
        await ui(prefix + "reset").click()
        await ui(prefix + "msg-assistant").first.wait_for(state="detached")
    else:
        await lab.wait(page, "loaded_completion")
        await page.evaluate("() => lab.settle()")
    traffic.sealed = False
    traffic.check()

    row["stage"] = "cancel"
    await box.fill(prompt)
    if advisor:
        pending = lab.arm_turn(story, wire["interrupted"], cancel=True)
    else:
        arm_write(story, loaded=True, cancel=True)
    await page.evaluate(lab.REPLAY, {"url": url, "gap": lab.GAP_MS, "split": None})
    await send.click()
    await page.wait_for_function("() => lab.received.pending != null")
    if advisor:
        story.stop(pending["session_id"])
    await click(ui(prefix + "stop"), "stop")
    await lab.wait(page, "cancel")
    await page.wait_for_load_state("networkidle")
    traffic.check()


async def attempt(browser, assets, wire, spec, row):
    cpu, delay = COHORTS[row["cohort"]]
    advisor = row["journey"] == "advisor"
    if advisor:
        template = a.recorded_question(wire)
        story = a.Story(template.routes, template.document, advisor_enabled=True)
        reply = json.loads(wire["restored"]["body"])["messages"][-1]
        config = {"advisor": True, "run": wire["request"]["run_id"], "prompt": wire["request"]["message"],
                  "answer": reply["content"], "citation": reply["evidence_citations"][0]["label"]}
    else:
        story = w.WriteStory()
        config = {"advisor": False, "prompt": PROMPT, "answer": w.ANSWER}
    traffic = Traffic(story, assets, spec["closed"], spec["code"][row["arm"]])
    errors = row["errors"]
    context = await browser.new_context(**measure.PROFILE)
    page = None

    async def intercept(route):
        req = route.request
        if errors:
            await route.abort("blockedbyclient")
            return
        try:
            response = traffic.reply(req.method, req.url, req.post_data)
            if delay and req.url.startswith(fx.ORIGIN + "/api/"):
                await asyncio.sleep(delay / 1000)
            await route.fulfill(**response)
        except (Error, KeyError, TypeError, ValueError):
            errors.append("blocked_request")
            await route.abort("blockedbyclient")

    async def block_ws(ws):
        errors.append("blocked_websocket")
        await ws.close()

    try:
        await context.route("**/*", intercept)
        await context.route_web_socket("**/*", block_ws)
        await context.add_init_script(script=f"({PROBE})({json.dumps(config)})")
        page = await context.new_page()
        page.on("pageerror", lambda _: errors.append("page_error"))
        page.on("crash", lambda _: errors.append("crash"))
        page.set_default_timeout(15000)
        if cpu != 1:
            cdp = await context.new_cdp_session(page)
            await cdp.send("Emulation.setCPUThrottlingRate", {"rate": cpu})
        row["stage"] = "closed"
        await page.goto(fx.ORIGIN + (story.document if advisor else w.flights.HOME), wait_until="domcontentloaded")
        await lab.wait(page, "initial")
        await page.wait_for_load_state("networkidle")
        row["closed"] = lab.closed_reads(story.calls)
        await interact(page, traffic, wire, spec, row)
        row["stage"] = "record"
        record(row, await page.evaluate("() => lab.snapshot()"), story.calls, delay)
    finally:
        try:
            if "raw" not in row and page and not page.is_closed() and "crash" not in errors:
                retain(row, await page.evaluate("() => lab.snapshot()"))
        finally:
            await context.close()
            row["calls"] = [(m, lab.digest(p)) for m, p in story.calls]


async def compare(before, after, policy, samples, approved_digest, out, *, wire):
    """Separately authorized, prebuilt local inputs only. Never retry or overwrite a comparison."""
    builds = {arm: measure.build(dist)[0] for arm, dist in zip(ARMS, (before, after), strict=True)}
    # Use the reviewed snapshot, not the mutable journey output regenerated by unrelated checks.
    wire = json.loads(json.dumps(wire, allow_nan=False))
    policy = json.loads(json.dumps(policy, allow_nan=False))
    manifest = freeze(builds, wire, policy, samples)
    if lab.digest(manifest) != approved_digest or not measure.PROFILE["offline"] or measure.PROFILE["service_workers"] != "block":
        raise ValueError("Frozen inputs or offline protections differ")
    if any(out.resolve().is_relative_to(dist.resolve()) for dist in (before, after)):
        raise ValueError("Output must be outside both builds")
    output = lab.output_dir(out)
    rows = []
    report = {
        "frozen": manifest, "status": "incomplete", "paint": "Two-frame visible DOM proxy; not field INP",
        "unknown": ["transfer", "warehouse_reads", "sql_statements", "managed_processing", "cost"],
        "holds": ["Run Questions p95", "closed-panel question-load p95", "Advisor release"],
    }
    lab_path = output / "report.json"
    lab_path.write_text(json.dumps(report, allow_nan=False))
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(channel="chrome", headless=True, args=measure.CHROME_ARGS)
        report["chrome"] = browser.version
        try:
            check_browser(manifest, browser.version)
            with (output / "observations.jsonl").open("x") as raw:
                for slot in schedule(samples):
                    row = slot | {"errors": []}
                    try:
                        await attempt(browser, builds[slot["arm"]], wire, policy[slot["journey"]], row)
                    except (Error, AssertionError, KeyError, IndexError, TypeError, ValueError) as exc:
                        row["errors"].append(type(exc).__name__)
                    finally:
                        print(json.dumps(row, allow_nan=False), file=raw, flush=True)
                        rows.append(row)
                    if row["errors"]:
                        return output
            report.update(status="collected", summaries=summarize(rows, samples))
        finally:
            lab_path.write_text(json.dumps(report, indent=2, allow_nan=False))
            await browser.close()
    return output
