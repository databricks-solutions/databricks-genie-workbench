"""Opt-in GET-only workload. The current benchmark is v2; the finished run stays on v1.

Use the scope walk's published data, never its state machine or write handlers.
The linked proposal is deliberately last, not the first card in either list.
"""

import json
from functools import cache
from hashlib import sha256
from urllib.parse import urlencode
from uuid import UUID

import fixtures as fx

COUNT = 50
SCOPE_RUNS = 10
STEPS = {
    "scope_fixes": {"visit": ["scope_fixes"]},
    "generated_benchmark": {
        "visit": ["generated_overview"],
        "g1e-benchmark-tab-questions": ["benchmark_questions"],
        "g1e-bench-version": ["previous_questions"],
        "g1e-benchmark-tab-fixes": ["benchmark_fixes"],
    },
    "generated_run": {
        "visit": ["run_questions"],
        "g1e-detail-tab-recommendations": ["run_fixes"],
    },
    "generated_review": {
        "visit": ["generated_summary"],
        "g1e-causes-wrong": ["published_wrong"],
        "g1e-q-open": ["generated_detail"],
        "g1e-ws-open-fix": ["related_fix"],
        "g1e-fixes-back": ["return_question"],
        "g1e-ws-back": ["return_list"],
    },
}
READS = {
    "scope_fixes": "/runs/:run/recommendations",
    "generated_overview": "/scopes/:scope/benchmarks",
    "benchmark_questions": "/scopes/:scope/benchmarks/2/items",
    "previous_questions": "/scopes/:scope/benchmarks/1/items",
    "run_questions": "/runs/:run",
    "generated_summary": "/runs/:run/scorecard/by-level",
    "published_wrong": "/runs/:run/verdicts",
    "generated_detail": "/runs/:run/questions/:question",
    **dict.fromkeys(("benchmark_fixes", "run_fixes", "related_fix"), "/runs/:run/recommendations"),
}


def visit(journey):
    import scope_story as s

    return {
        "scope_fixes": "&benchmark=" + s.KEY + "&tab=fixes",
        "generated_benchmark": "&benchmark=" + s.KEY,
        "generated_run": "&run=" + fx.RUN + "&tab=questions",
        "generated_review": "&run=" + fx.RUN,
    }[journey]


@cache
def routes():
    # Import only for the generated suite. scope_story itself uses the base lab for static assets.
    import scope_story as s

    data = s.results()
    items = s.corrected_items()
    detail = data[s.RUN]
    rows = detail["questions"]
    recs = data[s.RUN + "/recommendations"]
    cards = recs["groups"][0]["levers"][0]["recommendations"]
    recs["agent_names"] = dict(recs["agent_names"])
    for i in range(1, COUNT):
        qid, page = f"g-{i + 4:016x}", str(UUID(int=200 + i, version=4))
        title = f"Net sales for region {i}"
        text = f"What were net sales for region {i}?"
        rid = sha256(title.encode()).hexdigest()
        ref = "page:" + page
        items.append(
            items[0]
            | {
                "item_id": qid,
                "question": text,
                "correction": None,
                "restatement": title,
                "golden_route": items[0]["golden_route"] | {"sql": s.SQL + f" WHERE region_id = {i}"},
            }
        )
        citation = {"kind": "page", "ref": page, "label": title, "url": f"{fx.ORIGIN}/one/discover/pages/{page}"}
        rows.append(
            rows[0] | {"question_id": qid, "question": text, "repeats": [fx.repeat | {"citations": [citation]}]}
        )
        recs["agent_names"][page] = title
        cards.append(
            fx.rec
            | {
                "recommendation_id": rid,
                "target_ref": ref,
                "proposed_content": f"# {title}\n\nSubtract regional refunds.",
                "artifact": fx.rec["artifact"] | {"filename": f"page-{rid[:12]}.md"},
                "evidence": fx.rec["evidence"]
                | {"question_ids": [qid], "items": [{"kind": "citation", "ref": ref, "detail": fx.reason}]},
                "expected_effect": fx.effect | {"question_ids": [qid]},
                "source_questions": [fx.rec["source_questions"][0] | {"question_id": qid, "text": text}],
            }
        )
    cards.append(cards.pop(0))
    wrong = [r["question_id"] for r in rows if r["answer_outcome"] == "fail"]
    accuracy = {"value": 1 / len(rows), "evaluable": len(rows), "total": len(rows)}
    run = detail["run"]
    run.update(
        questions_total=len(rows),
        questions_evaluable=len(rows),
        answer_accuracy=accuracy,
        fixes_waiting={"curator": len(cards)},
        headline=run["headline"] | accuracy | {"wrong_question_ids": wrong},
    )
    data[s.RUN + "/verdicts"]["verdicts"] = [
        {"ref": f"{fx.RUN}:{r['question_id']}:1", "verdict": None} for r in rows
    ]
    score = data[s.RUN + "/scorecard"]
    score.update(misses_total=len(wrong))
    score["measures"][0].update(**accuracy, failed_question_ids=wrong)
    score["misses_by_layer"][0].update(count=len(wrong), question_ids=wrong)
    levels = data[s.RUN + "/scorecard/by-level"]
    levels["headline"].update(accuracy)
    levels["by_level"][0].update(accuracy)
    levels["review"]["reviewed"] = len(wrong)
    levels["coverage"].update(items_planned=len(items) + 1, items_run=len(rows))

    benchmark = fx.benchmark | {
        "benchmark_id": s.KEY,
        "scope_id": s.SCOPE,
        "owner": s.USER,
        "source": "generated",
        "origin": "generated",
        "latest_version": 2,
        "question_set_ref": s.dataset(2),
        "saved_at": s.NOW,
    }
    plan = s.PLAN | {"cells": [s.CELLS[0] | {"target_count": len(wrong) + 1}, *s.CELLS[1:]]}
    scope = s.RESOLVED | s.AUTHOR | {"definition": s.DEFINITION, "plan": plan}
    generation = s.GEN | s.VERSION | {
        "plan_version": 1, "benchmark_version": 1, "status": "succeeded", "phase": "store", "triggered_by": s.USER,
        "started_at": s.STAMP, "finished_at": s.STAMP, "error": None,
        "summary": {
            "schema_version": 1, "status": "succeeded", "planned": len(items) + 1, "qualified": len(items),
            "scope_verdict": s.VERDICT, "excluded_by_reason": {s.EXCLUDED["reason"]: 1},
            "strength_split": {"defined": len(rows), "inferred": 1}, "carried": {"count": 0, "strength_split": {}},
            "holdout_count": 0, "retired_count": 0, "holdout_seed": 7, "holdout_share": 0.2,
        },
    }
    versions = []
    for v in (2, 1):
        versions.append(
            s.VERSION
            | {
                "benchmark_version": v,
                "dataset_ref": s.dataset(v),
                "item_count": len(items),
                "created_at": s.NOW if v == 2 else s.STAMP,
                "summary": None if v == 2 else generation["summary"],
                "plan_version": None if v == 2 else 1,
                "generate_run_id": None if v == 2 else s.GEN["generate_run_id"],
            }
        )
        data[s.BASE + f"/benchmarks/{v}/items"] = (
            items if v == 2 else [item | {"benchmark_version": 1, "correction": None} for item in items]
        )
        sales = s.SALES | {"section": "ready", "decision": s.DECISION, "item_count": len(wrong)}
        data[s.BASE + f"/patterns?benchmark_version={v}"] = {
            "scope_id": s.SCOPE,
            "benchmark_version": v,
            "patterns": [sales, s.STORES, s.UNITS],
            "set_aside": [] if v == 2 else [s.EXCLUDED],
        }
        data[s.ASKING_PATH + s.dataset(v)] = {"name": fx.GROUP, "group_id": None, "source": "default"}
    return (
        data
        | {path: fx.GET[path] for path in s.SHARED_READS if path in fx.GET}
        | {
            fx.API + "/benchmarks?runs=false": [benchmark],
            f"{fx.API}/benchmarks/{s.KEY}/versions": [
                {
                    "benchmark_id": s.KEY,
                    "version": v["benchmark_version"],
                    "item_count": v["item_count"],
                    "dataset_ref": v["dataset_ref"],
                    "created_at": v["created_at"],
                }
                for v in versions
            ],
            s.DRAFTS + "?limit=20": [],
            fx.API + "/question-sets": [],
            fx.API + "/runs?per_set=true": [run],
            fx.API + "/runs?limit=100&scope_id=" + s.SCOPE: [run],
            s.SCOPES: [
                s.REF
                | s.AUTHOR
                | {
                    "name": fx.NAME,
                    "resolved": True,
                    "plan_version": 1,
                    "benchmark_version": 2,
                    "benchmark_items": len(items),
                    "active": None,
                }
            ],
            s.BASE: scope,
            s.BASE + "?version=1": scope,
            s.BASE + "/access": s.ACCESS,
            s.BASE + "/benchmarks": versions,
            s.LATEST: generation,
            s.ESTIMATE_PATH: s.ESTIMATE | {"questions": len(items) + 1, "asks": len(items) + 1},
            s.ASSETS + "?kind=dashboard": [],
            s.ASSETS + "?kind=genie_agent": [],
        }
    )


@cache
def scope_routes():
    """Same actionable first card, plus nine prior runs without proposals. No review prefetch."""
    import scope_story as s

    data = routes().copy()
    listing = fx.API + "/runs?limit=100&scope_id=" + s.SCOPE
    current, = data[listing]
    data[listing] = [current]
    for i in range(1, SCOPE_RUNS):
        rid = str(UUID(int=i + 1, version=4))
        data[listing].append(current | {
            "run_id": rid, "fixes_waiting": {},
            "started_at": f"2026-11-{30-i:02d}T10:00:00Z", "finished_at": f"2026-11-{30-i:02d}T10:01:00Z",
        })
        data[f"{fx.API}/runs/{rid}/recommendations"] = {
            "run_id": rid, "status": "succeeded", "ready": True, "groups": [], "agent_names": {},
        }
    return data


def route(path, query, journey=None):
    import scope_story as s

    if journey == "scope_fixes":
        key = path + ("?" + urlencode(sorted(query.items())) if query else "")
        if key not in scope_routes() or "include_review" in query:
            raise ValueError("unhandled_api")
        return scope_routes()[key]
    if path == s.RUN + "/recommendations" and query == {"include_review": "true"}:
        return routes()[path]
    key = path + ("?" + urlencode(sorted(query.items())) if query else "")
    if key not in routes():
        raise ValueError("unhandled_api")
    return routes()[key]


def family(path, query, journey=None):
    import scope_story as s

    try:
        route(path, query, journey)
    except ValueError:
        return "unhandled"
    if journey == "scope_fixes" and path.endswith("/recommendations"):
        return "/runs/:run/recommendations"
    if path == s.RUN + "/recommendations" and query == {"include_review": "true"}:
        query = {}
    name = path.removeprefix(fx.API).replace(fx.PATH, "/runs/:run").replace(s.Q1, ":question")
    name = name.replace("/scopes/" + s.SCOPE, "/scopes/:scope").replace(
        f"/{s.KEY}/versions", "/:benchmark/versions"
    )
    return name + ("?" + "&".join(sorted(query)) if query else "")


def probe():
    import scope_story as s

    wrong = routes()[s.RUN]["run"]["headline"]["wrong_question_ids"]
    first = routes()[s.RUN + "/recommendations"]["groups"][0]["levers"][0]["recommendations"][0]
    first_q = first["source_questions"][0]
    args = [s.KEY, s.Q1, wrong, first["recommendation_id"], first_q["question_id"], first_q["text"]]
    return (
        r"""
      const [benchmark, qid, wrong, firstFix, firstId, firstText] = """
        + json.dumps(args)
        + r"""
      const count = wrong.length
      const param = key => new URLSearchParams(location.search).get(key)
      const inTab = (kind, tab) => (kind === 'benchmark' ? param('benchmark') === benchmark : current())
        && param('tab') === tab && find(`g1e-${kind}-tab-${tab}`)?.ariaSelected === 'true'
        && visible(find(`g1e-${kind}-panel-${tab}`))
      const inside = (root, key) => root?.querySelector(`[data-testid="g1e-${key}"]`)
      const enabled = el => visible(el) && !el.matches(':disabled,[aria-disabled=true],[readonly]')
      const item = v => {
        if (!inTab('benchmark','questions') || !ready('g1e-bench-version')
            || find('g1e-bench-version').value !== v) return false
        const row = inside(find('g1e-benchmark-panel-questions'),'bench-question')
        const open = inside(row,'bench-question-open')
        const badge = inside(row,'bench-question-corrected')
        return enabled(open) && open.dataset.itemId === qid && open.innerText.trim() === question
          && (v === '2' ? visible(badge) : !badge)
      }
      const wrongList = () => {
        if (!inTab('detail','questions') || !param('filter')?.startsWith('selection:')
            || !has('g1e-q-ids-pill','Wrong in this run') || !has('g1e-q-shown',`${count} of ${count} shown`)) return false
        // The 50 published misses fit the non-windowed table. The unfiltered 51 do not.
        const rows = find('g1e-detail-panel-questions').querySelectorAll('[data-testid=g1e-q-row]')
        return rows.length === count && wrong.every((id, i) => rows[i].dataset.questionId === id)
      }
      const firstRow = () => {
        const row = find('g1e-q-row'), open = inside(row,'q-open')
        return enabled(open) && row.dataset.questionId === qid && row.dataset.state === 'wrong'
          && open.innerText.trim() === question && visible(inside(row,'q-outcome'))
      }
      const answer = () => current() && param('tab') === 'questions' && param('q') === qid && param('qpage') === '1'
        && has('g1e-ws-title',question) && has('g1e-ws-answer','Wrong') && has('g1e-answer-pair','net_sales: 4200000')
        && has('g1e-ws-answered-text','$4.5 million') && ready('g1e-ws-open-fix')
        && document.querySelector('[data-testid=g1e-ws-list-row][aria-current=true]')?.dataset.questionId === qid
      const fixes = (scope, targeted=false) => {
        const kind = scope ? 'benchmark' : 'detail', tab = scope ? 'fixes' : 'recommendations'
        if (!inTab(kind,tab)) return false
        const panel = find(`g1e-${kind}-panel-${tab}`)
        const card = targeted ? panel.querySelector(`[data-testid=g1e-fix-card][data-recommendation-id="${fix}"]`)
          : inside(panel,'fix-card')
        const title = inside(card,'fix-title'), link = inside(card,'fix-question-link')
        const who = inside(card,'fix-owner'), change = inside(card,'fix-change')
        if (!visible(card) || card.dataset.recommendationId !== (targeted ? fix : firstFix)
            || card.dataset.state !== 'proposed' || !visible(title) || !title.innerText.includes('Net sales')
            || !visible(who) || who.innerText.trim() !== `Owner: Curator · ${owner}` || !enabled(link)
            || link.innerText.trim() !== (targeted ? question : firstText)
            || link.href !== `${location.origin}/?view=genie-one-eval&run=${run}&tab=questions&q=${targeted ? qid : firstId}`
            || !visible(change)) return false
        if (targeted) return document.activeElement === title && title.innerText.includes('Related suggestion')
          && title.getBoundingClientRect().top >= 0 && title.getBoundingClientRect().bottom <= innerHeight
          && change.open && change.innerText.includes('Subtract refunds.') && enabled(inside(card,'fixes-back'))
        return !!inside(card,'fix-from-run') === scope && visible(change.querySelector('summary'))
      }
      let selection, origin
      addEventListener('click', e => {
        const id = e.target.closest('button[data-testid]')?.dataset.testid
        if (id === 'g1e-q-open') selection = param('filter')
        if (id === 'g1e-ws-open-fix') origin = location.href
      }, true)
      addEventListener('change', e => {
        if (e.target.dataset.testid === 'g1e-bench-version') start('g1e-bench-version', performance.now())
      }, true)
      Object.assign(checks, {
        scope_fixes: () => fixes(true),
        generated_overview: () => param('benchmark') === benchmark && ready('g1e-benchmark-tab-questions')
          && has('g1e-benchmark-covers-versions','benchmark version 2') && has('g1e-set-overview',"We haven't checked version 2 yet.")
          && ready('g1e-earlier-run'),
        benchmark_questions: () => item('2'),
        previous_questions: () => item('1') && has('g1e-bench-older'),
        benchmark_fixes: () => fixes(true),
        run_questions: () => inTab('detail','questions') && !param('filter') && firstRow(),
        run_fixes: () => fixes(false),
        generated_summary: () => current() && visible(find('g1e-detail-version'))
          && find('g1e-detail-version').innerText === 'benchmark v1' && ready('g1e-causes-wrong')
          && has('g1e-level-headline-count',`1 of ${count+1} Certified or Defined right`),
        published_wrong: () => wrongList() && firstRow(),
        generated_detail: () => answer() && selection && param('filter') === selection,
        related_fix: () => fixes(false, true),
        return_question: () => location.href === origin && answer() && document.activeElement === find('g1e-ws-open-fix'),
        return_list: () => !param('q') && !param('qpage') && param('filter') === selection && wrongList() && firstRow()
          && document.activeElement === find('g1e-q-open') && find('g1e-q-scroll')?.scrollTop === 0,
      })
      // First visible acknowledgement is separate from two consecutive useful frames.
      const cues = {
        benchmark_questions: () => inTab('benchmark','questions'),
        previous_questions: () => ready('g1e-bench-version') && find('g1e-bench-version').value === '1',
        benchmark_fixes: () => inTab('benchmark','fixes'),
        run_fixes: () => inTab('detail','recommendations'),
        published_wrong: () => inTab('detail','questions'),
        generated_detail: () => has('g1e-ws-back') || [...document.querySelectorAll('[role=status]')]
          .some(el => visible(el) && el.innerText.includes('Opening question…')),
        related_fix: () => inTab('detail','recommendations'),
        return_question: () => has('g1e-ws-title',question),
        return_list: () => inTab('detail','questions'),
      }
      lab.feedback = {}
      const sample = lab.sample
      lab.sample = t => {
        sample(t)
        for (const key of active) {
          if (cues[key] && !(key in lab.feedback) && (cues[key]() || prior[key])) lab.feedback[key] = t
        }
      }
    """
    )
