"""PF3b: GET /runs/<id>/verdicts (6.6 s on the sandbox). PF2's harness (each statement, the caller's id,
each asset read check and each verdict read held a fixed time) over 's rig, two traced answers visible to a
non-owner.

Before PF3b (cf84a1916): 34 reads in a chain 11 deep, one after another: the caller's user id; the run's config; the
run's whole detail (results.run_detail, 12 statements) for the run's viewer rule (live._run_viewer); the answers'
traces; the owner view's scope reads (redaction._owner_view, 3 in turn); the run's whole detail again
(live._visible_run_answers, the same 12 statements) for the redactions; each cited asset's read check in turn; then the
verdicts (at once). Now the run's detail is read once, and the caller's id, the config, the detail, the traces and the
owner view, which need only the run's ID, are read at once; each is used where it was, in the same order, so a
refusal is the one it was. The responses are the snapshots taken before the change.
"""

from __future__ import annotations

import json

import pytest

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_redaction as redaction
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, MEMBER, OTHER, RUN_A, g1e  # noqa: F401 (the fixture)
from backend.tests.test_pf3_benchmark_reads_round_trips import _Chain
from backend.tests.test_wi_m3_22_5_view_redaction import rig  # noqa: F401 (the fixture)
from genie_one_eval.tracing.verdict import VerdictState

# Before PF3b: 34 reads, 11 deep (one run detail is 12 statements).
READS, DEPTH = 22, 6
UNKNOWN_RUN = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"


def _traced(rig):  # noqa: F811
    rows = {r["question_id"]: r for r in rig.warehouse.rows("observations") if r["repeat"] == 1}
    with rig.warehouse.lock:
        for qid in ("q1", "q2"):
            doc = {**json.loads(rows[qid]["observation"]), "trace_id": f"tr-syn-{qid}", "trace_status": "ok"}
            rig.warehouse.db.execute("UPDATE observations SET observation = :o WHERE question_id = :q",
                                     {"o": json.dumps(doc), "q": qid})
        rig.warehouse.db.commit()


def _measured(rig, monkeypatch, path=f"/runs/{RUN_A}/verdicts", headers=MEMBER, principal="4242"):  # noqa: F811
    _traced(rig)
    read_cache.clear_all()
    live._verdict_cache.clear()
    chain = _Chain()
    real, can = store.execute, redaction.viewer_can_read

    def caller_id(token):
        if principal is None:
            raise live.LiveAskUnauthorized()
        return principal

    monkeypatch.setattr(store, "execute", lambda s, sql, p=None: chain.hold(sql, lambda: real(s, sql, p), p))
    monkeypatch.setattr(live, "principal_id", lambda token: chain.hold("the caller's user id", lambda: caller_id(token)))
    monkeypatch.setattr(live, "_current_default", lambda **kw: chain.hold(
        "verdict", lambda: VerdictState(verdict="right", assessment_id="a-1")))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: chain.hold("can_read", lambda: can(kind, ref)))
    try:
        response = rig.get(path, headers=headers)
    finally:
        monkeypatch.setattr(store, "execute", real)
    return response, chain


def _shown(chain) -> list[str]:
    return [f"{level} {' '.join(s.split())[:100]}" for (s, _), level in zip(chain.sent, chain.levels)]


def test_pf3b_the_run_verdicts_read_the_runs_detail_once_and_their_sources_at_once(rig, monkeypatch):  # noqa: F811
    response, chain = _measured(rig, monkeypatch)
    assert response.status_code == 200, response.text
    assert (len(chain.sent), chain.depth) == (READS, DEPTH), _shown(chain)


def test_pf3b_the_runs_detail_is_read_once(rig, monkeypatch):  # noqa: F811
    _, chain = _measured(rig, monkeypatch)
    details = [s for s, _ in chain.sent if s.lstrip().startswith("SELECT question_id, kind, question, coalesce")]
    assert len(details) == 1, _shown(chain)


CASES = [  # (path, headers, the caller's id: None when it can't be read)
    (f"/runs/{RUN_A}/verdicts", MEMBER, "4242"),
    (f"/runs/{RUN_A}/verdicts", ADMIN, "4242"),
    (f"/runs/{RUN_A}/verdicts", OTHER, "4242"),
    (f"/runs/{UNKNOWN_RUN}/verdicts", MEMBER, "4242"),
    (f"/runs/{RUN_A}/verdicts", MEMBER, None),
]


@pytest.mark.parametrize("index", range(len(CASES)))
def test_pf3b_the_response_is_the_one_before_pf3b(rig, monkeypatch, index):  # noqa: F811
    path, headers, principal = CASES[index]
    response, _ = _measured(rig, monkeypatch, path, headers, principal)
    got = [response.status_code, response.json()]
    assert got == json.loads(SNAPSHOTS[index]), json.dumps(got, sort_keys=True, separators=(",", ":"))


_RUN = "11111111-1111-4111-8111-111111111111"
SNAPSHOTS = [  # [status, body] per CASES entry, as cf84a1916 answered (q1 cites a table the member can't read)
    '[200,{"run_id":"%s","verdicts":[{"ref":"%s:q2:1","verdict":"right"},{"ref":"%s:q3:1","verdict":"right"}]}]'
    % (_RUN, _RUN, _RUN),
    '[200,{"run_id":"%s","verdicts":[{"ref":"%s:q1:1","verdict":"right"},{"ref":"%s:q2:1","verdict":"right"},'
    '{"ref":"%s:q3:1","verdict":"right"}]}]' % (_RUN, _RUN, _RUN, _RUN),
    '[403,{"detail":"Genie One Eval access requires a workspace admin or the configured group"}]',
    '[404,{"detail":"Not Found"}]',
    '[401,{"detail":"Your sign-in to Genie One didn\'t work. Sign in again, then ask again."}]',
]
