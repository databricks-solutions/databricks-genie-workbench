"""The verdicts of the dev quality gate (-10.4): what counts, what fails, and unknown never passes."""

import importlib.util
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parents[2] / "e2e" / "g1e" / "browser" / "quality_gate.py"
_spec = importlib.util.spec_from_file_location("quality_gate", _PATH)
q = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(q)
Unreadable, blocking, gate, interaction_durations, p75, screen_reasons = (
    q.Unreadable, q.blocking, q.gate, q.interaction_durations, q.p75, q.screen_reasons)


def _v(rule, impact):
    return {"id": rule, "impact": impact, "nodes": [{"target": ["#a"]}]}


def test_wi_ux2_10_axe_blocks_on_serious_and_critical_and_on_an_impact_it_cannot_read():
    result = {"violations": [_v("a", "minor"), _v("b", "moderate"), _v("c", "serious"), _v("d", "critical"), _v("e", None)]}
    assert [v["id"] for v in blocking(result)] == ["c", "d", "e"]
    assert blocking({"violations": []}) == []


@pytest.mark.parametrize("result", [None, {}, {"violations": None}, {"violations": "none"}, "[]"])
def test_wi_ux2_10_an_axe_result_without_its_violations_is_unreadable_never_clean(result):
    with pytest.raises(Unreadable):
        blocking(result)


def test_wi_ux2_10_p75_is_the_nearest_rank_and_none_when_nothing_was_measured():
    assert p75([]) is None
    assert p75([40]) == 40
    assert p75([10, 20, 30, 40]) == 30
    assert p75([50, 10, 40, 20, 30]) == 40
    assert p75([1, 2, 3, 4, 5, 6, 7, 8]) == 6


def test_wi_ux2_10_an_interaction_is_its_longest_event_and_events_without_one_are_left_out():
    entries = [
        {"interactionId": 7, "duration": 24, "name": "pointerdown"},
        {"interactionId": 7, "duration": 88, "name": "click"},
        {"interactionId": 9, "duration": 40, "name": "keydown"},
        {"interactionId": 0, "duration": 900, "name": "pointermove"},
        {"duration": 700, "name": "mouseover"},
    ]
    assert sorted(interaction_durations(entries)) == [40, 88]


def test_wi_ux2_10_a_screen_passes_on_a_skeleton_within_1s_content_within_2_5s_and_no_empty_state():
    assert screen_reasons({"skeleton_ms": 300, "content_ms": 2400, "empty_seen": []}) == []
    assert screen_reasons({"skeleton_ms": 1000, "content_ms": 2500, "empty_seen": []}) == []


def test_wi_ux2_10_a_late_skeleton_late_content_or_an_empty_state_before_data_each_fail_by_name():
    assert screen_reasons({"skeleton_ms": 1001, "content_ms": 2000, "empty_seen": []}) == ["skeleton at 1001 ms, over 1000"]
    assert screen_reasons({"skeleton_ms": 200, "content_ms": 2501, "empty_seen": []}) == ["content at 2501 ms, over 2500"]
    assert screen_reasons({"skeleton_ms": 200, "content_ms": 900, "empty_seen": ["g1e-q-empty"]}) == [
        "an empty state showed on a screen with data: g1e-q-empty"]


@pytest.mark.parametrize("missing", ["skeleton_ms", "content_ms", "empty_seen"])
def test_wi_ux2_10_a_timing_that_was_not_read_fails_never_reads_as_0(missing):
    t = {"skeleton_ms": 100, "content_ms": 200, "empty_seen": []}
    t[missing] = None
    assert screen_reasons(t) == [f"{missing} not read"]


def test_wi_ux2_10_the_gate_passes_only_with_every_screen_clean_and_inp_measured_within_200ms():
    clean = {"name": "summary", "theme": "light", "axe_blocking": [], "timing": {"skeleton_ms": 100, "content_ms": 900, "empty_seen": []}}
    ok, reasons = gate([clean], [120, 80, 200])
    assert (ok, reasons) == (True, [])
    ok, reasons = gate([clean], [])
    assert not ok and reasons == ["INP not measured: no interaction recorded"]
    ok, reasons = gate([clean], [100, 150, 250, 260])
    assert not ok and reasons == ["INP p75 250 ms, over 200 (4 interactions)"]
    dirty = {**clean, "axe_blocking": [{"id": "color-contrast", "impact": "serious", "nodes": [1, 2]}]}
    ok, reasons = gate([dirty], [10])
    assert not ok and reasons == ["summary/light: axe serious color-contrast on 2 nodes"]
    ok, reasons = gate([], [10])
    assert not ok and reasons == ["no screen was checked"]
    ok, reasons = gate([{**clean, "axe_blocking": None}], [10])
    assert not ok and reasons == ["summary/light: axe not read"]


class _Page:
    """wait_for_timeout advances a clock; each request ends at its own time."""

    def __init__(self, ends: dict[str, int]):
        self.now, self.ends = 0, ends

    def wait_for_timeout(self, ms: int):
        self.now += ms


def _inflight(page: _Page):
    class Live(set):
        def __bool__(self):
            return any(end > page.now for end in page.ends.values())
    return Live(page.ends)


def test_wi_ux2_10_a_screen_closes_only_once_its_requests_have_ended_and_stayed_quiet():
    page = _Page({"a": 1200, "b": 3100})

    assert q.until_idle(page, _inflight(page), quiet_ms=500, timeout_ms=30000) is True
    assert 3100 + 500 <= page.now < 3100 + 500 + 200


def test_wi_ux2_10_a_screen_that_never_goes_quiet_says_so():
    page = _Page({"poll": 10 ** 9})

    assert q.until_idle(page, _inflight(page), quiet_ms=500, timeout_ms=30000) is False
    assert page.now >= 30000


def test_wi_ux2_10_the_warm_up_load_is_recorded_apart_and_never_counts():
    calls = []

    def check(spec, theme):
        calls.append((spec["name"], theme))
        content = 9000 if len(calls) == 1 else 900
        return {"name": spec["name"], "theme": theme, "axe_blocking": [],
                "timing": {"skeleton_ms": 100, "content_ms": content, "empty_seen": []}}, [{"interactionId": len(calls), "duration": 50}]

    warmup, screens, interactions, unread = q.measure(check, [{"name": "summary"}, {"name": "runs"}])

    assert calls == [("summary", "light"), ("summary", "light"), ("summary", "dark"), ("runs", "light"), ("runs", "dark")]
    assert warmup["timing"]["content_ms"] == 9000
    assert [(s["name"], s["theme"]) for s in screens] == calls[1:]
    assert len(interactions) == 4 and unread == []
    assert gate(screens, interactions) == (True, [])


def test_wi_ux2_10_a_screen_whose_events_were_not_read_is_named_and_the_warm_up_is_not():
    def check(spec, theme):
        return {"name": spec["name"], "theme": theme, "axe_blocking": [],
                "timing": {"skeleton_ms": 1, "content_ms": 1, "empty_seen": []}}, None

    _, _, interactions, unread = q.measure(check, [{"name": "summary"}])

    assert interactions == [] and unread == ["summary/light", "summary/dark"]
