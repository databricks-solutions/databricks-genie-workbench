"""F-075 AC-09: the ported certification and usage modules, as tables."""

import pytest

from genie_one_eval.generate.ported import certification, usage

S, B = "system.certification_status", "certified"


@pytest.mark.parametrize("rows, want", [
    ([], ("none", None)),
    ([("finance", None)], ("none", None)),
    ([(S, "certified")], ("certified", S)),
    ([(S, "CERTIFIED ")], ("certified", S)),
    ([(B, "true")], ("certified", "certified_tag")),
    ([(B, "True")], ("certified", "certified_tag")),
    ([(S, "certified"), (B, "true")], ("certified", S)),
    ([(B, "false")], ("none", None)),
    ([(S, "deprecated")], ("deprecated", S)),
    ([(S, "deprecated"), (B, "true")], ("deprecated", S)),
    ([(S, "certified"), (B, "deprecated")], ("unknown", None)),  # deprecated isn't a boolean: unknown
    ([(S, "deprecated"), (B, "yes")], ("deprecated", S)),  # deprecated wins over an unreadable value
    ([(B, "yes")], ("unknown", None)),
    ([(S, "gold")], ("unknown", None)),
    ([(S, None)], ("unknown", None)),
    ([(B, "")], ("unknown", None)),
    ([(S, "certified"), (S, "deprecated")], ("deprecated", S)),  # stated twice, one deprecated: deprecated wins
    ([(B, "true"), (B, "false")], ("unknown", None)),
    ([(S, "certified"), (B, "false")], ("unknown", None)),
    ([(B, 1)], ("unknown", None)),
])
def test_wi_m3g_02_certification_table(rows, want):
    assert certification.status(rows) == want


def test_wi_m3g_02_certification_never_reads_absent_as_certified():
    for rows in ([], [(S, None)], [(B, None)], [("other", "certified")]):
        assert certification.status(rows)[0] != "certified"


@pytest.mark.parametrize("text, want", [
    ("main.demo.orders", "main.demo.orders"), ("Main.Demo.Orders", "main.demo.orders"),
    ("`main`.`demo`.`orders`", "main.demo.orders"), (" main.demo.orders ", "main.demo.orders"),
    ("demo.orders", None), ("a.b.c.d", None), ("main..orders", None), ("", None), (None, None),
    ("main.demo.or ders", None), (7, None),
])
def test_wi_m3g_02_usage_canonical_ref(text, want):
    assert usage.canonical_ref(text) == want


def test_wi_m3g_02_usage_counts():
    got = usage.normalise({"a.b.c": 140, "a.b.d": 0, "a.b.e": None, "a.b.f": 13})
    assert got["a.b.c"] == 1.0 and got["a.b.d"] == 0.0 and got["a.b.e"] == 0.0
    assert 0.5 < got["a.b.f"] < 0.6  # log-scaled: 13 of 140 still weighs about half
    assert usage.normalise({"a.b.c": 0}) == {"a.b.c": 0.0}
    assert usage.normalise({"a.b.c": True}) == {"a.b.c": 0.0}
