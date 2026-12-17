"""QuestionDetail.held_out, read from the run's stored item by the one rule the map and the scorecard use.
Behaviour only. Synthetic data only."""

from types import SimpleNamespace

from backend.services import genie_one_eval_results as results
from backend.tests.test_wi_m2_13_genie_one_eval_m2_routes import RUN_A, _ok, g1e, m2  # noqa: F401 - fixtures


def test_a_stored_item_in_the_held_out_slice_is_held_out():
    assert results.question_held_out(SimpleNamespace(holdout=True)) is True


def test_a_stored_item_outside_the_slice_is_not():
    assert results.question_held_out(SimpleNamespace(holdout=False)) is False


def test_a_question_with_no_stored_item_is_not_held_out():
    assert results.question_held_out(None) is False


def test_the_question_route_says_whether_the_question_is_held_out(m2):  # noqa: F811
    body = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")
    assert body["held_out"] is False  # the seeded run is curated: it has no stored item
