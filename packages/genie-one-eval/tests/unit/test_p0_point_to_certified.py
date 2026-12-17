"""P0 (the lead's dev run 9): an uncertified_source diagnosis builds a point_to_certified recommendation on the
page lever, drafted or templated, and never raises. The action is a built catalogue row and a page-lever action; a group whose
build raises is left out, recorded as grade.recommendation: <ErrorClass> (mlflow_conventions 1.58), and the other groups are
built as before. Synthetic names and values only."""

from __future__ import annotations

from genie_one_eval.contracts import fix_catalogue as cat
from genie_one_eval.contracts.recommendation import LEVERS
from genie_one_eval.recommend import brief, levers, templates

from .test_wi_m2_10_recommend import TBL, build, d, obs, q

CERT = "uncertified_source"


class _Drafter:
    """Counts its calls; a Page with no prose field must never reach it."""

    def __init__(self) -> None:
        self.calls = 0
        self.usage = None

    def complete(self, prompt, brief_, *, run_id):
        self.calls += 1
        return "Definition text."


def test_the_fd15_template_is_a_page_action_and_a_built_catalogue_row():
    t = templates.template(d("q-1", CERT, f"table:{TBL}", owner="curator"))
    assert (t.lever, t.action) == ("page", "point_to_certified")
    assert t.action in LEVERS[t.lever][2]
    assert any(r.status == "built" and (r.lever, r.action) == (t.lever, t.action) for r in cat.rows_for(CERT, "table"))


def test_the_brief_accepts_the_action():
    dx = d("q-1", CERT, f"table:{TBL}", owner="curator")
    art = templates.template(dx)
    art = levers.from_template(art)
    b = brief.build_draft_brief(dx, art, target_kind="table", current_text=None, schema_names=[TBL], key_terms=[])
    assert (b.lever, b.action) == ("page", "point_to_certified")


def test_an_uncertified_source_diagnosis_builds_templated_without_a_drafter_and_does_not_raise():
    recs, refused = build([d("q-1", CERT, f"table:{TBL}", owner="curator")])
    assert refused == [] and len(recs) == 1
    r = recs[0]
    assert (r.lever, r.action, r.category) == ("page", "point_to_certified", CERT)
    assert r.evidence.draft.status == "template" and r.evidence.draft.reason == "not_drafted_lever"


def test_with_a_drafter_the_page_without_prose_is_templated_and_never_sent():
    drafter = _Drafter()
    recs, refused = build([d("q-1", CERT, f"table:{TBL}", owner="curator")], drafter=drafter)
    assert refused == [] and len(recs) == 1
    assert recs[0].action == "point_to_certified"
    assert recs[0].evidence.draft.reason == "not_drafted_lever"
    assert drafter.calls == 0


def test_a_group_that_cannot_be_built_is_recorded_by_class_and_the_grade_goes_on(monkeypatch):
    real_build = levers.build

    def build_or_raise(members, missing_privilege, ctx):
        if members[0].category == CERT:
            raise RuntimeError("a message that must never be recorded")
        return real_build(members, missing_privilege, ctx)

    monkeypatch.setattr(levers, "build", build_or_raise)
    errors: list[str] = []
    recs, _ = build([d("q-1", CERT, f"table:{TBL}", owner="curator"), d("q-2", "stale_context", f"table:{TBL}")],
                    questions=[q("q-1"), q("q-2")], observations=[obs("q-1"), obs("q-2")], errors=errors)
    assert errors == ["grade.recommendation: RuntimeError"]
    assert [r.category for r in recs] == ["stale_context"]
