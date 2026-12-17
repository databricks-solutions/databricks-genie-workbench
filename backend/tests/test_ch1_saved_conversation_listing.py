"""CH1 bug 4 : a multi-turn chat conversation saved as a new benchmark must be listed, with its turns,
and its benchmark page must not say "isn't listed" for a set the lister holds.

The save writes one conversation record; this reads the benchmark back the way the screens do: the listing
(GET /benchmarks), the version's items (GET /benchmarks/{id}/versions/{n}/items), and the question-set listing the set
page reads. Each step must hold the conversation as one item with its numbered turns."""

from __future__ import annotations

from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_adr113_drafts_conversation import REFS, TURNS, _add_conversation, _held, _turn
from backend.tests.test_g1e_benchmarks import _draft, _save, rig  # noqa: F401 - rig is a fixture


def _saved_conversation(rig, monkeypatch, *, goal: str | None = "Find the growth region") -> str:  # noqa: F811
    _held(monkeypatch, {r: _turn(k) for k, r in enumerate(REFS, 1)})
    draft = _draft(rig, name="Chat questions")
    response = _add_conversation(rig, draft, 1, **({"goal": goal} if goal else {}))
    assert response.status_code == 200, response.text
    saved = _save(rig, draft, 2)
    assert saved.status_code == 200, saved.text
    return saved.json()["benchmark_id"]


def test_ch1_a_saved_conversation_is_listed_as_its_benchmark(rig, monkeypatch):  # noqa: F811
    benchmark_id = _saved_conversation(rig, monkeypatch)

    listed = {b["benchmark_id"]: b for b in rig.get("/benchmarks", headers=MEMBER).json()}

    assert benchmark_id in listed, "the saved conversation is missing from GET /benchmarks"
    assert listed[benchmark_id]["latest_version"] == 1


def test_ch1_a_saved_conversation_reads_back_as_one_item_with_its_turns(rig, monkeypatch):  # noqa: F811
    benchmark_id = _saved_conversation(rig, monkeypatch)

    items = rig.get(f"/benchmarks/{benchmark_id}/versions/1/items", headers=MEMBER)

    assert items.status_code == 200, items.text
    (item,) = items.json()  # one item: the conversation, not one per turn
    assert item["question"] == TURNS[0]
    assert [t["turn"] for t in item["turns"]] == [1, 2, 3]
    assert [t["question"] for t in item["turns"]] == TURNS
    assert item["turns"][1]["expected_answer"] == "Answer 2: 3.9 million dollars."
    assert item["goal"] == "Find the growth region"


def test_ch1_an_unrun_saved_benchmark_names_its_saved_version_for_the_page(rig, monkeypatch):  # noqa: F811
    """The set page's group comes from the question-set listing, which holds only sets a run has used (so an unrun
    saved benchmark has none there). The benchmark row carries latest_version, which the page now says ("Saved as
    version N"), so the page never reads a saved benchmark as unlisted."""
    benchmark_id = _saved_conversation(rig, monkeypatch)
    listed = {b["benchmark_id"]: b for b in rig.get("/benchmarks", headers=MEMBER).json()}
    sets = {s["ref"] for s in rig.get("/question-sets", headers=MEMBER).json()}

    assert listed[benchmark_id]["question_set_ref"] not in sets  # no run has used it yet
    assert listed[benchmark_id]["latest_version"] == 1
