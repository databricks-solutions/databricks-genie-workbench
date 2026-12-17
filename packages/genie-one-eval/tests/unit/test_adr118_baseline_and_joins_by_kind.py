"""ADR-118 (ID-5 item 5): a run's baseline and its joins key on the run's kind (runs.eval_identity), and
for a group run on its asking groups (runs.config_json.asking_groups' group_ids). A group run never compares with an app or
eval_sp run. Everything here is synthetic: rows held in memory, read through StoreReader's own baseline and joins."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from genie_one_eval.store.reader import StoreReader

T0 = datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc)
QS = "/Volumes/main/genie_one_eval/question_sets/finance.yaml"


class _Rows(StoreReader):
    """StoreReader over a list of run rows; ``select`` filters them as the table would."""

    def __init__(self, rows: list[dict]):
        self._rows = rows

    def select(self, table, **where) -> list[dict]:
        return [dict(r) for r in self._rows if all(r.get(k) == v for k, v in where.items())]


def _run(run_id: str, *, kind: str, groups: tuple[str, ...] = (), minutes: int = 0, status: str = "succeeded",
         config: str | None = None) -> dict:
    doc = {"asking_groups": [{"group_name": f"g{g}", "group_id": g, "source": "chosen"} for g in groups]}
    return {"run_id": run_id, "question_set_ref": QS, "eval_identity": kind, "status": status,
            "started_at": T0 + timedelta(minutes=minutes),
            "config_json": config if config is not None else json.dumps(doc)}


def test_a_group_run_s_baseline_is_an_earlier_group_run_that_asked_as_the_same_groups():
    rows = [_run("app-old", kind="app", minutes=0), _run("g-other", kind="group", groups=("2002",), minutes=1),
            _run("g-same", kind="group", groups=("1001",), minutes=2), _run("now", kind="group", groups=("1001",), minutes=5)]
    assert _Rows(rows).baseline_run("now")["run_id"] == "g-same"


def test_a_group_run_never_takes_an_app_or_eval_sp_run_as_its_baseline():
    rows = [_run("app-old", kind="app", minutes=0), _run("sp-old", kind="eval_sp", minutes=1),
            _run("now", kind="group", groups=("1001",), minutes=5)]
    assert _Rows(rows).baseline_run("now") is None


def test_an_app_run_never_takes_a_group_run_as_its_baseline():
    rows = [_run("g-old", kind="group", groups=("1001",), minutes=0), _run("now", kind="app", minutes=5)]
    assert _Rows(rows).baseline_run("now") is None


def test_a_group_run_with_a_partly_different_group_set_is_not_the_same_asker():
    rows = [_run("g-part", kind="group", groups=("1001",), minutes=0),
            _run("now", kind="group", groups=("1001", "2002"), minutes=5)]
    assert _Rows(rows).baseline_run("now") is None


def test_a_group_run_whose_asking_groups_cant_be_read_has_no_baseline():
    rows = [_run("g-old", kind="group", groups=("1001",), minutes=0),
            _run("now", kind="group", minutes=5, config="not json")]
    assert _Rows(rows).baseline_run("now") is None


def test_an_app_run_s_baseline_is_an_earlier_app_run():
    rows = [_run("app-old", kind="app", minutes=0), _run("g-old", kind="group", groups=("1001",), minutes=1),
            _run("now", kind="app", minutes=5)]
    assert _Rows(rows).baseline_run("now")["run_id"] == "app-old"


def test_a_group_run_s_joins_read_the_other_runs_of_its_groups_only():
    rows = [_run("app-old", kind="app", minutes=0), _run("g-other", kind="group", groups=("2002",), minutes=1),
            _run("g-share", kind="group", groups=("1001", "2002"), minutes=2),
            _run("now", kind="group", groups=("1001",), minutes=5)]
    shared = _Rows(rows).runs_sharing_asker(_Rows(rows).get_run("now"))
    assert [r["run_id"] for r in shared] == ["g-share"]


def test_an_app_run_s_joins_read_the_app_runs_only():
    rows = [_run("app-old", kind="app", minutes=0), _run("g-old", kind="group", groups=("1001",), minutes=1),
            _run("now", kind="app", minutes=5)]
    store = _Rows(rows)
    assert [r["run_id"] for r in store.runs_sharing_asker(store.get_run("now"))] == ["app-old"]


def test_a_group_run_with_no_readable_group_shares_with_no_run():
    rows = [_run("g-old", kind="group", groups=("1001",), minutes=0),
            _run("now", kind="group", minutes=5, config="not json")]
    store = _Rows(rows)
    assert store.runs_sharing_asker(store.get_run("now")) == []
