"""The run's asking groups, the package contract's shape (contracts/run.py).

The app writes ``runs.config_json.asking_groups`` at start as ``{group_name, group_id, source}``; the engine reads the
same shape back. These tests pin that shape: the fields, the three sources, and the JSON it serialises to.
"""

from __future__ import annotations

import json

import pytest

from genie_one_eval.contracts.run import ASKING_GROUP_SOURCES, AskingGroup, RunConfig

QS = "/Volumes/main/genie_one_eval/question_sets/finance.yaml"


def _config(**kw) -> RunConfig:
    return RunConfig(question_set_ref=QS, catalog="main", warehouse_id="wh-1", **kw)


def test_sources_are_the_three_named_in_adr_118():
    assert ASKING_GROUP_SOURCES == ("chosen", "persona", "default")


@pytest.mark.parametrize("source", ASKING_GROUP_SOURCES)
def test_each_source_is_accepted(source):
    group = AskingGroup(group_name="analysts-synthetic", group_id="1001", source=source)
    assert (group.group_name, group.group_id, group.source) == ("analysts-synthetic", "1001", source)


@pytest.mark.parametrize("source", ["", "app", "eval_sp", "Chosen", None])
def test_any_other_source_is_refused(source):
    with pytest.raises(ValueError, match="source"):
        AskingGroup(group_name="analysts-synthetic", group_id="1001", source=source)


@pytest.mark.parametrize("field", ["group_name", "group_id"])
@pytest.mark.parametrize("value", ["", "   ", None])
def test_a_name_or_id_must_be_text(field, value):
    kw = {"group_name": "analysts-synthetic", "group_id": "1001", "source": "chosen", field: value}
    with pytest.raises(ValueError, match=field):
        AskingGroup(**kw)


def test_a_run_asks_as_no_group_by_default():
    assert _config().asking_groups == ()


def test_a_run_holds_its_asking_groups_as_a_tuple_of_groups():
    groups = (AskingGroup("analysts-synthetic", "1001", "chosen"), AskingGroup("finance-synthetic", "1002", "persona"))
    assert _config(asking_groups=groups).asking_groups == groups


@pytest.mark.parametrize("bad", [[AskingGroup("a", "1", "chosen")], ({"group_name": "a"},), "a"])
def test_asking_groups_must_be_a_tuple_of_asking_groups(bad):
    with pytest.raises(ValueError, match="asking_groups"):
        _config(asking_groups=bad)


def test_config_json_names_each_group_by_the_three_fields():
    groups = (AskingGroup("analysts-synthetic", "1001", "default"),)
    doc = json.loads(_config(asking_groups=groups).to_json())
    assert doc["asking_groups"] == [{"group_name": "analysts-synthetic", "group_id": "1001", "source": "default"}]


def test_config_json_of_a_run_with_no_group_holds_an_empty_list():
    assert json.loads(_config().to_json())["asking_groups"] == []
