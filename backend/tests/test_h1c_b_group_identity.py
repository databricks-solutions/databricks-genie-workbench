"""(ID-5 item 4): a run's kind and identity key. A group run is compared only with another group run asked
as the same group; app, eval_sp and person (Chat) runs are never compared with a group run, and a person run has no
identity key at all, so it's never compared."""

from __future__ import annotations

from typing import get_args

from backend import models
from backend.services import genie_one_eval_results as results


def test_a_group_run_keys_on_its_kind_and_the_group_id_case_insensitively():
    row = {"eval_identity": "group", "eval_principal": "  1234  "}
    assert results.identity_key(row) == ("group", "1234")
    assert results.identity_key({"eval_identity": "group", "eval_principal": "1234"}) == ("group", "1234")


def test_a_group_run_without_its_group_id_has_no_key_so_it_is_never_compared():
    assert results.identity_key({"eval_identity": "group", "eval_principal": None}) is None
    assert results.identity_key({"eval_identity": "group", "eval_principal": "  "}) is None


def test_an_app_run_keys_as_app_and_never_as_a_group():
    assert results.identity_key({"eval_identity": "app"}) == ("app",)
    assert results.identity_key({"eval_identity": "app"}) != results.identity_key(
        {"eval_identity": "group", "eval_principal": "1234"})


def test_a_chat_person_run_has_no_identity_key():
    # A Chat run is kind person; its principal rides in config_json, never in the key.
    assert results.identity_key({"eval_identity": "person", "eval_principal": "99"}) is None


def test_the_known_kinds_include_group_and_person_so_a_mismatch_names_the_other_identity():
    assert {"app", "eval_sp", "group", "person"} == set(results._IDENTITY_KINDS)


def test_the_run_summary_kind_enum_carries_group_and_person():
    annotation = models.RunSummary.model_fields["eval_identity"].annotation
    assert set(get_args(annotation)) == {"app", "eval_sp", "group", "person"}
