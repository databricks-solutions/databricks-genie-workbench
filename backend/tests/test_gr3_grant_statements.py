""" : the statements the app shows are statements.

Request 1: the Domains API row. Unity Catalog domains have no SQL GRANT (https://docs.databricks.com/aws/en/uc-semantics/domains:
MANAGE DISCOVER and MANAGE DOMAIN are granted in Discover), so the row's instruction is the Discover steps as a numbered
list, naming the app's service principal by its application ID, never prose posing as SQL.
Request 3: a Setup SQL row with the app's ID unknown keeps the placeholder with a comment line saying what to replace.
Request 4: a start refused for its asking group says so in words; its statements are in unreadable and run_grants (the
block the app renders), never inline in the detail. Synthetic data only; every SDK call is a fake.
"""

from __future__ import annotations

import re

from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import APP_ID, QS_DIR, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_night1_asking_group_access import ASSETS, START_BODY, _held

DOMAINS = "app_sp.domains_api.read"


def _spec(grant_id: str) -> grants.GrantSpec:
    [spec] = [s for s in grants.GRANTS if s.id == grant_id]
    return spec


def _settings() -> grants.EvalSettings:
    return grants.EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=1,
                               warehouse_id="w")


def test_gr3_the_domains_row_is_the_discover_steps_naming_the_app_by_its_id():
    text = _spec(DOMAINS).grant_sql(_settings(), APP_ID)
    lines = text.split("\n")
    steps = [line for line in lines if re.match(r"^\d+\. ", line)]
    assert [s.split(".")[0] for s in steps] == ["1", "2", "3"]
    assert "Manage Domains" in steps[0] and "Grant Permissions" in steps[1]
    assert APP_ID in steps[2] and "MANAGE DISCOVER" in steps[2]
    assert any("MANAGE DOMAIN" in line and APP_ID in line for line in lines)
    assert "GRANT " not in text  # no SQL statement exists for a domain
    assert "No SQL grant" in lines[0]


def test_gr3_the_domains_row_names_the_app_in_words_when_its_id_is_unknown():
    text = _spec(DOMAINS).grant_sql(_settings(), "")
    assert grants.APP_SP_PLACEHOLDER not in text
    assert "the app's service principal" in text


def test_gr3_a_setup_sql_row_with_no_app_id_says_what_to_replace(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(grants, "app_sp_application_id", lambda ws: "")
    rows = g1e.get("/config?refresh=true").json()["grants"]
    sql_rows = [r for r in rows if r["identity"] == "app_sp" and r["grant_sql"].lstrip("-").lstrip().startswith(
        ("GRANT", "Replace")) and grants.APP_SP_PLACEHOLDER in r["grant_sql"]]
    assert sql_rows, "the rig shows at least one app SQL row"
    for row in sql_rows:
        first, *rest = row["grant_sql"].split("\n")
        assert first == grants.REPLACE_APP_SP_COMMENT, row["id"]
        assert rest and rest[0].startswith("GRANT"), row["id"]


def test_gr3_the_replace_comment_is_the_engines_own_words():
    from genie_one_eval.generate import scope_check

    assert grants.REPLACE_APP_SP_COMMENT == scope_check.REPLACE_APP_SP_COMMENT
    assert grants.APP_SP_PLACEHOLDER == scope_check.APP_SP


def test_gr3_a_setup_sql_row_with_the_app_id_names_it_and_carries_no_comment(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(grants, "app_sp_application_id", lambda ws: APP_ID)
    rows = g1e.get("/config?refresh=true").json()["grants"]
    assert all(grants.APP_SP_PLACEHOLDER not in r["grant_sql"] for r in rows if r["identity"] == "app_sp"
               and r["grant_sql"].startswith("GRANT"))
    assert all(not r["grant_sql"].startswith("--") for r in rows)


def test_gr3_a_refused_start_names_no_sql_in_its_words_and_lists_it_in_unreadable(g1e, monkeypatch):  # noqa: F811
    monkeypatch.setattr(asking, "scope_of", lambda settings, ref: "finance")
    monkeypatch.setattr(scopes, "group_unreadable", lambda settings, scope_id, group, scope_version:
                        scopes.unreadable_assets(ASSETS, group, _held(set(), {"USE_SCHEMA"}, {"SELECT"}, {"SELECT"})))
    response = g1e.post("/runs", json={**START_BODY, "asking_group": "finance-analysts"})
    assert response.status_code == 409, response.text
    body = response.json()
    assert "GRANT" not in body["detail"]
    assert "finance-analysts can't read" in body["detail"]
    assert body["unreadable"][0]["grant_sql"] == ["GRANT USE CATALOG ON CATALOG `main` TO `finance-analysts`;"]
    assert QS_DIR  # the start body's set dir, synthetic
