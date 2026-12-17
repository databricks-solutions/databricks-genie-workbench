"""An expected Genie Agent is satisfied by citing one of the tables or metric
views its space reads, as the run's scope version's resolution recorded them.

- a citation of an expected agent's own table satisfies citation_match (pass);
- a citation of an unrelated table does not (fail, expected_source_not_cited);
- with no record of the agent's tables (no scope, or the agent not in the resolution), the match is strict as before,
  and a fail says so in its evidence (agent_tables_unknown; the reason is unchanged).

route_match is not touched by this lane: whether Genie One used the agent itself is its question.

Synthetic data only. No test calls a model or a workspace.
"""

from datetime import datetime, timezone

from genie_one_eval.contracts.observation import Citation, Observation
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.rules.sources import agent_tables_of
from genie_one_eval.scorers.sources import citation_match

RUN = "11111111-2222-4333-8444-555555555555"
AT = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)
HOST = "workspace.example.com"
AGENT = "0123456789abcdef0123456789abcdef"
OTHER_AGENT = "fedcba9876543210fedcba9876543210"
TABLE = "main.ops.flight_operations"
VIEW = "main.ops.mv_on_time"
UNRELATED = "main.finance.orders"


def _cite(kind, ref):
    return Citation(kind=kind, ref=ref, label=ref, url=f"https://{HOST}/x")


def _obs(citations=()):
    return Observation(run_id=RUN, question_id="q1", repeat=1, identity="app", status="completed", asked_at=AT,
                       polls=1, final_answer="On-time rate was 81%.", citations=list(citations), result=[])


def _q(*sources):
    return Question(id="q1", question="What was the on-time rate?",
                    expected_sources=[ExpectedSource(kind=k, ref=r) for k, r in sources])


def _record():
    return {AGENT.casefold(): frozenset({TABLE.casefold(), VIEW.casefold()})}


# --- an expected agent with its own tables ----------------------------------------------------------------------


def test_an_expected_agent_is_satisfied_by_citing_its_own_table():
    score = citation_match(_obs([_cite("table_or_metric_view", TABLE)]), _q(("agent", AGENT)), None,
                           agent_tables=_record())
    assert score.outcome == "pass"
    assert score.evidence["matched"] == {"kind": "agent", "ref": AGENT}


def test_an_expected_agent_is_satisfied_by_citing_one_of_its_metric_views():
    score = citation_match(_obs([_cite("table_or_metric_view", f"`{VIEW.upper()}`")]), _q(("agent", AGENT)), None,
                           agent_tables=_record())
    assert score.outcome == "pass"


def test_an_expected_agent_is_not_satisfied_by_an_unrelated_table():
    score = citation_match(_obs([_cite("table_or_metric_view", UNRELATED)]), _q(("agent", AGENT)), None,
                           agent_tables=_record())
    assert score.outcome == "fail"
    assert score.reason == "expected_source_not_cited"
    assert "agent_tables_unknown" not in score.evidence  # the agent's tables are known: nothing is unknown


def test_an_agent_table_does_not_satisfy_a_different_expected_agent():
    score = citation_match(_obs([_cite("table_or_metric_view", TABLE)]), _q(("agent", OTHER_AGENT)), None,
                           agent_tables=_record())
    assert score.outcome == "fail"
    assert score.reason == "expected_source_not_cited"


def test_the_agent_itself_still_satisfies_it_with_or_without_a_record():
    for tables in (None, {}, _record()):
        score = citation_match(_obs([_cite("agent", AGENT)]), _q(("agent", AGENT)), None, agent_tables=tables)
        assert score.outcome == "pass"


# --- no record of the agent's tables: strict, as today, and the fail says so -------------------------------


def test_with_no_record_the_agent_table_citation_stays_strict_and_says_so():
    score = citation_match(_obs([_cite("table_or_metric_view", TABLE)]), _q(("agent", AGENT)), None,
                           agent_tables={})
    assert score.outcome == "fail"
    assert score.reason == "expected_source_not_cited"
    assert score.evidence["agent_tables_unknown"] == [AGENT]


def test_with_no_scope_at_all_the_match_is_strict_and_no_unknown_is_added():
    score = citation_match(_obs([_cite("table_or_metric_view", TABLE)]), _q(("agent", AGENT)), None,
                           agent_tables=None)
    assert score.outcome == "fail"
    assert score.reason == "expected_source_not_cited"
    assert "agent_tables_unknown" not in score.evidence


def test_a_table_expected_source_is_unchanged_by_the_agent_record():
    with_record = citation_match(_obs([_cite("table_or_metric_view", TABLE)]), _q(("table_or_metric_view", TABLE)),
                                 None, agent_tables=_record())
    without = citation_match(_obs([_cite("table_or_metric_view", TABLE)]), _q(("table_or_metric_view", TABLE)),
                             None, agent_tables=None)
    assert with_record.outcome == without.outcome == "pass"


# --- the record: read from a stored resolution, as the scope resolve wrote it --------------------------------


def _asset(ref, kind, *reasons):
    return {"ref": ref, "kind": kind, "included_because": [{"via": v, "ref": r} for v, r in reasons]}


def test_a_table_reached_through_an_agent_is_that_agents_table():
    assets = [
        _asset(TABLE, "table", ("explicit", AGENT), ("genie_agent", AGENT)),
        _asset(VIEW, "metric_view", ("genie_agent", AGENT)),
        _asset(UNRELATED, "table", ("explicit", UNRELATED)),
        _asset(AGENT, "genie_agent", ("explicit", AGENT)),
    ]
    assert agent_tables_of(assets) == {AGENT.casefold(): frozenset({TABLE.casefold(), VIEW.casefold()})}


def test_a_found_from_table_agent_records_the_table_it_was_found_from():
    # an agent reached from a table (scope 1.33): its row holds the table, and the table holds no genie_agent reason
    assets = [
        _asset(AGENT, "genie_agent", ("found_from_table", TABLE)),
        _asset(TABLE, "table", ("explicit", TABLE)),
    ]
    assert agent_tables_of(assets) == {AGENT.casefold(): frozenset({TABLE.casefold()})}


def test_an_agent_with_no_recorded_tables_has_no_key():
    assets = [_asset(AGENT, "genie_agent", ("domain", "main_domain")), _asset(UNRELATED, "table", ("explicit", UNRELATED))]
    assert agent_tables_of(assets) == {}


def test_a_malformed_row_is_skipped_not_raised():
    assert agent_tables_of([{"ref": None, "kind": "table"}, "junk", {"ref": TABLE, "included_because": None}]) == {}
