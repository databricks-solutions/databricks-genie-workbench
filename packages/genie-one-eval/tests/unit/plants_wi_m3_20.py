"""Planted faults in the question-set loader, the persona entry
and the Observation, run by path (see plantkit). Each breaks one row of lanes/contracts/requirements.md
R-02 or one AC, and the named test must fail on its own assertion."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

QS = "src/genie_one_eval/contracts/question_set.py"
PERSONA = "src/genie_one_eval/contracts/persona.py"
BENCH = "src/genie_one_eval/contracts/benchmark.py"
OBS = "src/genie_one_eval/contracts/observation.py"
T = "tests/unit/test_wi_m3_20_question_set.py::"
TO = "tests/unit/test_wi_m3_20_observation.py::"

PLANTS = [
    Plant("an expect outside the list accepted", PERSONA, 'PERSONA_EXPECTS = ("answer", "partial", "refusal")',
          'PERSONA_EXPECTS = ("answer", "partial", "refusal", "clarify")',
          T + "test_wi_m3_20_persona_expect_outside_the_list_fails_naming_expect"),
    Plant("an absent expect read as answer", PERSONA, "    expect: PersonaExpect\n",
          '    expect: PersonaExpect = "answer"\n', T + "test_wi_m3_20_persona_entry_without_expect_is_required_never_answer"),
    Plant("user_timezone unchecked", QS, "    user_timezone: IanaZone | None = None", "    user_timezone: str | None = None",
          T + "test_wi_m3_20_user_timezone_not_an_iana_name_fails_naming_the_field"),
    Plant("any zone the runtime can open accepted", BENCH, "    return isinstance(name, str) and name in _zones()",
          "    return isinstance(name, str) and bool(name.strip())",
          T + "test_wi_m3_20_user_timezone_not_an_iana_name_fails_naming_the_field"),
    Plant("an error carries the value", BENCH, '    return err["msg"].lower()\n\n\ndef first_error',
          '    return f"{err[\'msg\'].lower()} ({err.get(\'input\')!r})"\n\n\ndef first_error',
          T + "test_wi_m3_20_loader_errors_name_the_field_and_carry_no_value"),
    Plant("an extra per-question key", QS, "    holdout: bool | None = None\n",
          "    holdout: bool | None = None\n    notes: str | None = None\n",
          T + "test_wi_m3_20_question_keys_are_the_contract_question_keys"),
    Plant("an M3 field with a default value", QS, "    domains: list[str] | None = None",
          "    domains: list[str] | None = Field(default_factory=list)",
          T + "test_wi_m3_20_schema1_set_without_m3_fields_loads_with_each_null"),
    Plant("an M3-G field with a default value", QS, "    holdout: bool | None = None", "    holdout: bool | None = False",
          T + "test_wi_m3_20_m3g_item_fields_absent_read_as_absent"),
    Plant("golden_route not benchmark's shape", QS, "    golden_route: GoldenRoute | None = None",
          "    golden_route: dict | None = None", T + "test_wi_m3_20_m3g_item_fields_validate_as_benchmark_shapes"),
    Plant("persona open", PERSONA, 'model_config = ConfigDict(extra="forbid", frozen=True)',
          'model_config = ConfigDict(extra="ignore", frozen=True)',
          T + "test_wi_m3_20_question_keys_are_the_contract_question_keys"),
    Plant("observation persona defaulted", OBS, "    persona: str | None = None  # the persona_id",
          '    persona: str | None = "base"  # the persona_id',
          TO + "test_wi_m3_20_m1_and_m2_observations_parse_with_persona_and_run_as_null"),
    Plant("observation run_as dropped", OBS,
          "    run_as: str | None = None  # the authorization identity the audit join reads; identity stays the evaluator\n",
          "", TO + "test_wi_m3_20_observation_m3_fields_parse_and_round_trip"),
    Plant("path kind tool_call dropped", OBS, '"sql_table", "tool_call", "answer"', '"sql_table", "answer"',
          TO + "test_wi_m3_20_path_kinds_are_the_contract_path_kinds"),
    # batch 3 review P2-5
    Plant("personas_ref takes any text", QS, "    personas_ref: Annotated[str, Field(pattern=SCOPE_PATTERN)] | None = None",
          "    personas_ref: str | None = None", T + "test_wi_m3_20_personas_ref_is_a_scope_and_a_persona_key_a_persona_id"),
    Plant("a persona key takes any text", QS,
          "    personas: dict[Annotated[str, Field(pattern=PERSONA_ID_PATTERN)], QuestionPersonaExpectation] | None = None",
          "    personas: dict[str, QuestionPersonaExpectation] | None = None",
          T + "test_wi_m3_20_personas_ref_is_a_scope_and_a_persona_key_a_persona_id"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
