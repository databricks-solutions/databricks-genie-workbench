"""The clear_history job parameter (package/job_params.yaml 1.3): "true" or
absent clears, "false" opts out, anything else is refused."""

import pytest

from genie_one_eval.jobs.params import JobParamsError, parse_job_params

PARAMS = {
    "run_id": "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b",
    "catalog": "main",
    "schema": "genie_one_eval",
    "question_set_ref": "/Volumes/main/genie_one_eval/question_sets/demo.yaml",
    "repeats": "2",
    "concurrency": "4",
    "warehouse_id": "wh-1",
}


@pytest.mark.parametrize("extra, expected", [({}, True), ({"clear_history": ""}, True),
                                             ({"clear_history": "true"}, True), ({"clear_history": "false"}, False)])
def test_wi_m2_29_params_clear_history_defaults_to_true(extra, expected):
    _, config = parse_job_params({**PARAMS, **extra})
    assert config.clear_history is expected


@pytest.mark.parametrize("value", ["False", "TRUE", "0", "no", " true"])
def test_wi_m2_29_params_clear_history_is_true_or_false_only(value):
    with pytest.raises(JobParamsError, match="clear_history: must be true or false"):
        parse_job_params({**PARAMS, "clear_history": value})
