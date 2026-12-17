"""One builder for the engine's RunConfig in tests (C1b).

Production has no default asking group: a run asks as the groups the app recorded at start, and a run with none is
refused (pipeline.NO_ASKING_GROUP). So a test that builds a RunConfig gets the same explicit group from here, with
synthetic values, and any test that means something else passes its own ``asking_groups``. The next field change
touches this file only.
"""

from __future__ import annotations

from genie_one_eval.contracts.run import AskingGroup, RunConfig

QS = "/Volumes/main/genie_one_eval/question_sets/finance.yaml"
SYNTHETIC_GROUP = AskingGroup(group_name="analysts-synthetic", group_id="1001", source="chosen")


def run_config(**overrides) -> RunConfig:
    kw = {"question_set_ref": QS, "catalog": "main", "warehouse_id": "wh-synthetic",
          "asking_groups": (SYNTHETIC_GROUP,)}
    kw.update(overrides)
    return RunConfig(**kw)
