"""WI-M3-05 at 5.2, after step 2 (uc 1.41): no gate on persona asks.

Step 1 recorded every persona ask as ``persona_unavailable`` with reason ``scoring_pending`` until scores and diagnoses
keyed by persona. They do now, so the switch is gone. A persona's question asks as its role group on the asking-group
path, and the base never asks it (test_lane_b28p_group_ask.py). The reason ``scoring_pending``
stays in the observation contract, for records written during step 1.
"""

from genie_one_eval import ask


def test_wi_m3_05_step2_the_step_1_switch_is_gone():
    # Plant: "a persona asked while scoring is pending" -- re-adding a gate on persona asks fails this test.
    assert not hasattr(ask, "PERSONA_ASKS_ENABLED")
    assert not hasattr(ask, "SCORING_PENDING")
