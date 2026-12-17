"""L2 (2b): the one access-denied rule, reused by the persona outcome's missing_access and the backend's access_blocked.

Narrow on purpose: a denial phrase or a permission code, never a bare word like "permission".
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.rules.access_blocked import access_denied_text
from genie_one_eval.scorers import persona


@pytest.mark.parametrize("text", [
    "Access was denied to main.finance.revenue.",
    "I don't have permission to read carrier_maintenance_cost.",
    "You do not have permission to read this table.",
    "Sorry, the analyst doesn't have permission to read that table.",
    "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have SELECT on Table",
    "PERMISSION_DENIED: the request was refused",
])
def test_l2_2b_denial_wording_is_access_denied(text):
    assert access_denied_text(text) is True


@pytest.mark.parametrize("text", [
    None, "", "Revenue was 4.2M in 2024.", "You do not need permission to view the dashboard.",
    "The permission policy was updated last week.", "Permission settings are on the Setup page.",
])
def test_l2_2b_other_wording_is_not_access_denied(text):
    assert access_denied_text(text) is False


def test_l2_2b_the_persona_missing_access_reads_the_same_rule():
    denied = SimpleNamespace(error=None, final_answer="Access was denied to the table.")
    assert persona.missing_access(denied) is True
    plain = SimpleNamespace(error=None, final_answer="I can't find a matching store.")
    assert persona.missing_access(plain) is False
    coded = SimpleNamespace(error=SimpleNamespace(message="PERMISSION_DENIED"), final_answer=None)
    assert persona.missing_access(coded) is True
