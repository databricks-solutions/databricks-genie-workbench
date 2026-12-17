"""FX-9 (api): the asking group's source is the chooser's own name, chosen or default; the old last_used and
default_role are refused. Synthetic data only."""

import pytest
from pydantic import ValidationError

from backend.models import AskingGroupChoice


@pytest.mark.parametrize("source", ["chosen", "default"])
def test_the_chooser_s_own_sources_are_accepted(source):
    choice = AskingGroupChoice(name="finance-analysts", group_id="1234", source=source)
    assert choice.source == source


@pytest.mark.parametrize("source", ["last_used", "default_role", "persona"])
def test_the_old_and_unnamed_sources_are_refused(source):
    with pytest.raises(ValidationError):
        AskingGroupChoice(name="finance-analysts", group_id="1234", source=source)
