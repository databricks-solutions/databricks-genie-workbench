"""F-049 E-54's scope (the human's ruling F): the pilot read excuses only one statement whose target is in
the engine's own schema. The pattern is tests/e2e/g1e/pilot/engine_target.py's, read offline with Python's re, which
reads its constructs as Databricks SQL's Java RLIKE does. The names are fictional."""

import importlib.util
import re
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parents[2] / "e2e" / "g1e" / "pilot" / "engine_target.py"
_spec = importlib.util.spec_from_file_location("engine_target", _PATH)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

PATTERN = _mod.engine_target("demo-cat", "genie_one_eval")


@pytest.mark.parametrize("text, excused", [
    ("ALTER TABLE `demo-cat`.`genie_one_eval`.`runs` ADD COLUMNS (`x` STRING)", True),
    ("alter table demo-cat.genie_one_eval.observations add columns (y INT);", True),
    ("COMMENT ON TABLE `demo-cat`.`genie_one_eval`.`runs` IS 'the runs'", True),
    ("ALTER TABLE `demo-cat`.`genie_one_eval`.`runs`\n  ADD COLUMNS (z INT)\n", True),
    # a customer asset, or anything that could touch one, is never excused
    ("ALTER TABLE `demo-cat`.`sales`.`orders` SET TAGS ('a' = 'b')", False),
    ("COMMENT ON TABLE `demo-cat`.`genie_one_eval_x`.`t` IS 'x'", False),
    ("ALTER TABLE `other-cat`.`genie_one_eval`.`runs` ADD COLUMNS (x INT)", False),
    ("ALTER TABLE `demo-cat`.`genie_one_eval`.`t` ADD COLUMNS (x INT); COMMENT ON TABLE cust.s.t IS 'x'", False),
    ("ALTER TABLE `demo-cat`.`genie_one_eval`.`t` RENAME TO cust.s.t", False),
    ("ALTER TABLE `demo-cat`.`genie_one_eval`.`t` RENAME /*x*/ TO cust.s.t", False),
    ("ALTER TABLE `demo-cat`.`genie_one_eval`.`t` RENAME -- x\n TO cust.s.t", False),
    ("ALTER TABLE `demo-cat`.`genie_one_eval`.`t`\nrename\nto cust.s.t", False),
    ("SELECT 1; ALTER TABLE `demo-cat`.`genie_one_eval`.`runs` ADD COLUMNS (x INT)", False),
    ("-- prepare\nALTER TABLE `demo-cat`.`genie_one_eval`.`runs` ADD COLUMNS (x INT)", False),
    ("ALTER TABLE `demo-cat`.`genie_one_eval` ADD COLUMNS (x INT)", False),  # a two-part name: not ours
])
def test_wi_m2_20_e54_excuses_only_one_statement_on_the_engines_schema(text, excused):
    assert (re.search(PATTERN, text) is not None) is excused
