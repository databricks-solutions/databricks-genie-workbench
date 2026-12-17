"""AC-WI-UX2-06.4 parity: the backend shows a recorded query result only where the grader reads one.

The backend never imports the engine, so `_shown_complete` in
`backend/services/genie_one_eval_results.py` mirrors `scorers/exact.py`'s `shown_complete` over
package/observation.yaml's QueryResult. Here both read the same raw items: wherever the backend
shows a result, the engine validates it and reads it as present. The backend is stricter on four
shapes the engine's model admits (an empty item ID, an unnamed column, a row count that is a
boolean or text), so it never shows one the grader couldn't name. Fictional rows only.
"""

from __future__ import annotations

import pytest
from genie_one_eval.contracts.observation import QueryResult
from genie_one_eval.contracts.rows import SAMPLE_ROWS
from genie_one_eval.scorers.exact import shown_complete
from pydantic import ValidationError

from backend.models import RESULT_SAMPLE_ROWS
from backend.services.genie_one_eval_results import _shown_complete


def _item(**over):
    item = {"item_id": "i1", "columns": [{"name": "region", "type_text": "string"}, {"name": "net"}],
            "row_count": 2, "rows_sample": [["North", "1"], ["South", "2"]], "rows_hash": "h"}
    item.update(over)
    return item


def _engine(item) -> bool:
    try:
        return shown_complete(QueryResult.model_validate(item))
    except ValidationError:
        return False


LONG = [[f"r{i}", str(i)] for i in range(SAMPLE_ROWS)]
CASES = [
    _item(),
    _item(row_count=0, rows_sample=[]),
    _item(row_count=SAMPLE_ROWS + 300, rows_sample=LONG),  # the first SAMPLE_ROWS of more
    _item(row_count=9),  # a sample that isn't all of its rows
    _item(row_count=SAMPLE_ROWS + 1, rows_sample=LONG[:-1]),
    _item(rows_sample=[["North"], ["South", "2"]]),  # a row narrower than its columns
    _item(rows_sample=[["North", "1"], "South"]),
    _item(columns=[]),
    _item(columns=[], row_count=1, rows_sample=[[]]),
    _item(columns="region"),
    _item(columns=[{"type_text": "string"}, {"name": "net"}]),
    _item(row_count=-1),
    _item(rows_hash=None),
    _item(item_id=None),
    {key: value for key, value in _item().items() if key != "rows_hash"},
    "not a dict",
]
STRICTER = [_item(item_id=""), _item(columns=[{"name": ""}, {"name": "net"}]), _item(row_count=True, rows_sample=[["a", "b"]]),
            _item(row_count="2")]


def test_wi_ux2_06_the_backends_sample_size_is_the_asks():
    assert RESULT_SAMPLE_ROWS == SAMPLE_ROWS


@pytest.mark.parametrize("item", CASES)
def test_wi_ux2_06_the_backend_reads_a_result_present_as_the_grader_does(item):
    assert _shown_complete(item) == _engine(item)


@pytest.mark.parametrize("item", STRICTER)
def test_wi_ux2_06_the_backend_never_shows_a_result_the_grader_couldnt_name(item):
    assert (_shown_complete(item), _engine(item)) == (False, True)
