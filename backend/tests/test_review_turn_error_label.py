"""A turn that ends failed or uncertain logs one safe label (found on dev, 2026-12-16: nothing was logged).

The label is the client's own closed error code and status, or an exception's class name: never its message,
which can carry upstream text.
"""

from __future__ import annotations

from genie_one_eval.targets.eval_advisor import advisor_error

from backend.services.genie_one_eval_chat.review import turn_error_label


def test_a_client_error_logs_its_closed_code_and_status_only():
    exc = advisor_error("missing_indexed_output", status=502, detail="UPSTREAM_PRIVATE text")
    assert turn_error_label(exc, created=True) == "missing_indexed_output (502, response bound)"
    assert "PRIVATE" not in turn_error_label(exc, created=False)


def test_an_unsafe_code_or_another_exception_logs_no_text():
    assert turn_error_label(advisor_error("Bad code: secret", status=None), created=False) == "unknown_code (none, unbound)"
    assert turn_error_label(RuntimeError("UPSTREAM_PRIVATE"), created=False) == "RuntimeError (unbound)"
