"""Run reports computed from the engine's rows only (no MLflow, no network)."""

from genie_one_eval.report.scorecard import compute_measures

__all__ = ["compute_measures"]
