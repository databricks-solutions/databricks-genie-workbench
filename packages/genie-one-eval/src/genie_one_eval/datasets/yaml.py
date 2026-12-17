"""Question sets from YAML files in the ``question_sets`` volume."""

from __future__ import annotations

from genie_one_eval.contracts.question_set import LoadedQuestionSet, load_question_set


def load_from_volume(files, path: str) -> LoadedQuestionSet:
    """Read and validate ``path`` through a files reader (``read_bytes(path) -> bytes``)."""
    return load_question_set(files.read_bytes(path))
