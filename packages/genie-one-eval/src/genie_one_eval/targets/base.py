"""The EvalTarget protocol: something that answers one question as one Observation."""

from __future__ import annotations

from typing import Callable, Protocol

from genie_one_eval.contracts.observation import Observation, ObservationError, QueryResult

# Called with the raw final poll payload; returns the path it was stored at (Observation.raw_ref).
RawSink = Callable[[dict], "str | None"]


class EvalTarget(Protocol):
    def ask(
        self,
        question: str,
        *,
        identity: str,
        run_id: str,
        question_id: str,
        repeat: int,
        conversation_id: str | None = None,
        order_sensitive: bool = False,
        raw_sink: RawSink | None = None,
        spec: list[dict] | None = None,  # the reference's normalization, for the hash of all rows
    ) -> Observation: ...

    def probe(self, *, run_id: str = "-") -> dict:
        """The read-only access probe prepare records: ``{status: ok | missing | unknown,
        http_status, tools}``; it never asks."""
        ...

    def history_api(self):
        """The Genie One API client (``targets.genie_one_api.GenieOneApi``) for the identity this
        target asks as, with the same credentials, for history clearing; None when
        it has none, which fails clearing closed (``forbidden``)."""
        ...

    def fetch_result(
        self,
        *,
        conversation_id: str,
        response_id: str,
        item_id: str,
        identity: str,
        run_id: str,
        question_id: str,
        repeat: int,
        order_sensitive: bool = False,
        spec: list[dict] | None = None,
    ) -> QueryResult | ObservationError | None:
        """One query item's result fetched again and hashed with ``spec``; the error that fails
        the repeat if the fetch fails; None if the statement has no rows to give."""
        ...
