"""MLflow's and the Databricks SDK's own diagnostics, withheld at their source (F-054 error-code review r2,
the lead's decision past the cap).

What leaked: a refusal's message, URL and traceback, logged by MLflow before the engine saw the
exception. ``mlflow.exceptions`` warns with an unrecognised server error code and its message on a logger
that doesn't propagate to root, and the logged-model artifact repository logs ``str(exc)`` with the
traceback at DEBUG when its SDK upload fails, even when the fallback then succeeds.

``install()``, called once at engine start (``pipeline`` imports it) and kept for the process:
- ``WithholdDiagnostics``, a ``logging.Filter``, goes on every logger in the ``mlflow`` and ``databricks``
  trees that exists then (``mlflow.exceptions`` and the artifact repository's among them);
- the log-record factory is wrapped so a record from those trees is withheld the same way when it's made,
  which covers a logger in them created later (a module MLflow imports mid-call), and puts the filter on
  that logger too; each phase calls ``install()`` again as it starts, for the loggers created since.
A withheld record keeps its level and logger name; its message becomes a fixed notice, and its args,
exception and stack go. So a handler added at any time, by anyone (``logging.basicConfig()`` inside a
step included), only ever gets the withheld record. Nothing else changes: no stream is replaced, no
warning is suppressed, and other loggers' records, the engine's own and crash tracebacks
(``sys.excepthook``, ``threading.excepthook``) stay as they are.

The HTTP transport under the SDK (F-048 review r1 P1, the lead's fail-closed rule): ``requests`` and
``urllib3`` log each request's method and URL path at DEBUG (``urllib3.connectionpool``: ``GET
/api/2.1/unity-catalog/tables/<asset>``), so their trees are withheld the same way. ``http.client``
has no logger: with ``debuglevel`` on it prints every request line, header and reply to stdout with
the built-in ``print``, its only output path, and only for that debug output. ``install()`` shadows
the module's ``print`` with one that prints a fixed notice, so that path carries no request text
either. The certifying check is ``test_wi_m2_19_owner_reads_leak_nothing_through_any_logger_or_stream``:
every record any logger hands to its handlers, and both streams, through the real SDK.

The model client (F-078 and F-085/F-086 review r1): the OpenAI client logs each request's options, the
prompt's JSON among them, at DEBUG on ``openai._base_client``, and its response headers; ``httpx`` logs the
request line at INFO. Their trees are withheld the same way, proven through the real client over
``httpx.MockTransport`` by ``test_wi_m3g_05_route_leaks_nothing_through_the_real_model_client``.
"""

from __future__ import annotations

import http.client
import logging
import sys
import threading

# The SDK and MLflow, the HTTP transport the SDK sends through (requests, then urllib3), and the model client
# (openai) with its transport (httpx, then httpcore).
TREES = ("mlflow", "databricks", "requests", "urllib3", "openai", "httpx", "httpcore")
WITHHELD = ("an MLflow, Databricks SDK, model client or HTTP transport diagnostic was withheld (it can hold a request's "
            "URL or a refused request's text)")
HTTP_CLIENT_WITHHELD = "http.client debug output withheld (it holds the request's text)"


def http_client_print(*args, **kwargs) -> None:
    """``http.client``'s ``print``: its debug output, replaced by a fixed notice on the same stream
    (``sys.stdout`` read at the call, as ``print`` does, unless a ``file`` is given)."""
    stream = kwargs.get("file") or sys.stdout
    if stream is not None:
        stream.write(HTTP_CLIENT_WITHHELD + "\n")


def in_trees(name) -> bool:
    """A logger name in the trees. Not a name (``logging.makeLogRecord`` makes its record with none, then
    sets it) is never in them."""
    return isinstance(name, str) and any(name == tree or name.startswith(tree + ".") for tree in TREES)


def withhold(record: logging.LogRecord) -> None:
    """The record's message, args, exception and stack replaced; level and logger name kept."""
    record.msg = WITHHELD
    record.args = ()
    record.exc_info = None
    record.exc_text = None
    record.stack_info = None


class WithholdDiagnostics(logging.Filter):
    """On an MLflow or SDK logger: every record it logs is withheld, never dropped."""

    def filter(self, record: logging.LogRecord) -> bool:
        if in_trees(record.name):
            withhold(record)
        return True


FILTER = WithholdDiagnostics()
_LOCK = threading.Lock()
_installed = {"factory": None}


def _tree_loggers() -> list[logging.Logger]:
    names = set(TREES) | {name for name, lg in logging.Logger.manager.loggerDict.items()
                          if isinstance(lg, logging.Logger) and in_trees(name)}
    return [logging.getLogger(name) for name in sorted(names)]


def _filter_on(name: str) -> None:
    """The filter on the existing logger of that name, if it isn't there yet (never creates one)."""
    lg = logging.Logger.manager.loggerDict.get(name)
    if isinstance(lg, logging.Logger) and FILTER not in lg.filters:
        lg.addFilter(FILTER)


def install() -> None:
    """Once per process; later calls only put the filter on tree loggers created since (and put
    ``http.client``'s ``print`` back in place if anything replaced it)."""
    with _LOCK:
        http.client.print = http_client_print
        for lg in _tree_loggers():
            if FILTER not in lg.filters:
                lg.addFilter(FILTER)
        if _installed["factory"] is not None:
            return
        previous = logging.getLogRecordFactory()

        def factory(*args, **kwargs) -> logging.LogRecord:
            record = previous(*args, **kwargs)
            if in_trees(record.name):
                withhold(record)
                _filter_on(record.name)  # a logger created since: its later records are filtered too
            return record

        logging.setLogRecordFactory(factory)
        _installed["factory"] = factory


def installed() -> bool:
    return (_installed["factory"] is not None and logging.getLogRecordFactory() is _installed["factory"]
            and http.client.print is http_client_print)
