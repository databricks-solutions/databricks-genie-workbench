"""The Databricks SDK's and its HTTP transport's diagnostics, withheld at their source while a
block that reads protected text runs.

The SDK logs each request's path and each response body at DEBUG (``databricks.sdk``);
``urllib3`` and ``requests`` log the request line with its path; HTTPX and httpcore can also
record upstream reason phrases and the identifiers in a Stop URL. ``http.client`` prints every
request and reply when its ``debuglevel`` is on. A persona's name, role group, a scope's
domains and tags, and an upstream refusal's text would all reach a handler that way.

``contained`` withholds those for the block, the pattern of the (now removed) SPK-33 probe and of the
engine's ``genie_one_eval.diagnostics``, but scoped to the block rather than the process:
- the log-record factory is wrapped, so a record from the ``TREES`` loggers is withheld as
  it's made, a logger created mid-block included: its message becomes ``WITHHELD``, its args,
  exception and stack go, its level and logger name stay;
- ``CONTAINMENT``, a filter doing the same, is on every existing logger in the trees;
- ``http.client``'s ``print`` is shadowed by one that prints ``HTTP_CLIENT_WITHHELD``.
No level changes. Blocks nest (by count) and may run in several threads at once; while any is
active, records the trees make in other threads are withheld too, which fails closed.
Outside every block all three are gone, and other loggers' records are never touched. The one
exception: when another factory wrapped this one during a block (the engine's ``install()``), the
wrapped factory stays in that chain, passing records through until a block makes it withhold again;
a block never wraps a chain that already reaches it, since that would be a cycle.
"""

from __future__ import annotations

import builtins
import http.client
import logging
import sys
import threading
from contextlib import contextmanager

TREES = ("databricks", "requests", "urllib3", "httpx", "httpcore")
WITHHELD = "an SDK or HTTP transport diagnostic was withheld (it can hold protected text)"
HTTP_CLIENT_WITHHELD = "http.client debug output withheld (it can hold protected text)"


def _in_trees(name) -> bool:
    return isinstance(name, str) and any(name == t or name.startswith(t + ".") for t in TREES)


def _withhold(record: logging.LogRecord) -> None:
    record.msg = WITHHELD
    record.args = ()
    record.exc_info = None
    record.exc_text = None
    record.stack_info = None


class _Containment(logging.Filter):
    """The SDK's and the transport's diagnostics withheld while at least one block runs."""

    def __init__(self):
        super().__init__()
        self._lock = threading.Lock()
        self.active = 0
        self._previous_factory = logging.getLogRecordFactory()
        self._filtered: list[logging.Logger] = []
        self._had_print = False
        self._previous_print = None
        self._probe = threading.local()

    def filter(self, record: logging.LogRecord) -> bool:
        if self.active and _in_trees(record.name):
            _withhold(record)
        return True

    def _make_record(self, *args, **kwargs) -> logging.LogRecord:
        self._probe.reached = True
        record = self._previous_factory(*args, **kwargs)
        if self.active and _in_trees(record.name):
            _withhold(record)
        return record

    def _factory_reaches_us(self) -> bool:
        """The current factory calls ``_make_record`` somewhere down its chain: another factory
        that wrapped it while a block ran (the engine's ``install()``) and outlived the block.
        Wrapping that one again would make a cycle."""
        self._probe.reached = False
        logging.getLogRecordFactory()(__name__, logging.DEBUG, __file__, 0, "", (), None)
        return self._probe.reached

    def _print(self, *args, **kwargs) -> None:
        """``http.client``'s ``print`` during a block: a fixed notice on the same stream."""
        if not self.active:  # only if another shadow kept this one installed past a block
            (self._previous_print or builtins.print)(*args, **kwargs)
            return
        stream = kwargs.get("file") or sys.stdout
        if stream is not None:
            stream.write(HTTP_CLIENT_WITHHELD + "\n")

    def enter(self) -> None:
        with self._lock:
            self.active += 1
            if self.active > 1:
                return
            if not self._factory_reaches_us():
                self._previous_factory = logging.getLogRecordFactory()
                logging.setLogRecordFactory(self._make_record)
            names = set(TREES) | {n for n in logging.Logger.manager.loggerDict if _in_trees(n)}
            self._filtered = [logging.getLogger(n) for n in sorted(names)]
            for lg in self._filtered:
                lg.addFilter(self)
            self._had_print = "print" in vars(http.client)
            self._previous_print = vars(http.client).get("print")
            http.client.print = self._print

    def exit(self) -> None:
        with self._lock:
            self.active -= 1
            if self.active:
                return
            if logging.getLogRecordFactory() == self._make_record:
                logging.setLogRecordFactory(self._previous_factory)
            for lg in self._filtered:
                lg.removeFilter(self)
            self._filtered = []
            if vars(http.client).get("print") == self._print:
                if self._had_print:
                    http.client.print = self._previous_print
                else:
                    del http.client.print


CONTAINMENT = _Containment()


@contextmanager
def contained():
    """The SDK's and the transport's diagnostics withheld for the block."""
    CONTAINMENT.enter()
    try:
        yield
    finally:
        CONTAINMENT.exit()
