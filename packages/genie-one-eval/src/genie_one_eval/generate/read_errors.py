"""The error classes a metadata read names when it fails (the class only, never the upstream message).

One list for the readers that run at resolve and plan time: ``semantics_read`` (a semantics read) and ``scope``
(scope 1.23's curated statements, ``read_error:<ErrorClass>``). First match wins; anything else is ``other``. A leaf
module, so both can import it without importing each other.
"""

from __future__ import annotations

from databricks.sdk import errors as sdk_errors

ERROR_CLASSES = ((TimeoutError, "TimeoutError"), (PermissionError, "PermissionError"), (OSError, "OSError"),
                 (KeyError, "KeyError"), (ValueError, "ValueError"), (TypeError, "TypeError"),
                 (RuntimeError, "RuntimeError"))
OTHER = "other"


def error_class(exc: BaseException) -> str:
    """The listed class name of ``exc``, or ``other``."""
    return next((name for cls, name in ERROR_CLASSES if isinstance(exc, cls)), OTHER)


# The Databricks SDK errors a metadata read meets, most specific first. Every one is an OSError
# (DatabricksError subclasses IOError), so error_class alone never says which.
SDK_ERROR_CLASSES = ((sdk_errors.PermissionDenied, "PermissionDenied"), (sdk_errors.Unauthenticated, "Unauthenticated"),
                     (sdk_errors.ResourceDoesNotExist, "ResourceDoesNotExist"), (sdk_errors.NotFound, "NotFound"),
                     (sdk_errors.InvalidParameterValue, "InvalidParameterValue"), (sdk_errors.BadRequest, "BadRequest"),
                     (sdk_errors.TooManyRequests, "TooManyRequests"), (sdk_errors.DeadlineExceeded, "DeadlineExceeded"),
                     (sdk_errors.TemporarilyUnavailable, "TemporarilyUnavailable"),
                     (sdk_errors.InternalError, "InternalError"), (sdk_errors.DatabricksError, "DatabricksError"))


def read_reason(exc: BaseException) -> str:
    """For a log line only: a Databricks SDK error by its SDK class (PermissionDenied, NotFound, ...), from the
    closed list above; any other error's ``error_class``. Never the message."""
    return next((name for cls, name in SDK_ERROR_CLASSES if isinstance(exc, cls)), None) or error_class(exc)
