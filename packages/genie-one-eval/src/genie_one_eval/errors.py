"""The engine's named stops, with no dependencies, so any module can raise one.

``PreflightError``: prepare found the run can't work; its message is the reason recorded on the run.

``EvalIdentityError``: the evaluation identity can't be used (uc 1.11); built with
``refused(reason)``, so the message is ``eval_identity <reason>`` and never a value.

``CredentialRejected``: the evaluation identity's token was refused after its client was confirmed,
at any later acquisition or refresh (F-072 review r1 P0). It is a ``BaseException``, like
``SystemExit``, so that no ``except Exception`` on an ask, probe, clear or hand-off read can turn it
into an advisory outcome (``unknown``, an errored repeat, an unread hand-off): it always stops the
phase, and ``run_phase`` records it as ``<phase>: eval_identity token_rejected``. It carries no SDK
text. History clearing attaches its record (``record``) before re-raising, so a repair never clears
twice.
"""

from __future__ import annotations

EVAL_IDENTITY_PREFIX = "eval_identity "
TOKEN_REJECTED = "token_rejected"


class PreflightError(RuntimeError):
    """prepare found the run can't work; the message is the reason recorded on the run."""


class EvalIdentityError(PreflightError):
    """The evaluation identity can't be used; the message is the reason only. Built with ``refused``."""

    @property
    def reason(self) -> str:
        return str(self).removeprefix(EVAL_IDENTITY_PREFIX)


def refused(reason: str) -> EvalIdentityError:
    return EvalIdentityError(EVAL_IDENTITY_PREFIX + reason)


class CredentialRejected(BaseException):
    """The evaluation identity's token was refused mid-run; never caught as an ``Exception``."""

    record: dict | None = None  # the history record, when clearing was under way

    @property
    def reason(self) -> str:
        return TOKEN_REJECTED


def credential_rejected() -> CredentialRejected:
    return CredentialRejected(EVAL_IDENTITY_PREFIX + TOKEN_REJECTED)
