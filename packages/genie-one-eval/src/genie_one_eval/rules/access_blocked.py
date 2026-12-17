"""L2 (2b): the one rule for "the answer says the asker was denied access" (contract api 1.198, rules.access_blocked).

Used by scorers.persona.missing_access (a persona's refusal caused by missing access) and by the backend's
access_blocked (a question blocked for its asking group). Narrow on purpose: a denial phrase or a permission code,
never a bare word such as "permission", so an ordinary answer about permission settings is not a block.
"""

from __future__ import annotations

from collections.abc import Iterable

INSUFFICIENT_PERMISSIONS = "INSUFFICIENT_PERMISSIONS"
PERMISSION_DENIED = "PERMISSION_DENIED"

# Genie One's own access-denied wording, lower-cased. Each phrase states a denial, not a topic.
DENIAL_PHRASES = (
    "access was denied",
    "don't have permission",
    "do not have permission",
    "doesn't have permission to read",
    "does not have permission to read",
    "doesn't have permission",
    "does not have permission",
)
DENIAL_CODES = (INSUFFICIENT_PERMISSIONS, PERMISSION_DENIED)


def access_denied_text(text: str | None) -> bool:
    """Whether one error message or answer text states that the asker was denied access."""
    if not text:
        return False
    if any(code in text for code in DENIAL_CODES):
        return True
    lowered = text.lower()
    return any(phrase in lowered for phrase in DENIAL_PHRASES)


def any_access_denied(texts: Iterable[str | None]) -> bool:
    """Whether any of the texts (a repeat's error, answer and progress text) states a denial."""
    return any(access_denied_text(text) for text in texts)
