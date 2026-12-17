"""A domain's name as a person reads it, the one rule for every reader of the Domains list.

A ``GET /api/2.0/domains`` entry's ``name`` is its resource path (``domains/<uuid>``), never a display name, and there
is no display-name field. The names Catalog Explorer shows come from ``tag_key``: a top-level domain's tag key is its
name (``Example Airline Commercial``) and a sub-domain's is its path (``Example Airline Commercial/Loyalty``), so its own
name is the last segment. A tag key with no readable segment falls back to the domain's ``subtitle``; the resource path
is never a name.
"""

from __future__ import annotations

PATH_SEPARATOR = "/"
PATH_TEXT_SEPARATOR = " › "
RESOURCE_PATH_PREFIX = "domains/"


def _text(value) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def domain_segments(tag_key) -> list[str]:
    """The tag key's path, each segment trimmed, the empty ones dropped: ``A/B`` is ``["A", "B"]``."""
    if not isinstance(tag_key, str):
        return []
    return [part.strip() for part in tag_key.split(PATH_SEPARATOR) if part.strip()]


def is_resource_path(text) -> bool:
    """A Domains API resource path (``domains/<id>``): never shown as a name."""
    return isinstance(text, str) and text.strip().lower().startswith(RESOURCE_PATH_PREFIX)


def domain_name(tag_key, subtitle=None) -> str | None:
    """The domain's own name: its tag key's last segment, else its subtitle, else None. Never the resource path."""
    segments = domain_segments(tag_key)
    if segments:
        return segments[-1]
    fallback = _text(subtitle)
    return fallback if fallback is not None and not is_resource_path(fallback) else None


def domain_path_text(tag_key, subtitle=None) -> str | None:
    """The domain's full path for context, ``Example Airline Commercial › Loyalty``; its name when it has no path."""
    segments = domain_segments(tag_key)
    return PATH_TEXT_SEPARATOR.join(segments) if segments else domain_name(tag_key, subtitle)


def entry_name(entry: dict) -> str | None:
    """A Domains list entry's display name (``domain_name`` over its tag key and subtitle)."""
    return domain_name(entry.get("tag_key"), entry.get("subtitle")) if isinstance(entry, dict) else None
