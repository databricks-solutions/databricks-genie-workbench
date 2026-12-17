"""The asset-kind to expected-source mapping: the one public home.

It is benchmark.yaml's ``question_set_mapping`` (``expected_sources``): a metric view, table or view becomes a
``table_or_metric_view`` source, and a Genie Agent becomes an ``agent`` source. A dashboard has no question-set kind
until question_set 1.12, so it maps to nothing. Generate writes expected sources through this mapping, and Chat
records a picked asset through it (``expected_source_kind``); there is no second copy.
"""

from __future__ import annotations

# A dict view exposes a read-only mapping proxy without importing `types` in the rules dependency graph.
ASSET_SOURCE_KIND = ({
    "metric_view": "table_or_metric_view",
    "table": "table_or_metric_view",
    "view": "table_or_metric_view",
    "genie_agent": "agent",
}).keys().mapping


def expected_source_kind(asset_kind: str) -> str | None:
    """The expected-source kind a picked asset of ``asset_kind`` becomes, or None when it can't be one."""
    return ASSET_SOURCE_KIND.get(asset_kind)
