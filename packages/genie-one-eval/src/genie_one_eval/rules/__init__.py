"""The pure rules: importable by the engine, the backend services and the MCP server, and importing only
AD-2's allow-list (`tests/unit/test_rules_imports.py`). The first two make the bug classes impossible by type
: `known` (a count a person reads is `Known(n)` or `Unknown(reason)`) and `certify` (a certifying check is
an allow-list)."""
