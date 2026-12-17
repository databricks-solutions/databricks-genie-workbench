"""The route kinds generate builds (benchmark 1.50's ``not_built``). One list, read by the generate job (which routes
these), the scope check (its not-built figure, which must agree with generate) and the tests. A leaf module: no imports,
so the scope check can read it without the route module (scope_check.py's own rule)."""

# scope 1.48: out_of_scope and ambiguous are built too (benchmark 1.61 §5b)
BUILT_KINDS = ("metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up", "out_of_scope", "ambiguous")
NOT_BUILT = "not_built"  # a planned cell whose kind isn't in BUILT_KINDS: counted once, never routed, never a route error
