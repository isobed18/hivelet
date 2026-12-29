"""Hivelet: local-first multi-provider CLI agent harness.

The harness owns routing, delivery state, session identity/reuse, process lifecycle, provider adapters,
honest quota reporting and the localhost UI. It never rewrites or judges message content, never swaps
models silently, and never overrides native provider auto-compaction.
"""

__version__ = "0.1.0"
