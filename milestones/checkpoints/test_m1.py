"""Milestone M1 Checkpoint: W3C traceparent async propagation & span DAG integrity."""

from __future__ import annotations

from tests import test_outputs as _verifier


def test_checkpoint_m1_zero_regression_and_trace_dag() -> None:
    """Verify M1 preserves functional publish/render while fixing W3C async tracing."""
    _verifier.test_baseline_social_publish_and_feed_render_regression()
    _verifier.test_m1_w3c_traceparent_async_propagation_and_dag_integrity()
