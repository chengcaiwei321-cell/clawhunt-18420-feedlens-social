"""Milestone M2 Checkpoint: Allowlist cardinality guard, exact histograms & tail sampling."""

from __future__ import annotations

from tests import test_outputs as _verifier


def test_checkpoint_m2_metrics_guard_and_tail_sampling() -> None:
    """Verify M2 cardinality safety, exact bucketed P95/P99, and 100% slow/error tail retention."""
    _verifier.test_m2_cardinality_guard_exact_histograms_and_tail_sampling()
