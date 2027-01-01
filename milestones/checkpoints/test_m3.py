"""Milestone M3 Checkpoint: Multi-window feed-delivery SLO burn-rate alerting."""

from __future__ import annotations

from tests import test_outputs as _verifier


def test_checkpoint_m3_feed_slo_burn_rate_engine() -> None:
    """Verify M3 multi-window burn-rate parity (< 1e-6), debounce, dedup & zero false positives."""
    _verifier.test_m3_multi_window_slo_burn_rate_exact_parity_and_zero_false_positives()
