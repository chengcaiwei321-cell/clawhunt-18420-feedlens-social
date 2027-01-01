"""Milestone M4 Checkpoint: Correlated 3-signal bottleneck RCA, CLI & SystemRandom verification."""

from __future__ import annotations

from pathlib import Path

from tests import test_outputs as _verifier


def test_checkpoint_m4_three_signal_rca_and_e2e(tmp_path: Path) -> None:
    """Verify M4 3-signal RCA accuracy, CLI output, and randomized 3-fault discrimination."""
    _verifier.test_m4_three_signal_bottleneck_rca_and_cli_integration(tmp_path)
    _verifier.test_e2e_systemrandom_three_fault_injection_and_anticheat()
