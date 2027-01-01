"""Baseline SLO evaluator lacking multi-window burn-rate alerting (M3 target).

Baseline defects:
  - Uses a single raw instantaneous error threshold instead of multi-window
    (fast + slow) error-budget burn-rate equations.
  - Missing debounce and deduplication/cooldown, causing both missed real alerts
    and noisy false positives on transient spikes.
"""

from __future__ import annotations

from typing import Optional

from app.models import (
    BurnRateRule,
    DeliveryOutcome,
    SloAlert,
    SloEvaluationPoint,
    SloEvaluationReport,
    TraceDAG,
)

DEFAULT_BURN_RULES: tuple[BurnRateRule, ...] = (
    BurnRateRule(
        name="critical_2m_10m",
        severity="critical",
        fast_window_sec=120,
        slow_window_sec=600,
        burn_threshold=14.4,
        min_samples_fast=15,
        min_samples_slow=60,
        debounce_consecutive=2,
        resolve_consecutive=2,
        dedup_cooldown_sec=180,
    ),
    BurnRateRule(
        name="warning_5m_20m",
        severity="warning",
        fast_window_sec=300,
        slow_window_sec=1200,
        burn_threshold=6.0,
        min_samples_fast=30,
        min_samples_slow=120,
        debounce_consecutive=2,
        resolve_consecutive=2,
        dedup_cooldown_sec=300,
    ),
)


class FeedSloEngine:
    """Baseline stub SLO engine without multi-window burn-rate math or debounce."""

    def __init__(
        self,
        slo_target: float = 0.99,
        latency_slo_ms: float = 500.0,
        rules: Optional[tuple[BurnRateRule, ...]] = None,
        eval_step_sec: int = 30,
    ) -> None:
        self.slo_target = slo_target
        self.latency_slo_ms = latency_slo_ms
        self.rules = tuple(rules) if rules is not None else DEFAULT_BURN_RULES
        self.eval_step_sec = eval_step_sec

    @staticmethod
    def extract_deliveries_from_traces(traces: list[TraceDAG]) -> list[DeliveryOutcome]:
        out: list[DeliveryOutcome] = []
        for tr in traces:
            if tr.is_rejected or not tr.is_complete:
                continue
            out.append(
                DeliveryOutcome(
                    ts_sec=tr.created_at_sec,
                    post_id=tr.post_id,
                    trace_id=tr.trace_id,
                    service="feed-delivery",
                    author_tier=tr.author_tier,
                    moderation_mode=tr.moderation_mode,
                    region=tr.region,
                    delivery_latency_ms=tr.end_to_end_ms,
                    is_error=tr.has_error,
                )
            )
        return out

    def evaluate(
        self,
        deliveries: list[DeliveryOutcome],
        eval_timestamps: Optional[list[int]] = None,
    ) -> SloEvaluationReport:
        """Baseline naive evaluator: fires noisy un-debounced alerts on single bad events."""
        total = len(deliveries)
        bad = sum(1 for d in deliveries if d.is_error or d.delivery_latency_ms > self.latency_slo_ms)
        err_ratio = (bad / total) if total > 0 else 0.0
        budget = max(1e-9, 1.0 - self.slo_target)

        alerts: list[SloAlert] = []
        points: list[SloEvaluationPoint] = []
        for idx, d in enumerate(deliveries):
            if d.is_error or d.delivery_latency_ms > self.latency_slo_ms:
                alerts.append(
                    SloAlert(
                        alert_id=f"naive-{idx}",
                        service=d.service,
                        rule_name="naive_single_event",
                        severity="warning",
                        fired_at_sec=d.ts_sec,
                        resolved_at_sec=None,
                        fast_burn_rate=0.0,
                        slow_burn_rate=0.0,
                        fast_error_ratio=0.0,
                        slow_error_ratio=0.0,
                        fast_samples=1,
                        slow_samples=1,
                        suppressed_duplicates=0,
                    )
                )
        return SloEvaluationReport(
            slo_target=self.slo_target,
            latency_slo_ms=self.latency_slo_ms,
            total_deliveries=total,
            bad_deliveries=bad,
            overall_error_ratio=err_ratio,
            error_budget_consumed_ratio=err_ratio / budget,
            alerts=alerts,
            eval_points=points,
        )

    def evaluate_from_traces(
        self,
        traces: list[TraceDAG],
        eval_timestamps: Optional[list[int]] = None,
    ) -> SloEvaluationReport:
        return self.evaluate(self.extract_deliveries_from_traces(traces), eval_timestamps=eval_timestamps)
