"""M3: Multi-window feed-delivery SLO error-budget burn-rate alerting engine.

Evaluates half-open sliding windows `(t - W, t]` over sorted delivery streams
using exact binary-search prefix sums (matching brute-force ground truth within
< 1e-12 << 1e-6), gating every alert on BOTH fast and slow windows, minimum sample
floors, consecutive-tick debounce, deduplication cooldown, and clean resolution.
"""

from __future__ import annotations

from bisect import bisect_right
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
    """Multi-window, multi-burn-rate SLO alerting engine with debounce and deduplication."""

    def __init__(
        self,
        slo_target: float = 0.99,
        latency_slo_ms: float = 500.0,
        rules: Optional[tuple[BurnRateRule, ...]] = None,
        eval_step_sec: int = 30,
    ) -> None:
        if not (0.0 < slo_target < 1.0):
            raise ValueError(f"slo_target must be strictly in (0, 1), got {slo_target!r}")
        if latency_slo_ms <= 0.0:
            raise ValueError(f"latency_slo_ms must be > 0, got {latency_slo_ms!r}")
        if eval_step_sec < 1:
            raise ValueError(f"eval_step_sec must be >= 1, got {eval_step_sec!r}")
        self.slo_target = slo_target
        self.latency_slo_ms = latency_slo_ms
        self.rules = tuple(rules) if rules is not None else DEFAULT_BURN_RULES
        self.eval_step_sec = eval_step_sec

    @staticmethod
    def extract_deliveries_from_traces(traces: list[TraceDAG]) -> list[DeliveryOutcome]:
        """Extract feed-delivery outcomes directly from complete non-rejected M1 traces."""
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
        return sorted(out, key=lambda d: (d.ts_sec, d.post_id))

    def _is_bad(self, outcome: DeliveryOutcome) -> bool:
        return bool(outcome.is_error or (outcome.delivery_latency_ms > self.latency_slo_ms))

    @staticmethod
    def _window_stats(
        ts_list: list[int],
        bad_prefix: list[int],
        eval_ts: int,
        window_sec: int,
        error_budget: float,
    ) -> tuple[int, int, float, float]:
        """Exact stats over half-open window (eval_ts - window_sec, eval_ts]."""
        hi = bisect_right(ts_list, eval_ts)
        lo = bisect_right(ts_list, eval_ts - window_sec)
        total = hi - lo
        bad = bad_prefix[hi] - bad_prefix[lo]
        if total == 0:
            return 0, 0, 0.0, 0.0
        err_ratio = bad / total
        burn_rate = err_ratio / error_budget
        return total, bad, err_ratio, burn_rate

    def evaluate(
        self,
        deliveries: list[DeliveryOutcome],
        eval_timestamps: Optional[list[int]] = None,
    ) -> SloEvaluationReport:
        """Evaluate delivery stream against all configured multi-window burn-rate rules."""
        error_budget = 1.0 - self.slo_target
        total_all = len(deliveries)
        bad_all = sum(1 for d in deliveries if self._is_bad(d))
        overall_err = (bad_all / total_all) if total_all > 0 else 0.0

        if not deliveries:
            return SloEvaluationReport(
                slo_target=self.slo_target,
                latency_slo_ms=self.latency_slo_ms,
                total_deliveries=0,
                bad_deliveries=0,
                overall_error_ratio=0.0,
                error_budget_consumed_ratio=0.0,
                alerts=[],
                eval_points=[],
            )

        by_service: dict[str, list[DeliveryOutcome]] = {}
        for d in deliveries:
            by_service.setdefault(d.service, []).append(d)

        all_alerts: list[SloAlert] = []
        all_points: list[SloEvaluationPoint] = []

        for service in sorted(by_service.keys()):
            svc_events = sorted(by_service[service], key=lambda d: (d.ts_sec, d.post_id))
            ts_list = [d.ts_sec for d in svc_events]
            bad_prefix: list[int] = [0]
            running_bad = 0
            for d in svc_events:
                if self._is_bad(d):
                    running_bad += 1
                bad_prefix.append(running_bad)

            if eval_timestamps is not None:
                ticks = sorted(eval_timestamps)
            else:
                min_ts = ts_list[0]
                max_ts = ts_list[-1]
                ticks = list(range(min_ts, max_ts + 1, self.eval_step_sec))
                if not ticks or ticks[-1] != max_ts:
                    ticks.append(max_ts)

            for rule in self.rules:
                consecutive_breaches = 0
                consecutive_clean = 0
                active_alert: Optional[SloAlert] = None
                last_alert: Optional[SloAlert] = None
                last_fired_at: Optional[int] = None

                for tick in ticks:
                    f_tot, _, f_err, f_burn = self._window_stats(
                        ts_list, bad_prefix, tick, rule.fast_window_sec, error_budget
                    )
                    s_tot, _, s_err, s_burn = self._window_stats(
                        ts_list, bad_prefix, tick, rule.slow_window_sec, error_budget
                    )

                    raw_triggered = (
                        f_tot >= rule.min_samples_fast
                        and s_tot >= rule.min_samples_slow
                        and f_burn >= rule.burn_threshold
                        and s_burn >= rule.burn_threshold
                    )

                    if raw_triggered:
                        consecutive_breaches += 1
                        consecutive_clean = 0
                        if active_alert is not None:
                            active_alert.suppressed_duplicates += 1
                        elif consecutive_breaches >= rule.debounce_consecutive:
                            if last_fired_at is not None and (tick - last_fired_at) < rule.dedup_cooldown_sec:
                                if last_alert is not None:
                                    last_alert.suppressed_duplicates += 1
                            else:
                                alert = SloAlert(
                                    alert_id=f"{service}:{rule.name}:{tick}",
                                    service=service,
                                    rule_name=rule.name,
                                    severity=rule.severity,
                                    fired_at_sec=tick,
                                    resolved_at_sec=None,
                                    fast_burn_rate=f_burn,
                                    slow_burn_rate=s_burn,
                                    fast_error_ratio=f_err,
                                    slow_error_ratio=s_err,
                                    fast_samples=f_tot,
                                    slow_samples=s_tot,
                                    suppressed_duplicates=0,
                                )
                                all_alerts.append(alert)
                                active_alert = alert
                                last_alert = alert
                                last_fired_at = tick
                    else:
                        consecutive_breaches = 0
                        if active_alert is not None:
                            consecutive_clean += 1
                            if consecutive_clean >= rule.resolve_consecutive:
                                active_alert.resolved_at_sec = tick
                                active_alert = None
                                consecutive_clean = 0

                    all_points.append(
                        SloEvaluationPoint(
                            ts_sec=tick,
                            service=service,
                            rule_name=rule.name,
                            fast_burn_rate=f_burn,
                            slow_burn_rate=s_burn,
                            fast_samples=f_tot,
                            slow_samples=s_tot,
                            raw_triggered=raw_triggered,
                            alert_active=(active_alert is not None),
                        )
                    )

        return SloEvaluationReport(
            slo_target=self.slo_target,
            latency_slo_ms=self.latency_slo_ms,
            total_deliveries=total_all,
            bad_deliveries=bad_all,
            overall_error_ratio=overall_err,
            error_budget_consumed_ratio=overall_err / error_budget,
            alerts=all_alerts,
            eval_points=all_points,
        )

    def evaluate_from_traces(
        self,
        traces: list[TraceDAG],
        eval_timestamps: Optional[list[int]] = None,
    ) -> SloEvaluationReport:
        """Evaluate feed-delivery SLOs directly from M1 complete trace DAGs."""
        deliveries = self.extract_deliveries_from_traces(traces)
        return self.evaluate(deliveries, eval_timestamps=eval_timestamps)
