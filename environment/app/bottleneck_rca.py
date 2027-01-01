"""Baseline bottleneck root-cause localizer (M4 target).

Baseline defect: blames the downstream stage (`feed.render`) unconditionally
without correlating trace self-time DAGs, sanitized stage metrics, SLO burn
alerts, or structured event logs.
"""

from __future__ import annotations

from app.metrics_guard import MetricsGuard
from app.models import (
    FAULT_CLASSES,
    EventLogRecord,
    FaultEvidence,
    RcaReport,
    SloAlert,
    TraceDAG,
)


class BottleneckLocalizer:
    """Baseline single-signal naive RCA blaming downstream symptoms."""

    def diagnose(
        self,
        scenario_name: str,
        traces: list[TraceDAG],
        metrics_guard: MetricsGuard,
        logs: list[EventLogRecord],
        slo_alerts: list[SloAlert],
    ) -> RcaReport:
        evidences = {
            fc: FaultEvidence(
                fault_class=fc,
                trace_score=0.0,
                metric_score=0.0,
                log_score=0.0,
                combined_score=0.0,
                supporting_signals=[],
            )
            for fc in FAULT_CLASSES
            if fc != "healthy"
        }
        return RcaReport(
            scenario_name=scenario_name,
            root_cause="unknown_downstream_symptom",
            confidence=0.1,
            blamed_stage="feed.render",
            slo_alert_count=len(slo_alerts),
            evidences=evidences,
            top_stage_self_time_p99_ms={"feed.render": metrics_guard.get_stage_percentiles("feed.render")["p99_ms"]},
            downstream_symptom_stages=[],
            summary="Baseline naive localizer blamed downstream feed.render without 3-signal correlation.",
        )
