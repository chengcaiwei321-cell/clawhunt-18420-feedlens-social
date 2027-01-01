"""M4: Correlated 3-signal (Trace + Stage Metrics + Event Logs) bottleneck localizer.

Accurately distinguishes among 3 real social-pipeline root-cause fault classes
(plus `healthy`) while refusing to blame downstream symptoms like `feed.render`:
  1. `celebrity_fanout_hotspot`  -> blamed_stage = "fanout.write_inbox"
  2. `moderation_queue_backlog`  -> blamed_stage = "moderation.human_callback"
  3. `storage_lock_contention`   -> blamed_stage = "storage.write_post"
"""

from __future__ import annotations

from app.metrics_guard import MetricsGuard
from app.models import (
    VALID_STAGES,
    EventLogRecord,
    FaultEvidence,
    RcaReport,
    SloAlert,
    TraceDAG,
)

_CELEB_LOG_EVENTS = frozenset({"fanout_shard_hot", "celebrity_inbox_backpressure"})
_MOD_LOG_EVENTS = frozenset({"moderation_queue_depth_high", "human_review_worker_lag"})
_STORAGE_LOG_EVENTS = frozenset({"primary_storage_lock_contention", "db_lock_wait_timeout", "tx_retry_exhausted"})

_FAULT_TO_STAGE: dict[str, str] = {
    "celebrity_fanout_hotspot": "fanout.write_inbox",
    "moderation_queue_backlog": "moderation.human_callback",
    "storage_lock_contention": "storage.write_post",
}

_FAULT_TO_SYMPTOMS: dict[str, list[str]] = {
    "celebrity_fanout_hotspot": ["feed.render"],
    "moderation_queue_backlog": ["fanout.dispatch", "feed.render"],
    "storage_lock_contention": ["fanout.dispatch", "fanout.write_inbox", "feed.render"],
}


def _ramp(value: float, low: float, high: float) -> float:
    if high <= low:
        return 1.0 if value >= high else 0.0
    return max(0.0, min(1.0, (value - low) / (high - low)))


def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(q * (len(ordered) - 1))))
    return ordered[idx]


class BottleneckLocalizer:
    """Three-signal correlated root-cause localizer coupled to M1, M2, and M3."""

    def __init__(self, slow_threshold_ms: float = 500.0, require_slo_alert: bool = True) -> None:
        self.slow_threshold_ms = slow_threshold_ms
        self.require_slo_alert = require_slo_alert

    def _collect_trace_signals(self, traces: list[TraceDAG]) -> dict[str, float]:
        complete_traces = [tr for tr in traces if tr.is_complete and not tr.is_rejected]
        anomalous = [
            tr for tr in complete_traces if tr.has_error or tr.end_to_end_ms >= self.slow_threshold_ms
        ]

        celeb_fanout_self: list[float] = []
        normal_fanout_self: list[float] = []
        mod_human_self: list[float] = []
        storage_all_self: list[float] = []
        storage_normal_self: list[float] = []

        dom_celeb = 0
        dom_mod = 0
        dom_storage = 0

        for tr in complete_traces:
            stage_self: dict[str, float] = {}
            for sp in tr.spans:
                stage_self[sp.stage] = stage_self.get(sp.stage, 0.0) + sp.self_time_ms

            fanout_comb = stage_self.get("fanout.dispatch", 0.0) + stage_self.get("fanout.write_inbox", 0.0)
            if tr.author_tier == "celebrity":
                celeb_fanout_self.append(fanout_comb)
            else:
                normal_fanout_self.append(fanout_comb)

            if "moderation.human_callback" in stage_self:
                mod_human_self.append(stage_self["moderation.human_callback"])

            st_val = stage_self.get("storage.write_post", 0.0)
            storage_all_self.append(st_val)
            if tr.author_tier == "normal":
                storage_normal_self.append(st_val)

        for tr in anomalous:
            # Exclude downstream symptom stage `feed.render` when ranking upstream bottlenecks.
            upstream_spans = [sp for sp in tr.spans if sp.stage != "feed.render"]
            if not upstream_spans:
                continue
            dom_span = max(upstream_spans, key=lambda sp: sp.self_time_ms)
            if dom_span.stage in ("fanout.write_inbox", "fanout.dispatch") and tr.author_tier == "celebrity":
                dom_celeb += 1
            elif dom_span.stage == "moderation.human_callback":
                dom_mod += 1
            elif dom_span.stage == "storage.write_post":
                dom_storage += 1

        denom = max(1, len(anomalous))
        celeb_p95 = _percentile(celeb_fanout_self, 0.95)
        normal_p95 = max(1.0, _percentile(normal_fanout_self, 0.95))
        tier_ratio = celeb_p95 / normal_p95
        mod_p95 = _percentile(mod_human_self, 0.95)
        storage_p95 = _percentile(storage_all_self, 0.95)
        storage_norm_p95 = _percentile(storage_normal_self, 0.95)

        celeb_trace_score = (
            0.40 * (dom_celeb / denom)
            + 0.35 * _ramp(celeb_p95, 220.0, 750.0)
            + 0.25 * _ramp(tier_ratio, 2.5, 6.0)
        )
        # Dampen celebrity trace score if primary storage is actually the shared upstream bottleneck.
        if storage_norm_p95 >= 250.0:
            celeb_trace_score *= 0.35

        mod_trace_score = (
            0.55 * (dom_mod / denom)
            + 0.45 * _ramp(mod_p95, 220.0, 750.0)
        )

        cross_tier_factor = 1.0 if storage_norm_p95 >= 200.0 else 0.45
        storage_trace_score = (
            0.50 * (dom_storage / denom)
            + 0.35 * _ramp(storage_p95, 200.0, 680.0)
            + 0.15 * _ramp(storage_norm_p95, 180.0, 600.0)
        ) * cross_tier_factor

        return {
            "celebrity_fanout_hotspot": round(max(0.0, min(1.0, celeb_trace_score)), 4),
            "moderation_queue_backlog": round(max(0.0, min(1.0, mod_trace_score)), 4),
            "storage_lock_contention": round(max(0.0, min(1.0, storage_trace_score)), 4),
            "celeb_p95": round(celeb_p95, 2),
            "tier_ratio": round(tier_ratio, 2),
            "mod_p95": round(mod_p95, 2),
            "storage_p95": round(storage_p95, 2),
            "storage_norm_p95": round(storage_norm_p95, 2),
            "anomalous_count": float(len(anomalous)),
        }

    def _collect_metric_signals(self, metrics_guard: MetricsGuard) -> tuple[dict[str, float], dict[str, float]]:
        stage_p99 = {
            st: round(metrics_guard.get_stage_percentiles(st)["p99_ms"], 2)
            for st in VALID_STAGES
        }

        celeb_inbox = metrics_guard.get_stage_percentiles("fanout.write_inbox", author_tier="celebrity")
        norm_inbox = metrics_guard.get_stage_percentiles("fanout.write_inbox", author_tier="normal")
        celeb_disp = metrics_guard.get_stage_percentiles("fanout.dispatch", author_tier="celebrity")
        tier_ratio = celeb_inbox["p99_ms"] / max(1.0, norm_inbox["p99_ms"])

        mod_human = metrics_guard.get_stage_percentiles("moderation.human_callback")
        storage_all = metrics_guard.get_stage_percentiles("storage.write_post")
        storage_norm = metrics_guard.get_stage_percentiles("storage.write_post", author_tier="normal")

        celeb_metric_score = (
            0.45 * _ramp(celeb_inbox["p99_ms"], 200.0, 620.0)
            + 0.25 * _ramp(celeb_disp["p99_ms"], 120.0, 320.0)
            + 0.30 * _ramp(tier_ratio, 2.5, 6.0)
        )
        if storage_norm["p99_ms"] >= 260.0:
            celeb_metric_score *= 0.35

        mod_metric_score = (
            0.75 * _ramp(mod_human["p99_ms"], 240.0, 820.0)
            + 0.25 * _ramp(mod_human["error_rate"], 0.03, 0.16)
        )

        storage_metric_score = (
            0.50 * _ramp(storage_all["p99_ms"], 180.0, 650.0)
            + 0.30 * _ramp(storage_norm["p99_ms"], 160.0, 560.0)
            + 0.20 * _ramp(storage_all["error_rate"], 0.02, 0.10)
        )

        scores = {
            "celebrity_fanout_hotspot": round(max(0.0, min(1.0, celeb_metric_score)), 4),
            "moderation_queue_backlog": round(max(0.0, min(1.0, mod_metric_score)), 4),
            "storage_lock_contention": round(max(0.0, min(1.0, storage_metric_score)), 4),
        }
        return scores, stage_p99

    @staticmethod
    def _collect_log_signals(logs: list[EventLogRecord]) -> tuple[dict[str, float], dict[str, int]]:
        counts = {
            "celebrity_fanout_hotspot": 0,
            "moderation_queue_backlog": 0,
            "storage_lock_contention": 0,
        }
        for rec in logs:
            if rec.event_type in _CELEB_LOG_EVENTS:
                counts["celebrity_fanout_hotspot"] += 1
            elif rec.event_type in _MOD_LOG_EVENTS:
                counts["moderation_queue_backlog"] += 1
            elif rec.event_type in _STORAGE_LOG_EVENTS:
                counts["storage_lock_contention"] += 1

        total_fault_logs = sum(counts.values())
        scores: dict[str, float] = {}
        for fc, cnt in counts.items():
            volume_term = _ramp(float(cnt), 4.0, 35.0)
            purity_term = (cnt / total_fault_logs) if total_fault_logs > 0 else 0.0
            scores[fc] = round(max(0.0, min(1.0, volume_term * (0.45 + 0.55 * purity_term))), 4)
        return scores, counts

    def diagnose(
        self,
        scenario_name: str,
        traces: list[TraceDAG],
        metrics_guard: MetricsGuard,
        logs: list[EventLogRecord],
        slo_alerts: list[SloAlert],
    ) -> RcaReport:
        """Correlate M1 traces, M2 stage metrics, M3 SLO alerts, and event logs."""
        trace_info = self._collect_trace_signals(traces)
        metric_scores, stage_p99 = self._collect_metric_signals(metrics_guard)
        log_scores, log_counts = self._collect_log_signals(logs)

        evidences: dict[str, FaultEvidence] = {}
        for fc in ("celebrity_fanout_hotspot", "moderation_queue_backlog", "storage_lock_contention"):
            t_score = trace_info[fc]
            m_score = metric_scores[fc]
            l_score = log_scores[fc]
            active_signals = sum(1 for val in (t_score, m_score, l_score) if val >= 0.25)
            raw_combined = 0.40 * t_score + 0.35 * m_score + 0.25 * l_score
            # Require multi-signal corroboration so isolated single-signal noise cannot trigger RCA.
            combined = raw_combined if active_signals >= 2 else (raw_combined * 0.45)

            supporting: list[str] = []
            if t_score >= 0.25:
                supporting.append(f"trace_self_time={t_score:.2f}")
            if m_score >= 0.25:
                supporting.append(f"stage_metric_p99={m_score:.2f}")
            if l_score >= 0.25:
                supporting.append(f"event_logs={log_counts[fc]}")

            evidences[fc] = FaultEvidence(
                fault_class=fc,
                trace_score=t_score,
                metric_score=m_score,
                log_score=l_score,
                combined_score=round(combined, 4),
                supporting_signals=supporting,
            )

        ranked = sorted(evidences.values(), key=lambda ev: ev.combined_score, reverse=True)
        best = ranked[0]
        second = ranked[1]

        if (self.require_slo_alert and len(slo_alerts) == 0) or best.combined_score < 0.45:
            return RcaReport(
                scenario_name=scenario_name,
                root_cause="healthy",
                confidence=round(max(0.75, 1.0 - best.combined_score), 4),
                blamed_stage="none",
                slo_alert_count=len(slo_alerts),
                evidences=evidences,
                top_stage_self_time_p99_ms=stage_p99,
                downstream_symptom_stages=[],
                summary=(
                    f"Scenario '{scenario_name}' is healthy: {len(slo_alerts)} SLO burn alerts, "
                    f"max fault evidence score={best.combined_score:.2f}."
                ),
            )

        gap = max(0.0, best.combined_score - second.combined_score)
        confidence = round(min(0.99, best.combined_score * 0.70 + gap * 0.30 + 0.05), 4)
        blamed_stage = _FAULT_TO_STAGE[best.fault_class]
        symptoms = list(_FAULT_TO_SYMPTOMS[best.fault_class])

        return RcaReport(
            scenario_name=scenario_name,
            root_cause=best.fault_class,
            confidence=confidence,
            blamed_stage=blamed_stage,
            slo_alert_count=len(slo_alerts),
            evidences=evidences,
            top_stage_self_time_p99_ms=stage_p99,
            downstream_symptom_stages=symptoms,
            summary=(
                f"Localized root cause '{best.fault_class}' at stage '{blamed_stage}' "
                f"(confidence={confidence:.2f}, score={best.combined_score:.2f}, "
                f"signals={best.supporting_signals}); excluded downstream symptoms {symptoms}."
            ),
        )
