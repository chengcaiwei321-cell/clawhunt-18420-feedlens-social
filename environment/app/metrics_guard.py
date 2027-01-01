"""Baseline metrics collector and naive head-sampler (M2 target).

Baseline defects:
  1. High-cardinality labels (`post_id`, `user_id`, `trace_id`) are retained directly
     as time-series keys, causing unbounded cardinality explosion.
  2. Latency percentiles are approximated with raw averages instead of exact
     bucketed histogram quantiles.
  3. Uniform head sampling drops ~90% of slow and error traces instead of retaining
     100% of slow/error traces via tail sampling.
"""

from __future__ import annotations

import hashlib
from typing import Any, Mapping, Optional

from app.models import HISTOGRAM_BUCKETS_MS, SpanRecord, TraceDAG


def sanitize_labels(raw_labels: Mapping[str, Any]) -> tuple[dict[str, str], list[str]]:
    """Baseline defect: does NOT strip high-cardinality keys like post_id/user_id."""
    return ({str(k): str(v) for k, v in raw_labels.items()}, [])


class ExactBucketHistogram:
    """Baseline broken histogram returning mean latency instead of exact bucketed quantile."""

    def __init__(self, buckets_ms: tuple[float, ...] = HISTOGRAM_BUCKETS_MS) -> None:
        self.buckets_ms = buckets_ms
        self.counts: list[int] = [0 for _ in buckets_ms]
        self.total_count: int = 0
        self.sum_ms: float = 0.0

    def observe(self, value_ms: float) -> None:
        val = max(0.0, float(value_ms))
        self.total_count += 1
        self.sum_ms += val
        for idx, bound in enumerate(self.buckets_ms):
            if val <= bound:
                self.counts[idx] += 1
                break

    def merge(self, other: "ExactBucketHistogram") -> None:
        self.total_count += other.total_count
        self.sum_ms += other.sum_ms
        for idx in range(len(self.counts)):
            self.counts[idx] += other.counts[idx]

    def cumulative_counts(self) -> list[int]:
        out: list[int] = []
        running = 0
        for c in self.counts:
            running += c
            out.append(running)
        return out

    def quantile(self, q: float) -> float:
        """Baseline defect: returns mean instead of exact bucketed quantile."""
        if self.total_count == 0:
            return 0.0
        return round(self.sum_ms / self.total_count, 4)

    def p50(self) -> float:
        return self.quantile(0.50)

    def p95(self) -> float:
        return self.quantile(0.95)

    def p99(self) -> float:
        return self.quantile(0.99)


class MetricsGuard:
    """Baseline unguarded metrics store allowing unbounded label cardinality."""

    def __init__(self, max_series: int = 512) -> None:
        self.max_series = max_series
        self.self_time_series: dict[tuple[tuple[str, str], ...], ExactBucketHistogram] = {}
        self.duration_series: dict[tuple[tuple[str, str], ...], ExactBucketHistogram] = {}
        self.error_counts: dict[tuple[tuple[str, str], ...], int] = {}
        self.stripped_label_occurrences: int = 0
        self.overflow_drops: int = 0

    def record_span_metric(self, span: SpanRecord, raw_labels: Mapping[str, Any]) -> None:
        labels, stripped = sanitize_labels(raw_labels)
        self.stripped_label_occurrences += len(stripped)
        key = tuple(sorted(labels.items()))
        if key not in self.self_time_series:
            self.self_time_series[key] = ExactBucketHistogram()
            self.duration_series[key] = ExactBucketHistogram()
            self.error_counts[key] = 0
        self.self_time_series[key].observe(span.self_time_ms)
        self.duration_series[key].observe(span.duration_ms)
        if span.status == "ERROR":
            self.error_counts[key] += 1

    def ingest_traces(self, traces: list[TraceDAG]) -> None:
        for tr in traces:
            for sp in tr.spans:
                raw_labels = {
                    "service": sp.service,
                    "stage": sp.stage,
                    "author_tier": sp.attributes.get("author_tier", tr.author_tier),
                    "moderation_mode": sp.attributes.get("moderation_mode", tr.moderation_mode),
                    "region": sp.attributes.get("region", tr.region),
                    "outcome": "error" if sp.status == "ERROR" else "ok",
                    "post_id": sp.attributes.get("post_id", tr.post_id),
                    "user_id": sp.attributes.get("user_id", ""),
                    "trace_id": sp.trace_id,
                }
                self.record_span_metric(sp, raw_labels)

    @property
    def series_count(self) -> int:
        return len(self.self_time_series)

    def get_stage_percentiles(
        self,
        stage: str,
        author_tier: Optional[str] = None,
        metric_kind: str = "self_time",
    ) -> dict[str, float]:
        merged = ExactBucketHistogram()
        err_total = 0
        source = self.self_time_series if metric_kind == "self_time" else self.duration_series
        for key, hist in source.items():
            lbl = dict(key)
            if lbl.get("stage") != stage:
                continue
            if author_tier is not None and lbl.get("author_tier") != author_tier:
                continue
            merged.merge(hist)
            err_total += self.error_counts.get(key, 0)
        count = merged.total_count
        return {
            "count": float(count),
            "p50_ms": merged.p50(),
            "p95_ms": merged.p95(),
            "p99_ms": merged.p99(),
            "error_rate": (err_total / count) if count > 0 else 0.0,
        }

    def summary(self) -> dict[str, Any]:
        all_label_keys = sorted({k for key in self.self_time_series for k, _ in key})
        return {
            "series_count": self.series_count,
            "max_series": self.max_series,
            "stripped_label_occurrences": self.stripped_label_occurrences,
            "overflow_drops": self.overflow_drops,
            "observed_label_keys": all_label_keys,
        }


class TailSampler:
    """Baseline naive uniform head sampler (drops slow and error traces!)."""

    def __init__(self, slow_threshold_ms: float = 500.0, healthy_sample_rate: float = 0.10) -> None:
        self.slow_threshold_ms = slow_threshold_ms
        self.healthy_sample_rate = healthy_sample_rate

    def sample_traces(self, traces: list[TraceDAG]) -> tuple[list[TraceDAG], dict[str, Any]]:
        kept: list[TraceDAG] = []
        err_total = err_kept = slow_total = slow_kept = healthy_total = healthy_kept = 0
        for tr in traces:
            is_err = tr.has_error or any(s.status == "ERROR" for s in tr.spans)
            is_slow = (not is_err) and (tr.end_to_end_ms >= self.slow_threshold_ms)
            bucket = int(hashlib.sha256(tr.trace_id.encode("ascii")).hexdigest()[:8], 16) / 0xFFFFFFFF
            keep = bucket < self.healthy_sample_rate  # BUG: drops ~90% of slow & error traces!
            if is_err:
                err_total += 1
                if keep:
                    err_kept += 1
            elif is_slow:
                slow_total += 1
                if keep:
                    slow_kept += 1
            else:
                healthy_total += 1
                if keep:
                    healthy_kept += 1
            if keep:
                kept.append(tr)

        return kept, {
            "total_traces": len(traces),
            "kept_traces": len(kept),
            "dropped_traces": len(traces) - len(kept),
            "error_traces_total": err_total,
            "error_traces_kept": err_kept,
            "error_retention_rate": (err_kept / err_total) if err_total > 0 else 1.0,
            "slow_traces_total": slow_total,
            "slow_traces_kept": slow_kept,
            "slow_retention_rate": (slow_kept / slow_total) if slow_total > 0 else 1.0,
            "healthy_fast_total": healthy_total,
            "healthy_fast_kept": healthy_kept,
            "healthy_retention_rate": (healthy_kept / healthy_total) if healthy_total > 0 else 0.0,
        }
