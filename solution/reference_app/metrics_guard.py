"""M2: Allowlist label cardinality sanitizer, exact bucketed histograms & tail sampling.

Coupled directly to M1 `TraceDAG`s:
  1. `sanitize_labels()` enforces strict allowlist filtering (`ALLOWED_METRIC_LABELS`)
     and bounded enum vocabularies, stripping high-cardinality keys such as `post_id`,
     `user_id`, `author_id`, and `trace_id`.
  2. `ExactBucketHistogram` computes exact Prometheus linear-interpolation quantiles
     (P50/P95/P99) in O(len(buckets)) constant memory with exact bucket mergeability.
  3. `MetricsGuard` caps series cardinality at `max_series` with deterministic overflow
     folding.
  4. `TailSampler` retains 100% of error traces and 100% of slow traces (`>= slow_threshold_ms`)
     while deterministically downsampling healthy fast traces.
"""

from __future__ import annotations

import hashlib
import math
from typing import Any, Mapping, Optional

from app.models import (
    ALLOWED_METRIC_LABELS,
    BOUNDED_LABEL_VOCAB,
    HISTOGRAM_BUCKETS_MS,
    SpanRecord,
    TraceDAG,
)

_OVERFLOW_KEY: tuple[tuple[str, str], ...] = (
    ("author_tier", "other"),
    ("moderation_mode", "other"),
    ("outcome", "other"),
    ("region", "other"),
    ("service", "overflow"),
    ("stage", "overflow"),
)


def sanitize_labels(raw_labels: Mapping[str, Any]) -> tuple[dict[str, str], list[str]]:
    """Strip non-allowlisted high-cardinality keys and clamp values to bounded vocabularies."""
    sanitized: dict[str, str] = {}
    stripped: list[str] = []
    for raw_key in sorted(raw_labels.keys(), key=str):
        key = str(raw_key)
        if key not in ALLOWED_METRIC_LABELS:
            stripped.append(key)
            continue
        val = str(raw_labels[raw_key]).strip()
        allowed_vals = BOUNDED_LABEL_VOCAB.get(key)
        if allowed_vals is not None and val not in allowed_vals:
            val = "overflow" if key in ("service", "stage") else "other"
        sanitized[key] = val
    return sanitized, stripped


class ExactBucketHistogram:
    """Fixed-bucket latency histogram with exact Prometheus linear-interpolation quantiles."""

    def __init__(self, buckets_ms: tuple[float, ...] = HISTOGRAM_BUCKETS_MS) -> None:
        if not buckets_ms or not math.isinf(buckets_ms[-1]):
            raise ValueError("buckets_ms must be non-empty and terminate with +inf")
        for idx in range(1, len(buckets_ms)):
            if buckets_ms[idx] <= buckets_ms[idx - 1]:
                raise ValueError("buckets_ms must be strictly ascending")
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
        if self.buckets_ms != other.buckets_ms:
            raise ValueError("Cannot merge histograms with mismatched bucket boundaries")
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
        """Exact bucketed histogram quantile using Prometheus linear interpolation."""
        if not (0.0 <= q <= 1.0):
            raise ValueError(f"Quantile q must be in [0.0, 1.0], got {q!r}")
        if self.total_count == 0 or q == 0.0:
            return 0.0

        cum = self.cumulative_counts()
        rank = q * self.total_count
        for idx, c_val in enumerate(cum):
            if c_val >= rank:
                upper = self.buckets_ms[idx]
                if math.isinf(upper):
                    return float(self.buckets_ms[idx - 1]) if idx > 0 else 0.0
                lower = 0.0 if idx == 0 else float(self.buckets_ms[idx - 1])
                prev_cum = 0 if idx == 0 else cum[idx - 1]
                bucket_cnt = c_val - prev_cum
                if bucket_cnt <= 0:
                    return round(float(upper), 6)
                fraction = (rank - prev_cum) / bucket_cnt
                return round(lower + (float(upper) - lower) * fraction, 6)
        return float(self.buckets_ms[-2])

    def p50(self) -> float:
        return self.quantile(0.50)

    def p95(self) -> float:
        return self.quantile(0.95)

    def p99(self) -> float:
        return self.quantile(0.99)


class MetricsGuard:
    """Cardinality-guarded metrics registry ingesting M1 TraceDAG spans."""

    def __init__(self, max_series: int = 512) -> None:
        if max_series < 1:
            raise ValueError("max_series must be >= 1")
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
            reserve_for_overflow = 0 if _OVERFLOW_KEY in self.self_time_series else 1
            if len(self.self_time_series) >= self.max_series - reserve_for_overflow and key != _OVERFLOW_KEY:
                self.overflow_drops += 1
                key = _OVERFLOW_KEY
            if key not in self.self_time_series:
                self.self_time_series[key] = ExactBucketHistogram()
                self.duration_series[key] = ExactBucketHistogram()
                self.error_counts[key] = 0

        self.self_time_series[key].observe(span.self_time_ms)
        self.duration_series[key].observe(span.duration_ms)
        if span.status == "ERROR":
            self.error_counts[key] += 1

    def ingest_traces(self, traces: list[TraceDAG]) -> None:
        """Ingest M1 TraceDAG spans with intentionally noisy raw labels through the guard."""
        for tr in traces:
            for sp in tr.spans:
                raw_labels = {
                    "service": sp.service,
                    "stage": sp.stage,
                    "author_tier": sp.attributes.get("author_tier", tr.author_tier),
                    "moderation_mode": sp.attributes.get("moderation_mode", tr.moderation_mode),
                    "region": sp.attributes.get("region", tr.region),
                    "outcome": "error" if sp.status == "ERROR" else ("rejected" if tr.is_rejected else "ok"),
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
            "error_rate": round((err_total / count) if count > 0 else 0.0, 6),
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
    """Trace-level tail sampler retaining 100% of error and slow traces."""

    def __init__(self, slow_threshold_ms: float = 500.0, healthy_sample_rate: float = 0.10) -> None:
        if slow_threshold_ms <= 0.0:
            raise ValueError("slow_threshold_ms must be > 0")
        if not (0.0 <= healthy_sample_rate <= 1.0):
            raise ValueError("healthy_sample_rate must be in [0.0, 1.0]")
        self.slow_threshold_ms = slow_threshold_ms
        self.healthy_sample_rate = healthy_sample_rate

    @staticmethod
    def _deterministic_hash_unit(trace_id: str) -> float:
        digest = hashlib.sha256(trace_id.encode("ascii")).hexdigest()[:8]
        return int(digest, 16) / 0xFFFFFFFF

    def sample_traces(self, traces: list[TraceDAG]) -> tuple[list[TraceDAG], dict[str, Any]]:
        """Retain 100% of error/slow traces and deterministically downsample healthy fast traces."""
        kept: list[TraceDAG] = []
        err_total = err_kept = slow_total = slow_kept = healthy_total = healthy_kept = 0

        for tr in traces:
            is_err = tr.has_error or any(s.status == "ERROR" for s in tr.spans)
            is_slow = (not is_err) and (tr.end_to_end_ms >= self.slow_threshold_ms)

            if is_err:
                err_total += 1
                err_kept += 1
                kept.append(tr)
            elif is_slow:
                slow_total += 1
                slow_kept += 1
                kept.append(tr)
            else:
                healthy_total += 1
                if self._deterministic_hash_unit(tr.trace_id) < self.healthy_sample_rate:
                    healthy_kept += 1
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
            "healthy_retention_rate": round((healthy_kept / healthy_total) if healthy_total > 0 else 0.0, 6),
        }
