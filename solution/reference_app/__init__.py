"""FeedLens-Social reference implementation package (#18420 / #09407).

Complete M1-M4 observability engineering solution:
  - M1 (`tracing.py`): W3C `traceparent` sync + async propagation and span DAG validation.
  - M2 (`metrics_guard.py`): Allowlist cardinality sanitizer, exact bucketed P95/P99
    histograms, and 100% slow/error tail-sampling retention.
  - M3 (`feed_slo.py`): Multi-window feed-delivery SLO burn-rate engine with debounce
    and deduplication matching brute-force ground truth within < 1e-6.
  - M4 (`bottleneck_rca.py` + `cli.py`): 3-signal correlated root-cause localizer
    distinguishing celebrity fanout hotspot, moderation backlog, and storage lock contention.
"""

from app.bottleneck_rca import BottleneckLocalizer
from app.feed_slo import DEFAULT_BURN_RULES, FeedSloEngine
from app.metrics_guard import ExactBucketHistogram, MetricsGuard, TailSampler, sanitize_labels
from app.models import (
    ALLOWED_METRIC_LABELS,
    DEFAULT_SEED,
    FAULT_CLASSES,
    HISTOGRAM_BUCKETS_MS,
    VALID_STAGES,
)
from app.replay_gen import generate_scenario, generate_social_graph, generate_standard_suite
from app.tracing import (
    AsyncTaskEnvelope,
    SocialContentPipeline,
    TraceCollector,
    W3CTraceContext,
    extract_traceparent,
    format_traceparent,
    generate_span_id,
    generate_trace_id,
    inject_traceparent,
    parse_traceparent,
)

__all__ = [
    "ALLOWED_METRIC_LABELS",
    "AsyncTaskEnvelope",
    "BottleneckLocalizer",
    "DEFAULT_BURN_RULES",
    "DEFAULT_SEED",
    "ExactBucketHistogram",
    "FAULT_CLASSES",
    "FeedSloEngine",
    "HISTOGRAM_BUCKETS_MS",
    "MetricsGuard",
    "SocialContentPipeline",
    "TailSampler",
    "TraceCollector",
    "VALID_STAGES",
    "W3CTraceContext",
    "extract_traceparent",
    "format_traceparent",
    "generate_scenario",
    "generate_social_graph",
    "generate_span_id",
    "generate_standard_suite",
    "generate_trace_id",
    "inject_traceparent",
    "parse_traceparent",
    "sanitize_labels",
]
