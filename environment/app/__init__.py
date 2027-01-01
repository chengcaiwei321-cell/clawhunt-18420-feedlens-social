"""FeedLens-Social baseline package (#18420 / #09407).

The baseline social publishing, moderation, fanout, and feed-rendering pipeline is
functionally operational, while M1-M4 observability capabilities remain incomplete.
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
    "generate_standard_suite",
    "inject_traceparent",
    "parse_traceparent",
    "sanitize_labels",
]
