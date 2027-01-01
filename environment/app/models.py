"""Core domain data models and constants for FeedLens-Social (#18420 / #09407)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

DEFAULT_SEED = 202618420

VALID_STAGES = (
    "post.publish",
    "storage.write_post",
    "moderation.auto_screen",
    "moderation.human_callback",
    "fanout.dispatch",
    "fanout.write_inbox",
    "feed.render",
)

VALID_ROOT_STAGE = "post.publish"

ASYNC_STAGES = frozenset({
    "moderation.human_callback",
    "fanout.dispatch",
    "fanout.write_inbox",
    "feed.render",
})

STAGE_TO_SERVICE: dict[str, str] = {
    "post.publish": "publish-api",
    "storage.write_post": "post-storage",
    "moderation.auto_screen": "moderation-svc",
    "moderation.human_callback": "moderation-async-worker",
    "fanout.dispatch": "fanout-router",
    "fanout.write_inbox": "fanout-inbox-worker",
    "feed.render": "feed-renderer",
}

VALID_SERVICES = frozenset(STAGE_TO_SERVICE.values()) | {"feed-delivery", "overflow"}

AUTHOR_TIERS = ("normal", "celebrity")
MODERATION_MODES = ("auto_only", "human_async")
OUTCOMES = ("ok", "error", "rejected")
REGIONS = ("us-east", "eu-west", "ap-south")

FAULT_CLASSES = (
    "healthy",
    "celebrity_fanout_hotspot",
    "moderation_queue_backlog",
    "storage_lock_contention",
)

BANNED_KEYWORDS = (
    "spam_scam_blocked",
    "phishing_malware_link",
    "illegal_abusive_payload",
)

ALLOWED_METRIC_LABELS = frozenset({
    "service",
    "stage",
    "author_tier",
    "moderation_mode",
    "region",
    "outcome",
})

HIGH_CARDINALITY_FORBIDDEN_KEYS = frozenset({
    "post_id",
    "user_id",
    "author_id",
    "viewer_id",
    "trace_id",
    "span_id",
    "request_id",
    "session_id",
    "ip_address",
})

BOUNDED_LABEL_VOCAB: dict[str, frozenset[str]] = {
    "service": VALID_SERVICES,
    "stage": frozenset(VALID_STAGES) | {"overflow"},
    "author_tier": frozenset(AUTHOR_TIERS) | {"other"},
    "moderation_mode": frozenset(MODERATION_MODES) | {"other"},
    "region": frozenset(REGIONS) | {"other"},
    "outcome": frozenset(OUTCOMES) | {"other"},
}

HISTOGRAM_BUCKETS_MS: tuple[float, ...] = (
    5.0,
    10.0,
    25.0,
    50.0,
    75.0,
    100.0,
    150.0,
    200.0,
    300.0,
    500.0,
    750.0,
    1000.0,
    1500.0,
    2000.0,
    3000.0,
    5000.0,
    10000.0,
    20000.0,
    float("inf"),
)


@dataclass(frozen=True)
class PostSubmission:
    """Incoming social content post created by an author."""

    post_id: str
    author_id: str
    author_tier: str
    follower_count: int
    region: str
    content_text: str
    requires_human_review: bool
    created_at_sec: int


@dataclass(frozen=True)
class FeedItem:
    """Materialized post item rendered into a follower's feed."""

    post_id: str
    author_id: str
    author_tier: str
    content_text: str
    published_at_sec: int
    moderation_status: str
    delivered_to_followers: int
    delivery_latency_ms: float
    trace_id: str


@dataclass
class SpanRecord:
    """Single distributed tracing span emitted by a pipeline stage."""

    trace_id: str
    span_id: str
    parent_span_id: Optional[str]
    stage: str
    service: str
    start_ms: float
    duration_ms: float
    self_time_ms: float
    status: str = "OK"
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass
class TraceDAG:
    """Reconstructed parent-child span DAG for one distributed trace."""

    trace_id: str
    root_span_id: str
    spans: list[SpanRecord]
    orphan_span_ids: list[str]
    has_cycle: bool
    is_complete: bool
    end_to_end_ms: float
    has_error: bool
    author_tier: str
    moderation_mode: str
    region: str
    post_id: str = ""
    created_at_sec: int = 0
    is_rejected: bool = False


@dataclass(frozen=True)
class EventLogRecord:
    """Structured diagnostic event log emitted during pipeline execution."""

    ts_sec: int
    service: str
    stage: str
    level: str
    event_type: str
    trace_id: str
    post_id: str
    author_tier: str
    region: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DeliveryOutcome:
    """End-to-end feed delivery observation evaluated by the SLO burn-rate engine."""

    ts_sec: int
    post_id: str
    trace_id: str
    service: str
    author_tier: str
    moderation_mode: str
    region: str
    delivery_latency_ms: float
    is_error: bool


@dataclass(frozen=True)
class BurnRateRule:
    """Multi-window SLO error-budget burn-rate alerting rule."""

    name: str
    severity: str
    fast_window_sec: int
    slow_window_sec: int
    burn_threshold: float
    min_samples_fast: int = 15
    min_samples_slow: int = 60
    debounce_consecutive: int = 2
    resolve_consecutive: int = 2
    dedup_cooldown_sec: int = 180


@dataclass
class SloAlert:
    """Deduplicated, debounced feed-delivery SLO burn-rate alert."""

    alert_id: str
    service: str
    rule_name: str
    severity: str
    fired_at_sec: int
    resolved_at_sec: Optional[int]
    fast_burn_rate: float
    slow_burn_rate: float
    fast_error_ratio: float
    slow_error_ratio: float
    fast_samples: int
    slow_samples: int
    suppressed_duplicates: int = 0


@dataclass(frozen=True)
class SloEvaluationPoint:
    """Point-in-time evaluation snapshot for one SLO burn-rate rule."""

    ts_sec: int
    service: str
    rule_name: str
    fast_burn_rate: float
    slow_burn_rate: float
    fast_samples: int
    slow_samples: int
    raw_triggered: bool
    alert_active: bool


@dataclass
class SloEvaluationReport:
    """Complete output from evaluating a delivery stream against multi-window SLO rules."""

    slo_target: float
    latency_slo_ms: float
    total_deliveries: int
    bad_deliveries: int
    overall_error_ratio: float
    error_budget_consumed_ratio: float
    alerts: list[SloAlert]
    eval_points: list[SloEvaluationPoint]


@dataclass(frozen=True)
class FaultEvidence:
    """Three-signal scoring breakdown for one candidate root-cause fault class."""

    fault_class: str
    trace_score: float
    metric_score: float
    log_score: float
    combined_score: float
    supporting_signals: list[str] = field(default_factory=list)


@dataclass
class RcaReport:
    """Correlated 3-signal root-cause localization verdict."""

    scenario_name: str
    root_cause: str
    confidence: float
    blamed_stage: str
    slo_alert_count: int
    evidences: dict[str, FaultEvidence]
    top_stage_self_time_p99_ms: dict[str, float]
    downstream_symptom_stages: list[str]
    summary: str


@dataclass
class PipelineRunResult:
    """Full end-to-end execution result of FeedLens-Social observability pipeline."""

    scenario_name: str
    published_posts: list[FeedItem]
    rejected_posts: list[str]
    feed_views: dict[str, list[FeedItem]]
    spans: list[SpanRecord]
    traces: list[TraceDAG]
    logs: list[EventLogRecord]
    deliveries: list[DeliveryOutcome]
    metrics_summary: dict[str, Any]
    tail_sample_stats: dict[str, Any]
    slo_report: SloEvaluationReport
    rca_report: RcaReport
