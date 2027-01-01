"""Baseline social-content pipeline and incomplete distributed tracing (M1 target).

Functional behavior (post publish, content moderation, celebrity/normal follower
fanout, and newest-first feed rendering) works cleanly. However, W3C `traceparent`
context propagation is NOT wired across async moderation callbacks and async
fanout queues, producing detached orphan spans and broken trace DAGs.
"""

from __future__ import annotations

import random
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional

from app.models import (
    BANNED_KEYWORDS,
    DEFAULT_SEED,
    STAGE_TO_SERVICE,
    DeliveryOutcome,
    EventLogRecord,
    FeedItem,
    PostSubmission,
    SpanRecord,
    TraceDAG,
)
from app.replay_gen import ScenarioBundle, WorkloadEvent


@dataclass(frozen=True)
class W3CTraceContext:
    """W3C Trace Context carrier fields."""

    trace_id: str
    span_id: str
    trace_flags: int = 1


@dataclass
class AsyncTaskEnvelope:
    """Async queue envelope between publish, moderation callback, and fanout workers."""

    task_type: str
    payload: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)


def generate_trace_id(rng: random.Random) -> str:
    return f"{rng.getrandbits(128):032x}"


def generate_span_id(rng: random.Random) -> str:
    return f"{rng.getrandbits(64):016x}"


def format_traceparent(ctx: W3CTraceContext) -> str:
    """Baseline naive formatter (missing strict W3C validation)."""
    return f"00-{ctx.trace_id}-{ctx.span_id}-{ctx.trace_flags:02x}"


def parse_traceparent(header: str) -> W3CTraceContext:
    """Baseline naive parser (fails to enforce W3C version/hex/non-zero constraints)."""
    parts = header.strip().split("-")
    if len(parts) < 4:
        raise ValueError(f"Invalid traceparent: {header!r}")
    return W3CTraceContext(trace_id=parts[1], span_id=parts[2], trace_flags=int(parts[3], 16))


def inject_traceparent(carrier: dict[str, str], ctx: W3CTraceContext) -> dict[str, str]:
    """Baseline stub: leaves async carrier unmodified (context dropped!)."""
    return carrier


def extract_traceparent(carrier: Mapping[str, str]) -> Optional[W3CTraceContext]:
    """Baseline stub: always returns None (async workers lose parent context)."""
    return None


class TraceCollector:
    """Baseline span collector lacking orphan-root and DAG completeness validation."""

    def __init__(self) -> None:
        self.spans: list[SpanRecord] = []

    def record(self, span: SpanRecord) -> None:
        self.spans.append(span)

    def count_orphan_spans(self) -> int:
        by_trace: dict[str, set[str]] = {}
        for sp in self.spans:
            by_trace.setdefault(sp.trace_id, set()).add(sp.span_id)
        orphans = 0
        for sp in self.spans:
            if sp.parent_span_id is None and sp.stage != "post.publish":
                orphans += 1
            elif sp.parent_span_id is not None and sp.parent_span_id not in by_trace.get(sp.trace_id, set()):
                orphans += 1
        return orphans

    def build_trace_dags(self) -> list[TraceDAG]:
        """Group recorded spans by trace_id (baseline does not repair broken async links)."""
        grouped: dict[str, list[SpanRecord]] = {}
        for sp in self.spans:
            grouped.setdefault(sp.trace_id, []).append(sp)

        dags: list[TraceDAG] = []
        for trace_id, spans in grouped.items():
            spans_sorted = sorted(spans, key=lambda s: (s.start_ms, s.stage))
            span_ids = {s.span_id for s in spans_sorted}
            roots = [s for s in spans_sorted if s.parent_span_id is None and s.stage == "post.publish"]
            root_id = roots[0].span_id if len(roots) == 1 else ""
            orphans: list[str] = []
            for s in spans_sorted:
                if s.parent_span_id is None and s.stage != "post.publish":
                    orphans.append(s.span_id)
                elif s.parent_span_id is not None and s.parent_span_id not in span_ids:
                    orphans.append(s.span_id)

            min_start = min(s.start_ms for s in spans_sorted)
            max_end = max(s.start_ms + s.duration_ms for s in spans_sorted)
            first_attrs = spans_sorted[0].attributes
            dags.append(
                TraceDAG(
                    trace_id=trace_id,
                    root_span_id=root_id,
                    spans=spans_sorted,
                    orphan_span_ids=orphans,
                    has_cycle=False,
                    is_complete=(root_id != "" and len(orphans) == 0),
                    end_to_end_ms=round(max_end - min_start, 3),
                    has_error=any(s.status == "ERROR" for s in spans_sorted),
                    author_tier=str(first_attrs.get("author_tier", "normal")),
                    moderation_mode=str(first_attrs.get("moderation_mode", "auto_only")),
                    region=str(first_attrs.get("region", "us-east")),
                    post_id=str(first_attrs.get("post_id", "")),
                    created_at_sec=int(first_attrs.get("created_at_sec", 0)),
                    is_rejected=bool(first_attrs.get("is_rejected", False)),
                )
            )
        return dags


class SocialContentPipeline:
    """Working social content publish -> moderation -> fanout -> feed-render pipeline.

    Baseline defect: async queues drop W3C `traceparent` headers so async moderation
    callbacks and fanout/render stages emit detached orphan traces.
    """

    def __init__(self, seed: int = DEFAULT_SEED) -> None:
        self._rng = random.Random(seed ^ 0x18420)
        self.collector = TraceCollector()
        self.post_store: dict[str, PostSubmission] = {}
        self.inboxes: dict[str, list[FeedItem]] = {}
        self.published_posts: list[FeedItem] = []
        self.rejected_posts: list[str] = []
        self.logs: list[EventLogRecord] = []
        self.deliveries: list[DeliveryOutcome] = []
        self._moderation_queue: deque[AsyncTaskEnvelope] = deque()
        self._fanout_queue: deque[AsyncTaskEnvelope] = deque()

    @staticmethod
    def _contains_banned_content(text: str) -> bool:
        lower = text.lower()
        return any(kw in lower for kw in BANNED_KEYWORDS)

    def _emit_span(
        self,
        trace_id: str,
        parent_span_id: Optional[str],
        stage: str,
        start_ms: float,
        self_time_ms: float,
        duration_ms: float,
        is_error: bool,
        attrs: dict[str, Any],
    ) -> SpanRecord:
        sp = SpanRecord(
            trace_id=trace_id,
            span_id=generate_span_id(self._rng),
            parent_span_id=parent_span_id,
            stage=stage,
            service=STAGE_TO_SERVICE[stage],
            start_ms=round(start_ms, 3),
            duration_ms=round(duration_ms, 3),
            self_time_ms=round(self_time_ms, 3),
            status="ERROR" if is_error else "OK",
            attributes=dict(attrs),
        )
        self.collector.record(sp)
        return sp

    def publish_single_post(
        self,
        submission: PostSubmission,
        follower_viewers: tuple[str, ...],
        stage_timings_ms: Optional[dict[str, float]] = None,
        stage_errors: Optional[dict[str, bool]] = None,
        injected_logs: tuple[dict[str, Any], ...] = (),
        incoming_headers: Optional[Mapping[str, str]] = None,
    ) -> Optional[FeedItem]:
        """Publish one social post through storage, moderation, fanout, and feed render."""
        timings = stage_timings_ms or {
            "post.publish": 12.0,
            "storage.write_post": 18.0,
            "moderation.auto_screen": 16.0,
            "moderation.human_callback": 60.0,
            "fanout.dispatch": 15.0,
            "fanout.write_inbox": 20.0,
            "feed.render": 18.0,
        }
        errors = stage_errors or {}

        base_ms = float(submission.created_at_sec * 1000)
        is_banned = self._contains_banned_content(submission.content_text)
        mod_mode = "human_async" if (submission.requires_human_review and not is_banned) else "auto_only"

        common_attrs: dict[str, Any] = {
            "post_id": submission.post_id,
            "user_id": submission.author_id,
            "author_id": submission.author_id,
            "author_tier": submission.author_tier,
            "moderation_mode": mod_mode,
            "region": submission.region,
            "created_at_sec": submission.created_at_sec,
            "is_rejected": is_banned,
        }

        # Sync entry: post.publish -> storage.write_post & moderation.auto_screen
        root_trace_id = generate_trace_id(self._rng)
        pub_self = timings.get("post.publish", 12.0)
        storage_self = timings.get("storage.write_post", 18.0)
        auto_self = timings.get("moderation.auto_screen", 16.0)

        sync_total = pub_self + storage_self + auto_self
        pub_span = self._emit_span(
            trace_id=root_trace_id,
            parent_span_id=None,
            stage="post.publish",
            start_ms=base_ms,
            self_time_ms=pub_self,
            duration_ms=sync_total,
            is_error=bool(errors.get("post.publish", False)),
            attrs=common_attrs,
        )

        # Persist post record.
        self.post_store[submission.post_id] = submission
        storage_start = base_ms + pub_self
        self._emit_span(
            trace_id=root_trace_id,
            parent_span_id=pub_span.span_id,
            stage="storage.write_post",
            start_ms=storage_start,
            self_time_ms=storage_self,
            duration_ms=storage_self,
            is_error=bool(errors.get("storage.write_post", False)),
            attrs=common_attrs,
        )

        # Auto moderation check.
        auto_start = storage_start + storage_self
        self._emit_span(
            trace_id=root_trace_id,
            parent_span_id=pub_span.span_id,
            stage="moderation.auto_screen",
            start_ms=auto_start,
            self_time_ms=auto_self,
            duration_ms=auto_self,
            is_error=bool(errors.get("moderation.auto_screen", False)),
            attrs={**common_attrs, "outcome": "rejected" if is_banned else "ok"},
        )

        if is_banned:
            self.rejected_posts.append(submission.post_id)
            return None

        cursor_ms = auto_start + auto_self
        # Async boundary #1: human moderation callback (BASELINE BUG: drops traceparent!).
        if submission.requires_human_review:
            env = AsyncTaskEnvelope(
                task_type="moderation.human_callback",
                payload={
                    "submission": submission,
                    "cursor_ms": cursor_ms,
                    "timings": timings,
                    "errors": errors,
                    "common_attrs": common_attrs,
                    "follower_viewers": follower_viewers,
                    "injected_logs": injected_logs,
                    "base_ms": base_ms,
                },
                headers={},  # BUG: traceparent not injected!
            )
            self._moderation_queue.append(env)
            return self._drain_async_queues()

        # Async boundary #2: fanout dispatch (BASELINE BUG: drops traceparent!).
        self._fanout_queue.append(
            AsyncTaskEnvelope(
                task_type="fanout.dispatch",
                payload={
                    "submission": submission,
                    "cursor_ms": cursor_ms,
                    "timings": timings,
                    "errors": errors,
                    "common_attrs": common_attrs,
                    "follower_viewers": follower_viewers,
                    "injected_logs": injected_logs,
                    "base_ms": base_ms,
                    "moderation_status": "approved_auto",
                },
                headers={},  # BUG: traceparent not injected!
            )
        )
        return self._drain_async_queues()

    def _drain_async_queues(self) -> Optional[FeedItem]:
        last_item: Optional[FeedItem] = None

        while self._moderation_queue:
            env = self._moderation_queue.popleft()
            p = env.payload
            timings = p["timings"]
            errors = p["errors"]
            common_attrs = p["common_attrs"]
            cursor_ms = p["cursor_ms"]

            # BASELINE BUG: loses trace context and creates a detached orphan root trace!
            detached_trace_id = generate_trace_id(self._rng)
            human_self = timings.get("moderation.human_callback", 60.0)
            self._emit_span(
                trace_id=detached_trace_id,
                parent_span_id=None,
                stage="moderation.human_callback",
                start_ms=cursor_ms,
                self_time_ms=human_self,
                duration_ms=human_self,
                is_error=bool(errors.get("moderation.human_callback", False)),
                attrs=common_attrs,
            )
            self._fanout_queue.append(
                AsyncTaskEnvelope(
                    task_type="fanout.dispatch",
                    payload={
                        **p,
                        "cursor_ms": cursor_ms + human_self,
                        "moderation_status": "approved_human",
                    },
                    headers={},
                )
            )

        while self._fanout_queue:
            env = self._fanout_queue.popleft()
            p = env.payload
            submission: PostSubmission = p["submission"]
            timings = p["timings"]
            errors = p["errors"]
            common_attrs = p["common_attrs"]
            follower_viewers: tuple[str, ...] = p["follower_viewers"]
            cursor_ms = p["cursor_ms"]
            base_ms = p["base_ms"]

            # BASELINE BUG: fanout loses parent context and emits another detached trace!
            detached_trace_id = generate_trace_id(self._rng)
            disp_self = timings.get("fanout.dispatch", 15.0)
            inbox_self = timings.get("fanout.write_inbox", 20.0)
            render_self = timings.get("feed.render", 18.0)

            disp_span = self._emit_span(
                trace_id=detached_trace_id,
                parent_span_id=None,
                stage="fanout.dispatch",
                start_ms=cursor_ms,
                self_time_ms=disp_self,
                duration_ms=disp_self + inbox_self + render_self,
                is_error=bool(errors.get("fanout.dispatch", False)),
                attrs=common_attrs,
            )
            inbox_start = cursor_ms + disp_self
            inbox_span = self._emit_span(
                trace_id=detached_trace_id,
                parent_span_id=disp_span.span_id,
                stage="fanout.write_inbox",
                start_ms=inbox_start,
                self_time_ms=inbox_self,
                duration_ms=inbox_self + render_self,
                is_error=bool(errors.get("fanout.write_inbox", False)),
                attrs=common_attrs,
            )
            render_start = inbox_start + inbox_self
            self._emit_span(
                trace_id=detached_trace_id,
                parent_span_id=inbox_span.span_id,
                stage="feed.render",
                start_ms=render_start,
                self_time_ms=render_self,
                duration_ms=render_self,
                is_error=bool(errors.get("feed.render", False)),
                attrs=common_attrs,
            )

            end_ms = render_start + render_self
            e2e_latency = round(end_ms - base_ms, 3)
            item = FeedItem(
                post_id=submission.post_id,
                author_id=submission.author_id,
                author_tier=submission.author_tier,
                content_text=submission.content_text,
                published_at_sec=submission.created_at_sec,
                moderation_status=p["moderation_status"],
                delivered_to_followers=submission.follower_count,
                delivery_latency_ms=e2e_latency,
                trace_id=detached_trace_id,
            )
            self.published_posts.append(item)
            for viewer_id in follower_viewers:
                self.inboxes.setdefault(viewer_id, []).append(item)

            has_any_err = any(bool(v) for v in errors.values())
            self.deliveries.append(
                DeliveryOutcome(
                    ts_sec=submission.created_at_sec,
                    post_id=submission.post_id,
                    trace_id=detached_trace_id,
                    service="feed-delivery",
                    author_tier=submission.author_tier,
                    moderation_mode=str(common_attrs["moderation_mode"]),
                    region=submission.region,
                    delivery_latency_ms=e2e_latency,
                    is_error=has_any_err,
                )
            )
            for raw_log in p["injected_logs"]:
                stage = raw_log["stage"]
                self.logs.append(
                    EventLogRecord(
                        ts_sec=submission.created_at_sec,
                        service=STAGE_TO_SERVICE[stage],
                        stage=stage,
                        level=raw_log["level"],
                        event_type=raw_log["event_type"],
                        trace_id=detached_trace_id,
                        post_id=submission.post_id,
                        author_tier=submission.author_tier,
                        region=submission.region,
                        details=dict(raw_log.get("details", {})),
                    )
                )
            last_item = item

        return last_item

    def render_feed(self, viewer_id: str, limit: int = 20) -> list[FeedItem]:
        """Render a viewer's timeline in newest-first deterministic order."""
        items = self.inboxes.get(viewer_id, [])
        ordered = sorted(items, key=lambda it: (-it.published_at_sec, it.post_id))
        return ordered[:limit]

    def process_scenario(self, bundle: ScenarioBundle) -> dict[str, list[FeedItem]]:
        """Execute all workload events in a ScenarioBundle and return sample viewer feeds."""
        for event in bundle.events:
            author_prof = bundle.graph.author_index[event.submission.author_id]
            self.publish_single_post(
                submission=event.submission,
                follower_viewers=author_prof.sample_followers,
                stage_timings_ms=event.stage_timings_ms,
                stage_errors=event.stage_errors,
                injected_logs=event.injected_logs,
            )
        return {v: self.render_feed(v, limit=25) for v in bundle.graph.viewers[:5]}
