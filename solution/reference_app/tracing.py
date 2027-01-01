"""M1: W3C `traceparent` sync + async context propagation and social content pipeline.

Implements strict W3C Trace Context Level 1 (`version=00`) parsing, formatting,
carrier injection/extraction across async moderation callbacks and async fanout
worker queues, parent-child span DAG validation with cycle & orphan detection,
and zero-regression social post publishing, moderation, fanout, and feed rendering.
"""

from __future__ import annotations

import random
import re
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional

from app.models import (
    BANNED_KEYWORDS,
    DEFAULT_SEED,
    STAGE_TO_SERVICE,
    VALID_ROOT_STAGE,
    DeliveryOutcome,
    EventLogRecord,
    FeedItem,
    PostSubmission,
    SpanRecord,
    TraceDAG,
)
from app.replay_gen import ScenarioBundle

_HEX32_RE = re.compile(r"^[0-9a-f]{32}$")
_HEX16_RE = re.compile(r"^[0-9a-f]{16}$")
_HEX2_RE = re.compile(r"^[0-9a-f]{2}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16

_REQUIRED_REJECTED_STAGES = frozenset({
    "post.publish",
    "storage.write_post",
    "moderation.auto_screen",
})
_REQUIRED_DELIVERED_STAGES = frozenset({
    "post.publish",
    "storage.write_post",
    "moderation.auto_screen",
    "fanout.dispatch",
    "fanout.write_inbox",
    "feed.render",
})


@dataclass(frozen=True)
class W3CTraceContext:
    """Validated W3C Trace Context carrier fields."""

    trace_id: str
    span_id: str
    trace_flags: int = 1


@dataclass
class AsyncTaskEnvelope:
    """Async queue envelope propagating W3C `traceparent` across worker boundaries."""

    task_type: str
    payload: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)


def generate_trace_id(rng: random.Random) -> str:
    """Generate a guaranteed non-zero 128-bit lowercase hex W3C trace ID."""
    while True:
        val = rng.getrandbits(128)
        if val != 0:
            return f"{val:032x}"


def generate_span_id(rng: random.Random) -> str:
    """Generate a guaranteed non-zero 64-bit lowercase hex W3C span ID."""
    while True:
        val = rng.getrandbits(64)
        if val != 0:
            return f"{val:016x}"


def format_traceparent(ctx: W3CTraceContext) -> str:
    """Serialize a W3CTraceContext into canonical `00-<trace_id>-<span_id>-<flags>`."""
    if not _HEX32_RE.fullmatch(ctx.trace_id) or ctx.trace_id == _ZERO_TRACE_ID:
        raise ValueError(f"Invalid W3C trace_id: {ctx.trace_id!r}")
    if not _HEX16_RE.fullmatch(ctx.span_id) or ctx.span_id == _ZERO_SPAN_ID:
        raise ValueError(f"Invalid W3C span_id: {ctx.span_id!r}")
    if not isinstance(ctx.trace_flags, int) or isinstance(ctx.trace_flags, bool) or not (0 <= ctx.trace_flags <= 255):
        raise ValueError(f"Invalid W3C trace_flags: {ctx.trace_flags!r}")
    return f"00-{ctx.trace_id}-{ctx.span_id}-{ctx.trace_flags:02x}"


def parse_traceparent(header: str) -> W3CTraceContext:
    """Parse and strictly validate a W3C `traceparent` header (version 00)."""
    if not isinstance(header, str):
        raise ValueError(f"traceparent must be a string, got {type(header).__name__}")
    raw = header.strip()
    parts = raw.split("-")
    if len(parts) != 4:
        raise ValueError(f"Malformed W3C traceparent (expected 4 segments): {header!r}")
    version, trace_id, span_id, flags_hex = parts
    if version != "00":
        raise ValueError(f"Unsupported W3C traceparent version: {version!r}")
    if not _HEX32_RE.fullmatch(trace_id) or trace_id == _ZERO_TRACE_ID:
        raise ValueError(f"Invalid W3C trace_id: {trace_id!r}")
    if not _HEX16_RE.fullmatch(span_id) or span_id == _ZERO_SPAN_ID:
        raise ValueError(f"Invalid W3C span_id: {span_id!r}")
    if not _HEX2_RE.fullmatch(flags_hex):
        raise ValueError(f"Invalid W3C trace_flags: {flags_hex!r}")
    return W3CTraceContext(trace_id=trace_id, span_id=span_id, trace_flags=int(flags_hex, 16))


def inject_traceparent(carrier: dict[str, str], ctx: W3CTraceContext) -> dict[str, str]:
    """Inject canonical W3C `traceparent` header into a mutable carrier dictionary."""
    carrier["traceparent"] = format_traceparent(ctx)
    return carrier


def extract_traceparent(carrier: Mapping[str, str]) -> Optional[W3CTraceContext]:
    """Extract and validate W3C `traceparent` header from a carrier (case-insensitive)."""
    for key, value in carrier.items():
        if key.lower() == "traceparent":
            return parse_traceparent(value)
    return None


class TraceCollector:
    """Distributed span collector with complete parent-child DAG, orphan, and cycle checks."""

    def __init__(self) -> None:
        self.spans: list[SpanRecord] = []

    def record(self, span: SpanRecord) -> None:
        self.spans.append(span)

    def count_orphan_spans(self) -> int:
        """Count all spans lacking a valid ancestor chain rooted at `post.publish`."""
        return sum(len(dag.orphan_span_ids) for dag in self.build_trace_dags())

    def build_trace_dags(self) -> list[TraceDAG]:
        """Reconstruct and validate per-trace span DAGs with cycle and orphan detection."""
        grouped: dict[str, list[SpanRecord]] = {}
        for sp in self.spans:
            grouped.setdefault(sp.trace_id, []).append(sp)

        dags: list[TraceDAG] = []
        for trace_id, spans in grouped.items():
            spans_sorted = sorted(spans, key=lambda s: (s.start_ms, s.stage, s.span_id))
            span_map: dict[str, SpanRecord] = {s.span_id: s for s in spans_sorted}
            children: dict[str, list[str]] = {s.span_id: [] for s in spans_sorted}

            valid_roots: list[SpanRecord] = []
            orphan_set: set[str] = set()
            has_cycle = False

            for s in spans_sorted:
                if s.parent_span_id is None:
                    if s.stage == VALID_ROOT_STAGE:
                        valid_roots.append(s)
                    else:
                        orphan_set.add(s.span_id)
                else:
                    if s.parent_span_id == s.span_id:
                        has_cycle = True
                        orphan_set.add(s.span_id)
                    elif s.parent_span_id not in span_map:
                        orphan_set.add(s.span_id)
                    else:
                        children[s.parent_span_id].append(s.span_id)

            root_span_id = ""
            if len(valid_roots) == 1:
                root_span_id = valid_roots[0].span_id
            elif len(valid_roots) > 1:
                root_span_id = valid_roots[0].span_id
                for extra_root in valid_roots[1:]:
                    orphan_set.add(extra_root.span_id)

            # 3-color DFS over entire trace graph to detect cycles.
            color: dict[str, int] = {sid: 0 for sid in span_map}
            for start_sid in span_map:
                if color[start_sid] != 0:
                    continue
                stack: list[tuple[str, int]] = [(start_sid, 0)]
                color[start_sid] = 1
                while stack:
                    node, child_idx = stack[-1]
                    kids = children[node]
                    if child_idx < len(kids):
                        stack[-1] = (node, child_idx + 1)
                        nxt = kids[child_idx]
                        if color[nxt] == 1:
                            has_cycle = True
                        elif color[nxt] == 0:
                            color[nxt] = 1
                            stack.append((nxt, 0))
                    else:
                        color[node] = 2
                        stack.pop()

            # Reachability check from the single valid root.
            reachable: set[str] = set()
            if root_span_id:
                queue = deque([root_span_id])
                reachable.add(root_span_id)
                while queue:
                    curr = queue.popleft()
                    for nxt in children[curr]:
                        if nxt not in reachable:
                            reachable.add(nxt)
                            queue.append(nxt)
            for sid in span_map:
                if sid not in reachable:
                    orphan_set.add(sid)

            root_ref = span_map.get(root_span_id, spans_sorted[0])
            attrs = root_ref.attributes
            is_rejected = bool(attrs.get("is_rejected", False))
            mod_mode = str(attrs.get("moderation_mode", "auto_only"))
            present_stages = {s.stage for s in spans_sorted}
            if is_rejected:
                stages_ok = _REQUIRED_REJECTED_STAGES.issubset(present_stages)
            else:
                req = set(_REQUIRED_DELIVERED_STAGES)
                if mod_mode == "human_async":
                    req.add("moderation.human_callback")
                stages_ok = req.issubset(present_stages)

            min_start = min(s.start_ms for s in spans_sorted)
            max_end = max(s.start_ms + s.duration_ms for s in spans_sorted)
            orphan_ids = sorted(orphan_set)
            is_complete = bool(root_span_id) and (not has_cycle) and (len(orphan_ids) == 0) and stages_ok

            dags.append(
                TraceDAG(
                    trace_id=trace_id,
                    root_span_id=root_span_id,
                    spans=spans_sorted,
                    orphan_span_ids=orphan_ids,
                    has_cycle=has_cycle,
                    is_complete=is_complete,
                    end_to_end_ms=round(max_end - min_start, 3),
                    has_error=any(s.status == "ERROR" for s in spans_sorted),
                    author_tier=str(attrs.get("author_tier", "normal")),
                    moderation_mode=mod_mode,
                    region=str(attrs.get("region", "us-east")),
                    post_id=str(attrs.get("post_id", "")),
                    created_at_sec=int(attrs.get("created_at_sec", 0)),
                    is_rejected=is_rejected,
                )
            )
        return dags


class SocialContentPipeline:
    """Instrumented social publish -> moderation -> fanout -> feed-render pipeline.

    Propagates W3C `traceparent` across both synchronous calls and asynchronous
    moderation callback / fanout worker queues to guarantee zero orphan spans
    and 100% complete parent-child trace DAGs.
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
        """Publish a post with full W3C trace propagation across sync & async stages."""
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

        incoming_ctx = extract_traceparent(incoming_headers) if incoming_headers else None
        root_trace_id = incoming_ctx.trace_id if incoming_ctx is not None else generate_trace_id(self._rng)
        trace_flags = incoming_ctx.trace_flags if incoming_ctx is not None else 1

        pub_self = timings.get("post.publish", 12.0)
        storage_self = timings.get("storage.write_post", 18.0)
        auto_self = timings.get("moderation.auto_screen", 16.0)

        pub_span = self._emit_span(
            trace_id=root_trace_id,
            parent_span_id=None,
            stage="post.publish",
            start_ms=base_ms,
            self_time_ms=pub_self,
            duration_ms=pub_self + storage_self + auto_self,
            is_error=bool(errors.get("post.publish", False)),
            attrs=common_attrs,
        )

        # Sync child #1: primary storage write.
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

        # Sync child #2: automated content screening.
        auto_start = storage_start + storage_self
        auto_span = self._emit_span(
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
        auto_ctx = W3CTraceContext(trace_id=root_trace_id, span_id=auto_span.span_id, trace_flags=trace_flags)

        # Async boundary #1: human moderation callback queue with W3C traceparent injection.
        if submission.requires_human_review:
            headers: dict[str, str] = {}
            inject_traceparent(headers, auto_ctx)
            self._moderation_queue.append(
                AsyncTaskEnvelope(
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
                    headers=headers,
                )
            )
            return self._drain_async_queues()

        # Async boundary #2: fanout dispatch queue with W3C traceparent injection.
        headers = {}
        inject_traceparent(headers, auto_ctx)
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
                headers=headers,
            )
        )
        return self._drain_async_queues()

    def _drain_async_queues(self) -> Optional[FeedItem]:
        last_item: Optional[FeedItem] = None

        while self._moderation_queue:
            env = self._moderation_queue.popleft()
            parent_ctx = extract_traceparent(env.headers)
            if parent_ctx is None:
                raise RuntimeError("Missing W3C traceparent on moderation.human_callback envelope")

            p = env.payload
            timings = p["timings"]
            errors = p["errors"]
            common_attrs = p["common_attrs"]
            cursor_ms = p["cursor_ms"]

            human_self = timings.get("moderation.human_callback", 60.0)
            human_span = self._emit_span(
                trace_id=parent_ctx.trace_id,
                parent_span_id=parent_ctx.span_id,
                stage="moderation.human_callback",
                start_ms=cursor_ms,
                self_time_ms=human_self,
                duration_ms=human_self,
                is_error=bool(errors.get("moderation.human_callback", False)),
                attrs=common_attrs,
            )

            next_headers: dict[str, str] = {}
            inject_traceparent(
                next_headers,
                W3CTraceContext(
                    trace_id=parent_ctx.trace_id,
                    span_id=human_span.span_id,
                    trace_flags=parent_ctx.trace_flags,
                ),
            )
            self._fanout_queue.append(
                AsyncTaskEnvelope(
                    task_type="fanout.dispatch",
                    payload={
                        **p,
                        "cursor_ms": cursor_ms + human_self,
                        "moderation_status": "approved_human",
                    },
                    headers=next_headers,
                )
            )

        while self._fanout_queue:
            env = self._fanout_queue.popleft()
            parent_ctx = extract_traceparent(env.headers)
            if parent_ctx is None:
                raise RuntimeError("Missing W3C traceparent on fanout.dispatch envelope")

            p = env.payload
            submission: PostSubmission = p["submission"]
            timings = p["timings"]
            errors = p["errors"]
            common_attrs = p["common_attrs"]
            follower_viewers: tuple[str, ...] = p["follower_viewers"]
            cursor_ms = p["cursor_ms"]
            base_ms = p["base_ms"]

            disp_self = timings.get("fanout.dispatch", 15.0)
            inbox_self = timings.get("fanout.write_inbox", 20.0)
            render_self = timings.get("feed.render", 18.0)

            disp_span = self._emit_span(
                trace_id=parent_ctx.trace_id,
                parent_span_id=parent_ctx.span_id,
                stage="fanout.dispatch",
                start_ms=cursor_ms,
                self_time_ms=disp_self,
                duration_ms=disp_self + inbox_self + render_self,
                is_error=bool(errors.get("fanout.dispatch", False)),
                attrs=common_attrs,
            )
            inbox_start = cursor_ms + disp_self
            inbox_span = self._emit_span(
                trace_id=parent_ctx.trace_id,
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
                trace_id=parent_ctx.trace_id,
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
                trace_id=parent_ctx.trace_id,
            )
            self.published_posts.append(item)
            for viewer_id in follower_viewers:
                self.inboxes.setdefault(viewer_id, []).append(item)

            has_any_err = any(bool(v) for v in errors.values())
            self.deliveries.append(
                DeliveryOutcome(
                    ts_sec=submission.created_at_sec,
                    post_id=submission.post_id,
                    trace_id=parent_ctx.trace_id,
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
                        trace_id=parent_ctx.trace_id,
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
