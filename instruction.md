# FeedLens-Social: Observability Engineering Task (`#18420` / `#09407`)

## 1. Scenario & Problem Statement

You are the Staff Observability Engineer for **FeedLens-Social**, a high-throughput social-content publishing and timeline delivery platform executing the following 7-stage pipeline:

```text
post.publish -> storage.write_post -> moderation.auto_screen
             -> [moderation.human_callback (async when requires_human_review=True)]
             -> fanout.dispatch (async) -> fanout.write_inbox -> feed.render
```

The baseline codebase under `/app/app` (`environment/app/` in the repository) **already executes functional post publishing, content moderation filtering, follower fanout, and newest-first feed rendering**, and MUST keep 100% zero-regression compatibility on normal publishing and feed rendering.

However, production incidents currently suffer from **4 tightly coupled observability blind spots**:
1. **Broken Async Distributed Tracing (`app/tracing.py`)**: W3C `traceparent` headers are neither strictly validated nor propagated across asynchronous moderation callback and fanout worker queues, causing detached orphan spans and fragmented trace DAGs.
2. **High-Cardinality Metrics Explosion & Blind Head Sampling (`app/metrics_guard.py`)**: Raw `post_id`, `user_id`, and `trace_id` values are inserted directly as metric labels (unbounded series explosion), latency percentiles return raw averages instead of exact bucketed quantiles, and naive uniform head sampling drops ~90% of slow and error traces.
3. **Missing Multi-Window Feed-Delivery SLO Burn-Rate Alerting (`app/feed_slo.py`)**: Single-event alerts flood on transient jitter without fast+slow multi-window error-budget burn-rate equations, debounce, or cooldown deduplication.
4. **Symptom-Blaming Root-Cause Localization (`app/bottleneck_rca.py` + `app/cli.py`)**: Naive downstream latency heuristics blame `feed.render` instead of correlating all three signals (**Trace self-time DAGs + Sanitized Stage Metrics + Structured Event Logs**, gated by **SLO Burn-Rate Alerts**) to isolate the real upstream bottleneck among 3 production fault classes:
   - `celebrity_fanout_hotspot` (`fanout.write_inbox`)
   - `moderation_queue_backlog` (`moderation.human_callback`)
   - `storage_lock_contention` (`storage.write_post`)

---

## 2. Repository Structure & Editable Scope

Inspect `/app/app/`:
- `app/__init__.py` — Public package exports.
- `app/models.py` — Shared domain dataclasses, constants, stage names, `ALLOWED_METRIC_LABELS`, `BOUNDED_LABEL_VOCAB`, and `HISTOGRAM_BUCKETS_MS`. **Do not alter schemas or constants incompatibly.**
- `app/replay_gen.py` — Deterministic workload & fault-injection scenario generator (`DEFAULT_SEED = 202618420`). **Do not hardcode scenario data or alter fault physics.**
- `app/tracing.py` — **Milestone M1** target.
- `app/metrics_guard.py` — **Milestone M2** target.
- `app/feed_slo.py` — **Milestone M3** target.
- `app/bottleneck_rca.py` & `app/cli.py` — **Milestone M4** targets.

---

## 3. Coupled Milestone Specifications (`M1 -> M2 -> M3 -> M4`)

### Milestone M1: W3C `traceparent` Sync + Async Propagation & Span DAG Integrity (`app/tracing.py`)

1. **Strict W3C Trace Context Level 1 (`version=00`)**:
   - `format_traceparent(ctx: W3CTraceContext) -> str` MUST emit `00-<32-lowercase-hex-trace_id>-<16-lowercase-hex-span_id>-<2-lowercase-hex-flags>` and raise `ValueError` for invalid hex, uppercase characters, all-zero `trace_id` (`"0" * 32`), all-zero `span_id` (`"0" * 16`), or out-of-range flags (`not (0 <= trace_flags <= 255)`).
   - `parse_traceparent(header: str) -> W3CTraceContext` MUST strictly enforce version `"00"` (reject `"ff"`, `"01"`, etc.), exact 4 dash-separated fields, lowercase hex lengths (`32`, `16`, `2`), and non-zero `trace_id`/`span_id`; raise `ValueError` otherwise.
   - `inject_traceparent(carrier, ctx)` injects canonical `"traceparent"` into `carrier`.
   - `extract_traceparent(carrier)` performs case-insensitive lookup for `"traceparent"`, returning `None` if absent and raising `ValueError` if present and malformed.
   - `generate_trace_id(rng)` and `generate_span_id(rng)` MUST never emit all-zero IDs.
2. **Async Queue Propagation in `SocialContentPipeline`**:
   - Maintain 100% zero regression on `publish_single_post()` and `render_feed()` (normal posts appear newest-first `(-published_at_sec, post_id)`; posts matching `BANNED_KEYWORDS` are rejected and excluded from follower feeds; `requires_human_review=True` posts finish with `moderation_status="approved_human"`).
   - Propagate W3C `traceparent` via `AsyncTaskEnvelope.headers` across BOTH `_moderation_queue` and `_fanout_queue` so every non-rejected post produces ONE unified trace tree rooted at `post.publish`:
     - `storage.write_post` and `moderation.auto_screen` have `parent_span_id = post.publish.span_id`.
     - If `requires_human_review`: `moderation.human_callback` has `parent_span_id = moderation.auto_screen.span_id`, and `fanout.dispatch` has `parent_span_id = moderation.human_callback.span_id`.
     - Otherwise: `fanout.dispatch` has `parent_span_id = moderation.auto_screen.span_id`.
     - `fanout.write_inbox` has `parent_span_id = fanout.dispatch.span_id`, and `feed.render` has `parent_span_id = fanout.write_inbox.span_id`.
   - Correlate `FeedItem.trace_id`, `DeliveryOutcome.trace_id`, and `EventLogRecord.trace_id` to the root `post.publish` `trace_id`.
3. **Complete DAG, Orphan, and Cycle Validation in `TraceCollector`**:
   - Only `post.publish` is a valid root stage (`parent_span_id is None`). Any span with `parent_span_id is None` whose `stage != "post.publish"`, any duplicate root, any span whose `parent_span_id` is missing from the same trace, or any span unreachable from the single valid root MUST be listed in `TraceDAG.orphan_span_ids`.
   - Detect cycles (including self-loops and multi-node cycles) and set `TraceDAG.has_cycle = True`, `TraceDAG.is_complete = False`.
   - Verify expected lifecycle stages are present before setting `TraceDAG.is_complete = True`.
   - `count_orphan_spans()` MUST return `0` across complete pipeline executions.

### Milestone M2: Allowlist Cardinality Guard, Exact Bucketed Histograms & Tail Sampling (`app/metrics_guard.py`)

Depends on **M1** (`TraceDAG` ingestion and trace-level sampling decisions).

1. **Strict Allowlist Label Sanitizer (`sanitize_labels`)**:
   - Permit ONLY keys in `ALLOWED_METRIC_LABELS` (`service`, `stage`, `author_tier`, `moderation_mode`, `region`, `outcome`).
   - Strip and report all other keys (including `post_id`, `user_id`, `author_id`, `trace_id`, `request_id`).
   - Clamp any out-of-vocabulary value for an allowlisted key against `BOUNDED_LABEL_VOCAB` to `"overflow"` (`service`/`stage`) or `"other"` (all other keys).
2. **Hard Cardinality Cap (`MetricsGuard`)**:
   - Track `stripped_label_occurrences` and enforce `series_count <= max_series` strictly by folding excess distinct label combinations into an overflow series and incrementing `overflow_drops`.
   - `ingest_traces(traces)` MUST ingest M1 `TraceDAG` spans (even when raw attributes include `post_id`, `user_id`, `trace_id`) with zero forbidden keys stored and bounded series count.
   - `get_stage_percentiles(stage, author_tier=None, metric_kind="self_time")` merges matching series histograms bucket-by-bucket and returns `count`, `p50_ms`, `p95_ms`, `p99_ms`, and `error_rate`.
3. **Exact Bucketed Histogram Quantiles (`ExactBucketHistogram`)**:
   - Maintain fixed ascending upper bounds `HISTOGRAM_BUCKETS_MS` terminating in `+inf` (`O(len(buckets))` constant memory).
   - Implement exact Prometheus linear-interpolation bucketed quantile `quantile(q)` for `q in [0.0, 1.0]`:
     - If `total_count == 0` or `q == 0.0`, return `0.0`.
     - Let `rank = q * total_count` and let `idx` be the first bucket with cumulative count `C[idx] >= rank`.
     - If `buckets_ms[idx]` is `+inf`, return `buckets_ms[idx - 1]`.
     - Otherwise return `lower + (upper - lower) * ((rank - prev_cum) / bucket_count)`, where `lower = 0.0` if `idx == 0` else `buckets_ms[idx - 1]`.
   - Support exact element-wise `merge(other)` for matching bucket boundaries.
4. **Trace-Level Tail Sampling (`TailSampler`)**:
   - Retain **100%** of traces with `has_error` or any span having `status == "ERROR"` (`error_retention_rate == 1.0`).
   - Retain **100%** of non-error slow traces with `end_to_end_ms >= slow_threshold_ms` (`slow_retention_rate == 1.0`).
   - Deterministically downsample healthy fast traces using SHA-256 of `trace_id` at `healthy_sample_rate` (default `0.10`), preventing both slow/error blindness and keep-all-traces cheats.

### Milestone M3: Multi-Window Feed-Delivery SLO Burn-Rate Alerting (`app/feed_slo.py`)

Depends on **M1 + M2**.

1. **Exact Half-Open Sliding-Window Math**:
   - Error budget is `B = 1.0 - slo_target` (default `slo_target = 0.99`, `B = 0.01`).
   - A `DeliveryOutcome` is bad iff `is_error == True` OR `delivery_latency_ms > latency_slo_ms` (default `500.0`).
   - For evaluation timestamp `t` and window `W` seconds, evaluate exact events in `(t - W, t]` (half-open: `t - W < ts_sec <= t`).
   - `error_ratio = bad / total` (or `0.0` if `total == 0`); `burn_rate = error_ratio / B`.
   - Computed `fast_burn_rate` and `slow_burn_rate` on every `SloEvaluationPoint` MUST match brute-force ground truth within `< 1e-6`.
2. **Multi-Window Gating, Debounce, Deduplication & Resolution**:
   - A rule's `raw_triggered` is `True` iff BOTH windows meet sample minimums (`fast_samples >= min_samples_fast`, `slow_samples >= min_samples_slow`) AND BOTH exceed threshold (`fast_burn_rate >= burn_threshold` AND `slow_burn_rate >= burn_threshold`).
   - Require `debounce_consecutive` consecutive `raw_triggered` ticks before firing a new `SloAlert` (eliminating single-tick spikes and guaranteeing **0 false positives** on healthy streams with transient 16-second micro-spikes).
   - While an alert is active or within `dedup_cooldown_sec` of the last fired timestamp for `(service, rule_name)`, suppress duplicates and increment `suppressed_duplicates`.
   - Mark `resolved_at_sec = tick` after `resolve_consecutive` consecutive clean ticks.
   - `evaluate_from_traces(traces)` extracts `DeliveryOutcome`s directly from complete non-rejected M1 `TraceDAG`s.

### Milestone M4: Correlated 3-Signal Bottleneck Localizer & CLI (`app/bottleneck_rca.py`, `app/cli.py`)

Depends on **M1 + M2 + M3**.

1. **3-Signal Root-Cause Correlation (`BottleneckLocalizer.diagnose`)**:
   - Correlate:
     1. **M1 Trace self-time critical-path signals** (excluding downstream symptom `feed.render`; stratified by `author_tier` to distinguish celebrity fanout vs cross-tier storage locks, and requiring linked async `moderation.human_callback` spans).
     2. **M2 Sanitized stage/tier P99 & error-rate metrics** from `MetricsGuard`.
     3. **Structured Event Logs** (`fanout_shard_hot`/`celebrity_inbox_backpressure`, `moderation_queue_depth_high`/`human_review_worker_lag`, `primary_storage_lock_contention`/`db_lock_wait_timeout`/`tx_retry_exhausted`).
   - Require multi-signal corroboration (at least 2 active signals; penalize single-signal noise so fake log bursts alone on healthy traces MUST still diagnose `"healthy"`).
   - Gate incident verdicts on active M3 SLO burn-rate alerts when `require_slo_alert=True`.
   - Achieve **100% precision** across `"healthy"` (`blamed_stage="none"`), `"celebrity_fanout_hotspot"` (`"fanout.write_inbox"`), `"moderation_queue_backlog"` (`"moderation.human_callback"`), and `"storage_lock_contention"` (`"storage.write_post"`), even under unpredictable `random.SystemRandom()` seeds, severities, and opaque `scenario_name` tokens.
   - NEVER blame downstream symptom stage `"feed.render"`; instead list affected downstream stages in `downstream_symptom_stages`.
2. **CLI Integration (`app/cli.py`)**:
   - Provide `run_end_to_end_scenario(...)`, `summarize_result(...)`, and `main(argv)` supporting `run-pipeline --scenario ... --seed ... --json-out ...` and `diagnose-all`.

---

## 4. Verification & Performance Targets

- All 6 tests in `tests/test_outputs.py` and all 4 milestone checkpoints in `milestones/checkpoints/test_m1.py..test_m4.py` MUST pass (`reward=1`).
- End-to-end 4-scenario dynamic suite MUST finish within `< 5.0 s` and `< 128 MB` RSS.
- Zero orphan spans, `series_count <= 512`, `error_retention_rate == 1.0`, `slow_retention_rate == 1.0`, `healthy_retention_rate <= 0.25`, SLO burn-rate numerical error `< 1e-6`, `0` false positives on healthy streams, and `100%` RCA precision.
