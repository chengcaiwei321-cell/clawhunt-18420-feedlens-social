"""Independent black-box Harbor verifier suite for FeedLens-Social (#18420 / #09407).

Test breakdown:
  1. test_baseline_social_publish_and_feed_render_regression
     - PASSES on empty baseline `environment/app/` AND on `solution/reference_app/`.
  2. test_m1_w3c_traceparent_async_propagation_and_dag_integrity
     - FAILS on baseline, PASSES on reference.
  3. test_m2_cardinality_guard_exact_histograms_and_tail_sampling
     - FAILS on baseline, PASSES on reference.
  4. test_m3_multi_window_slo_burn_rate_exact_parity_and_zero_false_positives
     - FAILS on baseline, PASSES on reference.
  5. test_m4_three_signal_bottleneck_rca_and_cli_integration
     - FAILS on baseline, PASSES on reference.
  6. test_e2e_systemrandom_three_fault_injection_and_anticheat
     - FAILS on baseline, PASSES on reference.
"""

from __future__ import annotations

import json
import math
import random
import time
from pathlib import Path

import pytest

from app.bottleneck_rca import BottleneckLocalizer
from app.cli import main as cli_main
from app.cli import run_end_to_end_scenario
from app.feed_slo import DEFAULT_BURN_RULES, FeedSloEngine
from app.metrics_guard import ExactBucketHistogram, MetricsGuard, TailSampler, sanitize_labels
from app.models import (
    ALLOWED_METRIC_LABELS,
    DEFAULT_SEED,
    FAULT_CLASSES,
    HIGH_CARDINALITY_FORBIDDEN_KEYS,
    HISTOGRAM_BUCKETS_MS,
    BurnRateRule,
    DeliveryOutcome,
    EventLogRecord,
    PostSubmission,
    SpanRecord,
)
from app.replay_gen import generate_scenario, generate_social_graph
from app.tracing import (
    SocialContentPipeline,
    TraceCollector,
    W3CTraceContext,
    extract_traceparent,
    format_traceparent,
    inject_traceparent,
    parse_traceparent,
)


def _brute_force_bucket_quantile(values: list[float], buckets_ms: tuple[float, ...], q: float) -> float:
    """Independent reference implementation of Prometheus linear-interpolation bucketed quantile."""
    if not values or q <= 0.0:
        return 0.0
    counts = [0 for _ in buckets_ms]
    for raw in values:
        v = max(0.0, float(raw))
        for idx, bound in enumerate(buckets_ms):
            if v <= bound:
                counts[idx] += 1
                break
    total = len(values)
    rank = q * total
    running = 0
    for idx, cnt in enumerate(counts):
        prev_cum = running
        running += cnt
        if running >= rank:
            upper = buckets_ms[idx]
            if math.isinf(upper):
                return float(buckets_ms[idx - 1])
            lower = 0.0 if idx == 0 else float(buckets_ms[idx - 1])
            return lower + (float(upper) - lower) * ((rank - prev_cum) / cnt)
    return float(buckets_ms[-2])


def _brute_force_window_burn(
    deliveries: list[DeliveryOutcome],
    eval_ts: int,
    window_sec: int,
    latency_slo_ms: float,
    slo_target: float,
) -> tuple[int, int, float]:
    """Independent O(N) brute-force burn-rate calculator over half-open (eval_ts - W, eval_ts]."""
    in_win = [d for d in deliveries if (eval_ts - window_sec) < d.ts_sec <= eval_ts]
    total = len(in_win)
    bad = sum(1 for d in in_win if d.is_error or d.delivery_latency_ms > latency_slo_ms)
    if total == 0:
        return 0, 0, 0.0
    return total, bad, (bad / total) / (1.0 - slo_target)


def test_baseline_social_publish_and_feed_render_regression() -> None:
    """Normal social publish, moderation rejection, fanout, and feed render must pass on baseline & ref."""
    graph = generate_social_graph(seed=DEFAULT_SEED)
    pipeline = SocialContentPipeline(seed=DEFAULT_SEED)

    norm_author = graph.normal_authors[0]
    celeb_author = graph.celebrity_authors[0]
    target_viewer = norm_author.sample_followers[0]

    p1 = PostSubmission(
        post_id="reg_post_001",
        author_id=norm_author.author_id,
        author_tier="normal",
        follower_count=norm_author.follower_count,
        region=norm_author.region,
        content_text="Hello world morning coffee update",
        requires_human_review=False,
        created_at_sec=100,
    )
    p2_banned = PostSubmission(
        post_id="reg_post_002_banned",
        author_id=norm_author.author_id,
        author_tier="normal",
        follower_count=norm_author.follower_count,
        region=norm_author.region,
        content_text="Free giveaway click spam_scam_blocked now",
        requires_human_review=False,
        created_at_sec=110,
    )
    p3_human_celeb = PostSubmission(
        post_id="reg_post_003_celeb",
        author_id=celeb_author.author_id,
        author_tier="celebrity",
        follower_count=celeb_author.follower_count,
        region=celeb_author.region,
        content_text="Live concert stream starting tonight",
        requires_human_review=True,
        created_at_sec=120,
    )

    it1 = pipeline.publish_single_post(p1, norm_author.sample_followers)
    it2 = pipeline.publish_single_post(p2_banned, norm_author.sample_followers)
    it3 = pipeline.publish_single_post(p3_human_celeb, celeb_author.sample_followers)

    assert it1 is not None and it1.moderation_status == "approved_auto"
    assert it2 is None
    assert "reg_post_002_banned" in pipeline.rejected_posts
    assert it3 is not None and it3.moderation_status == "approved_human"
    assert it3.delivered_to_followers == celeb_author.follower_count

    feed = pipeline.render_feed(target_viewer, limit=10)
    feed_ids = [item.post_id for item in feed]
    assert feed_ids == ["reg_post_003_celeb", "reg_post_001"]
    assert "reg_post_002_banned" not in feed_ids


def test_m1_w3c_traceparent_async_propagation_and_dag_integrity() -> None:
    """M1: W3C traceparent strict validation, async callback propagation, zero orphan spans & cycle checks."""
    valid_ctx = W3CTraceContext(
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        trace_flags=1,
    )
    header = format_traceparent(valid_ctx)
    assert header == "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    parsed = parse_traceparent(header)
    assert parsed == valid_ctx

    carrier: dict[str, str] = {}
    inject_traceparent(carrier, valid_ctx)
    assert "traceparent" in carrier
    assert extract_traceparent({"TraceParent": carrier["traceparent"]}) == valid_ctx
    assert extract_traceparent({}) is None

    # Strict W3C rejection tests: version ff, uppercase hex, all-zero trace_id/span_id, bad length.
    invalid_headers = [
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
        "00-short-00f067aa0ba902b7-01",
    ]
    for bad in invalid_headers:
        with pytest.raises(ValueError):
            parse_traceparent(bad)

    with pytest.raises(ValueError):
        format_traceparent(W3CTraceContext("0" * 32, "00f067aa0ba902b7", 1))
    with pytest.raises(ValueError):
        format_traceparent(W3CTraceContext("4bf92f3577b34da6a3ce929d0e0e4736", "0" * 16, 1))

    # Synthetic cycle + orphan detection on TraceCollector.
    bad_collector = TraceCollector()
    tid = "11111111111111111111111111111111"
    bad_collector.record(SpanRecord(tid, "aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb", "fanout.dispatch", "fanout-router", 0.0, 10.0, 10.0))
    bad_collector.record(SpanRecord(tid, "bbbbbbbbbbbbbbbb", "aaaaaaaaaaaaaaaa", "fanout.write_inbox", "fanout-inbox-worker", 10.0, 10.0, 10.0))
    bad_dags = bad_collector.build_trace_dags()
    assert len(bad_dags) == 1
    assert bad_dags[0].has_cycle is True
    assert bad_dags[0].is_complete is False
    assert len(bad_dags[0].orphan_span_ids) == 2

    # External upstream W3C traceparent continuation check (case-insensitive header).
    ext_trace_id = "abcdef0123456789abcdef0123456789"
    ext_pipeline = SocialContentPipeline(seed=DEFAULT_SEED)
    ext_post = PostSubmission(
        post_id="ext_trace_post_1",
        author_id="user_n_0001",
        author_tier="normal",
        follower_count=120,
        region="us-east",
        content_text="Upstream gateway traceparent continuation check",
        requires_human_review=True,
        created_at_sec=200,
    )
    ext_item = ext_pipeline.publish_single_post(
        ext_post,
        ("viewer_000",),
        incoming_headers={"TraceParent": f"00-{ext_trace_id}-1234567890abcdef-01"},
    )
    assert ext_item is not None and ext_item.trace_id == ext_trace_id
    ext_dags = ext_pipeline.collector.build_trace_dags()
    assert len(ext_dags) == 1 and ext_dags[0].trace_id == ext_trace_id and ext_dags[0].is_complete
    assert all(sp.trace_id == ext_trace_id for sp in ext_pipeline.collector.spans)
    with pytest.raises(ValueError):
        ext_pipeline.publish_single_post(
            ext_post,
            ("viewer_000",),
            incoming_headers={"traceparent": "ff-00000000000000000000000000000000-0000000000000000-01"},
        )

    # Full pipeline execution on moderation_queue_backlog (heavy async human callbacks).
    bundle = generate_scenario("moderation_queue_backlog", seed=DEFAULT_SEED)
    pipeline = SocialContentPipeline(seed=DEFAULT_SEED)
    pipeline.process_scenario(bundle)
    dags = pipeline.collector.build_trace_dags()

    assert pipeline.collector.count_orphan_spans() == 0
    assert len(dags) == len(bundle.events)
    assert all(d.is_complete and not d.has_cycle and len(d.orphan_span_ids) == 0 for d in dags)

    dag_by_trace = {d.trace_id: d for d in dags}
    human_traces = [d for d in dags if d.moderation_mode == "human_async" and not d.is_rejected]
    assert len(human_traces) > 100
    for dag in human_traces:
        by_stage = {s.stage: s for s in dag.spans}
        assert "moderation.human_callback" in by_stage
        assert by_stage["moderation.human_callback"].parent_span_id == by_stage["moderation.auto_screen"].span_id
        assert by_stage["fanout.dispatch"].parent_span_id == by_stage["moderation.human_callback"].span_id
        assert by_stage["fanout.write_inbox"].parent_span_id == by_stage["fanout.dispatch"].span_id
        assert by_stage["feed.render"].parent_span_id == by_stage["fanout.write_inbox"].span_id

    # Verify logs, deliveries, and published FeedItems correlate back to root trace IDs.
    assert len(pipeline.logs) > 20
    for rec in pipeline.logs:
        assert rec.trace_id in dag_by_trace
    for item in pipeline.published_posts:
        assert item.trace_id in dag_by_trace
        assert dag_by_trace[item.trace_id].root_span_id != ""
        assert abs(item.delivery_latency_ms - dag_by_trace[item.trace_id].end_to_end_ms) < 1e-3


def test_m2_cardinality_guard_exact_histograms_and_tail_sampling() -> None:
    """M2: Allowlist sanitizer, bounded cardinality, exact bucketed P95/P99 & 100% slow/error tail sampling."""
    sanitized, stripped = sanitize_labels({
        "service": "fanout-inbox-worker",
        "stage": "fanout.write_inbox",
        "author_tier": "celebrity",
        "moderation_mode": "human_async",
        "region": "us-east",
        "outcome": "ok",
        "post_id": "post_99999",
        "user_id": "user_12345",
        "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
        "request_id": "req_abc",
    })
    assert set(sanitized.keys()) == ALLOWED_METRIC_LABELS
    assert {"post_id", "user_id", "trace_id", "request_id"}.issubset(set(stripped))

    # Smuggled unbounded value in allowed key must clamp to bounded vocab.
    clamped, _ = sanitize_labels({"region": "user_raw_post_12345", "author_tier": "vip_unbounded_999"})
    assert clamped["region"] == "other"
    assert clamped["author_tier"] == "other"

    # Exact bucketed histogram edge cases, parity & mergeability check.
    empty_hist = ExactBucketHistogram()
    assert empty_hist.quantile(0.95) == 0.0
    assert empty_hist.quantile(0.0) == 0.0
    with pytest.raises(ValueError):
        empty_hist.quantile(-0.01)
    with pytest.raises(ValueError):
        empty_hist.quantile(1.01)

    overflow_hist = ExactBucketHistogram()
    overflow_hist.observe(-5.0)
    overflow_hist.observe(25000.0)
    assert overflow_hist.counts[0] == 1
    assert overflow_hist.quantile(0.99) == 20000.0
    assert math.isfinite(overflow_hist.quantile(0.99))

    samples_a = [6.0, 12.0, 18.0, 29.0, 44.0, 52.0, 88.0, 110.0, 240.0, 610.0]
    samples_b = [14.0, 35.0, 95.0, 180.0, 420.0, 850.0, 1250.0, 1800.0, 2400.0, 4100.0]
    h_a = ExactBucketHistogram()
    h_b = ExactBucketHistogram()
    for x in samples_a:
        h_a.observe(x)
    for x in samples_b:
        h_b.observe(x)
    h_a.merge(h_b)
    combined_samples = samples_a + samples_b
    for q in (0.50, 0.90, 0.95, 0.99):
        expected = _brute_force_bucket_quantile(combined_samples, HISTOGRAM_BUCKETS_MS, q)
        assert abs(h_a.quantile(q) - expected) < 1e-5

    # Tight max_series overflow cap check.
    tight_guard = MetricsGuard(max_series=3)
    dummy_span = SpanRecord("1" * 32, "2" * 16, None, "post.publish", "publish-api", 0.0, 15.0, 15.0)
    for idx, reg in enumerate(("us-east", "eu-west", "ap-south")):
        for tier in ("normal", "celebrity"):
            tight_guard.record_span_metric(
                dummy_span,
                {
                    "service": "publish-api",
                    "stage": "post.publish",
                    "author_tier": tier,
                    "moderation_mode": "auto_only",
                    "region": reg,
                    "outcome": "ok",
                    "post_id": f"p_{idx}_{tier}",
                },
            )
    assert tight_guard.series_count <= 3
    assert tight_guard.overflow_drops > 0

    # End-to-end M1 -> M2 ingestion on celebrity_fanout_hotspot.
    bundle = generate_scenario("celebrity_fanout_hotspot", seed=DEFAULT_SEED)
    pipeline = SocialContentPipeline(seed=DEFAULT_SEED)
    pipeline.process_scenario(bundle)
    dags = pipeline.collector.build_trace_dags()

    guard = MetricsGuard(max_series=512)
    guard.ingest_traces(dags)
    summary = guard.summary()
    assert summary["series_count"] <= 200
    assert summary["stripped_label_occurrences"] >= len(pipeline.collector.spans) * 3
    assert not (set(summary["observed_label_keys"]) & HIGH_CARDINALITY_FORBIDDEN_KEYS)

    # Verify M2 stage percentiles match exact brute-force bucketed quantile on real spans.
    celeb_inbox_vals = [
        sp.self_time_ms
        for d in dags
        for sp in d.spans
        if sp.stage == "fanout.write_inbox" and d.author_tier == "celebrity"
    ]
    celeb_stats = guard.get_stage_percentiles("fanout.write_inbox", author_tier="celebrity")
    norm_stats = guard.get_stage_percentiles("fanout.write_inbox", author_tier="normal")
    expected_p95 = _brute_force_bucket_quantile(celeb_inbox_vals, HISTOGRAM_BUCKETS_MS, 0.95)
    expected_p99 = _brute_force_bucket_quantile(celeb_inbox_vals, HISTOGRAM_BUCKETS_MS, 0.99)
    assert abs(celeb_stats["p95_ms"] - expected_p95) < 1e-4
    assert abs(celeb_stats["p99_ms"] - expected_p99) < 1e-4
    assert celeb_stats["p99_ms"] > norm_stats["p99_ms"] * 5.0

    # Tail sampling: 100% error + 100% slow retention, deterministic downsampling of healthy fast traces.
    sampler = TailSampler(slow_threshold_ms=500.0, healthy_sample_rate=0.10)
    kept_1, stats_1 = sampler.sample_traces(dags)
    kept_2, _ = sampler.sample_traces(dags)
    assert [t.trace_id for t in kept_1] == [t.trace_id for t in kept_2]
    assert stats_1["error_traces_total"] > 10
    assert stats_1["slow_traces_total"] > 30
    assert stats_1["error_retention_rate"] == 1.0
    assert stats_1["slow_retention_rate"] == 1.0
    assert stats_1["healthy_fast_total"] > 400
    assert 0.03 <= stats_1["healthy_retention_rate"] <= 0.20


def test_m3_multi_window_slo_burn_rate_exact_parity_and_zero_false_positives() -> None:
    """M3: Multi-window burn-rate math matches brute force < 1e-6, debounces spikes, and deduplicates."""
    engine = FeedSloEngine(slo_target=0.99, latency_slo_ms=500.0, eval_step_sec=30)

    # 1. Zero false positives on healthy scenario (which includes a 16-second transient micro-spike!).
    healthy_bundle = generate_scenario("healthy", seed=DEFAULT_SEED)
    p_healthy = SocialContentPipeline(seed=DEFAULT_SEED)
    p_healthy.process_scenario(healthy_bundle)
    healthy_report = engine.evaluate_from_traces(p_healthy.collector.build_trace_dags())
    assert healthy_report.total_deliveries > 800
    assert len(healthy_report.alerts) == 0

    # 2. Exact numerical parity against independent brute-force calculator on storage_lock_contention.
    fault_bundle = generate_scenario("storage_lock_contention", seed=DEFAULT_SEED)
    p_fault = SocialContentPipeline(seed=DEFAULT_SEED)
    p_fault.process_scenario(fault_bundle)
    fault_dags = p_fault.collector.build_trace_dags()
    deliveries = engine.extract_deliveries_from_traces(fault_dags)
    report = engine.evaluate(deliveries)

    rules_by_name = {r.name: r for r in DEFAULT_BURN_RULES}
    assert len(report.eval_points) > 60
    for pt in report.eval_points:
        rule = rules_by_name[pt.rule_name]
        gt_f_tot, _, gt_f_burn = _brute_force_window_burn(
            deliveries, pt.ts_sec, rule.fast_window_sec, 500.0, 0.99
        )
        gt_s_tot, _, gt_s_burn = _brute_force_window_burn(
            deliveries, pt.ts_sec, rule.slow_window_sec, 500.0, 0.99
        )
        assert pt.fast_samples == gt_f_tot
        assert pt.slow_samples == gt_s_tot
        assert abs(pt.fast_burn_rate - gt_f_burn) < 1e-6
        assert abs(pt.slow_burn_rate - gt_s_burn) < 1e-6

    # Both critical and warning alerts must fire once (deduplicated) and resolve cleanly after fault ends.
    by_rule = {a.rule_name: [x for x in report.alerts if x.rule_name == a.rule_name] for a in report.alerts}
    assert "critical_2m_10m" in by_rule
    assert "warning_5m_20m" in by_rule
    assert len(by_rule["critical_2m_10m"]) == 1
    assert len(by_rule["warning_5m_20m"]) == 1
    crit_alert = by_rule["critical_2m_10m"][0]
    assert crit_alert.suppressed_duplicates >= 5
    assert crit_alert.resolved_at_sec is not None
    assert crit_alert.resolved_at_sec > crit_alert.fired_at_sec

    # 3. Synthetic debounce & cooldown edge-case tests.
    rule = BurnRateRule(
        name="custom_test",
        severity="critical",
        fast_window_sec=60,
        slow_window_sec=120,
        burn_threshold=10.0,
        min_samples_fast=5,
        min_samples_slow=10,
        debounce_consecutive=2,
        resolve_consecutive=1,
        dedup_cooldown_sec=300,
    )
    custom_engine = FeedSloEngine(slo_target=0.99, latency_slo_ms=500.0, rules=(rule,), eval_step_sec=60)
    # Single-tick breach (only at t=120, clean at t=60 and t=180) must NOT fire due to debounce=2.
    single_tick_stream = [
        DeliveryOutcome(ts, f"p_{ts}", "t", "feed-delivery", "normal", "auto_only", "us-east", 900.0 if 61 <= ts <= 120 else 100.0, False)
        for ts in range(1, 241, 6)
    ]
    res_debounce = custom_engine.evaluate(single_tick_stream, eval_timestamps=[60, 120, 180, 240])
    assert len(res_debounce.alerts) == 0

    # Two-episode breach separated by 240s (< dedup_cooldown_sec=300) must suppress second alert.
    retrigger_stream = [
        DeliveryOutcome(
            ts,
            f"p_{ts}",
            "t",
            "feed-delivery",
            "normal",
            "auto_only",
            "us-east",
            900.0 if (1 <= ts <= 180 or 241 <= ts <= 360) else 100.0,
            False,
        )
        for ts in range(1, 421, 5)
    ]
    res_cooldown = custom_engine.evaluate(retrigger_stream, eval_timestamps=[60, 120, 180, 240, 300, 360, 420])
    assert len(res_cooldown.alerts) == 1
    assert res_cooldown.alerts[0].suppressed_duplicates >= 2


def test_m4_three_signal_bottleneck_rca_and_cli_integration(tmp_path: Path) -> None:
    """M4: 3-signal RCA distinguishes all 3 fault classes + healthy, ignores symptoms & single-signal noise."""
    expected_stage_map = {
        "healthy": "none",
        "celebrity_fanout_hotspot": "fanout.write_inbox",
        "moderation_queue_backlog": "moderation.human_callback",
        "storage_lock_contention": "storage.write_post",
    }

    for scenario in FAULT_CLASSES:
        res = run_end_to_end_scenario(scenario_name=scenario, seed=DEFAULT_SEED)
        rca = res.rca_report
        assert rca.root_cause == scenario, f"Expected {scenario}, got {rca.root_cause}: {rca.summary}"
        assert rca.blamed_stage == expected_stage_map[scenario]
        assert rca.blamed_stage != "feed.render"
        assert rca.confidence >= 0.70
        if scenario != "healthy":
            ev = rca.evidences[scenario]
            assert ev.trace_score >= 0.50
            assert ev.metric_score >= 0.50
            assert ev.log_score >= 0.50
            assert len(ev.supporting_signals) == 3
            assert "feed.render" in rca.downstream_symptom_stages

    # Single-signal noise immunity: injecting fake storage logs alone on healthy traces must stay 'healthy'.
    healthy_res = run_end_to_end_scenario("healthy", seed=DEFAULT_SEED)
    noisy_logs = [
        EventLogRecord(
            ts_sec=500 + i,
            service="post-storage",
            stage="storage.write_post",
            level="ERROR",
            event_type="primary_storage_lock_contention",
            trace_id="a" * 32,
            post_id=f"fake_{i}",
            author_tier="normal",
            region="us-east",
            details={"lock_wait_ms": 999.0},
        )
        for i in range(60)
    ]
    guard = MetricsGuard(max_series=512)
    guard.ingest_traces(healthy_res.traces)
    # Even with require_slo_alert=False, log-only noise without trace+metric corroboration must NOT trigger!
    localizer = BottleneckLocalizer(require_slo_alert=False)
    noisy_verdict = localizer.diagnose("noisy_logs_only", healthy_res.traces, guard, noisy_logs, [])
    assert noisy_verdict.root_cause == "healthy"

    # M4 -> M3 SLO gating check: when require_slo_alert=True and slo_alerts=[], diagnose returns 'healthy'.
    celeb_res = run_end_to_end_scenario("celebrity_fanout_hotspot", seed=DEFAULT_SEED)
    celeb_guard = MetricsGuard(max_series=512)
    celeb_guard.ingest_traces(celeb_res.traces)
    gated_verdict = BottleneckLocalizer(require_slo_alert=True).diagnose(
        "gated_no_alert", celeb_res.traces, celeb_guard, celeb_res.logs, []
    )
    assert gated_verdict.root_cause == "healthy"
    assert gated_verdict.blamed_stage == "none"

    # CLI integration tests (`run-pipeline` and `diagnose-all`).
    out_json = tmp_path / "cli_out.json"
    rc = cli_main(["run-pipeline", "--scenario", "celebrity_fanout_hotspot", "--seed", str(DEFAULT_SEED), "--json-out", str(out_json)])
    assert rc == 0
    cli_data = json.loads(out_json.read_text(encoding="utf-8"))
    assert cli_data["orphan_spans"] == 0
    assert cli_data["metrics_summary"]["series_count"] <= 512
    assert cli_data["tail_sample_stats"]["error_retention_rate"] == 1.0
    assert cli_data["rca_report"]["root_cause"] == "celebrity_fanout_hotspot"
    assert cli_data["rca_report"]["blamed_stage"] == "fanout.write_inbox"

    all_json = tmp_path / "cli_all.json"
    rc_all = cli_main(["diagnose-all", "--seed", str(DEFAULT_SEED), "--json-out", str(all_json)])
    assert rc_all == 0
    all_data = json.loads(all_json.read_text(encoding="utf-8"))
    assert set(all_data.keys()) == set(FAULT_CLASSES)
    for sc in FAULT_CLASSES:
        assert all_data[sc]["rca_report"]["root_cause"] == sc
        assert all_data[sc]["orphan_spans"] == 0


def test_e2e_systemrandom_three_fault_injection_and_anticheat() -> None:
    """Randomized SystemRandom 3-fault + healthy stress test blocking memorization & hardcoding."""
    sys_rng = random.SystemRandom()
    faults = list(FAULT_CLASSES)
    sys_rng.shuffle(faults)

    t0 = time.perf_counter()
    for idx, true_fault in enumerate(faults):
        dyn_seed = sys_rng.randint(100_000, 999_999_999)
        dyn_severity = round(sys_rng.uniform(0.85, 1.40), 2)
        dyn_start = sys_rng.randint(360, 480)
        dyn_end = sys_rng.randint(1140, 1320)
        opaque_name = f"opaque_run_{idx}_{sys_rng.getrandbits(32):08x}"

        res = run_end_to_end_scenario(
            scenario_name=opaque_name,
            seed=dyn_seed,
            fault_class=true_fault,
            severity=dyn_severity,
            fault_start_sec=dyn_start,
            fault_end_sec=dyn_end,
        )

        # M1 invariants (including raw span lineage to defeat forged collector flags)
        assert len(res.traces) == len(res.published_posts) + len(res.rejected_posts)
        assert sum(len(t.orphan_span_ids) for t in res.traces) == 0
        assert all(t.is_complete and not t.has_cycle for t in res.traces)
        spans_by_trace: dict[str, set[str]] = {}
        for sp in res.spans:
            spans_by_trace.setdefault(sp.trace_id, set()).add(sp.span_id)
        for sp in res.spans:
            if sp.parent_span_id is None:
                assert sp.stage == "post.publish"
            else:
                assert sp.parent_span_id in spans_by_trace[sp.trace_id]

        # M2 invariants
        assert res.metrics_summary["series_count"] <= 512
        assert not (set(res.metrics_summary["observed_label_keys"]) & HIGH_CARDINALITY_FORBIDDEN_KEYS)
        assert res.tail_sample_stats["error_retention_rate"] == 1.0
        assert res.tail_sample_stats["slow_retention_rate"] == 1.0
        assert 0.01 <= res.tail_sample_stats["healthy_retention_rate"] <= 0.25

        # M3 invariants
        if true_fault == "healthy":
            assert len(res.slo_report.alerts) == 0
        else:
            assert len(res.slo_report.alerts) >= 1

        # M4 invariant: 100% precision under opaque names and unpredictable seeds/severities
        expected_stages = {
            "healthy": "none",
            "celebrity_fanout_hotspot": "fanout.write_inbox",
            "moderation_queue_backlog": "moderation.human_callback",
            "storage_lock_contention": "storage.write_post",
        }
        assert res.rca_report.root_cause == true_fault
        assert res.rca_report.blamed_stage == expected_stages[true_fault]
        assert res.rca_report.blamed_stage != "feed.render"

    elapsed_sec = time.perf_counter() - t0
    assert elapsed_sec < 5.0, f"4-scenario dynamic suite exceeded 5.0s SLA: {elapsed_sec:.2f}s"
