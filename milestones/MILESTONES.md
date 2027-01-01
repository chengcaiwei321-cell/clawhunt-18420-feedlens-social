# FeedLens-Social Milestones & Coupled Dependency DAG (`#18420` / `#09407`)

FeedLens-Social decomposes production observability engineering for a social-content pipeline (`publish -> moderation -> fanout -> feed-render`) into **4 tightly coupled sequential milestones (`M1 -> M2 -> M3 -> M4`)**.

## Dependency DAG

```mermaid
flowchart TD
    M0["M0 Baseline: Working publish / moderation / fanout / feed-render<br/>(zero-regression baseline)"]
    M1["M1 tracing.py<br/>W3C traceparent sync + async propagation<br/>Zero orphan spans & complete DAGs"]
    M2["M2 metrics_guard.py<br/>Allowlist label cardinality guard<br/>Exact bucketed P95/P99 & 100% tail sampling"]
    M3["M3 feed_slo.py<br/>Multi-window (fast + slow) SLO burn-rate alerting<br/>Debounce + dedup (< 1e-6 parity, 0 FP)"]
    M4["M4 bottleneck_rca.py + cli.py<br/>3-signal (Trace + Metrics + Logs) root-cause localizer<br/>Isolates 3 fault classes without blaming symptoms"]

    M0 --> M1
    M1 -->|Complete TraceDAGs & correlated trace_id| M2
    M1 -->|Complete end-to-end delivery traces| M3
    M2 -->|Tail-sampled traces & sanitized stage P99| M3
    M1 -->|Stage self-time critical-path spans| M4
    M2 -->|Sanitized tier/stage P99 & 100% slow/error traces| M4
    M3 -->|Debounced multi-window SLO burn alerts| M4
```

## Milestone Specifications & Checkpoints

| Milestone | Primary Modules | Depends On | Checkpoint Suite | Core Coupling & Acceptance Criteria |
| --- | --- | --- | --- | --- |
| **M1** | `app/tracing.py` | Baseline | `milestones/checkpoints/test_m1.py` | Strict W3C `traceparent` (`00-<32hex>-<16hex>-<2hex>`) propagation across sync publish + async moderation/fanout queues; 0 orphan spans, cycle detection, 0 regression on normal publish/render. |
| **M2** | `app/metrics_guard.py` | `M1` | `milestones/checkpoints/test_m2.py` | Allowlist sanitizer strips `post_id`/`user_id`/`trace_id`, clamps out-of-vocab labels, caps series at `max_series`; exact Prometheus bucketed P95/P99; 100% slow/error tail retention + healthy downsampling. |
| **M3** | `app/feed_slo.py` | `M1`, `M2` | `milestones/checkpoints/test_m3.py` | Half-open `(t - W, t]` multi-window (fast + slow) burn-rate evaluation matching brute-force ground truth within `< 1e-6`; debounce + cooldown dedup; 0 false positives on transient spikes. |
| **M4** | `app/bottleneck_rca.py`, `app/cli.py` | `M1`, `M2`, `M3` | `milestones/checkpoints/test_m4.py` | 3-signal (Trace self-time + M2 stage metrics + structured event logs) RCA gated by M3 SLO alerts; 100% precision across `celebrity_fanout_hotspot`, `moderation_queue_backlog`, `storage_lock_contention`, and `healthy`; never blames downstream `feed.render`. |
