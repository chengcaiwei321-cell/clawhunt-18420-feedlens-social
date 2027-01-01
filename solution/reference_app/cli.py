"""CLI entrypoint and end-to-end orchestrator for FeedLens-Social (#18420 / #09407)."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any, Optional

from app.bottleneck_rca import BottleneckLocalizer
from app.feed_slo import FeedSloEngine
from app.metrics_guard import MetricsGuard, TailSampler
from app.models import DEFAULT_SEED, FAULT_CLASSES, PipelineRunResult
from app.replay_gen import generate_scenario
from app.tracing import SocialContentPipeline


def run_end_to_end_scenario(
    scenario_name: str,
    seed: int = DEFAULT_SEED,
    fault_class: Optional[str] = None,
    severity: float = 1.0,
    fault_start_sec: int = 420,
    fault_end_sec: int = 1260,
) -> PipelineRunResult:
    """Run one complete FeedLens-Social scenario across M1 -> M2 -> M3 -> M4."""
    bundle = generate_scenario(
        scenario_name=scenario_name,
        seed=seed,
        fault_class=fault_class,
        severity=severity,
        fault_start_sec=fault_start_sec,
        fault_end_sec=fault_end_sec,
    )
    pipeline = SocialContentPipeline(seed=seed)
    feed_views = pipeline.process_scenario(bundle)
    traces = pipeline.collector.build_trace_dags()

    guard = MetricsGuard(max_series=512)
    guard.ingest_traces(traces)
    sampler = TailSampler(slow_threshold_ms=500.0, healthy_sample_rate=0.10)
    sampled_traces, sample_stats = sampler.sample_traces(traces)

    slo_engine = FeedSloEngine(slo_target=0.99, latency_slo_ms=500.0)
    slo_report = slo_engine.evaluate_from_traces(traces)

    localizer = BottleneckLocalizer(slow_threshold_ms=500.0, require_slo_alert=True)
    rca = localizer.diagnose(
        scenario_name=scenario_name,
        traces=sampled_traces,
        metrics_guard=guard,
        logs=pipeline.logs,
        slo_alerts=slo_report.alerts,
    )

    return PipelineRunResult(
        scenario_name=scenario_name,
        published_posts=pipeline.published_posts,
        rejected_posts=pipeline.rejected_posts,
        feed_views=feed_views,
        spans=pipeline.collector.spans,
        traces=traces,
        logs=pipeline.logs,
        deliveries=pipeline.deliveries,
        metrics_summary=guard.summary(),
        tail_sample_stats=sample_stats,
        slo_report=slo_report,
        rca_report=rca,
    )


def summarize_result(res: PipelineRunResult) -> dict[str, Any]:
    """Serialize key observability metrics & RCA verdict for CLI output."""
    return {
        "scenario_name": res.scenario_name,
        "published_count": len(res.published_posts),
        "rejected_count": len(res.rejected_posts),
        "span_count": len(res.spans),
        "trace_count": len(res.traces),
        "complete_traces": sum(1 for t in res.traces if t.is_complete),
        "orphan_spans": sum(len(t.orphan_span_ids) for t in res.traces),
        "metrics_summary": res.metrics_summary,
        "tail_sample_stats": res.tail_sample_stats,
        "slo_alert_count": len(res.slo_report.alerts),
        "slo_alerts": [asdict(a) for a in res.slo_report.alerts],
        "rca_report": asdict(res.rca_report),
    }


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="app.cli", description="FeedLens-Social Observability CLI")
    sub = parser.add_subparsers(dest="command")

    p_run = sub.add_parser("run-pipeline", help="Run a single social observability scenario")
    p_run.add_argument("--scenario", choices=list(FAULT_CLASSES), default="healthy")
    p_run.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p_run.add_argument("--severity", type=float, default=1.0)
    p_run.add_argument("--json-out", type=str, default="")

    p_all = sub.add_parser("diagnose-all", help="Run all 4 standard scenarios and output RCA verdicts")
    p_all.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p_all.add_argument("--json-out", type=str, default="")

    args = parser.parse_args(argv)
    if args.command == "run-pipeline":
        payload = summarize_result(run_end_to_end_scenario(args.scenario, seed=args.seed, severity=args.severity))
    elif args.command == "diagnose-all":
        payload = {
            name: summarize_result(run_end_to_end_scenario(name, seed=args.seed))
            for name in FAULT_CLASSES
        }
    else:
        parser.print_help()
        return 0

    rendered = json.dumps(payload, indent=2)
    if getattr(args, "json_out", ""):
        Path(args.json_out).write_text(rendered + "\n", encoding="utf-8", newline="\n")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
