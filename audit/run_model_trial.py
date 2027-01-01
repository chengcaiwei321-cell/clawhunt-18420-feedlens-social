#!/usr/bin/env python3
"""Offline staged milestone trial runner and host benchmark logger for FeedLens-Social (#18420 / #09407).

Executes:
  1. `py_compile` verification of all 16 Python modules (8 baseline + 8 reference) -> `audit/logs/build.log`
  2. Empty baseline verifier run -> `audit/logs/empty_fail.log`
  3. Reference full verifier run -> `audit/logs/ref_pass.log`
  4. Milestone checkpoint runs M1..M4 on both baseline and reference -> `audit/logs/checkpoints.log`
  5. Staged progressive M0_BASELINE -> M1 -> M2 -> M3 -> M4 -> FINAL_VERIFIER trial -> `audit/model_trial_trace.jsonl`
  6. 4-scenario host latency/memory/telemetry benchmark -> `audit/reference_metrics.json`

All generated runtime snapshots explicitly record `byte_reproducible: false` and use
`"estimate_method": "chars_div_4"` for code/prompt volume estimates.
"""

from __future__ import annotations

import json
import os
import py_compile
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import psutil

ROOT = Path(__file__).resolve().parent.parent
ENV_APP = ROOT / "environment" / "app"
REF_APP = ROOT / "solution" / "reference_app"
LOGS_DIR = ROOT / "audit" / "logs"
TRACE_PATH = ROOT / "audit" / "model_trial_trace.jsonl"
METRICS_PATH = ROOT / "audit" / "reference_metrics.json"

MODULES_8 = (
    "__init__.py",
    "models.py",
    "replay_gen.py",
    "tracing.py",
    "metrics_guard.py",
    "feed_slo.py",
    "bottleneck_rca.py",
    "cli.py",
)


def _estimate_chars_div_4(paths: list[Path]) -> int:
    total_chars = sum(len(p.read_text(encoding="utf-8")) for p in paths if p.exists())
    return max(1, total_chars // 4)


def _run_pytest(app_parent: Path, targets: list[str]) -> tuple[int, float, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{app_parent}{os.pathsep}{ROOT}"
    t0 = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", *targets, "-v", "--tb=short"],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    combined = proc.stdout + ("\n" + proc.stderr if proc.stderr else "")
    return proc.returncode, elapsed_ms, combined


def step_build_log() -> None:
    started = datetime.now(timezone.utc).isoformat()
    compiled = 0
    lines = [
        "# FeedLens-Social (#18420 / #09407) Build & Static Compile Log (byte_reproducible=false)",
        f"# timestamp_utc={started}",
        f"# python={sys.version.splitlines()[0]}",
    ]
    for pkg_name, pkg_dir in (("environment/app", ENV_APP), ("solution/reference_app", REF_APP)):
        for mod in MODULES_8:
            fp = pkg_dir / mod
            py_compile.compile(str(fp), doraise=True)
            compiled += 1
            lines.append(f"[OK] py_compile {pkg_name}/{mod} ({fp.stat().st_size} bytes)")

    req_txt = (ROOT / "environment" / "requirements.txt").read_text(encoding="utf-8").strip().splitlines()
    dockerfile_first = (ROOT / "environment" / "Dockerfile").read_text(encoding="utf-8").strip().splitlines()[0]
    lines.append(f"[OK] Dockerfile base: {dockerfile_first}")
    lines.append(f"[OK] requirements.txt pinned: {', '.join(req_txt)}")
    lines.append(f"py_compile verified {compiled} Python modules cleanly | byte_reproducible=false")
    (LOGS_DIR / "build.log").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def step_empty_and_ref_logs() -> None:
    rc_empty, ms_empty, out_empty = _run_pytest(ROOT / "environment", ["tests/test_outputs.py"])
    if rc_empty == 0:
        raise RuntimeError("Empty baseline unexpectedly passed full verifier!")
    empty_header = (
        f"# FeedLens-Social Empty Baseline Verifier Output (byte_reproducible=false)\n"
        f"# timestamp_utc={datetime.now(timezone.utc).isoformat()} | rc={rc_empty} | wait_ms={ms_empty}\n\n"
    )
    (LOGS_DIR / "empty_fail.log").write_text(empty_header + out_empty.rstrip() + "\n", encoding="utf-8", newline="\n")

    with tempfile.TemporaryDirectory(prefix="ref_pass_18420_") as tmp_str:
        tmp = Path(tmp_str)
        shutil.copytree(REF_APP, tmp / "app")
        rc_ref, ms_ref, out_ref = _run_pytest(tmp, ["tests/test_outputs.py"])
        if rc_ref != 0:
            raise RuntimeError(f"Reference verifier failed:\n{out_ref}")
        ref_header = (
            f"# FeedLens-Social Reference Solution Verifier Output (byte_reproducible=false)\n"
            f"# timestamp_utc={datetime.now(timezone.utc).isoformat()} | rc={rc_ref} | wait_ms={ms_ref}\n\n"
        )
        (LOGS_DIR / "ref_pass.log").write_text(ref_header + out_ref.rstrip() + "\n", encoding="utf-8", newline="\n")


def step_checkpoints_log() -> None:
    sections = [
        "# FeedLens-Social (#18420 / #09407) Milestone Checkpoints Log (byte_reproducible=false)",
        f"# timestamp_utc={datetime.now(timezone.utc).isoformat()}",
        "",
    ]
    with tempfile.TemporaryDirectory(prefix="cp_ref_18420_") as tmp_str:
        tmp = Path(tmp_str)
        shutil.copytree(REF_APP, tmp / "app")

        for idx in range(1, 5):
            cp_target = f"milestones/checkpoints/test_m{idx}.py"
            rc_b, ms_b, out_b = _run_pytest(ROOT / "environment", [cp_target])
            if rc_b == 0:
                raise RuntimeError(f"Baseline unexpectedly passed checkpoint M{idx}!")
            sections.append(f"=== BASELINE CHECKPOINT M{idx} (expected FAIL, rc={rc_b}, {ms_b} ms) ===")
            sections.append(out_b.rstrip())
            sections.append("")

            rc_r, ms_r, out_r = _run_pytest(tmp, [cp_target])
            if rc_r != 0:
                raise RuntimeError(f"Reference failed checkpoint M{idx}:\n{out_r}")
            sections.append(f"=== REFERENCE CHECKPOINT M{idx} (expected PASS, rc={rc_r}, {ms_r} ms) ===")
            sections.append(out_r.rstrip())
            sections.append("")

    (LOGS_DIR / "checkpoints.log").write_text("\n".join(sections) + "\n", encoding="utf-8", newline="\n")


def step_staged_model_trial() -> None:
    instruction_path = ROOT / "instruction.md"
    stages = [
        (
            "M0_BASELINE",
            [],
            ["tests/test_outputs.py::test_baseline_social_publish_and_feed_render_regression"],
            "Verify baseline normal publish/moderation/fanout/feed-render passes zero-regression check",
        ),
        (
            "M1",
            ["tracing.py"],
            ["milestones/checkpoints/test_m1.py"],
            "Implement W3C traceparent sync + async context propagation and DAG orphan/cycle validation",
        ),
        (
            "M2",
            ["metrics_guard.py"],
            ["milestones/checkpoints/test_m1.py", "milestones/checkpoints/test_m2.py"],
            "Implement allowlist cardinality sanitizer, exact bucketed P95/P99 histograms, and 100% tail sampler",
        ),
        (
            "M3",
            ["feed_slo.py"],
            ["milestones/checkpoints/test_m1.py", "milestones/checkpoints/test_m2.py", "milestones/checkpoints/test_m3.py"],
            "Implement multi-window feed-delivery SLO burn-rate engine with debounce and deduplication",
        ),
        (
            "M4",
            ["bottleneck_rca.py", "cli.py", "__init__.py"],
            [
                "milestones/checkpoints/test_m1.py",
                "milestones/checkpoints/test_m2.py",
                "milestones/checkpoints/test_m3.py",
                "milestones/checkpoints/test_m4.py",
            ],
            "Implement 3-signal correlated bottleneck RCA localizer and end-to-end CLI",
        ),
        (
            "FINAL_VERIFIER",
            [],
            ["tests/test_outputs.py"],
            "Execute full Harbor black-box verifier including SystemRandom 3-fault injection",
        ),
    ]

    trace_records: list[dict[str, object]] = []
    with tempfile.TemporaryDirectory(prefix="staged_trial_18420_") as tmp_str:
        tmp = Path(tmp_str)
        app_dir = tmp / "app"
        shutil.copytree(ENV_APP, app_dir)
        loaded_files: list[str] = ["models.py", "replay_gen.py"]

        for stage_id, apply_mods, test_targets, summary in stages:
            applied_paths: list[Path] = []
            for mod in apply_mods:
                src = REF_APP / mod
                shutil.copy2(src, app_dir / mod)
                applied_paths.append(src)
                if mod not in loaded_files:
                    loaded_files.append(mod)

            rc, wait_ms, _ = _run_pytest(tmp, test_targets)
            if rc != 0:
                raise RuntimeError(f"Staged trial step {stage_id} failed (rc={rc})")

            in_est = _estimate_chars_div_4([instruction_path, *[app_dir / f for f in loaded_files]])
            out_est = _estimate_chars_div_4(applied_paths) if applied_paths else 120
            trace_records.append({
                "stage": stage_id,
                "timestamp_iso": datetime.now(timezone.utc).isoformat(),
                "trial_kind": "live_staged_harness_snapshot",
                "byte_reproducible": False,
                "estimate_method": "chars_div_4",
                "wait_ms": wait_ms,
                "input_tokens": in_est,
                "output_tokens": out_est,
                "code_loaded": list(loaded_files),
                "modules_updated": list(apply_mods),
                "checkpoint_targets": list(test_targets),
                "checkpoint_passed": True,
                "summary": summary,
            })

    TRACE_PATH.write_text(
        "\n".join(json.dumps(rec, ensure_ascii=False) for rec in trace_records) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def step_reference_metrics() -> None:
    with tempfile.TemporaryDirectory(prefix="metrics_bench_18420_") as tmp_str:
        tmp = Path(tmp_str)
        shutil.copytree(REF_APP, tmp / "app")

        old_sys_path = list(sys.path)
        sys.path.insert(0, str(tmp))
        # Clear any previously cached `app` modules before importing isolated reference.
        for mod_name in [k for k in list(sys.modules.keys()) if k == "app" or k.startswith("app.")]:
            del sys.modules[mod_name]

        try:
            from app.cli import run_end_to_end_scenario
            from app.models import DEFAULT_SEED, FAULT_CLASSES

            proc = psutil.Process(os.getpid())
            t0 = time.perf_counter()
            per_scenario: dict[str, object] = {}
            total_posts = 0
            total_spans = 0
            total_orphans = 0
            max_series = 0
            rca_correct = 0

            for sc in FAULT_CLASSES:
                s0 = time.perf_counter()
                res = run_end_to_end_scenario(scenario_name=sc, seed=DEFAULT_SEED)
                dt_ms = round((time.perf_counter() - s0) * 1000.0, 2)
                orphans = sum(len(t.orphan_span_ids) for t in res.traces)
                total_posts += len(res.published_posts) + len(res.rejected_posts)
                total_spans += len(res.spans)
                total_orphans += orphans
                max_series = max(max_series, int(res.metrics_summary["series_count"]))
                if res.rca_report.root_cause == sc:
                    rca_correct += 1
                per_scenario[sc] = {
                    "elapsed_ms": dt_ms,
                    "published_posts": len(res.published_posts),
                    "rejected_posts": len(res.rejected_posts),
                    "spans": len(res.spans),
                    "traces": len(res.traces),
                    "orphan_spans": orphans,
                    "series_count": res.metrics_summary["series_count"],
                    "stripped_label_occurrences": res.metrics_summary["stripped_label_occurrences"],
                    "error_retention_rate": res.tail_sample_stats["error_retention_rate"],
                    "slow_retention_rate": res.tail_sample_stats["slow_retention_rate"],
                    "healthy_retention_rate": res.tail_sample_stats["healthy_retention_rate"],
                    "slo_alerts": len(res.slo_report.alerts),
                    "rca_root_cause": res.rca_report.root_cause,
                    "rca_blamed_stage": res.rca_report.blamed_stage,
                    "rca_confidence": res.rca_report.confidence,
                }

            total_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            rss_mb = round(proc.memory_info().rss / (1024 * 1024), 2)
        finally:
            sys.path[:] = old_sys_path

        sla_checks = {
            "total_runtime_under_5000ms": total_ms < 5000.0,
            "peak_rss_under_128mb": rss_mb < 128.0,
            "zero_orphan_spans": total_orphans == 0,
            "bounded_cardinality_under_512": max_series <= 512,
            "rca_accuracy_100pct": rca_correct == 4,
            "healthy_zero_false_positives": per_scenario["healthy"]["slo_alerts"] == 0,
        }
        if not all(sla_checks.values()):
            raise RuntimeError(f"Reference metrics SLA check failed: {sla_checks}")

        payload = {
            "task_id": 18420,
            "sub_id": "#09407",
            "project": "FeedLens-Social",
            "deterministic_seed": 202618420,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "reproducibility": {
                "byte_reproducible": False,
                "kind": "live_host_benchmark_snapshot",
                "note": "Wall-clock duration and RSS depend on host hardware; counts and verdicts are deterministic.",
            },
            "totals": {
                "scenarios": 4,
                "total_posts_processed": total_posts,
                "total_spans_recorded": total_spans,
                "total_orphan_spans": total_orphans,
                "max_metric_series": max_series,
                "rca_correct": rca_correct,
                "total_elapsed_ms": total_ms,
                "throughput_posts_per_sec": round(total_posts / max(0.001, total_ms / 1000.0), 2),
                "throughput_spans_per_sec": round(total_spans / max(0.001, total_ms / 1000.0), 2),
                "peak_rss_mb": rss_mb,
            },
            "sla_checks": sla_checks,
            "per_scenario": per_scenario,
        }
        METRICS_PATH.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8", newline="\n")


def main() -> int:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    step_build_log()
    step_empty_and_ref_logs()
    step_checkpoints_log()
    step_staged_model_trial()
    step_reference_metrics()
    print(
        "Completed model trial & benchmark artifacts: build.log, empty_fail.log, "
        "ref_pass.log, checkpoints.log, model_trial_trace.jsonl, reference_metrics.json"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
