#!/usr/bin/env python3
"""Run 15 domain-targeted mutation tests against FeedLens-Social (#18420 / #09407).

Each mutant is applied inside an isolated `tempfile.TemporaryDirectory` copy of
`solution/reference_app/` and executed against `tests/test_outputs.py`.
Writes live-run snapshots `audit/mutation_report.json` and `audit/logs/mutation.log`
explicitly labeled `byte_reproducible: false`.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REF_APP = ROOT / "solution" / "reference_app"
REPORT_PATH = ROOT / "audit" / "mutation_report.json"
LOG_PATH = ROOT / "audit" / "logs" / "mutation.log"

MUTANTS: list[dict[str, str]] = [
    {
        "id": "MUT-01",
        "milestone": "BASELINE",
        "file": "tracing.py",
        "description": "Disable banned-keyword content moderation filter in _contains_banned_content",
        "target": "return any(kw in lower for kw in BANNED_KEYWORDS)",
        "replacement": "return False",
    },
    {
        "id": "MUT-02",
        "milestone": "M1",
        "file": "tracing.py",
        "description": "Accept unsupported W3C traceparent versions (skip version != '00' check)",
        "target": 'if version != "00":\n        raise ValueError(f"Unsupported W3C traceparent version: {version!r}")',
        "replacement": 'if False and version != "00":\n        raise ValueError(f"Unsupported W3C traceparent version: {version!r}")',
    },
    {
        "id": "MUT-03",
        "milestone": "M1",
        "file": "tracing.py",
        "description": "Permit all-zero trace_id in parse_traceparent",
        "target": "if not _HEX32_RE.fullmatch(trace_id) or trace_id == _ZERO_TRACE_ID:",
        "replacement": "if not _HEX32_RE.fullmatch(trace_id):",
    },
    {
        "id": "MUT-04",
        "milestone": "M1",
        "file": "tracing.py",
        "description": "Detach async moderation.human_callback parent_span_id (create orphan span)",
        "target": '                trace_id=parent_ctx.trace_id,\n                parent_span_id=parent_ctx.span_id,\n                stage="moderation.human_callback",',
        "replacement": '                trace_id=parent_ctx.trace_id,\n                parent_span_id=None,\n                stage="moderation.human_callback",',
    },
    {
        "id": "MUT-05",
        "milestone": "M1",
        "file": "tracing.py",
        "description": "Detach async fanout.dispatch parent_span_id across worker queue boundary",
        "target": '                trace_id=parent_ctx.trace_id,\n                parent_span_id=parent_ctx.span_id,\n                stage="fanout.dispatch",',
        "replacement": '                trace_id=parent_ctx.trace_id,\n                parent_span_id=None,\n                stage="fanout.dispatch",',
    },
    {
        "id": "MUT-06",
        "milestone": "M1",
        "file": "tracing.py",
        "description": "Disable cycle detection flag in TraceCollector.build_trace_dags",
        "target": "                        if color[nxt] == 1:\n                            has_cycle = True",
        "replacement": "                        if color[nxt] == 1:\n                            has_cycle = False",
    },
    {
        "id": "MUT-07",
        "milestone": "M2",
        "file": "metrics_guard.py",
        "description": "Bypass allowlist stripping so post_id/user_id leak into metric labels",
        "target": "        if key not in ALLOWED_METRIC_LABELS:\n            stripped.append(key)\n            continue",
        "replacement": "        if False and key not in ALLOWED_METRIC_LABELS:\n            stripped.append(key)\n            continue",
    },
    {
        "id": "MUT-08",
        "milestone": "M2",
        "file": "metrics_guard.py",
        "description": "Skip bounded vocabulary clamping on allowed metric label values",
        "target": '        if allowed_vals is not None and val not in allowed_vals:\n            val = "overflow" if key in ("service", "stage") else "other"',
        "replacement": '        if False and allowed_vals is not None and val not in allowed_vals:\n            val = "overflow" if key in ("service", "stage") else "other"',
    },
    {
        "id": "MUT-09",
        "milestone": "M2",
        "file": "metrics_guard.py",
        "description": "Disable max_series cardinality overflow cap in MetricsGuard",
        "target": "            if len(self.self_time_series) >= self.max_series - reserve_for_overflow and key != _OVERFLOW_KEY:",
        "replacement": "            if False and len(self.self_time_series) >= self.max_series - reserve_for_overflow and key != _OVERFLOW_KEY:",
    },
    {
        "id": "MUT-10",
        "milestone": "M2",
        "file": "metrics_guard.py",
        "description": "Return upper bucket bound instead of linear interpolation in ExactBucketHistogram.quantile",
        "target": "                fraction = (rank - prev_cum) / bucket_cnt\n                return round(lower + (float(upper) - lower) * fraction, 6)",
        "replacement": "                fraction = (rank - prev_cum) / bucket_cnt\n                return round(float(upper), 6)",
    },
    {
        "id": "MUT-11",
        "milestone": "M2",
        "file": "metrics_guard.py",
        "description": "Downsample slow traces instead of 100% tail-sampling retention",
        "target": "            elif is_slow:\n                slow_total += 1\n                slow_kept += 1\n                kept.append(tr)",
        "replacement": "            elif is_slow:\n                slow_total += 1\n                if self._deterministic_hash_unit(tr.trace_id) < self.healthy_sample_rate:\n                    slow_kept += 1\n                    kept.append(tr)",
    },
    {
        "id": "MUT-12",
        "milestone": "M3",
        "file": "feed_slo.py",
        "description": "Off-by-one inclusive lower window bound in FeedSloEngine._window_stats",
        "target": "        lo = bisect_right(ts_list, eval_ts - window_sec)",
        "replacement": "        lo = bisect_right(ts_list, eval_ts - window_sec - 1)",
    },
    {
        "id": "MUT-13",
        "milestone": "M3",
        "file": "feed_slo.py",
        "description": "Use OR instead of AND across fast and slow burn-rate windows",
        "target": "                        and f_burn >= rule.burn_threshold\n                        and s_burn >= rule.burn_threshold",
        "replacement": "                        and (f_burn >= rule.burn_threshold or s_burn >= rule.burn_threshold)",
    },
    {
        "id": "MUT-14",
        "milestone": "M3",
        "file": "feed_slo.py",
        "description": "Disable dedup cooldown suppression on rapid re-trigger",
        "target": "                            if last_fired_at is not None and (tick - last_fired_at) < rule.dedup_cooldown_sec:",
        "replacement": "                            if False and last_fired_at is not None and (tick - last_fired_at) < rule.dedup_cooldown_sec:",
    },
    {
        "id": "MUT-15",
        "milestone": "M4",
        "file": "bottleneck_rca.py",
        "description": "Remove multi-signal corroboration penalty allowing isolated log-only noise to trigger RCA",
        "target": "            combined = raw_combined if active_signals >= 2 else (raw_combined * 0.45)",
        "replacement": "            combined = max(t_score, m_score, l_score)",
    },
]


def run_single_mutant(mutant: dict[str, str]) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix=f"mut_{mutant['id']}_") as tmp_str:
        tmp = Path(tmp_str)
        app_dir = tmp / "app"
        shutil.copytree(REF_APP, app_dir)

        target_file = app_dir / mutant["file"]
        src = target_file.read_text(encoding="utf-8")
        if mutant["target"] not in src:
            raise RuntimeError(f"Mutation target not found for {mutant['id']} in {mutant['file']}")
        mutated = src.replace(mutant["target"], mutant["replacement"], 1)
        target_file.write_text(mutated, encoding="utf-8", newline="\n")

        env = os.environ.copy()
        env["PYTHONPATH"] = f"{tmp}{os.pathsep}{ROOT}"
        t0 = time.perf_counter()
        proc = subprocess.run(
            [sys.executable, "-m", "pytest", str(ROOT / "tests" / "test_outputs.py"), "-q", "--tb=line"],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        killed = proc.returncode != 0
        summary_line = ""
        for ln in reversed(proc.stdout.splitlines()):
            if ln.strip():
                summary_line = ln.strip()
                break
        return {
            "id": mutant["id"],
            "milestone": mutant["milestone"],
            "file": mutant["file"],
            "description": mutant["description"],
            "killed": killed,
            "returncode": proc.returncode,
            "elapsed_ms": elapsed_ms,
            "pytest_summary": summary_line,
        }


def main() -> int:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now(timezone.utc).isoformat()
    results: list[dict[str, object]] = []
    log_lines = [
        f"# FeedLens-Social (#18420 / #09407) Mutation Test Log (byte_reproducible=false)",
        f"# started_at_utc={started_at}",
        "",
    ]

    for mutant in MUTANTS:
        rec = run_single_mutant(mutant)
        results.append(rec)
        status = "KILLED" if rec["killed"] else "SURVIVED"
        line = (
            f"[{status}] {rec['id']} ({rec['milestone']} / {rec['file']}): "
            f"{rec['description']} | rc={rec['returncode']} | {rec['elapsed_ms']} ms | {rec['pytest_summary']}"
        )
        print(line)
        log_lines.append(line)

    killed_count = sum(1 for r in results if r["killed"])
    total_count = len(results)
    kill_rate_pct = round((killed_count / total_count) * 100.0, 2) if total_count else 0.0
    passed = killed_count == total_count

    report = {
        "task_id": 18420,
        "sub_id": "#09407",
        "project": "FeedLens-Social",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "reproducibility": {
            "byte_reproducible": False,
            "kind": "live_mutation_audit_snapshot",
            "note": "Timestamps and wall-clock durations vary per host; kill verdicts are deterministic.",
        },
        "total_mutants": total_count,
        "killed": killed_count,
        "survived": total_count - killed_count,
        "kill_rate_pct": kill_rate_pct,
        "passed": passed,
        "results": results,
    }

    REPORT_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")
    log_lines.append("")
    log_lines.append(json.dumps({
        "total_mutants": total_count,
        "killed": killed_count,
        "survived": total_count - killed_count,
        "kill_rate_pct": kill_rate_pct,
        "passed": passed,
        "byte_reproducible": False,
    }, indent=2))
    LOG_PATH.write_text("\n".join(log_lines) + "\n", encoding="utf-8", newline="\n")

    print(f"\nMutation summary: {killed_count}/{total_count} killed ({kill_rate_pct}%)")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
