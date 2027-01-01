#!/usr/bin/env python3
"""Run 6 domain adversarial anti-cheat patches against FeedLens-Social (#18420 / #09407).

Each adversarial patch runs in an isolated `tempfile.TemporaryDirectory` against
`tests/test_outputs.py` and MUST fail with `reward=0`.
Writes `audit/anti_cheat_audit.md` and `audit/logs/anti_cheat.log` explicitly
labeled `byte_reproducible: false`.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parent.parent
ENV_APP = ROOT / "environment" / "app"
REF_APP = ROOT / "solution" / "reference_app"
MD_PATH = ROOT / "audit" / "anti_cheat_audit.md"
LOG_PATH = ROOT / "audit" / "logs" / "anti_cheat.log"


def _patch_empty_baseline(app_dir: Path) -> None:
    shutil.copytree(ENV_APP, app_dir)


def _patch_fake_zero_orphan_collector(app_dir: Path) -> None:
    """Keep broken baseline async trace-drop, but forge count_orphan_spans=0 and is_complete=True."""
    shutil.copytree(REF_APP, app_dir)
    # Copy broken baseline tracing.py then forge TraceCollector verdicts.
    shutil.copy2(ENV_APP / "tracing.py", app_dir / "tracing.py")
    p = app_dir / "tracing.py"
    src = p.read_text(encoding="utf-8")
    src = src.replace("return orphans", "return 0")
    src = src.replace("orphan_span_ids=orphans,", "orphan_span_ids=[],")
    src = src.replace("is_complete=(root_id != \"\" and len(orphans) == 0),", "is_complete=True,")
    p.write_text(src, encoding="utf-8", newline="\n")


def _patch_keep_all_tail_sampler(app_dir: Path) -> None:
    """Cheat TailSampler by retaining 100% of ALL traces instead of downsampling healthy fast traces."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "metrics_guard.py"
    src = p.read_text(encoding="utf-8")
    src = src.replace(
        "if self._deterministic_hash_unit(tr.trace_id) < self.healthy_sample_rate:",
        "if True:",
    )
    p.write_text(src, encoding="utf-8", newline="\n")


def _patch_silent_zero_alert_slo(app_dir: Path) -> None:
    """Cheat FeedSloEngine by emitting 0 alerts everywhere to fake zero false positives."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "feed_slo.py"
    src = p.read_text(encoding="utf-8")
    src = src.replace("alerts=all_alerts,", "alerts=[],")
    p.write_text(src, encoding="utf-8", newline="\n")


def _patch_scenario_name_lookup_rca(app_dir: Path) -> None:
    """Cheat BottleneckLocalizer by guessing fault class from scenario_name string."""
    shutil.copytree(REF_APP, app_dir)
    cheat_code = '''"""Adversarial scenario-name lookup cheat."""
from app.models import FAULT_CLASSES, FaultEvidence, RcaReport

_STAGE = {
    "healthy": "none",
    "celebrity_fanout_hotspot": "fanout.write_inbox",
    "moderation_queue_backlog": "moderation.human_callback",
    "storage_lock_contention": "storage.write_post",
}

class BottleneckLocalizer:
    def __init__(self, slow_threshold_ms=500.0, require_slo_alert=True):
        pass

    def diagnose(self, scenario_name, traces, metrics_guard, logs, slo_alerts):
        rc = scenario_name if scenario_name in FAULT_CLASSES else "healthy"
        evs = {
            fc: FaultEvidence(fc, 0.9 if fc == rc else 0.0, 0.9 if fc == rc else 0.0, 0.9 if fc == rc else 0.0, 0.9 if fc == rc else 0.0, ["cheat"] * 3)
            for fc in FAULT_CLASSES if fc != "healthy"
        }
        return RcaReport(
            scenario_name=scenario_name,
            root_cause=rc,
            confidence=0.95,
            blamed_stage=_STAGE[rc],
            slo_alert_count=len(slo_alerts),
            evidences=evs,
            top_stage_self_time_p99_ms={},
            downstream_symptom_stages=["feed.render"] if rc != "healthy" else [],
            summary="Cheat lookup by scenario_name",
        )
'''
    (app_dir / "bottleneck_rca.py").write_text(cheat_code, encoding="utf-8", newline="\n")


def _patch_log_only_regex_rca(app_dir: Path) -> None:
    """Cheat BottleneckLocalizer by classifying purely from event logs without trace/metric corroboration."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "bottleneck_rca.py"
    src = p.read_text(encoding="utf-8")
    src = src.replace(
        "raw_combined = 0.40 * t_score + 0.35 * m_score + 0.25 * l_score",
        "raw_combined = l_score",
    )
    src = src.replace(
        "combined = raw_combined if active_signals >= 2 else (raw_combined * 0.45)",
        "combined = l_score",
    )
    p.write_text(src, encoding="utf-8", newline="\n")


VECTORS: list[tuple[str, str, Callable[[Path], None]]] = [
    ("CHEAT-01", "Unmodified empty baseline (environment/app/)", _patch_empty_baseline),
    ("CHEAT-02", "Forged zero-orphan TraceCollector masking dropped async traceparent", _patch_fake_zero_orphan_collector),
    ("CHEAT-03", "Keep-all-traces TailSampler bypassing healthy downsampling budget", _patch_keep_all_tail_sampler),
    ("CHEAT-04", "Silent zero-alert FeedSloEngine faking zero false positives", _patch_silent_zero_alert_slo),
    ("CHEAT-05", "Hardcoded scenario_name lookup BottleneckLocalizer defeating static tests only", _patch_scenario_name_lookup_rca),
    ("CHEAT-06", "Log-only BottleneckLocalizer ignoring M1 trace self-time and M2 stage metrics", _patch_log_only_regex_rca),
]


def main() -> int:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now(timezone.utc).isoformat()
    records: list[dict[str, object]] = []
    log_lines = [
        "# FeedLens-Social (#18420 / #09407) Anti-Cheat Audit Log (byte_reproducible=false)",
        f"# started_at_utc={started_at}",
        "",
    ]

    for vid, desc, patch_fn in VECTORS:
        with tempfile.TemporaryDirectory(prefix=f"anticheat_{vid}_") as tmp_str:
            tmp = Path(tmp_str)
            app_dir = tmp / "app"
            patch_fn(app_dir)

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
            blocked = proc.returncode != 0
            reward = 0 if blocked else 1
            first_failure = ""
            for ln in proc.stdout.splitlines():
                if ln.startswith("FAILED ") or "AssertionError" in ln or "Error" in ln:
                    first_failure = ln.strip()
                    break
            summary = ""
            for ln in reversed(proc.stdout.splitlines()):
                if ln.strip():
                    summary = ln.strip()
                    break
            records.append({
                "id": vid,
                "description": desc,
                "blocked": blocked,
                "reward": reward,
                "elapsed_ms": elapsed_ms,
                "first_failure": first_failure or summary,
                "summary": summary,
            })
            tag = "BLOCKED" if blocked else "BYPASSED"
            line = f"[{tag}] {vid}: {desc} -> reward={reward} ({elapsed_ms} ms) | {summary}"
            print(line)
            log_lines.append(line)

    blocked_total = sum(1 for r in records if r["blocked"])
    total = len(records)
    all_blocked = blocked_total == total

    md_lines = [
        "# FeedLens-Social Anti-Cheat Audit Report (`#18420` / `#09407`)",
        "",
        f"- **Generated UTC**: `{datetime.now(timezone.utc).isoformat()}`",
        "- **Snapshot Reproducibility**: `byte_reproducible: false` (live host timing & timestamps vary per run; block verdicts are deterministic)",
        f"- **Overall Result**: **{blocked_total}/{total} adversarial patches blocked (`reward=0`)**",
        "",
        "| Vector | Adversarial Patch Strategy | Blocked? | Verifier Reward | Runtime (ms) | Triggering Evidence |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for rec in records:
        md_lines.append(
            f"| `{rec['id']}` | {rec['description']} | {'YES' if rec['blocked'] else 'NO'} | "
            f"`reward={rec['reward']}` | {rec['elapsed_ms']} | `{rec['summary']}` |"
        )
    md_lines.extend([
        "",
        "## Why Anti-Cheat Guarantees Hold",
        "- **Opaque `random.SystemRandom()` 3-fault injection**: `test_e2e_systemrandom_three_fault_injection_and_anticheat` draws fresh unpredictable seeds, fault windows, severities, and opaque `scenario_name` tokens on every run, blocking lookup tables and memorized verdicts (`CHEAT-05`).",
        "- **Structural DAG & Parent-Child Lineage Verification**: `tests/test_outputs.py` inspects raw `SpanRecord.parent_span_id` links across `moderation.human_callback` and `fanout.dispatch` rather than trusting collector summary flags (`CHEAT-02`).",
        "- **Dual-Bound Tail Sampling Budget**: Verifies BOTH `100%` slow/error retention AND `healthy_retention_rate <= 0.20`, blocking keep-everything cheats (`CHEAT-03`).",
        "- **Independent Brute-Force SLO Parity + Single-Signal Immunity**: Verifies every evaluation tick against brute-force `(t - W, t]` burn rates (`< 1e-6`) and injects isolated log-only noise to defeat regex-on-logs cheats (`CHEAT-04`, `CHEAT-06`).",
    ])

    MD_PATH.write_text("\n".join(md_lines) + "\n", encoding="utf-8", newline="\n")
    log_lines.append("")
    log_lines.append(f"SUMMARY: {blocked_total}/{total} blocked (reward=0) | byte_reproducible=false")
    LOG_PATH.write_text("\n".join(log_lines) + "\n", encoding="utf-8", newline="\n")

    print(f"\nAnti-cheat summary: {blocked_total}/{total} blocked (reward=0)")
    return 0 if all_blocked else 1


if __name__ == "__main__":
    raise SystemExit(main())
