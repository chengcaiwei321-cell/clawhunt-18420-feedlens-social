# FeedLens-Social — Social Content Observability Engineering Harbor Benchmark (`#18420` / `#09407`)

**FeedLens-Social** is a 100% original, production-grade Harbor Ultra Long Horizon benchmark repository for **Social Content · Observability Engineering (Hard)** (ClawHunt `#18420` / `#09407`, deterministic seed `202618420`).

## Architecture & Problem Overview

A working social-content publishing pipeline executes 7 stages:

```text
post.publish -> storage.write_post -> moderation.auto_screen
             -> [moderation.human_callback (async)]
             -> fanout.dispatch (async) -> fanout.write_inbox -> feed.render
```

The baseline repository (`environment/app/`) passes functional regression for normal post publishing, banned-content filtering, celebrity/normal follower fanout, and newest-first feed rendering, while suffering from 4 coupled observability failures solved sequentially across **M1 -> M2 -> M3 -> M4**:

1. **M1 (`app/tracing.py`)**: Strict W3C `traceparent` (`version=00`) sync + async context propagation across moderation callback and fanout worker queues, guaranteeing zero orphan spans, cycle detection, and 100% complete parent-child span DAGs with zero regression on normal publish/render.
2. **M2 (`app/metrics_guard.py`, depends on M1)**: Allowlist label cardinality sanitizer stripping `post_id`/`user_id`/`trace_id`, bounded vocabulary clamping, hard `max_series` overflow guard, exact Prometheus linear-interpolation bucketed P50/P95/P99 histograms, and 100% slow/error tail-sampling retention with deterministic healthy downsampling.
3. **M3 (`app/feed_slo.py`, depends on M1 + M2)**: Multi-window (`fast` + `slow`) feed-delivery SLO error-budget burn-rate alerting over half-open `(t - W, t]` windows matching brute-force ground truth within `< 1e-6`, with consecutive-tick debounce, cooldown deduplication, clean resolution, and zero false positives on transient micro-spikes.
4. **M4 (`app/bottleneck_rca.py` + `app/cli.py`, depends on M1 + M2 + M3)**: Correlated 3-signal (Trace self-time DAGs + M2 sanitized stage/tier P99 metrics + structured event logs, gated by M3 SLO alerts) root-cause localizer achieving 100% precision across `celebrity_fanout_hotspot`, `moderation_queue_backlog`, `storage_lock_contention`, and `healthy` without ever blaming downstream symptom `feed.render`.

## Repository Layout

- `task.toml`, `instruction.md`, `LICENSE_AND_PROVENANCE.md`, `VERIFICATION_REPORT.md`
- `environment/Dockerfile` (`python:3.12-slim`, build context `environment/`), `environment/requirements.txt` (`pytest==8.3.4`, `psutil==6.1.0`)
- `environment/app/` and `solution/reference_app/` (symmetric 8 modules each):
  `__init__.py`, `models.py`, `replay_gen.py`, `tracing.py`, `metrics_guard.py`, `feed_slo.py`, `bottleneck_rca.py`, `cli.py`
- `solution/solve.sh` (Unix LF, mode `100755`)
- `tests/__init__.py`, `tests/test.sh` (Unix LF, mode `100755`), `tests/test_outputs.py`
- `milestones/MILESTONES.md`, `milestones/dag.json`, `milestones/checkpoints/test_m1.py..test_m4.py`
- `audit/verify_harbor_layout.py`, `audit/run_mutation_test.py`, `audit/run_anti_cheat_audit.py`, `audit/run_model_trial.py`
- `audit/provenance_manifest.json` + 10 recorded live-run snapshots (all explicitly labeled `byte_reproducible: false`)

## Clean Local Reproduction (Idempotent Copy — Never Mutates `environment/app/`)

```bash
git clone https://github.com/chengcaiwei321-cell/clawhunt-18420-feedlens-social.git
cd clawhunt-18420-feedlens-social

# 0. Install pinned test/benchmark dependencies
pip install -r environment/requirements.txt

# 1. Verify empty baseline fails M1-M4 & E2E while normal publish/render regression passes (reward=0)
PYTHONPATH=environment:. python -m pytest tests/test_outputs.py -v

# 2. Verify reference solution & all 4 milestone checkpoints using an idempotent workspace copy (reward=1)
mkdir -p ref_ws/app
cp -f solution/reference_app/*.py ref_ws/app/
PYTHONPATH=ref_ws:. python -m pytest tests/test_outputs.py milestones/checkpoints/ -v

# 3. Run layout integrity check, 15-mutant test suite, 6-vector anti-cheat audit, and staged offline trial
python audit/verify_harbor_layout.py
python audit/run_mutation_test.py
python audit/run_anti_cheat_audit.py
python audit/run_model_trial.py

# 4. Run CLI end-to-end diagnostics against reference copy
PYTHONPATH=ref_ws python -m app.cli diagnose-all --seed 202618420
```

## Docker Build & Harbor Container Check

```bash
docker build -t feedlens-social-18420:latest environment/
docker run --rm feedlens-social-18420:latest python -m app.cli --help
```

## Reproducibility & Provenance Policy

- **40 static source files** are stored in strict Unix LF (`0` CRLF bytes) and verified byte-for-byte via `static_bundle_sha256` in `audit/provenance_manifest.json`.
- **10 live-run evidence snapshots** (`audit/mutation_report.json`, `audit/model_trial_trace.jsonl`, `audit/anti_cheat_audit.md`, `audit/reference_metrics.json`, and `audit/logs/*.log`) record real host timestamps, durations, and RSS measurements and are explicitly labeled `byte_reproducible: false`. Re-running the audit scripts on any clean host preserves deterministic pass/fail verdicts and passes `audit/verify_harbor_layout.py`.
