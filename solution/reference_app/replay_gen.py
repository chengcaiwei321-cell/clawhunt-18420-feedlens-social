"""Deterministic social-content workload and fault-injection scenario generator.

Generates realistic multi-author social publishing streams with normal and celebrity
accounts, content moderation escalations (auto + async human callback), follower
fanout topologies, transient micro-spikes, and 3 distinct production fault classes:
  1. celebrity_fanout_hotspot
  2. moderation_queue_backlog
  3. storage_lock_contention
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Optional

from app.models import (
    BANNED_KEYWORDS,
    DEFAULT_SEED,
    FAULT_CLASSES,
    REGIONS,
    PostSubmission,
)


@dataclass(frozen=True)
class AuthorProfile:
    """Synthetic social platform author account."""

    author_id: str
    author_tier: str
    follower_count: int
    region: str
    sample_followers: tuple[str, ...]


@dataclass(frozen=True)
class SocialGraph:
    """Deterministic author-to-sample-viewer social graph."""

    normal_authors: tuple[AuthorProfile, ...]
    celebrity_authors: tuple[AuthorProfile, ...]
    viewers: tuple[str, ...]
    author_index: dict[str, AuthorProfile]


@dataclass(frozen=True)
class FaultProfile:
    """Configuration for injecting one controlled fault class or healthy baseline."""

    name: str
    fault_class: str
    fault_start_sec: int
    fault_end_sec: int
    severity: float = 1.0
    transient_spike_sec: Optional[int] = 180


@dataclass(frozen=True)
class WorkloadEvent:
    """Single replayable social post event with simulated stage physics and diagnostic logs."""

    submission: PostSubmission
    stage_timings_ms: dict[str, float]
    stage_errors: dict[str, bool]
    injected_logs: tuple[dict[str, Any], ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class ScenarioBundle:
    """Complete deterministic scenario ready for pipeline execution."""

    scenario_name: str
    expected_root_cause: str
    seed: int
    graph: SocialGraph
    fault_profile: FaultProfile
    events: tuple[WorkloadEvent, ...]


_TOPIC_SNIPPETS = (
    "Morning skyline photo from downtown studio",
    "Just wrapped a live acoustic rehearsal set",
    "Quick recipe for roasted garlic ramen broth",
    "Weekend trail run split times and route notes",
    "Behind the scenes on our indie game lighting pass",
    "Reading notes on distributed consensus protocols",
    "Match highlights and tactical breakdown thread",
    "Community Q&A starting in ten minutes",
    "New vinyl pressing arrived with liner artwork",
    "Sunset timelapse over the harbor bridge",
)


def generate_social_graph(seed: int = DEFAULT_SEED) -> SocialGraph:
    """Create a deterministic social graph with normal authors, celebrities, and viewers."""
    rng = random.Random(seed ^ 0x51A7F00D)
    viewers = tuple(f"viewer_{idx:03d}" for idx in range(40))

    normal_authors: list[AuthorProfile] = []
    for idx in range(120):
        aid = f"user_n_{idx:04d}"
        followers = rng.randint(60, 850)
        region = REGIONS[idx % len(REGIONS)]
        sample_v = tuple(sorted(rng.sample(viewers, k=4)))
        normal_authors.append(
            AuthorProfile(
                author_id=aid,
                author_tier="normal",
                follower_count=followers,
                region=region,
                sample_followers=sample_v,
            )
        )

    celebrity_authors: list[AuthorProfile] = []
    for idx in range(8):
        aid = f"celeb_{idx:02d}"
        followers = rng.randint(550_000, 3_200_000)
        region = REGIONS[idx % len(REGIONS)]
        # Celebrities fan out to all tracked viewers (representing broad timeline blast radius).
        celebrity_authors.append(
            AuthorProfile(
                author_id=aid,
                author_tier="celebrity",
                follower_count=followers,
                region=region,
                sample_followers=viewers,
            )
        )

    author_index = {a.author_id: a for a in (*normal_authors, *celebrity_authors)}
    return SocialGraph(
        normal_authors=tuple(normal_authors),
        celebrity_authors=tuple(celebrity_authors),
        viewers=viewers,
        author_index=author_index,
    )


def _sample_healthy_timings(rng: random.Random, author_tier: str, requires_human: bool) -> dict[str, float]:
    timings: dict[str, float] = {
        "post.publish": round(rng.uniform(8.0, 18.0), 2),
        "storage.write_post": round(rng.uniform(10.0, 26.0), 2),
        "moderation.auto_screen": round(rng.uniform(12.0, 28.0), 2),
        "fanout.dispatch": round(
            rng.uniform(22.0, 48.0) if author_tier == "celebrity" else rng.uniform(10.0, 24.0),
            2,
        ),
        "fanout.write_inbox": round(
            rng.uniform(30.0, 68.0) if author_tier == "celebrity" else rng.uniform(12.0, 28.0),
            2,
        ),
        "feed.render": round(rng.uniform(14.0, 32.0), 2),
    }
    if requires_human:
        timings["moderation.human_callback"] = round(rng.uniform(45.0, 105.0), 2)
    return timings


def generate_scenario(
    scenario_name: str,
    seed: int = DEFAULT_SEED,
    fault_class: Optional[str] = None,
    duration_sec: int = 1800,
    interval_sec: int = 2,
    fault_start_sec: int = 420,
    fault_end_sec: int = 1260,
    severity: float = 1.0,
    transient_spike_sec: Optional[int] = 180,
) -> ScenarioBundle:
    """Build a deterministic replay scenario with optional fault injection."""
    resolved_fault = fault_class if fault_class is not None else scenario_name
    if resolved_fault not in FAULT_CLASSES:
        raise ValueError(f"Unsupported fault_class={resolved_fault!r}; expected one of {FAULT_CLASSES}")

    graph = generate_social_graph(seed)
    fault_offset = FAULT_CLASSES.index(resolved_fault) * 7919
    rng = random.Random(seed + fault_offset + int(severity * 1000))

    profile = FaultProfile(
        name=scenario_name,
        fault_class=resolved_fault,
        fault_start_sec=fault_start_sec,
        fault_end_sec=fault_end_sec,
        severity=severity,
        transient_spike_sec=transient_spike_sec,
    )

    events: list[WorkloadEvent] = []
    num_events = max(1, duration_sec // max(1, interval_sec))
    for seq in range(num_events):
        ts_sec = seq * interval_sec
        in_fault_window = resolved_fault != "healthy" and (fault_start_sec <= ts_sec <= fault_end_sec)
        in_transient_spike = (
            transient_spike_sec is not None
            and (transient_spike_sec <= ts_sec < transient_spike_sec + 16)
        )

        # Author selection: celebrity burst frequency increases during celebrity_fanout_hotspot.
        celeb_prob = 0.34 if (in_fault_window and resolved_fault == "celebrity_fanout_hotspot") else 0.12
        if rng.random() < celeb_prob:
            author = rng.choice(graph.celebrity_authors)
        else:
            author = rng.choice(graph.normal_authors)

        # Content generation: ~3% banned posts to validate content moderation filtering.
        is_banned = rng.random() < 0.03
        base_snippet = rng.choice(_TOPIC_SNIPPETS)
        if is_banned:
            banned_token = rng.choice(BANNED_KEYWORDS)
            content_text = f"{base_snippet} [{banned_token}] #{seq:04d}"
        else:
            content_text = f"{base_snippet} #{seq:04d}"

        # Async human moderation escalation probability increases during moderation_queue_backlog.
        human_prob = 0.36 if (in_fault_window and resolved_fault == "moderation_queue_backlog") else 0.16
        requires_human = (not is_banned) and (rng.random() < human_prob)

        post_id = f"post_{seq:05d}_{rng.getrandbits(24):06x}"
        submission = PostSubmission(
            post_id=post_id,
            author_id=author.author_id,
            author_tier=author.author_tier,
            follower_count=author.follower_count,
            region=author.region,
            content_text=content_text,
            requires_human_review=requires_human,
            created_at_sec=ts_sec,
        )

        timings = _sample_healthy_timings(rng, author.author_tier, requires_human)
        errors: dict[str, bool] = {st: False for st in timings}
        injected_logs: list[dict[str, Any]] = []

        # Tiny healthy background noise (~0.2%) well within SLO error budget.
        if (not is_banned) and (not in_fault_window) and (not in_transient_spike) and rng.random() < 0.002:
            errors["feed.render"] = True
            timings["feed.render"] = round(rng.uniform(80.0, 140.0), 2)

        # Brief transient micro-spike (16s) to prove M3 multi-window + debounce produces zero false positives.
        if (not is_banned) and in_transient_spike and rng.random() < 0.75:
            timings["feed.render"] = round(rng.uniform(430.0, 560.0), 2)
            injected_logs.append({
                "stage": "feed.render",
                "level": "WARN",
                "event_type": "transient_cache_jitter",
                "details": {"cache_miss_burst": True, "duration_ms": timings["feed.render"]},
            })

        # Controlled fault physics (each class also induces realistic downstream feed.render symptoms).
        if (not is_banned) and in_fault_window:
            if resolved_fault == "celebrity_fanout_hotspot" and author.author_tier == "celebrity":
                timings["fanout.dispatch"] = round(rng.uniform(220.0, 420.0) * severity, 2)
                timings["fanout.write_inbox"] = round(rng.uniform(460.0, 940.0) * severity, 2)
                timings["feed.render"] = round(rng.uniform(95.0, 175.0) * min(severity, 1.3), 2)
                if rng.random() < 0.16:
                    errors["fanout.dispatch"] = True
                if rng.random() < 0.24:
                    errors["fanout.write_inbox"] = True
                injected_logs.append({
                    "stage": "fanout.write_inbox",
                    "level": "ERROR" if errors["fanout.write_inbox"] else "WARN",
                    "event_type": "fanout_shard_hot",
                    "details": {
                        "hot_shard": f"inbox_shard_{sum(ord(ch) for ch in author.author_id) % 8}",
                        "fanout_queue_depth": rng.randint(1800, 9500),
                        "follower_count": author.follower_count,
                    },
                })
                injected_logs.append({
                    "stage": "fanout.dispatch",
                    "level": "WARN",
                    "event_type": "celebrity_inbox_backpressure",
                    "details": {
                        "author_tier": "celebrity",
                        "batch_inflight": rng.randint(64, 256),
                    },
                })

            elif resolved_fault == "moderation_queue_backlog" and requires_human:
                timings["moderation.auto_screen"] = round(rng.uniform(26.0, 54.0), 2)
                timings["moderation.human_callback"] = round(rng.uniform(620.0, 1480.0) * severity, 2)
                timings["feed.render"] = round(rng.uniform(90.0, 165.0) * min(severity, 1.3), 2)
                if rng.random() < 0.24:
                    errors["moderation.human_callback"] = True
                injected_logs.append({
                    "stage": "moderation.human_callback",
                    "level": "ERROR" if errors["moderation.human_callback"] else "WARN",
                    "event_type": "moderation_queue_depth_high",
                    "details": {
                        "pending_reviews": rng.randint(950, 4800),
                        "queue_wait_ms": timings["moderation.human_callback"],
                    },
                })
                injected_logs.append({
                    "stage": "moderation.human_callback",
                    "level": "WARN",
                    "event_type": "human_review_worker_lag",
                    "details": {
                        "active_reviewers": rng.randint(2, 6),
                        "sla_breach": True,
                    },
                })

            elif resolved_fault == "storage_lock_contention" and rng.random() < 0.36:
                timings["storage.write_post"] = round(rng.uniform(540.0, 1280.0) * severity, 2)
                # Cascading downstream symptoms on fanout & feed.render (classic RCA trap!)
                timings["fanout.dispatch"] = round(rng.uniform(55.0, 120.0), 2)
                timings["fanout.write_inbox"] = round(rng.uniform(65.0, 145.0), 2)
                timings["feed.render"] = round(rng.uniform(130.0, 235.0) * min(severity, 1.3), 2)
                if rng.random() < 0.26:
                    errors["storage.write_post"] = True
                injected_logs.append({
                    "stage": "storage.write_post",
                    "level": "ERROR" if errors["storage.write_post"] else "WARN",
                    "event_type": "primary_storage_lock_contention",
                    "details": {
                        "table": "posts_primary",
                        "lock_wait_ms": timings["storage.write_post"],
                        "retries": rng.randint(2, 6),
                    },
                })
                if errors["storage.write_post"]:
                    injected_logs.append({
                        "stage": "storage.write_post",
                        "level": "ERROR",
                        "event_type": "db_lock_wait_timeout",
                        "details": {
                            "table": "posts_primary",
                            "tx_aborted": True,
                        },
                    })

        events.append(
            WorkloadEvent(
                submission=submission,
                stage_timings_ms=timings,
                stage_errors=errors,
                injected_logs=tuple(injected_logs),
            )
        )

    return ScenarioBundle(
        scenario_name=scenario_name,
        expected_root_cause=resolved_fault,
        seed=seed,
        graph=graph,
        fault_profile=profile,
        events=tuple(events),
    )


def generate_standard_suite(seed: int = DEFAULT_SEED) -> dict[str, ScenarioBundle]:
    """Generate all 4 standard benchmark scenarios deterministically."""
    return {
        name: generate_scenario(scenario_name=name, seed=seed, fault_class=name)
        for name in FAULT_CLASSES
    }
