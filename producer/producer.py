#!/usr/bin/env python3
"""
Simulated user interaction producer: archetypes, accelerated event-time,
and deliberate late events for watermark testing.
"""
from __future__ import annotations

import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# IDs aligned with submission.json for automated evaluation
TEST_USER_ID = "user_binge_watcher_01"
TEST_CONTENT_ID = "cnt_sci_fi_alpha_001"

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_EVENTS = os.environ.get("TOPIC_USER_EVENTS", "user-events")
TOPIC_META = os.environ.get("TOPIC_CONTENT_METADATA", "content-metadata")
TOPIC_FEATURES = os.environ.get("TOPIC_FEATURE_STORE", "feature-store")
TOPIC_METRICS = os.environ.get("TOPIC_PIPELINE_METRICS", "pipeline-metrics")

SIM_SPEED = float(os.environ.get("SIM_SECONDS_PER_REAL_SECOND", "60"))
LATE_FRACTION = float(os.environ.get("LATE_EVENT_FRACTION", "0.06"))
LATE_MIN = int(os.environ.get("LATE_EVENT_MIN_LAG_SEC", "35"))
LATE_MAX = int(os.environ.get("LATE_EVENT_MAX_LAG_SEC", "90"))
INTERVAL_MS = int(os.environ.get("PRODUCER_INTERVAL_MS", "200"))

UTC = timezone.utc


def iso_z(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_topics() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [
        NewTopic(
            TOPIC_EVENTS,
            num_partitions=4,
            replication_factor=1,
            config={"cleanup.policy": "delete"},
        ),
        NewTopic(
            TOPIC_META,
            num_partitions=1,
            replication_factor=1,
            config={"cleanup.policy": "compact"},
        ),
        NewTopic(
            TOPIC_FEATURES,
            num_partitions=2,
            replication_factor=1,
            config={"cleanup.policy": "compact"},
        ),
        NewTopic(
            TOPIC_METRICS,
            num_partitions=1,
            replication_factor=1,
            config={"cleanup.policy": "delete"},
        ),
    ]
    fs = admin.create_topics(topics, request_timeout=30)
    for _name, f in fs.items():
        try:
            f.result()
        except Exception as e:
            if "already exists" not in str(e).lower():
                raise


def publish_metadata(p: Producer) -> None:
    catalog = [
        {
            "content_id": TEST_CONTENT_ID,
            "category": "sci_fi",
            "creator_id": "creator_studio_a",
            "publish_timestamp": iso_z(datetime.now(tz=UTC) - timedelta(days=30)),
        },
        {
            "content_id": "cnt_news_daily_002",
            "category": "news",
            "creator_id": "creator_news_net",
            "publish_timestamp": iso_z(datetime.now(tz=UTC) - timedelta(days=5)),
        },
        {
            "content_id": "cnt_doc_ocean_003",
            "category": "documentary",
            "creator_id": "creator_blue_planet",
            "publish_timestamp": iso_z(datetime.now(tz=UTC) - timedelta(days=120)),
        },
        {
            "content_id": "cnt_action_beta_004",
            "category": "action",
            "creator_id": "creator_stunt_co",
            "publish_timestamp": iso_z(datetime.now(tz=UTC) - timedelta(days=14)),
        },
    ]
    for row in catalog:
        key = row["content_id"].encode("utf-8")
        val = json.dumps(row).encode("utf-8")
        p.produce(TOPIC_META, key=key, value=val)
    p.flush(30)


class Archetype:
    def __init__(
        self,
        user_id: str,
        weights: dict[str, float],
        session_bias: tuple[float, float],
    ):
        self.user_id = user_id
        self.weights = weights
        self.session_bias = session_bias


ARCHETYPES = [
    Archetype(
        TEST_USER_ID,
        {"view": 0.45, "click": 0.35, "like": 0.12, "share": 0.08},
        (12, 45),
    ),
    Archetype(
        "user_news_scanner_02",
        {"view": 0.65, "click": 0.25, "like": 0.07, "share": 0.03},
        (4, 14),
    ),
    Archetype(
        "user_casual_browser_03",
        {"view": 0.55, "click": 0.30, "like": 0.10, "share": 0.05},
        (6, 22),
    ),
]

CONTENT_POOL = [
    TEST_CONTENT_ID,
    "cnt_news_daily_002",
    "cnt_doc_ocean_003",
    "cnt_action_beta_004",
]


def weighted_choice(weights: dict[str, float]) -> str:
    r = random.random()
    acc = 0.0
    for k, w in weights.items():
        acc += w
        if r <= acc:
            return k
    return next(iter(weights))


def pick_content(archetype: Archetype) -> str:
    if archetype.user_id == TEST_USER_ID:
        return random.choices(
            CONTENT_POOL,
            weights=[0.55, 0.15, 0.15, 0.15],
            k=1,
        )[0]
    if "news" in archetype.user_id:
        return random.choices(
            CONTENT_POOL,
            weights=[0.20, 0.45, 0.20, 0.15],
            k=1,
        )[0]
    return random.choice(CONTENT_POOL)


def dwell_ms(event_type: str) -> int:
    base = {"view": 8000, "click": 1200, "like": 400, "share": 900}
    jitter = random.randint(-300, 1200)
    return max(50, base.get(event_type, 1000) + jitter)


def simulation_loop(p: Producer) -> None:
    sim_now = datetime.now(tz=UTC)
    session_remaining = 0
    current_archetype = random.choice(ARCHETYPES)

    def delivery_report(err: Any, msg: Any) -> None:
        if err is not None:
            print(f"Delivery failed: {err}")

    while True:
        wall_start = time.monotonic()
        if session_remaining <= 0:
            current_archetype = random.choice(ARCHETYPES)
            lo, hi = current_archetype.session_bias
            session_remaining = random.randint(lo, hi)

        event_type = weighted_choice(current_archetype.weights)
        content_id = pick_content(current_archetype)

        delta_sim = timedelta(seconds=SIM_SPEED * (INTERVAL_MS / 1000.0))
        sim_now = sim_now + delta_sim

        event_ts = sim_now
        if random.random() < LATE_FRACTION:
            lag = random.randint(LATE_MIN, LATE_MAX)
            event_ts = sim_now - timedelta(seconds=lag)

        payload = {
            "user_id": current_archetype.user_id,
            "content_id": content_id,
            "event_type": event_type,
            "dwell_time_ms": dwell_ms(event_type),
            "timestamp": iso_z(event_ts),
        }
        key = payload["user_id"].encode("utf-8")
        p.produce(
            TOPIC_EVENTS,
            key=key,
            value=json.dumps(payload).encode("utf-8"),
            callback=delivery_report,
        )
        session_remaining -= 1
        p.poll(0)

        elapsed = time.monotonic() - wall_start
        sleep_for = max(0.0, (INTERVAL_MS / 1000.0) - elapsed)
        time.sleep(sleep_for)


def main() -> None:
    random.seed()
    print("Ensuring Kafka topics exist...")
    ensure_topics()
    p = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "ml-fe-producer",
            "linger.ms": 5,
            "compression.type": "lz4",
        }
    )
    print("Publishing content metadata catalog...")
    publish_metadata(p)
    print("Starting accelerated interaction simulation...")
    simulation_loop(p)


if __name__ == "__main__":
    main()
