"""Contract tests for Kafka JSON schemas (no cluster required)."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _iso8601_z(s: str) -> bool:
    if not isinstance(s, str):
        return False
    try:
        datetime.fromisoformat(s.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def validate_user_event(obj: dict) -> None:
    assert isinstance(obj.get("user_id"), str)
    assert isinstance(obj.get("content_id"), str)
    assert isinstance(obj.get("event_type"), str)
    assert isinstance(obj.get("dwell_time_ms"), int)
    assert _iso8601_z(obj.get("timestamp", ""))


def validate_content_meta(obj: dict) -> None:
    assert isinstance(obj.get("content_id"), str)
    assert isinstance(obj.get("category"), str)
    assert isinstance(obj.get("creator_id"), str)
    assert _iso8601_z(obj.get("publish_timestamp", ""))


def validate_feature_store(obj: dict) -> None:
    assert isinstance(obj.get("entity_id"), str)
    assert isinstance(obj.get("feature_name"), str)
    assert "feature_value" in obj
    assert _iso8601_z(obj.get("computed_at", ""))


def test_user_events_sample_lines():
    path = ROOT / "samples" / "events_sample.jsonl"
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            validate_user_event(json.loads(line))


def test_content_metadata_sample_lines():
    path = ROOT / "samples" / "metadata_sample.jsonl"
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            validate_content_meta(json.loads(line))


def test_feature_store_example_payload():
    validate_feature_store(
        {
            "entity_id": "user_a",
            "feature_name": "click_rate",
            "feature_value": 0.42,
            "computed_at": "2024-01-01T11:00:00Z",
        }
    )


def test_submission_json_schema():
    sub = json.loads((ROOT / "submission.json").read_text(encoding="utf-8"))
    assert isinstance(sub.get("test_user_id"), str)
    assert isinstance(sub.get("test_content_id"), str)


def test_batch_script_smoke():
    import runpy

    runpy.run_path(str(ROOT / "batch_compare" / "batch_features.py"), run_name="__main__")


def test_producer_contains_late_event_logic():
    txt = (ROOT / "producer" / "producer.py").read_text(encoding="utf-8")
    assert "LATE_MIN" in txt and "LATE_MAX" in txt
    assert "random.randint(LATE_MIN, LATE_MAX)" in txt


def test_docker_compose_services_exist():
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    expected = (
        "zookeeper:",
        "kafka:",
        "flink-jobmanager:",
        "flink-taskmanager:",
        "data-producer:",
        "flink-job-submit:",
        "dashboard:",
    )
    for svc in expected:
        assert svc in text
    assert text.count("healthcheck:") >= len(expected)


def test_flink_watermark_constant_in_source():
    src = (
        ROOT
        / "flink-job"
        / "src"
        / "main"
        / "java"
        / "com"
        / "mlfe"
        / "pipeline"
        / "FeaturePipelineJob.java"
    ).read_text(encoding="utf-8")
    assert "forBoundedOutOfOrderness" in src
    assert "Duration.ofSeconds(30)" in src
    assert "TumblingEventTimeWindows.of(Time.hours(1))" in src
    assert "SlidingEventTimeWindows.of(Time.minutes(15), Time.minutes(5))" in src
