#!/usr/bin/env python3
"""Offline batch feature aggregation for comparison with the streaming pipeline."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc


def parse_ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(UTC)


def load_events(path: Path) -> list[dict]:
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def load_meta(path: Path) -> dict[str, dict]:
    meta = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            r = json.loads(line)
            meta[r["content_id"]] = r
    return meta


def batch_user_hourly(events: list[dict], t0: datetime, t1: datetime) -> dict[str, dict]:
    """Match Flink tumbling [t0, t1) in event-time."""
    out: dict[str, dict] = {}
    by_user: dict[str, list[dict]] = defaultdict(list)
    for e in events:
        ts = parse_ts(e["timestamp"])
        if t0 <= ts < t1:
            by_user[e["user_id"]].append(e)
    for uid, evs in by_user.items():
        total = len(evs)
        clicks = sum(1 for x in evs if x["event_type"].lower() == "click")
        dwell = sum(x["dwell_time_ms"] for x in evs)
        out[uid] = {
            "click_rate": 0.0 if total == 0 else clicks / total,
            "avg_dwell_time": 0.0 if total == 0 else dwell / total,
        }
    return out


def batch_content_sliding(
    events: list[dict], window_end: datetime, size: timedelta, slide: timedelta
) -> dict[str, float]:
    """Engagement in [window_end - size, window_end), aligned to sliding semantics."""
    start = window_end - size
    rates = {}
    by_content: dict[str, list[dict]] = defaultdict(list)
    for e in events:
        ts = parse_ts(e["timestamp"])
        if start <= ts < window_end:
            by_content[e["content_id"]].append(e)
    for cid, evs in by_content.items():
        views = sum(1 for x in evs if x["event_type"].lower() == "view")
        eng = sum(
            1
            for x in evs
            if x["event_type"].lower() in ("like", "share")
        )
        rates[cid] = 0.0 if views == 0 else eng / views
    return rates


def batch_affinity_hourly(
    events: list[dict], meta: dict[str, dict], t0: datetime, t1: datetime
) -> dict[tuple[str, str], int]:
    counts: dict[tuple[str, str], int] = defaultdict(int)
    for e in events:
        ts = parse_ts(e["timestamp"])
        if not (t0 <= ts < t1):
            continue
        m = meta.get(e["content_id"])
        if not m:
            continue
        cat = m["category"]
        counts[(e["user_id"], cat)] += 1
    return counts


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    events_path = root / "samples" / "events_sample.jsonl"
    meta_path = root / "samples" / "metadata_sample.jsonl"
    if not events_path.exists():
        print("No samples/events_sample.jsonl — run tests or capture sample data first.")
        return
    events = load_events(events_path)
    meta = load_meta(meta_path)
    if not events:
        print("Empty sample.")
        return

    t_min = min(parse_ts(e["timestamp"]) for e in events)
    t_max = max(parse_ts(e["timestamp"]) for e in events)
    hour_start = t_min.replace(minute=0, second=0, microsecond=0)
    hour_end = hour_start + timedelta(hours=1)
    user_feats = batch_user_hourly(events, hour_start, hour_end)
    print("Batch user features (first hour bucket):", json.dumps(user_feats, indent=2))

    slide_end = t_max.replace(second=0, microsecond=0)
    content_feats = batch_content_sliding(
        events, slide_end, timedelta(minutes=15), timedelta(minutes=5)
    )
    print(
        "Batch engagement_rate near max event time:",
        json.dumps(dict(list(content_feats.items())[:5]), indent=2),
    )

    aff = batch_affinity_hourly(events, meta, hour_start, hour_end)
    print("Batch affinity counts:", {f"{k[0]}:{k[1]}": v for k, v in aff.items()})


if __name__ == "__main__":
    main()
