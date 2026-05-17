## Batch vs. Streaming Divergence

Batch recomputation over a fixed JSONL slice (`samples/events_sample.jsonl` via `batch_compare/batch_features.py`) treats the dataset as complete: every event is visible when aggregating an hour-long tumbling bucket `[t0, t1)` or a 15-minute engagement window ending at a chosen wall-aligned instant. The Flink streaming job instead commits results **only after event-time progress and watermarks**: a tumbling hour closes when the watermark passes the window end (subject to the configured 30-second bounded lateness), and sliding panes emit on their own event-time boundaries. For the **same raw events**, batch counts are therefore identical to streaming **only if** no records arrive late relative to the watermark and windows are aligned the same way.

Three systematic divergences appear in practice:

1. **Late and out-of-order events** — The producer intentionally emits roughly 6% of interactions with timestamps 35–90 seconds behind the simulation clock. Events that fall **within** the 30-second skew allowance are incorporated into the correct hour/slide; events **older than watermark − gap** are routed to Flink’s late side-output stream and counted toward **late_events_dropped** (surfaced on the dashboard via the `pipeline-metrics` topic). A batch job that replays the log in timestamp order will still attach those rows to the analytic window they belong to, so batch affinity or click-rate numbers can be **strictly higher** than streaming for the same nominal clock interval.

2. **Window boundary semantics** — Tumbling and sliding windows are defined on **event time**, not processing time. Batch code that buckets by “hour of day” on wall-clock ingestion time (or that truncates timestamps differently from Flink’s UTC alignment) will drift from streaming outputs even without late data.

3. **Compaction and serving state** — The `feature-store` topic retains the **latest keyed record** per `(entity_id, feature_name)`. A batch script computes offline snapshots; the stream continuously **overwrites** prior values. Point-in-time comparisons therefore differ unless the batch cut matches exactly the same window emission instant.

**Model implications:** Training on batch-offline labels but serving streaming features skews labels toward slightly richer engagement counts whenever late events exist; conversely, deploying a model trained on replayed logs without respecting watermark latency can overestimate freshness-sensitive signals (short-session intent, fraud velocity).

---

## Late Event Handling

The Flink source applies **`WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`** on `user-events`, fixing bounded lateness at exactly 30 seconds per requirements. Watermarks advance with the minimum “complete” event time across parallel sources minus that skew; window operators allow default `allowedLateness` (zero): records arriving **after** the watermark has passed the window end are not merged into aggregates and are emitted on **`sideOutputLateData`** for each of the user, content, and affinity branches.

Operational evidence:

- **Dashboard / Kafka:** The job aggregates late side outputs into five-second processing-time buckets and publishes JSON lines to **`pipeline-metrics`** with `"metric": "late_events_dropped"`. The dashboard consumer increments **Late events dropped (cumulative)** from this topic, so the counter rises whenever watermark-advanced windows reject tardy interactions.

- **Producer:** At least ~6% of produced interactions carry timestamps intentionally lagging **35–90 seconds**, i.e., usually beyond the 30-second tolerance, ensuring measurable drops under normal simulation load.

- **Effect of tolerance:** Stretching skew to 60 seconds would admit more stragglers into closed windows (reducing drops but delaying watermark advance and increasing latency). Shrinking toward zero tightens correctness for low-latency slices but increases drop volume under jitter.

If an event arrives **after** its window has fired **and** exceeds allowed lateness, it contributes **only** to the late side-output path—not to `click_rate`, `engagement_rate`, or `category_affinity_score`—matching strict event-time semantics for downstream ML consumers.
