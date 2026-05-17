# Real-Time ML Feature Engineering Pipeline with Kafka and Apache Flink

## Overview

This project implements a production-style real-time machine learning feature engineering pipeline using Apache Kafka and Apache Flink.

The system simulates real-world streaming architectures used in recommendation systems, fraud detection, personalization engines, and real-time analytics platforms.

The pipeline continuously ingests simulated user interaction events, processes them using event-time semantics and watermarking in Apache Flink, computes streaming ML features, and stores the latest feature values in Kafka.

All components are containerized and orchestrated using Docker Compose.

---

# System Architecture

The project consists of the following services:

* Apache Zookeeper
* Apache Kafka
* Apache Flink JobManager
* Apache Flink TaskManager
* Data Producer Service
* Feature Engineering Flink Job
* Real-Time Dashboard

## Data Flow

1. The producer generates simulated user activity.
2. Events are published to Kafka topics.
3. Apache Flink consumes the streams.
4. Flink computes real-time ML features.
5. Computed features are written back to Kafka.
6. The dashboard consumes features and displays them in real time.

---

# Features Implemented

## Kafka Topics

### user-events

Stores simulated user interactions.

### content-metadata

Stores content lookup metadata.
Configured as a compacted topic.

### feature-store

Stores latest computed features.
Configured as a compacted topic.

---

# Real-Time Features Computed

## User Features (1-Hour Tumbling Window)

* click_rate
* avg_dwell_time

## Content Features (15-Minute Sliding Window)

* engagement_rate

## Cross Features (Stream-Table Join)

* category_affinity_score

---

# Event-Time Processing

The Flink pipeline uses:

* Event-time semantics
* 30-second bounded out-of-orderness watermarking
* Late event handling
* Stateful window aggregations
* Stream-table joins

The producer intentionally generates delayed events to test watermark handling.

---

# Technologies Used

* Apache Kafka
* Apache Flink
* Docker
* Docker Compose
* Python
* PyFlink
* Streamlit/Dash
* Kafka Python Client

---

# Project Structure

```text
.
├── docker-compose.yml
├── .env.example
├── submission.json
├── ANALYSIS.md
├── producer/
├── flink-job/
├── dashboard/
└── README.md
```

---

# Setup Instructions

## Prerequisites

Install:

* Docker
* Docker Compose

---

# Running the Project

Start all services:

```bash
docker compose up --build -d
```

Check service status:

```bash
docker compose ps
```

All services should become healthy.

---

# Kafka Verification

Open Kafka container:

```bash
docker exec -it mlfeatureengineeringpipeline-kafka-1 bash
```

List topics:

```bash
kafka-topics --bootstrap-server localhost:9092 --list
```

Expected topics:

```text
user-events
content-metadata
feature-store
```

---

# Viewing User Events

```bash
kafka-console-consumer \
--bootstrap-server localhost:9092 \
--topic user-events
```

---

# Viewing Computed Features

```bash
kafka-console-consumer \
--bootstrap-server localhost:9092 \
--topic feature-store
```

---

# Flink Dashboard

Open:

```text
http://localhost:8082
```

The Flink UI displays:

* Running jobs
* Task states
* Watermarks
* Processing metrics

---

# Application Dashboard

Open:

```text
http://localhost:8050
```

Dashboard Features:

* Real-time feature updates
* Entity feature lookup
* Feature freshness metrics
* Current watermark lag
* Late events dropped counter

---

# Late Event Simulation

The producer intentionally generates approximately 5% late events.

These events contain timestamps between 35 and 90 seconds older than the current simulation clock.

This validates:

* Watermark handling
* Out-of-order event processing
* Window correctness

---

# Analysis Report

The project includes an `ANALYSIS.md` file covering:

* Batch vs Streaming divergence
* Late event handling behavior
* Watermark strategy analysis
* Streaming trade-offs

---

# Submission Information

The project includes:

```text
submission.json
```

Containing:

```json
{
  "test_user_id": "user_1",
  "test_content_id": "content_1"
}
```

---

# Validation Checklist

* Docker Compose orchestration
* Healthy containers
* Kafka topics created
* Compact topic configuration
* Producer generates events
* Late event simulation
* Event-time processing
* Watermarking
* Tumbling windows
* Sliding windows
* Stream-table joins
* Feature store sink
* Dashboard visualization
* Real-time updates
* Analysis report

---

# Future Improvements

* Redis-based online feature store
* Schema Registry integration
* Kubernetes deployment
* Flink checkpoint persistence
* Prometheus + Grafana monitoring
* CI/CD automation

---

# Author

Farha Mohammad

Real-Time ML Feature Engineering Pipeline using Apache Kafka and Apache Flink.
