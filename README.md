# Real-Time Feature Engineering Pipeline

## Overview

This project implements a production-style real-time feature engineering pipeline using Apache Kafka and Apache Flink.

The pipeline simulates user interactions, computes real-time ML features, and stores the latest features inside a compacted Kafka topic.

---

## Tech Stack

- Python 3.11
- Apache Kafka
- Apache Flink
- Docker
- Docker Compose
- Streamlit
- kafka-python

---

## Project Structure

```
.
├── dashboard
├── data
├── flink-job
├── producer
├── scripts
├── docker-compose.yml
├── README.md
├── ANALYSIS.md
└── submission.json
```

---

## Features

- User Event Producer
- Kafka Topics
- Event-Time Processing
- Watermark Strategy (30 seconds)
- User Features
- Content Features
- Category Affinity
- Feature Store
- Streamlit Dashboard

---

## Kafka Topics

### user-events

Stores simulated user interactions.

### content-metadata

Compacted topic storing latest metadata.

### feature-store

Compacted topic storing latest feature values.

---

## Run

```bash
docker compose build
```

```bash
docker compose up
```

Dashboard

```
http://localhost:8501
```

Flink UI

```
http://localhost:8081
```

---

## Output Features

- click_rate
- avg_dwell_time
- engagement_rate
- category_affinity

---

## Author

Real-Time Feature Engineering Pipeline