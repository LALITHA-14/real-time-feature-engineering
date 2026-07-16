# Batch vs. Streaming Divergence

The streaming pipeline continuously computes features from incoming Kafka events using Apache Flink.

A batch implementation computes features after reading all available events.

Differences observed:

- Streaming features continuously update.
- Batch features are generated only after processing the complete dataset.
- Event ordering can differ.
- Late arriving events are incorporated depending on the configured watermark.
- Window boundaries may produce slightly different aggregate values.

Streaming provides lower latency while batch provides globally consistent results.

---

# Late Event Handling

The Flink pipeline uses Event Time with a bounded out-of-orderness watermark of 30 seconds.

Approximately five percent of generated events contain timestamps between 35 and 90 seconds behind the simulated clock.

Events arriving before the watermark are processed normally.

Events arriving after the watermark has advanced beyond the window are treated as late and are dropped.

The dashboard displays:

- Feature Freshness
- Watermark Lag
- Late Events Dropped

These metrics allow monitoring of pipeline health and correctness.