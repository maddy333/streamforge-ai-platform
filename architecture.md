# Real-Time ML Streaming Platform Architecture

## System Overview
This project simulates an enterprise real-time machine learning architecture. It streams events through Kafka, processes them with Spark Structured Streaming (including ML inference), serves the predictions via FastAPI, and monitors the entire pipeline using Prometheus and Grafana.

## Components & Data Flow
`Producer -> Kafka -> Spark Streaming -> Model Inference -> Kafka (processed topic) -> FastAPI -> Prometheus -> Grafana`

1. **Producer Service**: Generates continual JSON events simulating user transactions and sends them to a Kafka `events` topic.
2. **Kafka & Zookeeper**: Acts as the central nervous system, buffering high-throughput events.
3. **Spark Streaming**: Consumes raw events, performs feature engineering, and applies a pre-trained ML model for inference (Logistic Regression). Results are pushed to a `processed_events` Kafka topic.
4. **FastAPI Service**: Consumes the `processed_events` topic to serve recent predictions and expose metrics.
5. **Prometheus & Grafana**: Scrapes metrics from FastAPI, Kafka, and Spark to provide real-time observability dashboards.

## Fault Tolerance & Resiliency
### What happens if a Kafka broker dies?
Kafka is designed as a distributed cluster. If a broker fails, partitions with replicas on that broker fail over to other brokers containing in-sync replicas. Producers and consumers will briefly disconnect and then automatically reconnect to the new leaders, ensuring no data loss.

### What happens if Spark crashes?
Spark Streaming uses write-ahead logs and checkpointing. If the Spark driver or executor crashes, the application can be restarted. Spark will read the latest offsets from the checkpoint directory and resume processing exactly from where it left off, guaranteeing **exactly-once** processing semantics.

### How does checkpointing work?
Spark Structured Streaming periodically saves metadata about the current stream state, including Kafka offsets, to a durable storage (like HDFS, S3, or local volume). Upon restart, Spark reads this checkpoint to determine the next offsets to consume.

### How is backpressure handled?
Spark Structured Streaming handles backpressure by automatically limiting the rate at which it consumes records from Kafka based on the processing capabilities. Kafka itself is highly durable and will simply queue events (respecting retention policies) until Spark is ready to consume them.
