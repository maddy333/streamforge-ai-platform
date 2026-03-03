# Real-Time ML Streaming Platform

## Problem Statement
In modern enterprise environments, processing data in real-time is critical for use cases like fraud detection, dynamic pricing, and recommendation engines. This project demonstrates a production-grade architecture for ingesting, processing, and serving machine learning predictions on streaming data.

## Architecture
The system consists of the following microservices:
- **Event Producer**: Simulates incoming user transactions and pushes them to Kafka.
- **Kafka / Zookeeper**: Central event broker.
- **Spark Streaming**: Consumes from Kafka, applies feature engineering and ML inference, and writes results back to a new Kafka topic.
- **API Service (FastAPI)**: Serves the predicted results and exposes service health and metrics.
- **Monitoring**: Prometheus for metrics collection and Grafana for visualization.

![Architecture Diagram](architecture.md)
*See [architecture.md](architecture.md) for deeper fault tolerance and resiliency details.*

## Deployment Steps
### Local Docker Compose Deployment
1. **Prerequisites**: Ensure you have Docker and Docker Compose installed.
2. **Build and Run**: Run the following from the root directory to spin up all services:
   ```bash
   docker-compose up --build -d
   ```
3. **Accessing Services**:
   - API Service: `http://localhost:8000`
   - API Docs: `http://localhost:8000/docs`
   - Grafana Dashboard: `http://localhost:3000` (admin/admin)
   - Prometheus: `http://localhost:9090`

### Kubernetes Deployment (Production)
Kubernetes manifests are provided in the `k8s/` directory.

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/kafka-zookeeper.yaml
kubectl apply -f k8s/producer.yaml
kubectl apply -f k8s/spark-streaming.yaml
kubectl apply -f k8s/api-service.yaml
kubectl apply -f k8s/monitoring.yaml
```

## Scaling Strategy
- **Kafka**: Add more broker nodes and increase partition counts for high-throughput topics.
- **Spark Streaming**: Add more worker nodes/executors to parallelize processing across Kafka partitions.
- **API Service**: Deploy multiple replicas behind a load balancer. It remains stateless, reading from the underlying data sink or caching layer.
- **Producer**: Easily replicated for higher synthetic load generation.

## Observability
The platform focuses heavily on observability:
- **Metrics**: Tracked metrics include `events_processed_total`, `inference_latency_seconds`, `kafka_lag`, and `error_count`.
- **Prometheus**: Automatically scrapes the `/metrics` endpoint of the FastAPI service and JMX metrics of Kafka/Spark.
- **Grafana**: Pre-configured dashboards to visualize throughput, latency, and error rates.

## Production Considerations
- **Security**: In a real-world scenario, enable TLS/mTLS between Kafka and clients, secure the API with authentication, and lock down Grafana/Prometheus.
- **Persistence**: Consider long-term storage (S3, GCS) for raw events to enable model retraining.
- **CI/CD**: Add GitHub Actions or GitLab CI pipelines for automated testing, Docker builds, and K8s deployments.
- **Model Registry**: Integrate with tools like MLflow or Seldon Core for dynamic model serving and versioning.
