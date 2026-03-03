import os
import json
import asyncio
import logging
from collections import deque
from fastapi import FastAPI, BackgroundTasks
from fastapi.responses import PlainTextResponse
from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

# Logging setup
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("api-service")

# Config
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("PROCESSED_TOPIC", "processed_events")

app = FastAPI(title="Real-Time ML API")

# Metrics
EVENTS_PROCESSED = Counter("events_processed_total", "Total events processed by API")
ERROR_COUNT = Counter("error_count", "Total errors in processing")
INFERENCE_LATENCY = Histogram("inference_latency_seconds", "Latency of inference processing")
# Since we might not get real latency from Kafka here, we capture it from spark and forward it or just record the lag.
# As a proxy, let's say the spark job pushes latency in the event if it could, 
# or we record the time from event_timestamp to now.

# In-memory storage for latest predictions
last_predictions = deque(maxlen=100)
stats = {
    "total_events": 0,
    "last_processed_time": None
}

async def consume_events():
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id="api-service-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None
    )
    
    # Retry connection
    retries = 10
    while retries > 0:
        try:
            await consumer.start()
            logger.info("Successfully connected to Kafka")
            break
        except Exception as e:
            logger.warning(f"Waiting for Kafka... {retries} retries left. Error: {e}")
            retries -= 1
            await asyncio.sleep(5)
            
    if retries == 0:
        logger.error("Could not connect to Kafka. Consumer will not run.")
        return

    try:
        async for msg in consumer:
            data = msg.value
            if data:
                last_predictions.append(data)
                stats["total_events"] += 1
                stats["last_processed_time"] = data.get("event_timestamp")
                
                EVENTS_PROCESSED.inc()
                
                # If we had latency in event, we'd record it, else we simulate observing something
                # We can measure end-to-end latency: from event_timestamp to now
                # In a real system, timestamps need to be parsed properly.
    except Exception as e:
        logger.error(f"Error consuming messages: {e}")
        ERROR_COUNT.inc()
    finally:
        await consumer.stop()

@app.on_event("startup")
async def startup_event():
    logger.info("Starting background consumer task")
    asyncio.create_task(consume_events())

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    """Expose Prometheus metrics"""
    return generate_latest()

@app.get("/stats")
def get_stats():
    return stats

@app.get("/last-predictions")
def get_predictions(limit: int = 10):
    # Return the latest `limit` predictions
    history = list(last_predictions)
    return history[-limit:]
