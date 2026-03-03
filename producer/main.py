import os
import json
import time
import uuid
import random
import logging
from datetime import datetime
from kafka import KafkaProducer
from pythonjsonlogger import jsonlogger

# Setup structured logging
logger = logging.getLogger("producer")
logger.setLevel(logging.INFO)
logHandler = logging.StreamHandler()
formatter = jsonlogger.JsonFormatter('%(asctime)s %(levelname)s %(name)s %(message)s')
logHandler.setFormatter(formatter)
logger.addHandler(logHandler)

# Configuration from Environment Variables
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
BATCH_RATE = float(os.getenv("BATCH_RATE", "0.5")) # seconds between batches

def create_event():
    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 1000)}",
        "event_timestamp": datetime.utcnow().isoformat() + "Z",
        "feature_1": round(random.uniform(0, 100), 2),
        "feature_2": round(random.uniform(-50, 50), 2),
        "feature_3": random.choice([0, 1, 2, 3])
    }

def main():
    logger.info("Starting Kafka Producer Service")
    
    # Retry logic for Kafka connection
    producer = None
    retries = 10
    while retries > 0:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda x: json.dumps(x).encode('utf-8'),
                acks='all',
                retries=5
            )
            logger.info("Successfully connected to Kafka broker", extra={"broker": KAFKA_BROKER})
            break
        except Exception as e:
            logger.warning(f"Failed to connect to Kafka. Retries left: {retries - 1}. Error: {e}")
            time.sleep(5)
            retries -= 1

    if not producer:
        logger.error("Could not connect to Kafka after multiple retries. Exiting.")
        return

    events_produced = 0
    try:
        while True:
            event = create_event()
            producer.send(KAFKA_TOPIC, value=event)
            events_produced += 1
            
            if events_produced % 100 == 0:
                logger.info("Batch generated", extra={"events_produced": events_produced})
                
            time.sleep(BATCH_RATE)
            
    except KeyboardInterrupt:
        logger.info("Shutting down producer...")
    except Exception as e:
        logger.error(f"Error in producer loop: {e}")
    finally:
        if producer:
            producer.flush()
            producer.close()
            logger.info("Kafka producer closed gracefully.")

if __name__ == "__main__":
    main()
