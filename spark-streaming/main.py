import os
import time
import json
import logging
import joblib
import pandas as pd
from pythonjsonlogger import jsonlogger

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, pandas_udf
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# Logging
logger = logging.getLogger("spark-streaming")
logger.setLevel(logging.INFO)
logHandler = logging.StreamHandler()
formatter = jsonlogger.JsonFormatter('%(asctime)s %(levelname)s %(name)s %(message)s')
logHandler.setFormatter(formatter)
logger.addHandler(logHandler)

# Config
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "events")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "processed_events")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoint")
MODEL_PATH = "model.joblib"

# Load model locally on workers
model = None

@pandas_udf(IntegerType())
def predict_udf(f1: pd.Series, f2: pd.Series, f3: pd.Series) -> pd.Series:
    global model
    if model is None:
        model = joblib.load(MODEL_PATH)
    # create DataFrame for prediction
    X = pd.DataFrame({"f1": f1, "f2": f2, "f3": f3})
    preds = model.predict(X)
    return pd.Series(preds)

def process_batch(df, epoch_id):
    start_time = time.time()
    
    # Writing to Kafka triggers an action. Convert struct back to JSON string for Kafka value.
    df.selectExpr("CAST(transaction_id AS STRING) AS key", "to_json(struct(*)) AS value") \
      .write \
      .format("kafka") \
      .option("kafka.bootstrap.servers", KAFKA_BROKER) \
      .option("topic", OUTPUT_TOPIC) \
      .save()
      
    latency = time.time() - start_time
    count = df.count()
    if count > 0:
        logger.info("Batch processed", extra={
            "epoch_id": epoch_id, 
            "inference_latency_seconds": latency,
            "events_processed": count
        })

def main():
    logger.info("Starting Spark Streaming Machine Learning Service")
    
    spark = SparkSession.builder \
        .appName("RealTimeMLInference") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    # Define schema for input JSON
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_timestamp", StringType(), True),
        StructField("feature_1", DoubleType(), True),
        StructField("feature_2", DoubleType(), True),
        StructField("feature_3", IntegerType(), True)
    ])

    # Read from Kafka
    logger.info(f"Connecting to Kafka at {KAFKA_BROKER}")
    raw_stream = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", INPUT_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse JSON
    parsed_stream = raw_stream \
        .select(from_json(col("value").cast("string"), schema).alias("data")) \
        .select("data.*")

    # Feature Engineering and Inference
    enriched_stream = parsed_stream \
        .withColumn("prediction", predict_udf(col("feature_1"), col("feature_2"), col("feature_3")))

    # Write stream using foreachBatch to capture latency and write to target
    query = enriched_stream \
        .writeStream \
        .foreachBatch(process_batch) \
        .option("checkpointLocation", CHECKPOINT_DIR) \
        .trigger(processingTime="2 seconds") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
