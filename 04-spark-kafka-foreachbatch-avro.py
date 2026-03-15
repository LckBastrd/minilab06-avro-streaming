# spark_kafka_foreachbatch_avro.py
"""
Spark Structured Streaming consumer that reads Avro-encoded messages from Kafka
and writes them as Parquet using foreachBatch().

Requires: pyspark, fastavro
"""
import io
import os

import fastavro
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
from pyspark.sql.functions import col, current_timestamp, lit, udf

# Ensure local "data" directory exists
os.makedirs("data", exist_ok=True)

spark = (
    SparkSession.builder
    .appName("kafka-foreachBatch-avro")
    .getOrCreate()
)

# ----- Paths -----
checkpoint  = "./checkpoint_hsutest_avro"
output_path = "./data"

# Avro schema (must match the producer)
AVRO_SCHEMA = fastavro.parse_schema({
    "type": "record",
    "name": "Event",
    "fields": [
        {"name": "user",   "type": "string"},
        {"name": "event",  "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "ts",     "type": "long"},
    ]
})

# Spark schema for the parsed output
SPARK_SCHEMA = StructType([
    StructField("user",   StringType(), True),
    StructField("event",  StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("ts",     LongType(),   True),
])


def deserialize_avro(raw_bytes: bytes) -> dict:
    """Deserialize Avro binary (schemaless) back to a Python dict."""
    buf = io.BytesIO(raw_bytes)
    return fastavro.schemaless_reader(buf, AVRO_SCHEMA)


# 1) Kafka source
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "hsudemo")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 100)
    .load()
)

# 2) Deserialize Avro payload using a UDF that returns a struct
# We use a Python UDF to decode each Avro message into individual columns
@udf(SPARK_SCHEMA)
def parse_avro(data: bytes):
    if data is None:
        return None
    record = deserialize_avro(data)
    return (record["user"], record["event"], record["amount"], record["ts"])


parsed = raw.select(
    parse_avro(col("value")).alias("data"),
    col("topic"), col("partition"), col("offset"), col("timestamp").alias("kafka_ts")
).select(
    col("data.*"),
    col("topic"), col("partition"), col("offset"), col("kafka_ts")
)


# 3) foreachBatch writer
def write_batch(batch_df, batch_id: int):
    out = (batch_df
           .withColumn("batch_id", lit(batch_id))
           .withColumn("ingest_ts", current_timestamp()))

    (out.write
        .mode("append")
        .partitionBy("batch_id")
        .parquet(output_path))


# 4) Start query
query = (
    parsed.writeStream
    .foreachBatch(write_batch)
    .outputMode("append")
    .option("checkpointLocation", checkpoint)
    .start()
)

query.awaitTermination()
