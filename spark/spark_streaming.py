
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DoubleType
)

# 1. Define the JSON structure
schema = StructType([
    StructField("event_id", IntegerType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("parking_spot_id", IntegerType(), True),
    StructField("parking_lot_section", StringType(), True),
    StructField("occupancy_status", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("parking_duration", IntegerType(), True),
    StructField("nearby_traffic_level", StringType(), True),
    StructField("sensor_proximity", DoubleType(), True),
    StructField("sensor_pressure", DoubleType(), True),
    StructField("sensor_ultrasonic", DoubleType(), True)
])

# 2. Create Spark Session
spark = (
    SparkSession.builder
    .appName("SmartParkingStreaming")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 3. Read processed events from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "parking-events-processed")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 100)
    .load()
)

# 4. Convert Kafka JSON messages into structured columns
parsed_df = (
    kafka_df
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
)

# 5. Display structured data
query = (
    parsed_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", "./spark/checkpoints/parsed_json")
    .start()
)

print("Spark is reading and parsing parking events...")
query.awaitTermination()
