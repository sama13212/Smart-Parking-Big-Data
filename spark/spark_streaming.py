
import os
import sys
from pathlib import Path

# ==========================================
# 1. WINDOWS CONFIGURATION
# ==========================================

PROJECT_DIR = Path(__file__).resolve().parent.parent

if os.name == "nt":
    hadoop_home = os.environ.get("HADOOP_HOME", r"C:\hadoop")
    hadoop_bin = Path(hadoop_home) / "bin"

    if hadoop_bin.exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["PATH"] = (
            str(hadoop_bin) + os.pathsep + os.environ.get("PATH", "")
        )

        java_option = f"-Djava.library.path={hadoop_bin}"
        current_options = os.environ.get("JAVA_TOOL_OPTIONS", "")

        if java_option not in current_options:
            os.environ["JAVA_TOOL_OPTIONS"] = (
                current_options + " " + java_option
            ).strip()

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    when,
    lit,
    count,
    countDistinct,
    sum as spark_sum,
    avg,
    min as spark_min,
    max as spark_max,
    round as spark_round,
    pmod,
    concat_ws,
    length,
    corr,
    coalesce
)

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType
)


# ==========================================
# 2. PROJECT CONFIGURATION
# ==========================================

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "parking-events-processed"

EVENT_VERSION = 2

CHECKPOINT_PATH = str(
    PROJECT_DIR / "spark" / "checkpoints" / "parsed_json_v2_replay"
)


# ==========================================
# 3. DEFINE COMPLETE JSON SCHEMA
# ==========================================

schema = StructType([

    StructField("event_id", IntegerType(), True),
    StructField("event_version", IntegerType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("ingestion_timestamp", StringType(), True),

    StructField("parking_spot_id", IntegerType(), True),
    StructField("parking_lot_section", StringType(), True),
    StructField("occupancy_status", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("parking_duration", IntegerType(), True),

    StructField("entry_time", IntegerType(), True),
    StructField("exit_time", IntegerType(), True),
    StructField("proximity_to_exit", DoubleType(), True),

    StructField("nearby_traffic_level", StringType(), True),

    StructField("vehicle_type_weight", DoubleType(), True),
    StructField("vehicle_type_height", DoubleType(), True),
    StructField("electric_vehicle", IntegerType(), True),

    StructField("user_type", StringType(), True),
    StructField("user_parking_history", DoubleType(), True),

    StructField("weather_temperature", DoubleType(), True),
    StructField("weather_precipitation", IntegerType(), True),

    StructField("reserved_status", IntegerType(), True),

    StructField("payment_amount", DoubleType(), True),
    StructField("payment_status", StringType(), True),

    StructField("occupancy_rate", DoubleType(), True),
    StructField("parking_violation", IntegerType(), True),
    StructField("environmental_noise_level", DoubleType(), True),
    StructField("dynamic_pricing_factor", DoubleType(), True),
    StructField("spot_size", StringType(), True),

    StructField("sensor_proximity", DoubleType(), True),
    StructField("sensor_pressure", DoubleType(), True),
    StructField("sensor_ultrasonic", DoubleType(), True)

])


# ==========================================
# 4. PROCESS EACH MICRO-BATCH
# ==========================================

def process_batch(batch_df, batch_id):

    print("\n" + "=" * 65)
    print(f"MICRO-BATCH: {batch_id}")
    print("=" * 65)

    events = batch_df.cache()

    try:

        total_messages = events.count()

        if total_messages == 0:
            print("No Version 2 records in this batch.")
            return

        print(f"\nTotal incoming events: {total_messages}")

        # ======================================
        # 5. CALCULATE PARKING DURATION
        # ======================================

        valid_times = (
            col("entry_time").isNotNull()
            & col("exit_time").isNotNull()
            & col("entry_time").between(0, 23)
            & col("exit_time").between(0, 23)
        )

        calculated = (
            events

            .withColumn(
                "parking_duration_calculated",
                when(
                    valid_times,
                    pmod(
                        col("exit_time") - col("entry_time"),
                        lit(24)
                    )
                )
            )

            .withColumn(
                "parking_duration_final",
                when(
                    valid_times
                    & (
                        col("parking_duration").isNull()
                        | (col("parking_duration") == 0)
                    )
                    & (col("entry_time") != col("exit_time")),
                    col("parking_duration_calculated")
                ).otherwise(col("parking_duration"))
            )

            .withColumn(
                "duration_issue",

                when(
                    ~valid_times,
                    "missing_or_invalid_entry_exit_time"
                )

                .when(
                    col("entry_time") == col("exit_time"),
                    "ambiguous_same_hour"
                )

                .when(
                    col("parking_duration").isNull()
                    | (col("parking_duration") == 0),
                    "zero_duration_recalculated"
                )

                .when(
                    col("parking_duration")
                    != col("parking_duration_calculated"),
                    "duration_mismatch"
                )
            )
        )

        # ======================================
        # 6. BUSINESS VALIDATION
        # ======================================

        validation_checks = [

            when(
                col("event_id").isNull(),
                "missing_event_id"
            ),

            when(
                col("parking_spot_id").isNull()
                | ~col("parking_spot_id").between(1, 50),
                "invalid_parking_spot_id"
            ),

            when(
                col("parking_lot_section").isNull()
                | ~col("parking_lot_section").isin(
                    "Zone A", "Zone B", "Zone C", "Zone D"
                ),
                "invalid_parking_zone"
            ),

            when(
                col("occupancy_status").isNull()
                | ~col("occupancy_status").isin(
                    "Occupied", "Vacant"
                ),
                "invalid_occupancy_status"
            ),

            when(
                col("vehicle_type").isNull()
                | ~col("vehicle_type").isin(
                    "Car", "Motorcycle", "Electric Vehicle"
                ),
                "invalid_vehicle_type"
            ),

            when(
                col("parking_duration") < 0,
                "negative_parking_duration"
            ),

            when(
                col("nearby_traffic_level").isNull()
                | ~col("nearby_traffic_level").isin(
                    "Low", "Medium", "High"
                ),
                "invalid_traffic_level"
            ),

            when(
                col("proximity_to_exit") < 0,
                "negative_proximity_to_exit"
            )

        ]

        warning_checks = [

            when(
                col("parking_duration") == 0,
                "zero_duration_recalculated"
            ),

            when(
                col("entry_time").isNull()
                | col("exit_time").isNull(),
                "missing_entry_or_exit_time"
            ),

            when(
                valid_times
                & (col("entry_time") == col("exit_time")),
                "ambiguous_same_hour"
            ),

            when(
                col("proximity_to_exit").isNull(),
                "missing_proximity_to_exit"
            ),

            when(
                col("parking_duration").isNotNull()
                & (col("parking_duration") > 0)
                & valid_times
                & (
                    col("parking_duration")
                    != col("parking_duration_calculated")
                ),
                "duration_mismatch"
            )

        ]

        validated = (

            calculated

            .withColumn(
                "validation_reason",
                concat_ws(" | ", *validation_checks)
            )

            .withColumn(
                "validation_status",
                when(
                    length(col("validation_reason")) == 0,
                    "VALID"
                ).otherwise("INVALID")
            )

            .withColumn(
                "warning_reason",
                concat_ws(" | ", *warning_checks)
            )

        ).cache()

        try:

            # ======================================
            # 7. VALIDATION SUMMARY
            # ======================================

            print("\n--- VALIDATION SUMMARY ---")

            validation_summary = validated.agg(

                count("*").alias("total_messages"),

                countDistinct("event_id").alias("unique_events"),

                (
                    count("*") - countDistinct("event_id")
                ).alias("duplicate_messages"),

                spark_sum(
                    when(
                        col("validation_status") == "VALID", 1
                    ).otherwise(0)
                ).alias("valid_messages"),

                spark_sum(
                    when(
                        col("validation_status") == "INVALID", 1
                    ).otherwise(0)
                ).alias("invalid_messages"),

                spark_sum(
                    when(
                        col("parking_duration") == 0, 1
                    ).otherwise(0)
                ).alias("zero_duration_warnings")

            )

            validation_summary.show(truncate=False)

            # ======================================
            # 8. DISPLAY INCOMING EVENTS
            # ======================================

            print("\n--- LIVE INCOMING EVENTS ---")

            validated.select(
                "event_id",
                "parking_lot_section",
                "occupancy_status",
                "vehicle_type",
                "nearby_traffic_level",
                "entry_time",
                "exit_time",
                "parking_duration",
                "parking_duration_calculated",
                "parking_duration_final",
                "proximity_to_exit",
                "validation_status",
                "duration_issue",
                "warning_reason"
            ).show(20, truncate=False)

            # ======================================
            # 9. INVALID RECORDS
            # ======================================

            print("\n--- INVALID RECORDS ---")

            validated.filter(
                col("validation_status") == "INVALID"
            ).select(
                "event_id",
                "validation_reason"
            ).show(20, truncate=False)

            # ======================================
            # 10. DATA QUALITY WARNINGS
            # ======================================

            print("\n--- DATA QUALITY WARNINGS ---")

            validated.filter(
                length(col("warning_reason")) > 0
            ).select(
                "event_id",
                "parking_spot_id",
                "entry_time",
                "exit_time",
                "parking_duration",
                "parking_duration_final",
                "duration_issue",
                "warning_reason"
            ).show(20, truncate=False)

            # ======================================
            # 11. VALID RECORDS
            # ======================================

            valid_df = (
                validated
                .filter(col("validation_status") == "VALID")
                .dropDuplicates(["event_id", "event_version"])
            )

            # ======================================
            # 12. OCCUPANCY BY ZONE
            # ======================================

            print("\n--- OCCUPANCY BY ZONE ---")

            occupancy = (

                valid_df

                .groupBy("parking_lot_section")

                .agg(

                    countDistinct("event_id").alias("events"),

                    spark_sum(
                        when(
                            col("occupancy_status") == "Occupied", 1
                        ).otherwise(0)
                    ).alias("occupied_events"),

                    spark_sum(
                        when(
                            col("occupancy_status") == "Vacant", 1
                        ).otherwise(0)
                    ).alias("vacant_events")

                )

                .withColumn(
                    "occupancy_rate_pct",
                    spark_round(
                        col("occupied_events")
                        / col("events") * 100,
                        2
                    )
                )

                .orderBy("parking_lot_section")

            )

            occupancy.show(truncate=False)

            # ======================================
            # 13. PARKING DURATION BY ZONE
            # ======================================

            print("\n--- PARKING DURATION BY ZONE ---")

            duration_analysis = (

                valid_df

                .groupBy("parking_lot_section")

                .agg(

                    spark_round(
                        avg("parking_duration_final"), 2
                    ).alias("average_duration"),

                    spark_min(
                        "parking_duration_final"
                    ).alias("minimum_duration"),

                    spark_max(
                        "parking_duration_final"
                    ).alias("maximum_duration")

                )

                .orderBy("parking_lot_section")

            )

            duration_analysis.show(truncate=False)

            # ======================================
            # 14. VEHICLE DISTRIBUTION
            # ======================================

            print("\n--- VEHICLE DISTRIBUTION ---")

            valid_df.groupBy("vehicle_type").agg(
                countDistinct("event_id").alias("event_count")
            ).orderBy("vehicle_type").show(truncate=False)

            # ======================================
            # 15. TRAFFIC AND EXIT PROXIMITY
            # ======================================

            print("\n--- TRAFFIC VS EXIT PROXIMITY BY ZONE ---")

            traffic_proximity = (

                valid_df

                .filter(
                    col("proximity_to_exit").isNotNull()
                )

                .groupBy(
                    "parking_lot_section",
                    "nearby_traffic_level"
                )

                .agg(

                    countDistinct(
                        "event_id"
                    ).alias("unique_events"),

                    spark_round(
                        avg("proximity_to_exit"), 2
                    ).alias("avg_proximity_to_exit"),

                    spark_min(
                        "proximity_to_exit"
                    ).alias("min_proximity"),

                    spark_max(
                        "proximity_to_exit"
                    ).alias("max_proximity")

                )

                .orderBy(
                    "parking_lot_section",
                    "nearby_traffic_level"
                )

            )

            traffic_proximity.show(truncate=False)

            # ======================================
            # 16. TRAFFIC-PROXIMITY CORRELATION
            # ======================================

            print("\n--- TRAFFIC / PROXIMITY CORRELATION ---")

            scored_df = (

                valid_df

                .filter(
                    col("proximity_to_exit").isNotNull()
                )

                .withColumn(
                    "traffic_level_score",

                    when(
                        col("nearby_traffic_level") == "Low", 1
                    )

                    .when(
                        col("nearby_traffic_level") == "Medium", 2
                    )

                    .when(
                        col("nearby_traffic_level") == "High", 3
                    )
                )

            )

            correlation = (

                scored_df

                .groupBy("parking_lot_section")

                .agg(

                    countDistinct(
                        "event_id"
                    ).alias("unique_events"),

                    spark_round(
                        corr(
                            "traffic_level_score",
                            "proximity_to_exit"
                        ),
                        3
                    ).alias("traffic_proximity_correlation")

                )

                .orderBy("parking_lot_section")

            )

            correlation.show(truncate=False)

            print(f"\nMicro-Batch {batch_id} completed successfully.")

        finally:
            validated.unpersist()

    finally:
        events.unpersist()


# ==========================================
# 17. CREATE SPARK SESSION
# ==========================================

spark = (

    SparkSession.builder

    .appName("SmartParkingLiveAnalytics")

    .master("local[*]")

    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
    )

    .config(
        "spark.sql.session.timeZone",
        "Africa/Cairo"
    )

    .getOrCreate()

)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# 18. READ FROM KAFKA
# ==========================================

kafka_df = (

    spark.readStream

    .format("kafka")

    .option(
        "kafka.bootstrap.servers",
        KAFKA_SERVER
    )

    .option(
        "subscribe",
        KAFKA_TOPIC
    )

    # Read retained messages on the first run.
    # Existing old messages are filtered below.
    .option(
        "startingOffsets",
        "earliest"
    )

    .option(
        "maxOffsetsPerTrigger",
        1000
    )

    .load()

)


# ==========================================
# 19. PARSE JSON AND SELECT NEW VERSION
# ==========================================

parsed_df = (

    kafka_df

    .select(
        from_json(
            col("value").cast("string"),
            schema
        ).alias("data")
    )

    .select("data.*")

    .filter(
        col("event_version") == EVENT_VERSION
    )

)

print("\nSpark Schema:")
parsed_df.printSchema()


# ==========================================
# 20. START LIVE STREAMING
# ==========================================

query = (

    parsed_df

    .writeStream

    .foreachBatch(process_batch)

    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )

    .trigger(
        processingTime="2 seconds"
    )

    .start()

)

print("\n" + "=" * 65)
print("SMART PARKING LIVE ANALYTICS STARTED")
print("=" * 65)

print(f"Kafka Topic: {KAFKA_TOPIC}")
print(f"Event Version: {EVENT_VERSION}")
print(f"Checkpoint: {CHECKPOINT_PATH}")

print("\nSpark is now receiving and processing events...")
print("Press Ctrl + C to stop the streaming query.")

query.awaitTermination()
