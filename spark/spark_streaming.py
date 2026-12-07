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
    pmod,
    concat_ws,
    length,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
)


# ==========================================
# 2. PROJECT CONFIGURATION
# ==========================================

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "parking-events-processed"
EVENT_VERSION = 2

CHECKPOINT_PATH = str(
    PROJECT_DIR / "spark" / "checkpoints" / "parsed_json_v2_demo_20261207"
)


# ==========================================
# 3. SQL SERVER JDBC CONFIGURATION
# ==========================================

JDBC_URL = (
    "jdbc:sqlserver://localhost:1433;"
    "databaseName=SmartParkingDB;"
    "encrypt=true;"
    "trustServerCertificate=true"
)

JDBC_USER = "smartparking_user"
JDBC_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
JDBC_JAR = PROJECT_DIR / "jars" / "mssql-jdbc-13.6.0.jre11.jar"

RAW_TABLE = "parking_events_raw"
VALIDATED_TABLE = "parking_events_validated"

RAW_COLUMNS = [
    "event_id",
    "event_version",
    "event_timestamp",
    "ingestion_timestamp",
    "parking_spot_id",
    "parking_lot_section",
    "occupancy_status",
    "vehicle_type",
    "parking_duration",
    "entry_time",
    "exit_time",
    "proximity_to_exit",
    "nearby_traffic_level",
    "vehicle_type_weight",
    "vehicle_type_height",
    "electric_vehicle",
    "user_type",
    "user_parking_history",
    "weather_temperature",
    "weather_precipitation",
    "reserved_status",
    "payment_amount",
    "payment_status",
    "occupancy_rate",
    "parking_violation",
    "environmental_noise_level",
    "dynamic_pricing_factor",
    "spot_size",
    "sensor_proximity",
    "sensor_pressure",
    "sensor_ultrasonic",
]

VALIDATED_COLUMNS = RAW_COLUMNS + [
    "parking_duration_calculated",
    "parking_duration_final",
    "duration_issue",
    "validation_reason",
    "validation_status",
    "warning_reason",
]


def write_new_events_to_sql(df, table_name, spark_session, columns):
    """Append only event IDs that are not already present in the target table."""

    db_password = os.environ.get("SMARTPARKING_DB_PASSWORD")
    if not db_password:
        raise RuntimeError(
            "SMARTPARKING_DB_PASSWORD environment variable is not set."
        )

    existing_ids = (
        spark_session.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option(
            "dbtable",
            f"(SELECT event_id FROM dbo.{table_name}) AS existing_ids",
        )
        .option("user", JDBC_USER)
        .option("password", db_password)
        .option("driver", JDBC_DRIVER)
        .load()
    )

    new_events = (
        df
        .filter(col("event_id").isNotNull())
        .dropDuplicates(["event_id"])
        .join(existing_ids, on="event_id", how="left_anti")
        .select(*columns)
        .cache()
    )

    try:
        new_count = new_events.count()

        if new_count == 0:
            print(f"No new events to insert into dbo.{table_name}.")
            return

        (
            new_events.write
            .format("jdbc")
            .mode("append")
            .option("url", JDBC_URL)
            .option("dbtable", f"dbo.{table_name}")
            .option("user", JDBC_USER)
            .option("password", db_password)
            .option("driver", JDBC_DRIVER)
            .option("batchsize", "500")
            .save()
        )

        print(
            f"Successfully inserted {new_count} events into dbo.{table_name}."
        )
    finally:
        new_events.unpersist()


# ==========================================
# 4. DEFINE COMPLETE JSON SCHEMA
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
    StructField("sensor_ultrasonic", DoubleType(), True),
])


# ==========================================
# 5. PROCESS EACH MICRO-BATCH
# ==========================================

def process_batch(batch_df, batch_id):
    print("\n" + "=" * 65)
    print(f"MICRO-BATCH: {batch_id}")
    print("=" * 65)

    events = batch_df.cache()
    validated = None

    try:
        total_messages = events.count()

        if total_messages == 0:
            print("No Version 2 records in this batch.")
            return

        print(f"\nTotal incoming events: {total_messages}")

        # ======================================
        # 5.1 CALCULATE PARKING DURATION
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
                        lit(24),
                    ),
                ),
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
                    col("parking_duration_calculated"),
                ).otherwise(col("parking_duration")),
            )
            .withColumn(
                "duration_issue",
                when(
                    ~valid_times,
                    "missing_or_invalid_entry_exit_time",
                )
                .when(
                    col("entry_time") == col("exit_time"),
                    "ambiguous_same_hour",
                )
                .when(
                    col("parking_duration").isNull()
                    | (col("parking_duration") == 0),
                    "zero_duration_recalculated",
                )
                .when(
                    col("parking_duration")
                    != col("parking_duration_calculated"),
                    "duration_mismatch",
                ),
            )
        )

        # ======================================
        # 5.2 BUSINESS VALIDATION
        # ======================================

        validation_checks = [
            when(col("event_id").isNull(), "missing_event_id"),
            when(
                col("parking_spot_id").isNull()
                | ~col("parking_spot_id").between(1, 50),
                "invalid_parking_spot_id",
            ),
            when(
                col("parking_lot_section").isNull()
                | ~col("parking_lot_section").isin(
                    "Zone A", "Zone B", "Zone C", "Zone D"
                ),
                "invalid_parking_zone",
            ),
            when(
                col("occupancy_status").isNull()
                | ~col("occupancy_status").isin("Occupied", "Vacant"),
                "invalid_occupancy_status",
            ),
            when(
                col("vehicle_type").isNull()
                | ~col("vehicle_type").isin(
                    "Car", "Motorcycle", "Electric Vehicle"
                ),
                "invalid_vehicle_type",
            ),
            when(
                col("parking_duration") < 0,
                "negative_parking_duration",
            ),
            when(
                col("nearby_traffic_level").isNull()
                | ~col("nearby_traffic_level").isin(
                    "Low", "Medium", "High"
                ),
                "invalid_traffic_level",
            ),
            when(
                col("proximity_to_exit") < 0,
                "negative_proximity_to_exit",
            ),
        ]

        warning_checks = [
            when(
                col("parking_duration") == 0,
                "zero_duration_recalculated",
            ),
            when(
                col("entry_time").isNull() | col("exit_time").isNull(),
                "missing_entry_or_exit_time",
            ),
            when(
                valid_times & (col("entry_time") == col("exit_time")),
                "ambiguous_same_hour",
            ),
            when(
                col("proximity_to_exit").isNull(),
                "missing_proximity_to_exit",
            ),
            when(
                col("parking_duration").isNotNull()
                & (col("parking_duration") > 0)
                & valid_times
                & (
                    col("parking_duration")
                    != col("parking_duration_calculated")
                ),
                "duration_mismatch",
            ),
        ]

        validated = (
            calculated
            .withColumn(
                "validation_reason",
                concat_ws(" | ", *validation_checks),
            )
            .withColumn(
                "validation_status",
                when(
                    length(col("validation_reason")) == 0,
                    "VALID",
                ).otherwise("INVALID"),
            )
            .withColumn(
                "warning_reason",
                concat_ws(" | ", *warning_checks),
            )
            .cache()
        )

        # ======================================
        # 5.3 DATABASE INGESTION ONLY
        # ======================================
        # Analytics remain in spark_analytics.py and are not run here.

        print("\n--- DATABASE INGESTION ---")

        write_new_events_to_sql(
            events.select(*RAW_COLUMNS),
            RAW_TABLE,
            spark,
            RAW_COLUMNS,
        )

        write_new_events_to_sql(
            validated.select(*VALIDATED_COLUMNS),
            VALIDATED_TABLE,
            spark,
            VALIDATED_COLUMNS,
        )

        print(f"Micro-Batch {batch_id} completed successfully.")

    finally:
        if validated is not None:
            validated.unpersist()
        events.unpersist()


# ==========================================
# 6. VALIDATE RUNTIME REQUIREMENTS
# ==========================================

if not os.environ.get("SMARTPARKING_DB_PASSWORD"):
    raise RuntimeError(
        "SMARTPARKING_DB_PASSWORD environment variable is not set. "
        "Set it in this PowerShell session before starting Spark."
    )

if not JDBC_JAR.is_file():
    raise FileNotFoundError(f"SQL Server JDBC driver not found: {JDBC_JAR}")


# ==========================================
# 7. CREATE SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName("SmartParkingLiveIngestion")
    .master("local[2]")
    .config("spark.jars", str(JDBC_JAR))
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
    )
    .config("spark.sql.session.timeZone", "Africa/Cairo")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.default.parallelism", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# 8. READ FROM KAFKA
# ==========================================

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", KAFKA_TOPIC)
    # startingOffsets applies only when there is no existing checkpoint.
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 1000)
    .load()
)


# ==========================================
# 9. PARSE JSON AND SELECT EVENT VERSION 2
# ==========================================

parsed_df = (
    kafka_df
    .select(
        from_json(
            col("value").cast("string"),
            schema,
        ).alias("data")
    )
    .select("data.*")
    .filter(col("event_version") == EVENT_VERSION)
)

print("\nSpark Schema:")
parsed_df.printSchema()


# ==========================================
# 10. START LIVE STREAMING
# ==========================================

query = (
    parsed_df.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="2 seconds")
    .start()
)

print("\n" + "=" * 65)
print("SMART PARKING LIVE INGESTION STARTED")
print("=" * 65)
print(f"Kafka Topic: {KAFKA_TOPIC}")
print(f"Event Version: {EVENT_VERSION}")
print(f"Checkpoint: {CHECKPOINT_PATH}")
print(f"SQL Database: SmartParkingDB")
print(f"Raw Table: dbo.{RAW_TABLE}")
print(f"Validated Table: dbo.{VALIDATED_TABLE}")
print("\nSpark is now receiving, validating, and saving events...")
print("Press Ctrl + C to stop the streaming query.")

query.awaitTermination()
