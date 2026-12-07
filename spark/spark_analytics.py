import os
import sys
from pathlib import Path

# ==========================================
# 1. PROJECT CONFIGURATION
# ==========================================

PROJECT_DIR = Path(__file__).resolve().parent.parent

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "parking-events-processed"

# ==========================================
# SQL SERVER CONFIGURATION
# ==========================================

JDBC_URL = (
    "jdbc:sqlserver://localhost:1433;"
    "databaseName=SmartParkingDB;"
    "encrypt=true;"
    "trustServerCertificate=true"
)

JDBC_USER = "smartparking_user"
JDBC_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"

JDBC_JAR = (
    PROJECT_DIR
    / "jars"
    / "mssql-jdbc-13.6.0.jre11.jar"
)

# These are analytics/output tables only. The streaming-ingested
# parking_events_raw and parking_events_validated tables are deliberately
# excluded so their existing rows, identity columns, and foreign keys remain intact.
ANALYTICS_TABLES = {
    "validation_summary",
    "duration_audit",
    "data_quality_warnings",
    "invalid_records",
    "zone_occupancy",
    "vehicle_distribution",
    "traffic_distribution",
    "duration_analysis",
    "sensor_analysis",
    "traffic_proximity_by_zone",
    "zone_correlation",
}


def get_sql_connection(spark):
    """Create a JDBC connection using the configured SQL Server credentials."""

    db_password = os.environ.get("SMARTPARKING_DB_PASSWORD")
    if not db_password:
        raise RuntimeError(
            "SMARTPARKING_DB_PASSWORD environment variable is not set."
        )

    jvm = spark.sparkContext._gateway.jvm
    jvm.java.lang.Class.forName(JDBC_DRIVER)
    connection = jvm.java.sql.DriverManager.getConnection(
        JDBC_URL,
        JDBC_USER,
        db_password,
    )
    return connection


def get_sql_table_columns(spark, table_name):
    """Read the existing SQL table schema without changing the table."""

    if table_name not in ANALYTICS_TABLES:
        raise ValueError(f"Table is not an approved analytics target: {table_name}")

    db_password = os.environ.get("SMARTPARKING_DB_PASSWORD")
    if not db_password:
        raise RuntimeError(
            "SMARTPARKING_DB_PASSWORD environment variable is not set."
        )

    schema_df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option(
            "dbtable",
            f"(SELECT TOP 0 * FROM dbo.[{table_name}]) AS target_schema",
        )
        .option("user", JDBC_USER)
        .option("password", db_password)
        .option("driver", JDBC_DRIVER)
        .load()
    )
    return {field.name.lower() for field in schema_df.schema.fields}


def check_sql_table_permissions(spark, table_name):
    """Check DELETE and INSERT permissions without modifying the target table."""

    if table_name not in ANALYTICS_TABLES:
        raise ValueError(f"Table is not an approved analytics target: {table_name}")

    db_password = os.environ.get("SMARTPARKING_DB_PASSWORD")
    if not db_password:
        raise RuntimeError(
            "SMARTPARKING_DB_PASSWORD environment variable is not set."
        )

    permission_query = f"""        (SELECT
            HAS_PERMS_BY_NAME('dbo.{table_name}', 'OBJECT', 'DELETE') AS can_delete,
            HAS_PERMS_BY_NAME('dbo.{table_name}', 'OBJECT', 'INSERT') AS can_insert
        ) AS permission_check
    """

    permissions = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", permission_query)
        .option("user", JDBC_USER)
        .option("password", db_password)
        .option("driver", JDBC_DRIVER)
        .load()
        .first()
    )

    if permissions is None or permissions["can_delete"] != 1 or permissions["can_insert"] != 1:
        raise PermissionError(
            f"SQL login needs DELETE and INSERT permissions on dbo.{table_name}. "
            "No analytics tables have been cleared yet."
        )


def clear_sql_table(spark, table_name):
    """Delete existing output rows while preserving the table and its constraints."""

    if table_name not in ANALYTICS_TABLES:
        raise ValueError(f"Refusing to clear non-analytics table: {table_name}")

    connection = None
    statement = None
    try:
        connection = get_sql_connection(spark)
        connection.setAutoCommit(False)
        statement = connection.createStatement()
        statement.executeUpdate(f"DELETE FROM dbo.[{table_name}]")
        connection.commit()
    except Exception:
        if connection is not None:
            connection.rollback()
        raise
    finally:
        if statement is not None:
            statement.close()
        if connection is not None:
            connection.close()


def write_to_sql(df, table_name, spark):
    """Refresh an existing analytics table without dropping/recreating its schema."""

    if table_name not in ANALYTICS_TABLES:
        raise ValueError(
            f"Refusing to write to non-analytics table: {table_name}"
        )

    db_password = os.environ.get("SMARTPARKING_DB_PASSWORD")
    if not db_password:
        raise RuntimeError(
            "SMARTPARKING_DB_PASSWORD environment variable is not set."
        )

    # Validate the DataFrame columns before deleting any existing output rows.
    target_columns = get_sql_table_columns(spark, table_name)
    source_columns = {column.lower() for column in df.columns}
    extra_columns = sorted(source_columns - target_columns)

    if extra_columns:
        raise RuntimeError(
            f"Cannot write dbo.{table_name}: DataFrame contains columns not "
            f"present in the SQL table: {extra_columns}. No rows were deleted."
        )

    print(f"Refreshing dbo.{table_name} without dropping its schema...")
    clear_sql_table(spark, table_name)

    (
        df.write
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

    print(f"Successfully refreshed dbo.{table_name}.")


# ==========================================
# WINDOWS HADOOP CONFIGURATION
# ==========================================

if os.name == "nt":
    hadoop_home = os.environ.get("HADOOP_HOME", r"C:\hadoop")
    hadoop_bin = Path(hadoop_home) / "bin"

    if hadoop_bin.exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["PATH"] = (
            str(hadoop_bin)
            + os.pathsep
            + os.environ.get("PATH", "")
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
    concat_ws,
    length,
    corr,
    coalesce,
    pmod,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
)


# ==========================================
# 2. DEFINE JSON SCHEMA
# ==========================================

schema = StructType([
    # Event metadata
    StructField("event_id", IntegerType(), True),
    StructField("event_version", IntegerType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("ingestion_timestamp", StringType(), True),

    # Parking information
    StructField("parking_spot_id", IntegerType(), True),
    StructField("parking_lot_section", StringType(), True),
    StructField("occupancy_status", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("parking_duration", IntegerType(), True),

    # Entry and exit
    StructField("entry_time", IntegerType(), True),
    StructField("exit_time", IntegerType(), True),
    StructField("proximity_to_exit", DoubleType(), True),

    # Traffic
    StructField("nearby_traffic_level", StringType(), True),

    # Vehicle characteristics
    StructField("vehicle_type_weight", DoubleType(), True),
    StructField("vehicle_type_height", DoubleType(), True),
    StructField("electric_vehicle", IntegerType(), True),

    # User information
    StructField("user_type", StringType(), True),
    StructField("user_parking_history", DoubleType(), True),

    # Weather
    StructField("weather_temperature", DoubleType(), True),
    StructField("weather_precipitation", IntegerType(), True),

    # Reservation
    StructField("reserved_status", IntegerType(), True),

    # Payment
    StructField("payment_amount", DoubleType(), True),
    StructField("payment_status", StringType(), True),

    # Parking and pricing
    StructField("occupancy_rate", DoubleType(), True),
    StructField("parking_violation", IntegerType(), True),
    StructField("environmental_noise_level", DoubleType(), True),
    StructField("dynamic_pricing_factor", DoubleType(), True),
    StructField("spot_size", StringType(), True),

    # Sensor readings
    StructField("sensor_proximity", DoubleType(), True),
    StructField("sensor_pressure", DoubleType(), True),
    StructField("sensor_ultrasonic", DoubleType(), True),
])


# ==========================================
# 3. MAIN ANALYTICS FUNCTION
# ==========================================

def main():
    print("\nStarting Smart Parking Analytics...")

    if not os.environ.get("SMARTPARKING_DB_PASSWORD"):
        raise RuntimeError(
            "Set SMARTPARKING_DB_PASSWORD before running the script."
        )

    if not JDBC_JAR.exists():
        raise FileNotFoundError(
            f"SQL Server JDBC driver not found: {JDBC_JAR}"
        )

    spark = (
        SparkSession.builder
        .appName("SmartParkingAnalytics")
        .master("local[2]")
        .config("spark.jars", str(JDBC_JAR))
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
        )
        .config("spark.sql.session.timeZone", "Africa/Cairo")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    parsed_df = None
    raw_df = None
    validated_df = None

    try:
        # ======================================
        # 4. READ EVENTS FROM KAFKA
        # ======================================

        print("\n1. Reading events from Kafka...")

        kafka_df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        parsed_df = (
            kafka_df
            .select(
                from_json(
                    col("value").cast("string"),
                    schema,
                ).alias("data")
            )
            .select("data.*")
            .filter(col("event_version") == 2)
        )

        # Keep the original event fields for the raw DataFrame.
        raw_df = parsed_df

        print("\nParsed Kafka Records:")
        parsed_df.show(10, truncate=False)

        # ======================================
        # 5. PARKING DURATION CORRECTION
        # ======================================

        print("\nCalculating Parking Duration...")

        time_available = (
            col("entry_time").isNotNull()
            & col("exit_time").isNotNull()
            & col("entry_time").between(0, 23)
            & col("exit_time").between(0, 23)
        )

        parsed_df = (
            parsed_df
            .withColumn(
                "parking_duration_calculated",
                when(
                    time_available,
                    pmod(
                        col("exit_time") - col("entry_time"),
                        lit(24),
                    ),
                ).otherwise(lit(None).cast(IntegerType())),
            )
            .withColumn(
                "parking_duration_final",
                when(
                    (col("parking_duration") == 0)
                    & time_available
                    & (col("entry_time") != col("exit_time")),
                    col("parking_duration_calculated"),
                ).otherwise(col("parking_duration")),
            )
            .withColumn(
                "duration_issue",
                when(
                    ~time_available,
                    "missing_or_invalid_entry_exit_time",
                )
                .when(
                    (col("parking_duration") == 0)
                    & (col("entry_time") == col("exit_time")),
                    "ambiguous_same_hour",
                )
                .when(
                    (col("parking_duration") == 0)
                    & (col("entry_time") != col("exit_time")),
                    "zero_duration_recalculated",
                )
                .when(
                    (col("parking_duration") > 0)
                    & (
                        col("parking_duration")
                        != col("parking_duration_calculated")
                    ),
                    "duration_mismatch",
                ),
            )
        ).cache()

        # ======================================
        # 6. BUSINESS VALIDATION
        # ======================================

        print("\n2. Running Business Validation...")

        required_fields = [
            "event_id",
            "event_timestamp",
            "parking_spot_id",
            "parking_lot_section",
            "occupancy_status",
            "vehicle_type",
            "parking_duration",
            "nearby_traffic_level",
            "sensor_proximity",
            "sensor_pressure",
            "sensor_ultrasonic",
        ]

        validation_checks = [
            (col(field).isNull(), f"missing_{field}")
            for field in required_fields
        ]

        validation_checks.extend([
            (
                col("parking_spot_id").isNotNull()
                & ~col("parking_spot_id").between(1, 50),
                "invalid_parking_spot_id",
            ),
            (
                col("parking_lot_section").isNotNull()
                & ~col("parking_lot_section").isin(
                    "Zone A", "Zone B", "Zone C", "Zone D"
                ),
                "invalid_parking_zone",
            ),
            (
                col("occupancy_status").isNotNull()
                & ~col("occupancy_status").isin("Occupied", "Vacant"),
                "invalid_occupancy_status",
            ),
            (
                col("vehicle_type").isNotNull()
                & ~col("vehicle_type").isin(
                    "Car", "Motorcycle", "Electric Vehicle"
                ),
                "invalid_vehicle_type",
            ),
            (
                col("parking_duration").isNotNull()
                & (col("parking_duration") < 0),
                "negative_parking_duration",
            ),
            (
                col("nearby_traffic_level").isNotNull()
                & ~col("nearby_traffic_level").isin(
                    "Low", "Medium", "High"
                ),
                "invalid_traffic_level",
            ),
            (
                col("proximity_to_exit").isNotNull()
                & (col("proximity_to_exit") < 0),
                "negative_proximity_to_exit",
            ),
        ])

        reason_expressions = [
            when(condition, lit(reason))
            for condition, reason in validation_checks
        ]

        # Duration issues and missing proximity are warnings, not failures.
        warning_expressions = [
            when(
                col("duration_issue").isNotNull(),
                col("duration_issue"),
            ),
            when(
                col("proximity_to_exit").isNull(),
                lit("missing_proximity_to_exit"),
            ),
        ]

        validated_df = (
            parsed_df
            .withColumn(
                "validation_reason",
                concat_ws(" | ", *reason_expressions),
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
                concat_ws(" | ", *warning_expressions),
            )
        ).cache()

        valid_df = (
            validated_df
            .filter(col("validation_status") == "VALID")
            .dropDuplicates(["event_id"])
        )

        invalid_df = (
            validated_df
            .filter(col("validation_status") == "INVALID")
            .dropDuplicates(["event_id"])
        )

        # ======================================
        # 7. VALIDATION SUMMARY
        # ======================================

        print("\n3. Validation Summary")

        validation_summary = validated_df.agg(
            count("*").alias("total_messages"),
            countDistinct("event_id").alias("unique_events"),
            (
                count("*") - countDistinct("event_id")
            ).alias("duplicate_messages"),
            coalesce(
                spark_sum(
                    when(
                        col("validation_status") == "VALID", 1
                    ).otherwise(0)
                ),
                lit(0),
            ).alias("valid_messages"),
            coalesce(
                spark_sum(
                    when(
                        col("validation_status") == "INVALID", 1
                    ).otherwise(0)
                ),
                lit(0),
            ).alias("invalid_messages"),
            countDistinct(
                when(
                    col("validation_status") == "VALID",
                    col("event_id"),
                )
            ).alias("valid_unique_events"),
            countDistinct(
                when(
                    col("validation_status") == "INVALID",
                    col("event_id"),
                )
            ).alias("invalid_unique_events"),
            coalesce(
                spark_sum(
                    when(
                        col("parking_duration") == 0, 1
                    ).otherwise(0)
                ),
                lit(0),
            ).alias("zero_duration_warning_messages"),
            countDistinct(
                when(
                    col("parking_duration") == 0,
                    col("event_id"),
                )
            ).alias("zero_duration_warning_events"),
            coalesce(
                spark_sum(
                    when(
                        col("proximity_to_exit").isNull(), 1
                    ).otherwise(0)
                ),
                lit(0),
            ).alias("missing_proximity_messages"),
            countDistinct(
                when(
                    col("proximity_to_exit").isNull(),
                    col("event_id"),
                )
            ).alias("missing_proximity_events"),
        )

        validation_summary.show(truncate=False)

        # ======================================
        # 8. PARKING DURATION AUDIT
        # ======================================

        print("\n4. Parking Duration Audit")

        duration_audit = parsed_df.agg(
            countDistinct(
                when(
                    (col("parking_duration") == 0)
                    & col("entry_time").between(0, 23)
                    & col("exit_time").between(0, 23)
                    & (col("entry_time") != col("exit_time")),
                    col("event_id"),
                )
            ).alias("correctable_zero_duration_events"),
            countDistinct(
                when(
                    (col("parking_duration") == 0)
                    & col("entry_time").between(0, 23)
                    & col("exit_time").between(0, 23)
                    & (col("entry_time") == col("exit_time")),
                    col("event_id"),
                )
            ).alias("ambiguous_duration_events"),
            countDistinct(
                when(
                    (col("parking_duration") > 0)
                    & col("parking_duration_calculated").isNotNull()
                    & (
                        col("parking_duration")
                        != col("parking_duration_calculated")
                    ),
                    col("event_id"),
                )
            ).alias("nonzero_duration_mismatches"),
            countDistinct(
                when(
                    col("parking_duration") == 0,
                    col("event_id"),
                )
            ).alias("total_zero_duration_events"),
        )

        duration_audit.show(truncate=False)

        # ======================================
        # 9. DATA QUALITY WARNINGS
        # ======================================

        print("\n5. Data Quality Warnings")

        warning_df = (
            validated_df
            .filter(length(col("warning_reason")) > 0)
            .dropDuplicates(["event_id"])
        )

        warning_df.select(
            "event_id",
            "parking_spot_id",
            "parking_lot_section",
            "parking_duration",
            "parking_duration_calculated",
            "parking_duration_final",
            "duration_issue",
            "proximity_to_exit",
            "validation_status",
            "warning_reason",
        ).show(50, truncate=False)

        # ======================================
        # 10. INVALID RECORDS
        # ======================================

        print("\n6. Invalid Records")

        invalid_df.select(
            "event_id",
            "validation_reason",
        ).show(50, truncate=False)

        # ======================================
        # 11. OCCUPANCY ANALYSIS BY ZONE
        # ======================================

        print("\n7. Occupancy Analysis by Zone")

        zone_occupancy = (
            valid_df
            .groupBy("parking_lot_section")
            .agg(
                count("*").alias("total_events"),
                spark_sum(
                    when(
                        col("occupancy_status") == "Occupied", 1
                    ).otherwise(0)
                ).alias("occupied_spots_events"),
                spark_sum(
                    when(
                        col("occupancy_status") == "Vacant", 1
                    ).otherwise(0)
                ).alias("vacant_spots_events"),
            )
            .withColumn(
                "occupancy_rate_pct",
                spark_round(
                    col("occupied_spots_events")
                    / col("total_events") * 100,
                    2,
                ),
            )
            .orderBy("parking_lot_section")
        )

        zone_occupancy.show(truncate=False)

        # ======================================
        # 12. VEHICLE DISTRIBUTION
        # ======================================

        print("\n8. Vehicle Distribution")

        vehicle_distribution = (
            valid_df
            .groupBy("vehicle_type")
            .agg(count("*").alias("event_count"))
            .orderBy("vehicle_type")
        )

        vehicle_distribution.show(truncate=False)

        # ======================================
        # 13. TRAFFIC DISTRIBUTION
        # ======================================

        print("\n9. Traffic Distribution")

        traffic_distribution = (
            valid_df
            .groupBy("nearby_traffic_level")
            .agg(count("*").alias("event_count"))
            .orderBy("nearby_traffic_level")
        )

        traffic_distribution.show(truncate=False)

        # ======================================
        # 14. PARKING DURATION ANALYSIS
        # ======================================

        print("\n10. Parking Duration by Zone")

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
                ).alias("maximum_duration"),
            )
            .orderBy("parking_lot_section")
        )

        duration_analysis.show(truncate=False)

        # ======================================
        # 15. SENSOR ANALYSIS
        # ======================================

        print("\n11. Average Sensor Readings by Zone")

        sensor_analysis = (
            valid_df
            .groupBy("parking_lot_section")
            .agg(
                spark_round(
                    avg("sensor_proximity"), 2
                ).alias("avg_sensor_proximity"),
                spark_round(
                    avg("sensor_pressure"), 2
                ).alias("avg_sensor_pressure"),
                spark_round(
                    avg("sensor_ultrasonic"), 2
                ).alias("avg_sensor_ultrasonic"),
            )
            .orderBy("parking_lot_section")
        )

        sensor_analysis.show(truncate=False)

        # ======================================
        # 16. TRAFFIC AND PROXIMITY BY ZONE
        # ======================================

        print("\n12. Traffic vs Exit Proximity by Zone")

        proximity_df = (
            valid_df
            .filter(col("proximity_to_exit").isNotNull())
            .withColumn(
                "traffic_level_score",
                when(col("nearby_traffic_level") == "Low", 1)
                .when(col("nearby_traffic_level") == "Medium", 2)
                .when(col("nearby_traffic_level") == "High", 3),
            )
        )

        traffic_proximity_by_zone = (
            proximity_df
            .groupBy(
                "parking_lot_section",
                "nearby_traffic_level",
                "traffic_level_score",
            )
            .agg(
                countDistinct("event_id").alias("unique_events"),
                spark_round(
                    avg("proximity_to_exit"), 2
                ).alias("avg_proximity_to_exit"),
                spark_round(
                    spark_min("proximity_to_exit"), 2
                ).alias("min_proximity"),
                spark_round(
                    spark_max("proximity_to_exit"), 2
                ).alias("max_proximity"),
            )
            .orderBy(
                "parking_lot_section",
                "traffic_level_score",
            )
        )

        traffic_proximity_by_zone.show(100, truncate=False)

        # ======================================
        # 17. TRAFFIC-PROXIMITY CORRELATION
        # ======================================

        print("\n13. Traffic and Proximity Correlation by Zone")

        zone_correlation = (
            proximity_df
            .groupBy("parking_lot_section")
            .agg(
                countDistinct("event_id").alias("unique_events"),
                spark_round(
                    corr(
                        "traffic_level_score",
                        "proximity_to_exit",
                    ),
                    3,
                ).alias("traffic_proximity_correlation"),
            )
            .orderBy("parking_lot_section")
        )

        zone_correlation.show(truncate=False)

        # ======================================
        # 18. SAVE ANALYTICAL OUTPUTS TO SQL
        # ======================================

        print("\nSaving analytical results to SQL Server...")
        print(
            "Raw and validated tables will NOT be overwritten; "
            "their 1,000 streaming-ingested events are preserved."
        )

        tables_to_save = {
            "validation_summary": validation_summary,
            "duration_audit": duration_audit,
            "data_quality_warnings": warning_df,
            "invalid_records": invalid_df,
            "zone_occupancy": zone_occupancy,
            "vehicle_distribution": vehicle_distribution,
            "traffic_distribution": traffic_distribution,
            "duration_analysis": duration_analysis,
            "sensor_analysis": sensor_analysis,
            "traffic_proximity_by_zone": traffic_proximity_by_zone,
            "zone_correlation": zone_correlation,
        }

        # Validate every target schema before modifying any analytics table.
        print("\nChecking SQL target table schemas...")
        for table_name, dataframe in tables_to_save.items():
            target_columns = get_sql_table_columns(spark, table_name)
            source_columns = {column.lower() for column in dataframe.columns}
            extra_columns = sorted(source_columns - target_columns)
            if extra_columns:
                raise RuntimeError(
                    f"Schema mismatch for dbo.{table_name}. "
                    f"DataFrame columns not found in SQL table: {extra_columns}. "
                    "No analytics tables have been cleared yet."
                )
            check_sql_table_permissions(spark, table_name)
            print(f"Schema and permissions OK: dbo.{table_name}")

        # Refresh each output table by DELETE + INSERT. This preserves
        # SQL table definitions, identity columns, primary keys, and FKs.
        for table_name, dataframe in tables_to_save.items():
            print(f"\nSaving table: {table_name}")
            write_to_sql(dataframe, table_name, spark)

        print("\nAll analytical tables saved successfully to SmartParkingDB.")
        print("\nSaved SQL Server Tables:")
        for table_name in tables_to_save:
            print(f"- dbo.{table_name}")

        print("\nSmart Parking Analytics Completed Successfully.")
        print("Streaming tables preserved:")
        print("- dbo.parking_events_raw")
        print("- dbo.parking_events_validated")

    finally:
        if validated_df is not None:
            validated_df.unpersist()

        if parsed_df is not None:
            parsed_df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
