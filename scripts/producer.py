
import json
import time
import math
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer


# ==========================================
# 1. PROJECT CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_PATH = (
    BASE_DIR
    / "data"
    / "raw"
    / "IIoT_Smart_Parking_Management.csv"
)

TOPIC = "parking-events"
EVENT_VERSION = 2


# ==========================================
# 2. CONVERT PANDAS VALUES TO JSON
# ==========================================

def json_safe(value):

    if pd.isna(value):
        return None

    if isinstance(value, pd.Timestamp):
        return value.isoformat()

    if hasattr(value, "item"):
        value = value.item()

    if isinstance(value, float) and not math.isfinite(value):
        return None

    return value


# ==========================================
# 3. READ DATASET
# ==========================================

df = pd.read_csv(DATA_PATH)

df["Timestamp"] = pd.to_datetime(
    df["Timestamp"],
    errors="coerce"
)

# Check all original dataset columns
required_columns = [
    "Timestamp",
    "Parking_Spot_ID",
    "Sensor_Reading_Proximity",
    "Sensor_Reading_Pressure",
    "Vehicle_Type_Weight",
    "Vehicle_Type_Height",
    "User_Type",
    "Weather_Temperature",
    "Weather_Precipitation",
    "Nearby_Traffic_Level",
    "Entry_Time",
    "Exit_Time",
    "Electric_Vehicle",
    "Reserved_Status",
    "Occupancy_Rate",
    "Payment_Amount",
    "Parking_Lot_Section",
    "Payment_Status",
    "Occupancy_Status",
    "Vehicle_Type",
    "Parking_Violation",
    "Sensor_Reading_Ultrasonic",
    "Parking_Duration",
    "Environmental_Noise_Level",
    "Dynamic_Pricing_Factor",
    "Spot_Size",
    "Proximity_To_Exit",
    "User_Parking_History"
]

missing_columns = [
    column for column in required_columns
    if column not in df.columns
]

if missing_columns:
    raise ValueError(
        f"Missing dataset columns: {missing_columns}"
    )

print(f"Dataset loaded: {len(df)} records")
print(f"Original columns: {len(required_columns)}")


# ==========================================
# 4. CONNECT TO KAFKA
# ==========================================

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(
        value,
        allow_nan=False
    ).encode("utf-8")
)


# ==========================================
# 5. MAP ALL ORIGINAL DATASET COLUMNS
# ==========================================

column_mapping = {
    "Parking_Spot_ID": "parking_spot_id",
    "Vehicle_Type_Weight": "vehicle_type_weight",
    "Vehicle_Type_Height": "vehicle_type_height",
    "User_Type": "user_type",
    "Weather_Temperature": "weather_temperature",
    "Weather_Precipitation": "weather_precipitation",
    "Nearby_Traffic_Level": "nearby_traffic_level",
    "Entry_Time": "entry_time",
    "Exit_Time": "exit_time",
    "Electric_Vehicle": "electric_vehicle",
    "Reserved_Status": "reserved_status",
    "Occupancy_Rate": "occupancy_rate",
    "Payment_Amount": "payment_amount",
    "Parking_Lot_Section": "parking_lot_section",
    "Payment_Status": "payment_status",
    "Occupancy_Status": "occupancy_status",
    "Vehicle_Type": "vehicle_type",
    "Parking_Violation": "parking_violation",
    "Parking_Duration": "parking_duration",
    "Environmental_Noise_Level": "environmental_noise_level",
    "Dynamic_Pricing_Factor": "dynamic_pricing_factor",
    "Spot_Size": "spot_size",
    "Proximity_To_Exit": "proximity_to_exit",
    "User_Parking_History": "user_parking_history"
}


# ==========================================
# 6. SEND EVENTS
# ==========================================

print(f"\nStarting replay: {len(df)} records")
print(f"Kafka Topic: {TOPIC}")
print(f"Event Version: {EVENT_VERSION}")

try:

    for index, row in df.iterrows():

        # Keep the existing timestamp format
        timestamp = row["Timestamp"]

        # Map all 24 remaining scalar columns
        event = {
            new_name: json_safe(row[old_name])
            for old_name, new_name in column_mapping.items()
        }

        # Event metadata
        event.update({
            "event_id": int(index + 1),
            "event_version": EVENT_VERSION,

            "timestamp": (
                timestamp.isoformat()
                if pd.notna(timestamp)
                else None
            ),

            "ingestion_timestamp": (
                datetime.now(timezone.utc).isoformat()
            )
        })

        # Preserve the existing nested sensor structure
        event["sensor_readings"] = {

            "proximity": json_safe(
                row["Sensor_Reading_Proximity"]
            ),

            "pressure": json_safe(
                row["Sensor_Reading_Pressure"]
            ),

            "ultrasonic": json_safe(
                row["Sensor_Reading_Ultrasonic"]
            )

        }

        # Send event to Kafka
        producer.send(
            TOPIC,
            value=event
        )

        print(
            f"Sent event {index + 1}/{len(df)}"
        )

        time.sleep(0.5)

    producer.flush()

    print("\nAll events sent successfully!")

except Exception as e:

    print(f"Producer error: {e}")
    raise

finally:

    producer.close()
