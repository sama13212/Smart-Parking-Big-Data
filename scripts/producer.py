
import json
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_PATH = BASE_DIR / "data" / "raw" / "IIoT_Smart_Parking_Management.csv"

# Read dataset
df = pd.read_csv(DATA_PATH)

# Convert timestamp column
df["Timestamp"] = pd.to_datetime(df["Timestamp"])

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

TOPIC = "parking-events"

print(f"Starting replay: {len(df)} records")

try:
    for index, row in df.iterrows():
        event = {
            "event_id": int(index + 1),
            "timestamp": row["Timestamp"].isoformat(),
            "parking_spot_id": int(row["Parking_Spot_ID"]),
            "parking_lot_section": row["Parking_Lot_Section"],
            "occupancy_status": row["Occupancy_Status"],
            "vehicle_type": row["Vehicle_Type"],
            "parking_duration": int(row["Parking_Duration"]),
            "nearby_traffic_level": row["Nearby_Traffic_Level"],
            "sensor_readings": {
                "proximity": float(row["Sensor_Reading_Proximity"]),
                "pressure": float(row["Sensor_Reading_Pressure"]),
                "ultrasonic": float(row["Sensor_Reading_Ultrasonic"])
            }
        }

        producer.send(TOPIC, value=event)
        print(f"Sent event {index + 1}/{len(df)}")

        time.sleep(0.5)

    producer.flush()
    print("All events sent successfully!")

except Exception as e:
    print(f"Producer error: {e}")

finally:
    producer.close()
