# Smart Parking Real-Time Analytics

A Big Data project that simulates a real-time smart parking monitoring system using Apache Kafka, Apache NiFi, and Apache Spark Structured Streaming.

## Project Overview

This project processes smart parking events through a streaming pipeline. Historical parking records are replayed as events to simulate incoming sensor data.

The pipeline validates and transforms incoming events before Spark reads and parses the processed data.

## Architecture

    Historical CSV Dataset
            |
            v
    Python Kafka Producer
            |
            v
    Kafka: parking-events
            |
            v
    Apache NiFi
      - ConsumeKafka
      - JoltTransformJSON
      - ValidateRecord
      - PublishKafka
            |
            +----------------------+
            |                      |
            v                      v
    parking-events-processed   parking-events-rejected
            |
            v
    Spark Structured Streaming
            |
            v
    Parse JSON and display structured events

## Technologies

- Python
- Apache Kafka 4.1.1
- Apache NiFi 2.4.0
- Apache Spark 4.3.0
- PySpark
- Pandas
- Docker Compose

## Dataset

The project uses the IIoT_Smart_Parking_Management.csv dataset.

The dataset contains 1,000 parking records, including:
- Parking spot ID and section
- Occupancy status
- Vehicle type
- Parking duration
- Nearby traffic level
- Sensor readings

The Python producer replays the historical records with a delay between events to simulate streaming data. This is a simulation, not a live IoT sensor connection.

## Project Structure

    Smart-Parking-Big-Data/
    |
    |-- data/
    |   |-- raw/
    |       |-- IIoT_Smart_Parking_Management.csv
    |
    |-- nifi/
    |   |-- parking-flow.json
    |
    |-- scripts/
    |   |-- producer.py
    |
    |-- spark/
    |   |-- spark_streaming.py
    |   |-- spark_test.py
    |
    |-- docker-compose.team.yml
    |-- .env.example
    |-- .gitignore
    |-- requirements.txt
    |-- README.md

## Setup and Installation

### 1. Prerequisites

Install:
- Docker Desktop
- Python 3.13
- Java version compatible with your Spark installation

### 2. Clone the Repository

    git clone https://github.com/sama13212/Smart-Parking-Big-Data.git
    cd Smart-Parking-Big-Data

### 3. Configure Environment Variables

Copy the example environment file:

    Copy-Item .env.example .env

Edit .env and set your own NiFi credentials:

    NIFI_USERNAME=admin
    NIFI_PASSWORD=your_secure_password_here

Do not commit or share your .env file.

### 4. Install Python Dependencies

    python -m pip install -r requirements.txt

### 5. Start Kafka and NiFi

    docker compose -f docker-compose.team.yml up -d

NiFi UI:

https://localhost:8443/nifi

Use the credentials configured in .env.

### 6. Import the NiFi Flow

1. Open the NiFi UI.
2. Import nifi/parking-flow.json using the flow definition import option.
3. Configure and enable the required Controller Services.
4. Verify the Kafka connection and processor configurations.
5. Start the processors.

The imported flow may require controller services to be enabled and configured before it can run.

### 7. Start the Kafka Producer

Open a terminal in the project directory:

    python scripts/producer.py

The producer reads the CSV dataset and publishes parking events to:

parking-events

### 8. Start Spark Structured Streaming

Open another terminal:

    python spark/spark_streaming.py

Spark reads processed events from:

parking-events-processed

Parsed events are displayed in the console.

## Kafka Topics

| Topic | Description |
|---|---|
| parking-events | Raw events published by the Python producer |
| parking-events-processed | Validated and transformed events |
| parking-events-rejected | Events that fail validation |

## Notes

- The dataset is replayed to simulate real-time streaming.
- Kafka and NiFi run in Docker containers.
- The Spark application runs locally using PySpark.
- Spark checkpoints are stored locally and excluded from Git.
- The team Docker Compose file uses named volumes to persist service data.
- The local Docker configuration is not included in the repository.

## Future Improvements

- Add a database layer for storing processed events.
- Build real-time parking occupancy analytics.
- Create a Power BI dashboard.
- Add monitoring and alerting for parking availability.
