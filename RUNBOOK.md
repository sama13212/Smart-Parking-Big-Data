# Smart Parking Big Data — Team Runbook

This runbook is the practical operating guide for the current project pipeline. Follow the steps in order during setup and demo runs. The commands below are written for **Windows PowerShell** and should be executed from the project root unless stated otherwise.

> **Important:** The project simulates a live parking stream by replaying a historical CSV file. It is not connected to physical IoT sensors.

---

## 1. What the pipeline does

```text
Historical CSV
    |
    v
Python Producer
    |
    v
Kafka: parking-events
    |
    v
NiFi: ConsumeKafka
    |
    v
JoltTransformJSON
    |
    v
ValidateRecord
    |
    +------------------------------+
    |                              |
    v                              v
Kafka: parking-events-processed   Kafka: parking-events-rejected
    |
    v
Spark Structured Streaming
    |
    v
Parse JSON into columns and print rows in the console
```

### Responsibilities of each component

| Component | Responsibility |
|---|---|
| `scripts/producer.py` | Reads the CSV, converts each row to a JSON event, and publishes it to `parking-events`. |
| Kafka | Buffers the incoming raw events and the validated/rejected event streams. |
| NiFi | Consumes raw events, flattens the nested sensor readings, validates the record structure, and routes valid and invalid records to separate Kafka topics. |
| `spark/spark_streaming.py` | Reads `parking-events-processed`, parses the JSON into a Spark DataFrame, and prints the structured events. |
| Spark checkpoint | Stores streaming progress so the same Spark query can resume from its saved position. |

**Current scope:** the implemented streaming output is displayed in the Spark console. A database layer, real IoT integration, and a Power BI dashboard are possible future improvements; do not describe them as already implemented.

---

## 2. Before the first run

### Required software

- Docker Desktop, running before starting Kafka or NiFi.
- Python 3.13 (the version used while preparing this repository).
- Java installed and configured for the installed PySpark version. Check with `java -version`.
- Git, if cloning the repository.

### Clone the repository

```powershell
git clone https://github.com/sama13212/Smart-Parking-Big-Data.git
cd Smart-Parking-Big-Data
```

Always run the project commands from this folder. The producer resolves the CSV path relative to the script, and Spark's checkpoint path is relative to the current working directory.

### Create a private environment file

```powershell
Copy-Item .env.example .env
notepad .env
```

Set a private NiFi username and password in `.env`, for example:

```env
NIFI_USERNAME=admin
NIFI_PASSWORD=replace_with_a_strong_private_password
```

Use your own password. Do not commit, upload, screenshot, or send `.env` to the team. The repository includes `.env.example` only; each teammate creates their own `.env` locally.

### Install Python dependencies

Recommended: create a virtual environment first.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

If PowerShell blocks activation for this terminal, run:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

The project dependencies include `pandas`, `kafka-python`, and `pyspark==4.3.0`.

---

## 3. Start Kafka and NiFi

Make sure Docker Desktop is running, then from the project root run:

```powershell
docker compose -f .\docker-compose.team.yml up -d
```

Check container status:

```powershell
docker compose -f .\docker-compose.team.yml ps
```

Expected services/containers:

- Kafka container: `parking-kafka`
- NiFi container: `parking-nifi`

Wait for NiFi to finish starting, then open:

<https://localhost:8443/nifi>

Sign in with the values in your local `.env` file. The first startup can take a little time; do not repeatedly restart the containers while NiFi is initializing.

### Important Docker/Kafka addresses

These addresses are intentionally different depending on where the client runs:

| Client | Kafka bootstrap address |
|---|---|
| Python producer running on Windows | `localhost:9092` |
| Spark running locally on Windows | `localhost:9092` |
| NiFi running inside the Docker network | `kafka:29092` |

Do not replace NiFi's internal address with `localhost:9092`. Inside the NiFi container, `localhost` means the NiFi container itself, not the Kafka container.

---

## 4. Import and start the NiFi flow

Import the exported flow definition from:

`nifi/parking-flow.json`

Use the NiFi UI's flow-definition import option. Import it once per fresh NiFi environment; do not import the same flow repeatedly into an already configured canvas.

After import:

1. Check that the Kafka connection service points to `kafka:29092` and uses the expected PLAINTEXT connection settings for this local Docker network.
2. Open the Controller Services for the imported process group.
3. Enable the required controller services. Imported controller services may be disabled; this is normal. Resolve any validation errors shown by NiFi before starting processors.
4. Confirm the processors and connections are enabled and that the valid and rejected PublishKafka paths point to the correct topics.
5. Start the process group/processors.
6. Check processor bulletins and queue sizes if a processor does not start or data stops moving.

### NiFi flow and record shape

The producer publishes a raw event containing a `timestamp` field and a nested `sensor_readings` object. The Jolt step maps/transforms the event for downstream validation, including flattening the sensor readings.

The processed record is expected to contain these fields:

- `event_id` — integer
- `event_timestamp` — string
- `parking_spot_id` — integer
- `parking_lot_section` — string
- `occupancy_status` — string
- `vehicle_type` — string
- `parking_duration` — integer
- `nearby_traffic_level` — string
- `sensor_proximity` — double
- `sensor_pressure` — double
- `sensor_ultrasonic` — double

If the imported flow shows disabled services or asks for a Reader/Writer/schema selection, configure and enable the required services before starting the processors. Do not ignore red validation indicators or processor bulletins.

---

## 5. Correct order for a demo run

**Use this order:** Docker services → NiFi flow → Spark → Python Producer.

This order matters because the Spark query is configured with `startingOffsets=latest`. On a fresh checkpoint, Spark starts reading new records from the point it starts; starting Spark after the producer has already sent its batch can make the earlier records of that run not appear in the console.

### Step A — Start/confirm NiFi

Confirm the NiFi process group is running and the ConsumeKafka and PublishKafka processors are active.

### Step B — Start Spark in a separate PowerShell window

From the project root, with the virtual environment activated:

```powershell
python .\spark\spark_streaming.py
```

Expected startup message:

`Spark is reading and parsing parking events...`

The first Spark run may download the Kafka connector and other Java dependencies from Maven. This can take time and requires internet access. Let the downloads finish; do not launch multiple copies of the Spark script.

Keep this terminal open. Structured rows should appear after events reach `parking-events-processed`.

### Step C — Start the Producer in another PowerShell window

From the project root, with the virtual environment activated:

```powershell
python .\scripts\producer.py
```

Expected output begins similar to:

```text
Starting replay: 1000 records
Sent event 1/1000
Sent event 2/1000
...
All events sent successfully!
```

The producer pauses for approximately **0.5 seconds per record**. Sending 1,000 records therefore takes about **8 minutes 20 seconds**, plus startup and processing overhead. Let one run finish.

**Do not run the producer repeatedly just because the console is quiet.** Each start sends the CSV again, so repeated starts create additional copies of the same dataset in Kafka.

### Step D — Observe the Spark output

Spark should print rows from the processed topic as NiFi validates and publishes them. The application is configured with `maxOffsetsPerTrigger=100`, so records may appear in batches rather than one at a time.

---

## 6. Verify that each stage is working

### Check Docker containers

```powershell
docker compose -f .\docker-compose.team.yml ps
```

Kafka and NiFi should show as running. If one is restarting or exited, inspect its logs before restarting anything.

### List Kafka topics

```powershell
docker exec parking-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Expected project topics:

- `parking-events`
- `parking-events-processed`
- `parking-events-rejected`

A topic may only appear after its first use, depending on the broker's topic-creation settings and the flow configuration.

### Inspect a few processed records (optional)

This is a read-only inspection using a separate console consumer:

```powershell
docker exec parking-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic parking-events-processed --from-beginning --max-messages 5
```

If no records are available, check NiFi's PublishKafka processor and its connection queue before assuming Spark is the problem.

### Check NiFi processor statistics

In NiFi, inspect the processor counters and queues:

- ConsumeKafka should receive raw events.
- JoltTransformJSON should process the incoming events.
- ValidateRecord should route records according to the configured schema.
- The valid PublishKafka processor should send accepted records to `parking-events-processed`.
- The rejected PublishKafka processor should send invalid records to `parking-events-rejected`.

An empty rejected topic can be normal when every record in the current batch passes the configured structural validation. A non-zero rejected count is not automatically a system failure; inspect the bulletin and rejected event to understand why the record failed.

**Counters and Kafka offsets can be cumulative.** Values may include earlier test runs, so do not expect every counter or offset to equal exactly 1,000 during a later run.

---

## 7. Dataset facts useful for checking the demo

The repository dataset contains 1,000 rows. The initial exploration found:

| Field | Observed distribution |
|---|---|
| Occupancy | 550 Occupied, 450 Vacant |
| Vehicle type | 704 Car, 191 Motorcycle, 105 Electric Vehicle |
| Parking section | A: 382, B: 307, C: 197, D: 114 |
| Nearby traffic | 596 Low, 303 Medium, 101 High |

The initial data-quality review also found 5 negative values in `User_Parking_History` and 53 records with zero `Parking_Duration`.

**Important distinction:** the current streaming record schema does not include `User_Parking_History`, and the current structural validation should not be described as enforcing every business/data-quality rule. In particular, an integer `Parking_Duration` value of zero is not rejected merely because it is zero unless an explicit business rule is added. Do not claim the current NiFi flow automatically catches all of those data-quality findings.

---

## 8. Checkpoints, offsets, and replay behavior

This section prevents the most common source of confusion during repeated demos.

### Spark checkpoint behavior

The Spark script writes progress to:

`spark/checkpoints/parsed_json`

- On a fresh clone, no checkpoint exists, so Spark uses `startingOffsets=latest` when the query starts.
- On a restart using the same checkpoint, Spark resumes from the saved progress. It does not simply replay all old messages from the beginning.
- The checkpoint folder is intentionally excluded from Git because it is runtime state, not source code.

Do not delete the existing checkpoint folder as a routine troubleshooting step. If a completely fresh Spark replay is deliberately required, stop the Spark query first and use a **new, separate checkpoint directory** for that test. Keep the old checkpoint intact unless the team has agreed that it is no longer needed.

### Kafka/NiFi consumer behavior

Kafka also stores consumer-group offsets for NiFi. Once a group has consumed records, restarting NiFi normally resumes that group from its saved offsets. An `earliest` offset-reset setting applies when the group has no committed offset; it does not automatically rewind a group that has already consumed the topic.

Do not reset offsets or change the consumer group during a normal demo. For an intentional full replay, agree on a replay plan first (including a new NiFi consumer group and a fresh Spark checkpoint path). Re-running the Python producer alone does not reset either consumer's progress.

---

## 9. Troubleshooting quick guide

| Symptom | What to check / do |
|---|---|
| `localhost:9092` connection refused from Python or Spark | Confirm Docker Desktop is running and Kafka is up: `docker compose -f .\docker-compose.team.yml ps`. Check Kafka logs: `docker compose -f .\docker-compose.team.yml logs --tail 80 kafka`. |
| NiFi cannot connect to Kafka | In the NiFi controller service, use the Docker-network address `kafka:29092`, not `localhost:9092`. Confirm Kafka is running and enable the controller service. |
| NiFi UI does not open | Wait for NiFi startup, check the container with `docker compose -f .\docker-compose.team.yml ps`, then inspect `docker compose -f .\docker-compose.team.yml logs --tail 100 nifi`. |
| Imported flow processors do not start | Open Controller Services, enable required services, inspect each processor's red validation indicator and the NiFi bulletin. Configure missing Reader/Writer/schema properties rather than repeatedly clicking Start. |
| Spark starts but no rows appear | Start/confirm the NiFi flow first; start Spark before the producer because `startingOffsets=latest`; verify the processed topic has events and the valid PublishKafka processor is running. |
| Producer says it sent records but NiFi counters do not move | Check that NiFi ConsumeKafka is running, subscribed to `parking-events`, connected to Kafka at `kafka:29092`, and has no bulletin or queue blockage. |
| Spark first run seems stuck while downloading packages | The Kafka connector is fetched from Maven on first use. Check internet access and allow the dependency downloads to finish. Do not start several Spark copies. |
| `ModuleNotFoundError` for pandas, kafka, or pyspark | Activate the project's `.venv` and run `python -m pip install -r requirements.txt` again. Make sure the same Python interpreter runs the scripts. |
| NiFi rejects records | Inspect the rejected topic, ValidateRecord bulletin, and schema field names/types. Rejection means the record did not match the configured schema; it is not by itself proof of fraud or a business conclusion. |
| Spark does not show old messages after restart | Checkpoint and Kafka offsets may already have advanced. This is expected resume behavior. Follow the replay guidance above; do not delete volumes or checkpoints impulsively. |
| Windows shows a Spark temp-directory cleanup warning during shutdown | If the query processed records and the warning appears only during cleanup, it may be a Windows file-lock cleanup issue. Check for earlier fatal errors and verify that the output was produced before treating it as a pipeline failure. |
| Docker reports a port or container-name conflict | Another stack may already be using `parking-kafka`, `parking-nifi`, ports 9092, or 8443. Do not delete containers or volumes. Check `docker ps` and coordinate before starting a second stack. |

Useful log commands:

```powershell
docker compose -f .\docker-compose.team.yml logs --tail 80 kafka
docker compose -f .\docker-compose.team.yml logs --tail 100 nifi
```

---

## 10. Safe shutdown

1. Let the producer finish if the current batch should be completed. If you must stop it early, use `Ctrl+C` in its terminal.
2. Stop Spark with `Ctrl+C` in the Spark terminal.
3. Stop the NiFi process group/processors from the NiFi UI.
4. Stop the containers without deleting their stored data:

```powershell
docker compose -f .\docker-compose.team.yml stop
```

This stops the services while preserving Docker volumes and their data.

> **Never run `docker compose down -v`, `docker volume prune`, or manually delete the Kafka/NiFi Docker volumes as a routine cleanup step.** Those operations can permanently remove Kafka messages, NiFi configuration, flow state, and repositories. Do not delete Spark checkpoints just to make a warning disappear.

---

## 11. Demo talking points

A concise explanation for the team presentation:

1. **Problem:** parking operators need a way to process parking occupancy and sensor events as they arrive.
2. **Input:** this project uses a 1,000-row historical smart-parking dataset and replays it as a simulated stream.
3. **Ingestion:** a Python producer converts each CSV row to JSON and sends it to Kafka's `parking-events` topic.
4. **Processing and validation:** NiFi consumes the raw events, transforms the nested sensor readings, validates the record structure, and routes accepted and rejected events to separate Kafka topics.
5. **Streaming analytics layer:** Spark Structured Streaming consumes the processed topic, parses JSON into typed columns, and displays the resulting records. Checkpointing stores the query's progress.
6. **Current limitation / next step:** the current implementation demonstrates ingestion, transformation, validation, and structured streaming output. Persistent database storage, richer real-time analytics, a dashboard, and integration with physical sensors are future extensions.

### Demo discipline — avoid accidental duplicate runs

- Start one NiFi flow, one Spark query, and one Producer instance.
- Start Spark before the producer.
- Run the producer once and allow its 1,000-record replay to finish.
- Do not repeatedly press Start or rerun the producer because the console has not printed a row immediately; inspect NiFi queues, bulletins, and Kafka topics first.
- Do not change topic names, Kafka addresses, consumer-group IDs, or checkpoint paths mid-demo unless the team has agreed on a replay plan.
- Do not share `.env`, credentials, or screenshots that expose passwords.
- Do not remove Docker volumes or checkpoint folders to solve ordinary startup issues.

---

## 12. Project files at a glance

| Path | Purpose |
|---|---|
| `data/raw/IIoT_Smart_Parking_Management.csv` | Historical sample dataset used by the producer. |
| `scripts/producer.py` | Replays the CSV into Kafka as JSON events. |
| `nifi/parking-flow.json` | Exported NiFi flow definition to import into NiFi. |
| `spark/spark_streaming.py` | Main Spark Structured Streaming consumer/parser. |
| `spark/spark_test.py` | Optional local Spark smoke test; it does not test the Kafka/NiFi pipeline. |
| `docker-compose.team.yml` | Portable team Compose configuration using named Docker volumes. |
| `.env.example` | Safe template for local NiFi credentials. |
| `requirements.txt` | Python dependencies. |

The empty `scripts/transform_events.py` file is not part of the current run sequence.
