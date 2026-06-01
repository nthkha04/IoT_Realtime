# IoT Big Data Streaming Analytics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a runnable Docker Compose demo that streams synthetic IoT sensor data through Kafka, processes it with Spark Structured Streaming, and visualizes analytics in Streamlit.

**Architecture:** The project uses separate containers for Kafka, Spark master/worker, an IoT producer, a Spark streaming job, and a Streamlit dashboard. Kafka carries raw JSON events, Spark parses and classifies them, and the dashboard reads Spark output from a shared `data/analytics/` directory.

**Tech Stack:** Docker Compose, Apache Kafka in KRaft mode, Apache Spark Structured Streaming, Python, kafka-python, PySpark, Streamlit, Pandas, Plotly.

---

## File Structure

- `docker-compose.yml`: orchestrates Kafka, Spark, producer, Spark job, and dashboard services.
- `producer/Dockerfile`: builds the producer image.
- `producer/requirements.txt`: producer Python dependencies.
- `producer/iot_producer.py`: generates synthetic IoT sensor events and publishes them to Kafka.
- `producer/test_iot_producer.py`: tests event generation and alert-triggering ranges.
- `spark/Dockerfile`: builds the Spark image with Kafka connector support.
- `spark/jobs/iot_streaming_job.py`: Spark Structured Streaming job that parses Kafka records and writes analytics.
- `spark/jobs/test_iot_streaming_transform.py`: tests pure transformation logic used by the Spark job.
- `dashboard/Dockerfile`: builds the Streamlit dashboard image.
- `dashboard/requirements.txt`: dashboard Python dependencies.
- `dashboard/app.py`: reads analytics output and renders KPIs, charts, and alerts.
- `dashboard/test_dashboard_data.py`: tests dashboard data loading logic.
- `data/.gitkeep`: keeps the shared data directory in source control if git is initialized later.
- `README.md`: explains architecture and step-by-step usage.

---

### Task 1: Project directories and base files

**Files:**
- Create: `producer/.gitkeep`
- Create: `spark/jobs/.gitkeep`
- Create: `dashboard/.gitkeep`
- Create: `data/.gitkeep`
- Create: `README.md`

- [ ] **Step 1: Create project directories**

Run:
```powershell
New-Item -ItemType Directory -Force -Path "producer", "spark/jobs", "dashboard", "data" | Out-Null
```
Expected: directories exist.

- [ ] **Step 2: Create placeholder files**

Create `producer/.gitkeep`, `spark/jobs/.gitkeep`, `dashboard/.gitkeep`, and `data/.gitkeep` as empty files.

- [ ] **Step 3: Write initial README**

Create `README.md`:
```markdown
# IoT Big Data Streaming Analytics

This project demonstrates a Big Data streaming pipeline for smart home and smart city IoT sensors.

## Architecture

Synthetic IoT devices publish JSON events to Kafka. Spark Structured Streaming consumes the Kafka topic, parses sensor data, classifies simple anomaly alerts, and writes analytics output. Streamlit reads the analytics output and displays KPIs, charts, and recent alerts.

## Services

- Kafka: message broker for sensor events
- Spark master and worker: streaming analytics runtime
- Producer: synthetic IoT event generator
- Spark job: streaming processor
- Streamlit dashboard: visualization UI

## Quick start

```powershell
docker compose up --build
```

Open the dashboard at http://localhost:8501.
```

- [ ] **Step 4: Verify files exist**

Run:
```powershell
Test-Path "README.md"; Test-Path "producer"; Test-Path "spark/jobs"; Test-Path "dashboard"; Test-Path "data"
```
Expected: five `True` lines.

---

### Task 2: IoT producer event generation

**Files:**
- Create: `producer/requirements.txt`
- Create: `producer/iot_producer.py`
- Create: `producer/test_iot_producer.py`

- [ ] **Step 1: Add producer dependencies**

Create `producer/requirements.txt`:
```text
kafka-python==2.0.2
pytest==8.2.2
```

- [ ] **Step 2: Write failing producer tests**

Create `producer/test_iot_producer.py`:
```python
from datetime import datetime

from iot_producer import create_sensor_event


def test_create_sensor_event_has_expected_fields():
    event = create_sensor_event()

    assert set(event) == {
        "device_id",
        "device_type",
        "location",
        "temperature",
        "humidity",
        "light",
        "motion",
        "co2",
        "energy",
        "timestamp",
    }
    datetime.fromisoformat(event["timestamp"])


def test_create_sensor_event_values_are_in_demo_ranges():
    event = create_sensor_event()

    assert event["device_type"] in {"smart_home", "smart_city"}
    assert 15 <= event["temperature"] <= 45
    assert 20 <= event["humidity"] <= 90
    assert 0 <= event["light"] <= 1000
    assert event["motion"] in {0, 1}
    assert 350 <= event["co2"] <= 2000
    assert 0.1 <= event["energy"] <= 12
```

- [ ] **Step 3: Run producer tests to verify failure**

Run:
```powershell
python -m pytest producer/test_iot_producer.py -v
```
Expected: FAIL because `iot_producer` does not exist yet.

- [ ] **Step 4: Implement producer module**

Create `producer/iot_producer.py`:
```python
import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot-sensors")

LOCATIONS = [
    "home_living_room",
    "home_kitchen",
    "home_bedroom",
    "city_center",
    "smart_parking",
    "traffic_crossroad",
]


def create_sensor_event():
    location = random.choice(LOCATIONS)
    device_type = "smart_home" if location.startswith("home") else "smart_city"

    return {
        "device_id": f"{device_type}-{random.randint(1, 20):03d}",
        "device_type": device_type,
        "location": location,
        "temperature": round(random.uniform(15, 45), 2),
        "humidity": round(random.uniform(20, 90), 2),
        "light": round(random.uniform(0, 1000), 2),
        "motion": random.randint(0, 1),
        "co2": round(random.uniform(350, 2000), 2),
        "energy": round(random.uniform(0.1, 12), 2),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def create_kafka_producer():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
        except NoBrokersAvailable:
            print("Kafka is not ready, retrying in 5 seconds...")
            time.sleep(5)


def main():
    producer = create_kafka_producer()
    print(f"Publishing IoT events to {KAFKA_BOOTSTRAP_SERVERS}/{KAFKA_TOPIC}")

    while True:
        event = create_sensor_event()
        producer.send(KAFKA_TOPIC, event)
        producer.flush()
        print(json.dumps(event))
        time.sleep(1)


if __name__ == "__main__":
    main()
```

- [ ] **Step 5: Run producer tests to verify pass**

Run:
```powershell
python -m pytest producer/test_iot_producer.py -v
```
Expected: 2 passed.

---

### Task 3: Spark transformation logic

**Files:**
- Create: `spark/jobs/iot_streaming_job.py`
- Create: `spark/jobs/test_iot_streaming_transform.py`

- [ ] **Step 1: Write failing transformation tests**

Create `spark/jobs/test_iot_streaming_transform.py`:
```python
from iot_streaming_job import classify_alert


def test_classify_alert_detects_high_temperature():
    assert classify_alert(38, 500, 2) == "HIGH_TEMPERATURE"


def test_classify_alert_detects_high_co2():
    assert classify_alert(25, 1600, 2) == "HIGH_CO2"


def test_classify_alert_detects_high_energy():
    assert classify_alert(25, 500, 10) == "HIGH_ENERGY"


def test_classify_alert_returns_normal():
    assert classify_alert(25, 500, 2) == "NORMAL"
```

- [ ] **Step 2: Run transformation tests to verify failure**

Run:
```powershell
python -m pytest spark/jobs/test_iot_streaming_transform.py -v
```
Expected: FAIL because `iot_streaming_job` does not exist yet.

- [ ] **Step 3: Implement Spark job with pure alert classifier**

Create `spark/jobs/iot_streaming_job.py`:
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, from_json, when
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "iot-sensors"
OUTPUT_PATH = "/opt/spark-data/analytics"
CHECKPOINT_PATH = "/opt/spark-data/checkpoints/iot-stream"


def classify_alert(temperature, co2, energy):
    if temperature > 35:
        return "HIGH_TEMPERATURE"
    if co2 > 1500:
        return "HIGH_CO2"
    if energy > 9:
        return "HIGH_ENERGY"
    return "NORMAL"


def sensor_schema():
    return StructType(
        [
            StructField("device_id", StringType(), False),
            StructField("device_type", StringType(), False),
            StructField("location", StringType(), False),
            StructField("temperature", DoubleType(), False),
            StructField("humidity", DoubleType(), False),
            StructField("light", DoubleType(), False),
            StructField("motion", IntegerType(), False),
            StructField("co2", DoubleType(), False),
            StructField("energy", DoubleType(), False),
            StructField("timestamp", StringType(), False),
        ]
    )


def build_processed_stream(kafka_df):
    parsed = kafka_df.select(
        from_json(col("value").cast("string"), sensor_schema()).alias("event")
    ).select("event.*")

    return parsed.withColumn(
        "alert",
        when(col("temperature") > 35, "HIGH_TEMPERATURE")
        .when(col("co2") > 1500, "HIGH_CO2")
        .when(col("energy") > 9, "HIGH_ENERGY")
        .otherwise("NORMAL"),
    ).withColumn("event_time", expr("to_timestamp(timestamp)"))


def main():
    spark = (
        SparkSession.builder.appName("IoT Big Data Streaming Analytics")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    processed = build_processed_stream(kafka_df)

    query = (
        processed.writeStream.format("parquet")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run transformation tests to verify pass**

Run:
```powershell
python -m pytest spark/jobs/test_iot_streaming_transform.py -v
```
Expected: 4 passed.

---

### Task 4: Dashboard data loading and Streamlit UI

**Files:**
- Create: `dashboard/requirements.txt`
- Create: `dashboard/app.py`
- Create: `dashboard/test_dashboard_data.py`

- [ ] **Step 1: Add dashboard dependencies**

Create `dashboard/requirements.txt`:
```text
streamlit==1.36.0
pandas==2.2.2
plotly==5.22.0
pyarrow==16.1.0
pytest==8.2.2
```

- [ ] **Step 2: Write failing dashboard data tests**

Create `dashboard/test_dashboard_data.py`:
```python
import pandas as pd

from app import build_kpis, filter_alerts


def test_build_kpis_returns_expected_values():
    df = pd.DataFrame(
        [
            {"device_id": "a", "temperature": 20.0, "humidity": 50.0, "co2": 600.0, "energy": 2.0, "alert": "NORMAL"},
            {"device_id": "b", "temperature": 30.0, "humidity": 70.0, "co2": 800.0, "energy": 4.0, "alert": "HIGH_CO2"},
        ]
    )

    kpis = build_kpis(df)

    assert kpis["records"] == 2
    assert kpis["devices"] == 2
    assert kpis["avg_temperature"] == 25.0
    assert kpis["avg_humidity"] == 60.0
    assert kpis["avg_co2"] == 700.0
    assert kpis["avg_energy"] == 3.0
    assert kpis["alerts"] == 1


def test_filter_alerts_excludes_normal_rows():
    df = pd.DataFrame(
        [
            {"device_id": "a", "alert": "NORMAL"},
            {"device_id": "b", "alert": "HIGH_CO2"},
        ]
    )

    alerts = filter_alerts(df)

    assert len(alerts) == 1
    assert alerts.iloc[0]["device_id"] == "b"
```

- [ ] **Step 3: Run dashboard tests to verify failure**

Run:
```powershell
python -m pytest dashboard/test_dashboard_data.py -v
```
Expected: FAIL because `app` does not exist yet.

- [ ] **Step 4: Implement dashboard app**

Create `dashboard/app.py`:
```python
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

DATA_PATH = Path("/app/data/analytics")


def load_data(path=DATA_PATH):
    files = list(Path(path).glob("*.parquet"))
    if not files:
        return pd.DataFrame()
    return pd.concat((pd.read_parquet(file) for file in files), ignore_index=True)


def build_kpis(df):
    if df.empty:
        return {
            "records": 0,
            "devices": 0,
            "avg_temperature": 0.0,
            "avg_humidity": 0.0,
            "avg_co2": 0.0,
            "avg_energy": 0.0,
            "alerts": 0,
        }

    return {
        "records": len(df),
        "devices": df["device_id"].nunique(),
        "avg_temperature": round(df["temperature"].mean(), 2),
        "avg_humidity": round(df["humidity"].mean(), 2),
        "avg_co2": round(df["co2"].mean(), 2),
        "avg_energy": round(df["energy"].mean(), 2),
        "alerts": int((df["alert"] != "NORMAL").sum()),
    }


def filter_alerts(df):
    if df.empty:
        return df
    return df[df["alert"] != "NORMAL"].copy()


def main():
    st.set_page_config(page_title="IoT Big Data Dashboard", layout="wide")
    st.title("IoT Big Data Streaming Analytics")

    df = load_data()
    if df.empty:
        st.info("Waiting for Spark analytics output...")
        st.stop()

    if "event_time" in df.columns:
        df["event_time"] = pd.to_datetime(df["event_time"], errors="coerce")
        df = df.sort_values("event_time")

    kpis = build_kpis(df)
    cols = st.columns(6)
    cols[0].metric("Records", kpis["records"])
    cols[1].metric("Devices", kpis["devices"])
    cols[2].metric("Avg Temp", kpis["avg_temperature"])
    cols[3].metric("Avg Humidity", kpis["avg_humidity"])
    cols[4].metric("Avg CO2", kpis["avg_co2"])
    cols[5].metric("Alerts", kpis["alerts"])

    chart_cols = st.columns(2)
    with chart_cols[0]:
        st.subheader("Temperature by Location")
        st.plotly_chart(px.line(df, x="event_time", y="temperature", color="location"), use_container_width=True)

    with chart_cols[1]:
        st.subheader("CO2 by Location")
        st.plotly_chart(px.line(df, x="event_time", y="co2", color="location"), use_container_width=True)

    st.subheader("Recent Alerts")
    alerts = filter_alerts(df)
    st.dataframe(alerts.tail(50), use_container_width=True)

    st.subheader("Latest Sensor Records")
    st.dataframe(df.tail(100), use_container_width=True)


if __name__ == "__main__":
    main()
```

- [ ] **Step 5: Run dashboard tests to verify pass**

Run:
```powershell
python -m pytest dashboard/test_dashboard_data.py -v
```
Expected: 2 passed.

---

### Task 5: Dockerfiles

**Files:**
- Create: `producer/Dockerfile`
- Create: `spark/Dockerfile`
- Create: `dashboard/Dockerfile`

- [ ] **Step 1: Create producer Dockerfile**

Create `producer/Dockerfile`:
```dockerfile
FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY iot_producer.py .

CMD ["python", "iot_producer.py"]
```

- [ ] **Step 2: Create Spark Dockerfile**

Create `spark/Dockerfile`:
```dockerfile
FROM bitnami/spark:3.5

USER root
RUN mkdir -p /opt/spark-data/analytics /opt/spark-data/checkpoints && chmod -R 777 /opt/spark-data
USER 1001

WORKDIR /opt/bitnami/spark
COPY jobs /opt/bitnami/spark/jobs
```

- [ ] **Step 3: Create dashboard Dockerfile**

Create `dashboard/Dockerfile`:
```dockerfile
FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .

CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]
```

- [ ] **Step 4: Build images through Docker Compose after Task 6**

This task is verified by Task 6 because the Dockerfiles are wired through `docker-compose.yml` there.

---

### Task 6: Docker Compose orchestration

**Files:**
- Create: `docker-compose.yml`
- Modify: `README.md`

- [ ] **Step 1: Create Docker Compose file**

Create `docker-compose.yml`:
```yaml
services:
  kafka:
    image: bitnami/kafka:3.7
    container_name: iot-kafka
    ports:
      - "9092:9092"
    environment:
      - KAFKA_CFG_NODE_ID=1
      - KAFKA_CFG_PROCESS_ROLES=broker,controller
      - KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@kafka:9093
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:29092,CONTROLLER://:9093,EXTERNAL://:9092
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://kafka:29092,EXTERNAL://localhost:9092
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
      - KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER
      - KAFKA_CFG_INTER_BROKER_LISTENER_NAME=PLAINTEXT
      - KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=true
      - ALLOW_PLAINTEXT_LISTENER=yes
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics.sh --bootstrap-server kafka:29092 --list >/dev/null 2>&1"]
      interval: 10s
      timeout: 5s
      retries: 10

  spark-master:
    build: ./spark
    container_name: iot-spark-master
    environment:
      - SPARK_MODE=master
    ports:
      - "8080:8080"
    volumes:
      - ./data:/opt/spark-data

  spark-worker:
    build: ./spark
    container_name: iot-spark-worker
    environment:
      - SPARK_MODE=worker
      - SPARK_MASTER_URL=spark://spark-master:7077
    depends_on:
      - spark-master
    volumes:
      - ./data:/opt/spark-data

  producer:
    build: ./producer
    container_name: iot-producer
    environment:
      - KAFKA_BOOTSTRAP_SERVERS=kafka:29092
      - KAFKA_TOPIC=iot-sensors
    depends_on:
      kafka:
        condition: service_healthy

  spark-streaming:
    build: ./spark
    container_name: iot-spark-streaming
    depends_on:
      kafka:
        condition: service_healthy
      spark-master:
        condition: service_started
    volumes:
      - ./data:/opt/spark-data
    command:
      - spark-submit
      - --master
      - spark://spark-master:7077
      - --packages
      - org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
      - /opt/bitnami/spark/jobs/iot_streaming_job.py

  dashboard:
    build: ./dashboard
    container_name: iot-dashboard
    ports:
      - "8501:8501"
    volumes:
      - ./data:/app/data
    depends_on:
      - spark-streaming
```

- [ ] **Step 2: Expand README run instructions**

Replace `README.md` with:
```markdown
# IoT Big Data Streaming Analytics

This project demonstrates a Big Data streaming pipeline for smart home and smart city IoT sensors.

## Architecture

Synthetic IoT devices publish JSON events to Kafka. Spark Structured Streaming consumes the Kafka topic, parses sensor data, classifies rule-based anomaly alerts, and writes analytics output. Streamlit reads the analytics output and displays KPIs, charts, and recent alerts.

```text
IoT Producer -> Kafka topic iot-sensors -> Spark Structured Streaming -> data/analytics -> Streamlit Dashboard
```

## Services

- Kafka: message broker for sensor events
- Spark master and worker: streaming analytics runtime
- Producer: synthetic IoT event generator
- Spark job: streaming processor
- Streamlit dashboard: visualization UI

## Sensor fields

Each event includes `device_id`, `device_type`, `location`, `temperature`, `humidity`, `light`, `motion`, `co2`, `energy`, and `timestamp`.

## Run step by step

1. Start Docker Desktop.
2. From this project directory, run:

```powershell
docker compose up --build
```

3. Open the dashboard:

```text
http://localhost:8501
```

4. Spark UI is available at:

```text
http://localhost:8080
```

5. Stop the pipeline:

```powershell
docker compose down
```

## Output

Processed data is written to `data/analytics/`. Spark checkpoints are written to `data/checkpoints/`.

## Alert rules

- `HIGH_TEMPERATURE`: temperature greater than 35°C
- `HIGH_CO2`: CO2 greater than 1500 ppm
- `HIGH_ENERGY`: energy greater than 9 kWh
- `NORMAL`: no rule matched
```

- [ ] **Step 3: Validate Docker Compose syntax**

Run:
```powershell
docker compose config
```
Expected: Docker Compose prints the resolved configuration without errors.

---

### Task 7: End-to-end run verification

**Files:**
- Modify only if verification reveals a concrete issue.

- [ ] **Step 1: Start the pipeline**

Run:
```powershell
docker compose up --build
```
Expected: Kafka becomes healthy, producer logs JSON events, Spark streaming starts, dashboard starts on port 8501.

- [ ] **Step 2: Verify analytics output**

In a second terminal, run:
```powershell
Get-ChildItem -Recurse "data/analytics" | Select-Object -First 10
```
Expected: Parquet output files appear after Spark processes events.

- [ ] **Step 3: Open dashboard**

Open:
```text
http://localhost:8501
```
Expected: dashboard shows KPI metrics, temperature chart, CO2 chart, recent alerts, and latest sensor records.

- [ ] **Step 4: Stop the pipeline**

Run:
```powershell
docker compose down
```
Expected: all project containers stop.

---

## Self-Review

- Spec coverage: producer, Kafka topic, Spark Structured Streaming, analytics output, Streamlit dashboard, README, and demo criteria are covered by Tasks 1-7.
- Placeholder scan: no TBD/TODO placeholders remain.
- Type consistency: event field names match across producer tests, Spark schema, Spark output, dashboard loader, and dashboard tests.
