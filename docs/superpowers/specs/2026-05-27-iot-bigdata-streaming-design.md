# IoT Big Data Streaming Analytics Design

## Goal
Build a runnable Big Data demo for smart home and smart city IoT sensor analytics using Docker Compose, Kafka, Spark Structured Streaming, and a Streamlit dashboard.

## Architecture
The system runs as a local Docker Compose environment. A Python producer simulates IoT devices and publishes JSON sensor events to Kafka. A Spark Structured Streaming job consumes the Kafka topic, parses the events, computes simple analytics, detects anomalies, and writes output files to a shared data directory. Streamlit reads the analytics output and displays KPIs, charts, and alert tables.

## Components
- `docker-compose.yml`: starts Kafka, Spark master, Spark worker, producer, streaming job, and dashboard services.
- `producer/`: Python Kafka producer that generates smart home and smart city sensor events.
- `spark/jobs/`: Spark Structured Streaming jobs for parsing, enrichment, aggregation, and alert classification.
- `dashboard/`: Streamlit app for visualizing processed IoT data.
- `data/`: shared output folder for raw, checkpoint, and analytics data.
- `README.md`: step-by-step run guide and project explanation.

## Sensor data model
Each event contains:
- `device_id`
- `device_type`
- `location`
- `temperature`
- `humidity`
- `light`
- `motion`
- `co2`
- `energy`
- `timestamp`

## Data flow
1. The producer continuously generates synthetic IoT sensor records.
2. Events are published to Kafka topic `iot-sensors`.
3. Spark Structured Streaming reads from Kafka and parses each JSON payload using a fixed schema.
4. Spark enriches each record with alert labels:
   - `HIGH_TEMPERATURE`
   - `HIGH_CO2`
   - `HIGH_ENERGY`
   - `NORMAL`
5. Spark writes processed records and simple aggregations into `data/analytics/`.
6. Streamlit refreshes periodically, reads the latest analytics files, and displays dashboard views.

## Dashboard
The dashboard shows:
- total records processed
- number of active devices
- latest average temperature, humidity, CO2, and energy usage
- time-series charts for sensor metrics
- recent anomaly alerts by device and location

## Error handling
The producer retries Kafka connection while Kafka is starting. Spark uses checkpointing under `data/checkpoints/` so streaming progress can recover after container restart. The dashboard handles missing analytics files by showing a waiting state until Spark produces output.

## Testing and demo criteria
The project is considered successful when:
- `docker compose up` starts the full pipeline
- Kafka receives IoT sensor events
- Spark writes analytics output under `data/analytics/`
- Streamlit shows KPIs, charts, and anomaly alerts
- README explains the architecture and step-by-step usage

## Scope
This version intentionally avoids HDFS, MinIO, and ML training to keep the demo focused and reliable. Anomaly detection uses rule-based thresholds suitable for classroom demonstration.
