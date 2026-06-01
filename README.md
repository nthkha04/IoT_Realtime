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

## Demo result

A successful run should show all services running in Docker Compose, Parquet files appearing in `data/analytics/`, and the Streamlit dashboard displaying KPIs, temperature/CO2 charts, recent alerts, and latest sensor records.

## Alert rules

- `HIGH_TEMPERATURE`: temperature greater than 35°C
- `HIGH_CO2`: CO2 greater than 1500 ppm
- `HIGH_ENERGY`: energy greater than 9 kWh
- `NORMAL`: no rule matched