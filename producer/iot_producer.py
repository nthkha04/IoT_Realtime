import json
import os
import random
import time
from datetime import datetime, timezone

try:
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable
except ModuleNotFoundError as error:
    if error.name != "kafka.vendor.six.moves":
        raise

    KafkaProducer = None

    class NoBrokersAvailable(Exception):
        pass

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
    if KafkaProducer is None:
        raise ModuleNotFoundError(
            "kafka-python==2.0.2 is incompatible with this Python version"
        )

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
