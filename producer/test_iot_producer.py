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
