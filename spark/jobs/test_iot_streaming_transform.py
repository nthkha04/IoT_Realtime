from iot_streaming_job import classify_alert


def test_classify_alert_detects_high_temperature():
    assert classify_alert(38, 500, 2) == "HIGH_TEMPERATURE"


def test_classify_alert_detects_high_co2():
    assert classify_alert(25, 1600, 2) == "HIGH_CO2"


def test_classify_alert_detects_high_energy():
    assert classify_alert(25, 500, 10) == "HIGH_ENERGY"


def test_classify_alert_returns_normal():
    assert classify_alert(25, 500, 2) == "NORMAL"
