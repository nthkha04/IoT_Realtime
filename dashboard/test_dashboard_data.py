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
