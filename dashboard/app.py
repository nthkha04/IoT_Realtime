from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


DATA_PATH = Path("/app/data/analytics")


def load_data(path=DATA_PATH):
    parquet_files = sorted(Path(path).glob("*.parquet"))
    if not parquet_files:
        return pd.DataFrame()

    return pd.concat((pd.read_parquet(file) for file in parquet_files), ignore_index=True)


def build_kpis(df):
    if df.empty:
        return {
            "records": 0,
            "devices": 0,
            "avg_temperature": 0,
            "avg_humidity": 0,
            "avg_co2": 0,
            "avg_energy": 0,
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
    st.set_page_config(page_title="IoT Streaming Analytics", layout="wide")
    st.title("IoT Streaming Analytics Dashboard")
    st.caption("Press F5 or refresh the browser to load the latest streaming results.")

    df = load_data()
    if df.empty:
        st.info("Waiting for analytics data. Start the streaming pipeline and refresh this page.")
        return

    if "event_time" in df.columns:
        df["event_time"] = pd.to_datetime(df["event_time"], errors="coerce")
        df = df.sort_values("event_time")

    kpis = build_kpis(df)
    metric_columns = st.columns(6)
    metric_columns[0].metric("Records", kpis["records"])
    metric_columns[1].metric("Devices", kpis["devices"])
    metric_columns[2].metric("Avg Temp", kpis["avg_temperature"])
    metric_columns[3].metric("Avg Humidity", kpis["avg_humidity"])
    metric_columns[4].metric("Avg CO2", kpis["avg_co2"])
    metric_columns[5].metric("Alerts", kpis["alerts"])

    if {"event_time", "temperature", "location"}.issubset(df.columns):
        temperature_chart = px.line(
            df,
            x="event_time",
            y="temperature",
            color="location",
            title="Temperature by Location",
        )
        st.plotly_chart(temperature_chart, use_container_width=True)

    if {"event_time", "co2", "location"}.issubset(df.columns):
        co2_chart = px.line(
            df,
            x="event_time",
            y="co2",
            color="location",
            title="CO2 by Location",
        )
        st.plotly_chart(co2_chart, use_container_width=True)

    st.subheader("Recent Alerts")
    alerts = filter_alerts(df)
    if alerts.empty:
        st.success("No active alerts.")
    else:
        st.dataframe(alerts.tail(20).sort_index(ascending=False), use_container_width=True)

    st.subheader("Latest Records")
    st.dataframe(df.tail(50).sort_index(ascending=False), use_container_width=True)


if __name__ == "__main__":
    main()
