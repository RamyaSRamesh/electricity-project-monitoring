ï»¿import streamlit as st
import requests
import plotly.graph_objects as go
import pandas as pd
import time
from streamlit_autorefresh import st_autorefresh
import os

# ----------------------------------------
# Page configuration
# ----------------------------------------

st.set_page_config(
    page_title="Electricity Network Monitoring",
    page_icon="Ã¢Å¡Â¡",
    layout="wide"
)

API_URL = os.getenv("API_URL", "http://127.0.0.1:8000")

st.title("Ã¢Å¡Â¡ Electricity Network Demand Monitoring")
st.caption("Historical Data Replay â€“ Kafka Streaming and Next-Hour Prediction")

# Automatically refresh dashboard every 60 seconds
refresh_count = st_autorefresh(
    interval=60 * 1000,
    key="electricity_dashboard_refresh"
)
st.caption(
    f"Dashboard refresh count: {refresh_count} | "
    f"Last refreshed: {time.strftime('%Y-%m-%d %H:%M:%S')}"
)

# ==========================================
# LIVE ELECTRICITY PREDICTION
# ==========================================

st.header("Kafka Replay â€“ Electricity Network Prediction")

# Fetch latest electricity measurement
try:
    electricity_response = requests.get(
        f"{API_URL}/live/latest-measurement",
        timeout=5
    )
    electricity_data = electricity_response.json()
except requests.RequestException:
    electricity_data = {"ready": False}

# Fetch latest weather observation
try:
    weather_response = requests.get(
        f"{API_URL}/live/latest-weather",
        timeout=5
    )
    weather_data = weather_response.json()
except requests.RequestException:
    weather_data = {"ready": False}

st.subheader("Latest Network Measurements")

col1, col2 = st.columns(2)

with col1:
    st.metric(
        label="Latest Electricity Measurement",
        value=(
            f"{electricity_data['measurement_value']:.2f} "
            f"{electricity_data.get('sensor_unit', '')}"
            if electricity_data.get("ready")
            else "Not available"
        )
    )

    if electricity_data.get("ready"):
        st.caption(
            f"Location: {electricity_data.get('location_name', 'N/A')}"
        )
        st.caption(
            f"Timestamp: {electricity_data.get('event_timestamp', 'N/A')}"
        )

with col2:
    st.metric(
        label="Latest Temperature",
        value=(
            f"{weather_data['measurement_value']:.2f} Ã‚Â°C"
            if weather_data.get("ready")
            else "Not available"
        )
    )

    if weather_data.get("ready"):
        st.caption(
            f"Feature: {weather_data.get('feature_name', 'N/A')}"
        )
        st.caption(
            f"Timestamp: {weather_data.get('event_timestamp', 'N/A')}"
        )

# ==========================================
# NEXT-HOUR PREDICTION AND FORECAST CHART
# ==========================================

try:
    response = requests.get(
        f"{API_URL}/live/predict",
        timeout=15
    )

    if response.status_code == 200:
        prediction_data = response.json()

        if prediction_data.get("ready"):
            predicted_value = prediction_data["predicted_next_hour"]
            forecast_time = prediction_data["forecast_target_hour"]
            last_hour = prediction_data["last_completed_hour"]

            col1, col2 = st.columns(2)

            with col1:
                st.metric(
                    "Predicted Next-Hour Measurement",
                    f"{predicted_value:.4f}"
                )

            with col2:
                st.metric(
                    "Forecast Horizon",
                    "1 hour"
                )

            st.success("Next-hour prediction generated successfully.")
            st.write("**Forecast target:**", forecast_time)
            st.write("**Last completed hour:**", last_hour)
            st.write("**Model:**", prediction_data["model"])
            st.caption(
                "Values are displayed in the source measurement unit."
            )

            # Load historical data only when the CSV exists
            historical_path = "data/electricity_hourly_7d.csv"
            historical_df = pd.DataFrame()

            if os.path.exists(historical_path):
                historical_df = pd.read_csv(historical_path)
                historical_df["hour"] = pd.to_datetime(
                    historical_df["hour"], utc=True
                )
                historical_df = historical_df.sort_values("hour")

            # Fetch recent Kafka measurements
            history_response = requests.get(
                f"{API_URL}/live/measurements",
                timeout=15
            )

            if history_response.status_code == 200:
                history_data = history_response.json()
                measurements = history_data.get("measurements", [])

                if measurements:
                    live_df = pd.DataFrame(measurements)
                    live_df["event_timestamp"] = pd.to_datetime(
                        live_df["event_timestamp"], utc=True
                    )
                    live_df["hour"] = (
                        live_df["event_timestamp"].dt.floor("h")
                    )

                    live_hourly = (
                        live_df.groupby("hour", as_index=False)["measurement_value"]
                        .mean()
                        .rename(
                            columns={"measurement_value": "avg_electricity"}
                        )
                        .sort_values("hour")
                    )

                    # Exclude hours already represented in historical data
                    if not historical_df.empty:
                        historical_end = historical_df["hour"].max()
                        live_hourly = live_hourly[
                            live_hourly["hour"] > historical_end
                        ]

                    forecast_timestamp = pd.to_datetime(
                        forecast_time, utc=True
                    )
                    fig = go.Figure()

                    if not historical_df.empty:
                        fig.add_trace(go.Scatter(
                            x=historical_df["hour"],
                            y=historical_df["avg_electricity"],
                            mode="lines",
                            name="Historical data",
                            line=dict(width=2)
                        ))

                    if not live_hourly.empty:
                        fig.add_trace(go.Scatter(
                            x=live_hourly["hour"],
                            y=live_hourly["avg_electricity"],
                            mode="lines+markers",
                            name="Kafka measurements",
                            line=dict(width=2)
                        ))
                        last_live_hour = live_hourly["hour"].iloc[-1]
                        last_live_value = live_hourly[
                            "avg_electricity"
                        ].iloc[-1]

                    elif not historical_df.empty:
                        last_live_hour = historical_df["hour"].iloc[-1]
                        last_live_value = historical_df[
                            "avg_electricity"
                        ].iloc[-1]

                    else:
                        st.info(
                            "Waiting for electricity measurements "
                            "to build the forecast chart."
                        )
                        last_live_hour = None

                    if last_live_hour is not None:
                        fig.add_trace(go.Scatter(
                            x=[last_live_hour, forecast_timestamp],
                            y=[last_live_value, predicted_value],
                            mode="lines+markers",
                            name="Forecast trend",
                            line=dict(dash="dash", width=2)
                        ))

                        fig.add_trace(go.Scatter(
                            x=[forecast_timestamp],
                            y=[predicted_value],
                            mode="markers",
                            name="Next-hour forecast",
                            marker=dict(size=13, symbol="diamond")
                        ))

                        fig.update_layout(
                            title=(
                                "Historical Data, Kafka Measurements "
                                "and Forecast"
                            ),
                            xaxis_title="Time (UTC)",
                            yaxis_title=(
                                "Electricity measurement (source unit)"
                            ),
                            hovermode="x unified",
                            template="plotly_white",
                            legend_title="Data source"
                        )

                        st.subheader("Electricity Forecast Trend")
                        st.plotly_chart(
                            fig,
                            use_container_width=True
                        )
                else:
                    st.info("No live measurements available.")
            else:
                st.warning("Could not retrieve live measurements.")

        else:
            st.warning(
                prediction_data.get(
                    "message",
                    "Prediction is not ready yet."
                )
            )
    else:
        st.error(
            f"Prediction API returned HTTP {response.status_code}"
        )

except requests.exceptions.RequestException as error:
    st.error(f"Could not connect to FastAPI: {error}")

# ----------------------------------------
# API health check
# ----------------------------------------

try:
    health_response = requests.get(
        f"{API_URL}/health",
        timeout=5
    )

    if health_response.status_code == 200:
        st.success("Prediction API: Connected")
    else:
        st.error("Prediction API: Unavailable")

except requests.RequestException:
    st.error("Cannot connect to FastAPI. Start the API server first.")

# ----------------------------------------
# Sidebar inputs
# ----------------------------------------

st.sidebar.header("Forecast Input Features")

# -----------------------------------------
# LIVE KAFKA ELECTRICITY MONITORING
# -----------------------------------------

@st.fragment(run_every="5s")
def live_kafka_dashboard():
    st.subheader("Kafka Stream Monitoring â€“ Historical Replay")

    try:
        status_response = requests.get(
            f"{API_URL}/live/status",
            timeout=5
        )
        data_response = requests.get(
            f"{API_URL}/live/measurements",
            timeout=10
        )

        status_response.raise_for_status()
        data_response.raise_for_status()

        status = status_response.json()
        result = data_response.json()
        measurements = result["measurements"]

        # Connection status
        if status["connected"]:
            st.success("Kafka Consumer: Connected")
        else:
            st.error("Kafka Consumer: Disconnected")

        if status.get("last_error"):
            st.error(status["last_error"])

        # Monitoring metrics
        col1, col2, col3 = st.columns(3)

        col1.metric(
            "Total Messages Received",
            status["messages_received"]
        )
        col2.metric(
            "Messages Currently Displayed",
            len(measurements)
        )

        if measurements:
            latest = measurements[-1]
            col3.metric(
                "Latest Electricity Measurement",
                f'{latest["measurement_value"]:.4f}'
            )

            st.caption(
                f'Latest event time: {latest["event_timestamp"]} UTC'
            )

            # Prepare recent measurements for plotting
            live_df = pd.DataFrame(measurements)
            live_df["event_time"] = pd.to_datetime(
                live_df["event_timestamp"],
                utc=True,
                errors="coerce"
            )
            live_df = live_df.dropna(
                subset=["event_time", "measurement_value"]
            )
            live_df = live_df.sort_values("event_time")

            # Display the latest 100 measurements
            chart_df = live_df.tail(100)
            fig_live = go.Figure()

            fig_live.add_trace(go.Scatter(
                x=chart_df["event_time"],
                y=chart_df["measurement_value"],
                mode="lines+markers",
                name="Incoming electricity measurements"
            ))

            fig_live.update_layout(
                title="Latest Incoming Kafka Measurements",
                xaxis_title="Event Time (UTC)",
                yaxis_title="Measurement (source units)",
                template="plotly_white",
                hovermode="x unified"
            )

            st.plotly_chart(
                fig_live,
                use_container_width=True
            )

            # Latest received records
            st.subheader("Latest Received Records")
            display_columns = [
                "location_name",
                "event_timestamp",
                "measurement_value",
                "sensor_unit"
            ]

            st.dataframe(
                live_df[display_columns].tail(10).sort_values(
                    "event_timestamp",
                    ascending=False
                ),
                use_container_width=True
            )
        else:
            st.info(
                "Waiting for new Kafka electricity measurements..."
            )

    except requests.RequestException as error:
        st.error(f"Unable to retrieve live Kafka data: {error}")


live_kafka_dashboard()

# ----------------------------------------
# Prediction
# ----------------------------------------
