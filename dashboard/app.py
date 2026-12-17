
import json
import requests
import pandas as pd
import streamlit as st
import plotly.express as px
import folium

from kafka import KafkaConsumer
from streamlit_folium import st_folium


# --------------------------------------------------
# PAGE CONFIGURATION
# --------------------------------------------------

st.set_page_config(
    page_title="RideFlow Admin Dashboard",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded"
)

API_URL = "http://localhost:8000"
KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "ride_analytics"


# --------------------------------------------------
# CUSTOM CSS
# --------------------------------------------------

st.markdown("""
<style>
.stApp {
    background: linear-gradient(135deg, #08111f, #101d32);
    color: #f8fafc;
}

[data-testid="stSidebar"] {
    background-color: #101c30;
}

h1, h2, h3, h4 {
    color: #f8fafc;
}

.metric-card {
    background: #172840;
    border: 1px solid #29415f;
    padding: 22px;
    border-radius: 14px;
    text-align: center;
    min-height: 125px;
}

.metric-label {
    color: #a9bdd5;
    font-size: 14px;
}

.metric-value {
    color: #ffffff;
    font-size: 30px;
    font-weight: bold;
    margin-top: 8px;
}

.section-card {
    background: #172840;
    border: 1px solid #29415f;
    padding: 18px;
    border-radius: 12px;
}

.small-note {
    color: #9caec4;
    font-size: 13px;
}

</style>
""", unsafe_allow_html=True)


# --------------------------------------------------
# API FUNCTIONS
# --------------------------------------------------

def api_get(endpoint):
    try:
        response = requests.get(
            f"{API_URL}{endpoint}",
            timeout=5
        )
        response.raise_for_status()
        return response.json(), True
    except requests.RequestException:
        return [], False


def api_post(endpoint, payload):
    try:
        response = requests.post(
            f"{API_URL}{endpoint}",
            json=payload,
            timeout=10
        )
        response.raise_for_status()
        return response.json(), True, None
    except requests.RequestException as error:
        return None, False, str(error)


def api_patch(endpoint, payload):
    try:
        response = requests.patch(
            f"{API_URL}{endpoint}",
            json=payload,
            timeout=10
        )
        response.raise_for_status()
        return response.json(), True, None
    except requests.RequestException as error:
        return None, False, str(error)


# --------------------------------------------------
# KAFKA / FLINK ANALYTICS
# --------------------------------------------------

def fetch_kafka_analytics():
    latest_by_area = {}
    consumer = None

    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_SERVER],
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            consumer_timeout_ms=1500,
            value_deserializer=lambda value: json.loads(
                value.decode("utf-8")
            )
        )

        for message in consumer:
            data = message.value

            area = data.get("area")
            count = int(data.get("request_count", 0))

            if area:
                latest_by_area[area] = max(
                    count,
                    latest_by_area.get(area, 0)
                )

        return latest_by_area, True, None

    except Exception as error:
        return latest_by_area, False, str(error)

    finally:
        if consumer is not None:
            consumer.close()


# --------------------------------------------------
# HEADER
# --------------------------------------------------

st.markdown("""
# 🚕 RideFlow
### Real-Time Ride Booking and Fleet Monitoring
""")

st.caption(
    "Monitor rides, drivers and live area-wise ride demand."
)

# --------------------------------------------------
# SIDEBAR
# --------------------------------------------------

st.sidebar.title("🚕 RideFlow")
st.sidebar.caption("Admin Control Panel")

page = st.sidebar.radio(
    "Navigation",
    [
        "Overview",
        "Ride Management",
        "Driver Management",
        "Live Analytics"
    ]
)

st.sidebar.divider()

if st.sidebar.button("🔄 Refresh Dashboard", use_container_width=True):
    st.rerun()


# --------------------------------------------------
# FETCH DATA
# --------------------------------------------------

health_data, api_connected = api_get("/health")
rides_data, rides_connected = api_get("/rides/")
drivers_data, drivers_connected = api_get("/drivers/")
passengers_data, passengers_connected = api_get("/passengers/")

if not isinstance(rides_data, list):
    rides_data = []

if not isinstance(drivers_data, list):
    drivers_data = []

if not isinstance(passengers_data, list):
    passengers_data = []

rides_df = pd.DataFrame(rides_data)
drivers_df = pd.DataFrame(drivers_data)
passengers_df = pd.DataFrame(passengers_data)

analytics, kafka_connected, kafka_error = fetch_kafka_analytics()

# --------------------------------------------------
# NORMALIZE DATA
# --------------------------------------------------

if not drivers_df.empty:
    for column in ["latitude", "longitude"]:
        if column in drivers_df.columns:
            drivers_df[column] = pd.to_numeric(
                drivers_df[column],
                errors="coerce"
            )

if not rides_df.empty and "status" in rides_df.columns:
    rides_df["status"] = (
        rides_df["status"].astype(str).str.upper()
    )

if not drivers_df.empty and "status" in drivers_df.columns:
    drivers_df["status"] = (
        drivers_df["status"].astype(str).str.upper()
    )


# --------------------------------------------------
# METRICS
# --------------------------------------------------

total_rides = len(rides_df)
total_drivers = len(drivers_df)

available_drivers = 0
busy_drivers = 0
offline_drivers = 0

if not drivers_df.empty and "status" in drivers_df.columns:
    available_drivers = int(
        (drivers_df["status"] == "AVAILABLE").sum()
    )
    busy_drivers = int(
        (drivers_df["status"] == "BUSY").sum()
    )
    offline_drivers = int(
        (drivers_df["status"] == "OFFLINE").sum()
    )

total_area_requests = sum(analytics.values())
active_areas = len(analytics)


def metric_card(label, value):
    st.markdown(
        f"""
        <div class="metric-card">
            <div class="metric-label">{label}</div>
            <div class="metric-value">{value}</div>
        </div>
        """,
        unsafe_allow_html=True
    )


# --------------------------------------------------
# CONNECTION STATUS
# --------------------------------------------------

with st.container():
    col1, col2 = st.columns(2)

    with col1:
        if api_connected:
            st.success("FastAPI Backend Connected")
        else:
            st.error("FastAPI Backend Disconnected")

    with col2:
        if kafka_connected:
            st.success("Kafka Analytics Connected")
        else:
            st.warning("Kafka Analytics Not Connected")


# --------------------------------------------------
# OVERVIEW PAGE
# --------------------------------------------------

if page == "Overview":

    st.subheader("📊 Fleet Overview")

    cols = st.columns(4)

    metrics = [
        ("Total Rides", total_rides),
        ("Total Drivers", total_drivers),
        ("Available Drivers", available_drivers),
        ("Busy Drivers", busy_drivers)
    ]

    for col, (label, value) in zip(cols, metrics):
        with col:
            metric_card(label, value)

    st.write("")

    cols = st.columns(3)

    with cols[0]:
        metric_card("Offline Drivers", offline_drivers)

    with cols[1]:
        metric_card("Area Requests", total_area_requests)

    with cols[2]:
        metric_card("Active Areas", active_areas)

    st.divider()

    # RIDE STATUS CHART

    st.subheader("📈 Ride Status Overview")

    if not rides_df.empty and "status" in rides_df.columns:

        status_data = (
            rides_df["status"]
            .value_counts()
            .reset_index()
        )

        status_data.columns = ["Status", "Count"]

        fig = px.pie(
            status_data,
            names="Status",
            values="Count",
            hole=0.55,
            title="Ride Distribution"
        )

        fig.update_layout(
            template="plotly_dark",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)"
        )

        st.plotly_chart(fig, use_container_width=True)

    else:
        st.info("No ride records available.")

    st.divider()

    # DRIVER LOCATION MAP

    st.subheader("📍 Live Driver Tracking")

    if (
        not drivers_df.empty
        and {"latitude", "longitude"}.issubset(drivers_df.columns)
    ):

        map_df = drivers_df.dropna(
            subset=["latitude", "longitude"]
        ).copy()

        map_df = map_df[
            map_df["latitude"].between(-90, 90)
            & map_df["longitude"].between(-180, 180)
        ]

        if not map_df.empty:

            center = [
                map_df["latitude"].mean(),
                map_df["longitude"].mean()
            ]

            driver_map = folium.Map(
                location=center,
                zoom_start=13,
                tiles="CartoDB dark_matter"
            )

            colors = {
                "AVAILABLE": "green",
                "BUSY": "blue",
                "OFFLINE": "orange"
            }

            for _, driver in map_df.iterrows():

                status = str(
                    driver.get("status", "UNKNOWN")
                ).upper()

                color = colors.get(status, "gray")

                name = driver.get(
                    "driver_name",
                    "Unknown Driver"
                )

                area = driver.get(
                    "area",
                    "Unknown"
                )

                driver_id = driver.get("id", "N/A")

                popup_text = f"""
                <b>Driver:</b> {name}<br>
                <b>Driver ID:</b> {driver_id}<br>
                <b>Area:</b> {area}<br>
                <b>Status:</b> {status}
                """

                folium.Marker(
                    location=[
                        driver["latitude"],
                        driver["longitude"]
                    ],
                    popup=folium.Popup(
                        popup_text,
                        max_width=250
                    ),
                    tooltip=f"{name} | {status}",
                    icon=folium.Icon(
                        color=color,
                        icon="car",
                        prefix="fa"
                    )
                ).add_to(driver_map)

            st_folium(
                driver_map,
                width=None,
                height=480,
                returned_objects=[]
            )
            

            st.caption(
                f"Showing {len(map_df)} driver records. "
                "Drivers with identical coordinates may overlap."
            )

            st.markdown("""
            🟢 Available &nbsp;&nbsp;
            🔵 Busy &nbsp;&nbsp;
            🟠 Offline
            """)

        else:
            st.warning("No valid driver coordinates found.")

    else:
        st.info("Add driver records with latitude and longitude.")

    st.divider()

    # RECENT RIDES

    st.subheader("🛺 Recent Rides")

    if not rides_df.empty:
        st.dataframe(
            rides_df.tail(10),
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No rides available yet.")


# --------------------------------------------------
# RIDE MANAGEMENT
# --------------------------------------------------

elif page == "Ride Management":

    st.subheader("🛺 Ride Management")

    tab1, tab2 = st.tabs([
        "All Rides",
        "Book New Ride"
    ])

    with tab1:

        if not rides_df.empty:

            if "status" in rides_df.columns:

                statuses = ["All"] + sorted(
                    rides_df["status"].dropna().unique().tolist()
                )

                selected_status = st.selectbox(
                    "Filter by Status",
                    statuses
                )

                filtered_rides = rides_df.copy()

                if selected_status != "All":
                    filtered_rides = filtered_rides[
                        filtered_rides["status"] == selected_status
                    ]

                st.dataframe(
                    filtered_rides,
                    use_container_width=True,
                    hide_index=True
                )

            else:
                st.dataframe(
                    rides_df,
                    use_container_width=True,
                    hide_index=True
                )

        else:
            st.info("No rides found.")

    with tab2:

        st.markdown("### Book a New Ride")

        with st.form("book_ride_form"):

            passenger_name = st.text_input(
                "Passenger Name"
            )

            pickup_area = st.selectbox(
                "Pickup Area",
                [
                    "Hinjewadi",
                    "Wakad",
                    "Baner",
                    "Aundh",
                    "Pimple Saudagar",
                    "Shivajinagar",
                    "Kothrud",
                    "Viman Nagar"
                ]
            )

            col1, col2 = st.columns(2)

            with col1:
                pickup_lat = st.number_input(
                    "Pickup Latitude",
                    value=18.5913,
                    format="%.6f"
                )

            with col2:
                pickup_lon = st.number_input(
                    "Pickup Longitude",
                    value=73.7389,
                    format="%.6f"
                )

            drop_area = st.text_input(
                "Drop Area"
            )

            submit_ride = st.form_submit_button(
                "🚕 Book Ride",
                use_container_width=True
            )

        if submit_ride:

            if not passenger_name.strip() or not drop_area.strip():
                st.error("Please enter passenger name and drop area.")

            else:

                payload = {
                    "passenger_name": passenger_name,
                    "pickup_area": pickup_area,
                    "pickup_lat": pickup_lat,
                    "pickup_lon": pickup_lon,
                    "drop_area": drop_area
                }

                result, success, error = api_post(
                    "/rides/book",
                    payload
                )

                if success:
                    st.success("Ride booked successfully!")
                    st.json(result)
                    st.rerun()
                else:
                    st.error(f"Ride booking failed: {error}")


# --------------------------------------------------
# DRIVER MANAGEMENT
# --------------------------------------------------

elif page == "Driver Management":

    st.subheader("🚗 Driver Management")

    tab1, tab2, tab3 = st.tabs([
        "All Drivers",
        "Add Driver",
        "Update Driver Status"
    ])

    with tab1:

        if not drivers_df.empty:

            st.dataframe(
                drivers_df,
                use_container_width=True,
                hide_index=True
            )

        else:
            st.info("No drivers found.")

    with tab2:

        st.markdown("### Register New Driver")

        with st.form("add_driver_form"):

            driver_name = st.text_input("Driver Name")

            area = st.selectbox(
                "Area",
                [
                    "Hinjewadi",
                    "Wakad",
                    "Baner",
                    "Aundh",
                    "Pimple Saudagar",
                    "Shivajinagar",
                    "Kothrud",
                    "Viman Nagar"
                ]
            )

            col1, col2 = st.columns(2)

            with col1:
                latitude = st.number_input(
                    "Latitude",
                    value=18.5913,
                    format="%.6f"
                )

            with col2:
                longitude = st.number_input(
                    "Longitude",
                    value=73.7389,
                    format="%.6f"
                )

            submit_driver = st.form_submit_button(
                "➕ Add Driver",
                use_container_width=True
            )

        if submit_driver:

            if not driver_name.strip():
                st.error("Please enter driver name.")

            else:

                payload = {
                    "driver_name": driver_name,
                    "area": area,
                    "latitude": latitude,
                    "longitude": longitude
                }

                result, success, error = api_post(
                    "/drivers/",
                    payload
                )

                if success:
                    st.success("Driver added successfully!")
                    st.json(result)
                    st.rerun()
                else:
                    st.error(f"Could not add driver: {error}")

    with tab3:

        st.markdown("### Update Driver Status")

        if not drivers_df.empty and "id" in drivers_df.columns:

            driver_options = {
                f"{row.get('driver_name', 'Driver')} "
                f"(ID: {row['id']})": row["id"]
                for _, row in drivers_df.iterrows()
            }

            selected_driver = st.selectbox(
                "Select Driver",
                list(driver_options.keys())
            )

            new_status = st.selectbox(
                "New Status",
                ["AVAILABLE", "BUSY", "OFFLINE"]
            )

            if st.button(
                "Update Status",
                use_container_width=True
            ):

                driver_id = driver_options[selected_driver]

                result, success, error = api_patch(
                    f"/drivers/{driver_id}/status",
                    {"status": new_status}
                )

                if success:
                    st.success("Driver status updated!")
                    st.json(result)
                    st.rerun()
                else:
                    st.error(f"Status update failed: {error}")

        else:
            st.info("Add a driver before updating status.")


# --------------------------------------------------
# LIVE ANALYTICS
# --------------------------------------------------

elif page == "Live Analytics":

    st.subheader("⚡ Live Ride Request Analytics")

    st.caption(
        "Area-wise running totals processed by Apache Flink."
    )

    col1, col2 = st.columns(2)

    with col1:
        metric_card(
            "Total Area Requests",
            total_area_requests
        )

    with col2:
        metric_card(
            "Active Pickup Areas",
            active_areas
        )

    st.divider()

    if analytics:

        analytics_df = pd.DataFrame(
            [
                {
                    "Pickup Area": area,
                    "Total Requests": count
                }
                for area, count in analytics.items()
            ]
        )

        analytics_df = analytics_df.sort_values(
            "Total Requests",
            ascending=False
        )

        fig = px.bar(
            analytics_df,
            x="Pickup Area",
            y="Total Requests",
            color="Pickup Area",
            title="Ride Requests by Pickup Area",
            text="Total Requests"
        )

        fig.update_layout(
            template="plotly_dark",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            showlegend=False
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

        st.subheader("Area-wise Analytics Table")

        st.dataframe(
            analytics_df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.info(
            "No Flink analytics available yet. "
            "Book a ride and check that the Kafka and Flink services are running."
        )

        if kafka_error:
            st.caption(f"Kafka connection details: {kafka_error}")


# --------------------------------------------------
# FOOTER
# --------------------------------------------------

st.divider()

st.caption(
    "RideFlow | Real-Time Ride Booking and Fleet Monitoring System"
)
