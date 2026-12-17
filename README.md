# 🚕 RideFlow

### Real-Time Ride Booking and Fleet Monitoring System

RideFlow is a real-time ride booking and fleet monitoring application developed using Python, FastAPI, Apache Kafka, Apache Flink, Streamlit and Docker.

The system manages ride bookings, driver availability, ride events and real-time area-wise demand analytics through an interactive admin dashboard.

## 🚀 Features

- **Ride Booking:** Book and manage rides through the FastAPI backend.
- **Driver Management:** Register drivers and manage their availability.
- **Driver Matching:** Match available drivers with ride requests.
- **Real-Time Event Streaming:** Use Apache Kafka to process ride events.
- **Stream Processing:** Use Apache Flink to calculate area-wise ride request totals.
- **Interactive Dashboard:** Monitor rides, drivers and analytics using Streamlit.
- **Driver Location Tracking:** Display driver locations on an interactive map.
- **REST API:** Manage passengers, drivers and rides through FastAPI.
- **Containerization:** Run application services using Docker Compose.

## 🛠️ Technologies Used

| Technology     | Purpose                              |
| -------------- | ------------------------------------ |
| Python         | Backend development                  |
| FastAPI        | REST API development                 |
| Streamlit      | Admin dashboard                      |
| Apache Kafka   | Real-time event streaming            |
| Apache Flink   | Real-time data processing            |
| MySQL / SQLite | Database, depending on configuration |
| Docker         | Containerization                     |
| Folium         | Interactive driver map               |
| Plotly         | Data visualization                   |
| Pandas         | Data processing                      |
| Git & GitHub   | Version control                      |

## 🏗️ System Architecture

```text
              Admin Dashboard
                 Streamlit
                    |
                    |
                 FastAPI
                    |
          ---------------------
          |         |         |
       Drivers  Passengers   Rides
                    |
                    |
               Kafka Topic
                ride-events
                    |
                    |
              Apache Flink
                    |
                    |
             Kafka Analytics
              ride_analytics
                    |
                    |
             Streamlit Dashboard
```

## 📂 Project Structure

```text
RideFlow/
│
├── backend/
│   └── app/
│       ├── routes/
│       ├── services/
│       ├── models.py
│       ├── schemas.py
│       ├── database.py
│       ├── kafka_client.py
│       └── main.py
│
├── dashboard/
│   └── app.py
│
├── flink/
│   └── rideflow_job.py
│
├── docker-compose.yml
├── Dockerfile
├── .gitignore
└── README.md
```

## ⚙️ Installation and Setup

### 1. Clone the Repository

```bash
git clone https://github.com/Bhagyashri-86/RideFlow-Real-Time-Ride-Booking.git
```

### 2. Navigate to Project

```bash
cd RideFlow-Real-Time-Ride-Booking
```

### 3. Install Python Dependencies

Install the required packages:

```bash
pip install fastapi uvicorn streamlit pandas requests plotly kafka-python folium streamlit-folium
```

### 4. Start Kafka and Flink

```bash
docker compose up -d
```

### 5. Start FastAPI Backend

Open a terminal:

```bash
python -m uvicorn app.main:app --reload --app-dir backend --port 8000
```

### 6. Start Streamlit Dashboard

Open another terminal:

```bash
python -m streamlit run dashboard/app.py
```

## 🌐 Application URLs

| Service                   | URL                          |
| ------------------------- | ---------------------------- |
| Streamlit Dashboard       | http://localhost:8501        |
| FastAPI Backend           | http://localhost:8000        |
| Swagger API Documentation | http://localhost:8000/docs   |
| API Health Check          | http://localhost:8000/health |
| Apache Flink Dashboard    | http://localhost:8081        |

## 📊 Dashboard Modules

1. **Overview:** Fleet statistics, ride status and driver locations.
2. **Ride Management:** View and book rides.
3. **Driver Management:** Add drivers and update driver status.
4. **Live Analytics:** View area-wise ride request analytics processed by Apache Flink.

## 📈 Key Learning Outcomes

- Building REST APIs using FastAPI.
- Implementing event-driven architecture with Apache Kafka.
- Processing streaming data using Apache Flink.
- Developing interactive dashboards using Streamlit.
- Integrating multiple services using Docker Compose.
- Working with real-time data and fleet analytics.

## 👩‍💻 Author

**Bhagyashri Nimbalkar**

- GitHub: [Bhagyashri-86](https://github.com/Bhagyashri-86)
- Project: [RideFlow Repository](https://github.com/Bhagyashri-86/RideFlow-Real-Time-Ride-Booking)

---

⭐ If you find this project interesting, feel free to explore the repository!
