# Flight Data Engineering Pipeline

This project is a data engineering pipeline for collecting, processing, storing, and visualizing flight data.

The pipeline collects raw flight data from the OpenSky API, stores it in MinIO as raw JSON files, processes and cleans the data using Apache Spark, writes the cleaned dataset into an Apache Iceberg table registered in Nessie, and visualizes the final data using a Streamlit dashboard.

---

## Project Architecture

```text
OpenSky API
    ↓
Ingestion Service
    ↓
MinIO flights-raw bucket
    ↓
Apache Spark Processing
    ↓
Apache Iceberg Table
    ↓
Streamlit Dashboard
```

---

## Technologies Used

- Docker
- Docker Compose
- Python
- Apache Spark 3.5.0
- Apache Iceberg
- Project Nessie
- PostgreSQL
- MinIO
- Streamlit
- Plotly
- Pandas

---

## Project Structure

```text
DATA_ENG/
├── docker-compose.yml
├── .gitignore
├── README.md
├── ingestion/
│   ├── Dockerfile
│   ├── ingest_flights.py
│   └── requirements.txt
├── processing/
│   ├── Dockerfile
│   └── spark_transform.py
└── dashboard/
    ├── Dockerfile
    └── app.py
```

---

## Services

The project runs the following Docker services:

| Service | Description |
|---|---|
| `flight_minio` | Local S3-compatible object storage |
| `iceberg_postgres` | PostgreSQL database for Nessie metadata |
| `iceberg_nessie` | Nessie catalog for Iceberg tables |
| `spark-master` | Apache Spark master node |
| `spark-worker` | Apache Spark worker node |
| `flight_ingestion_service` | Collects raw flight data from OpenSky API |
| `flight_processing_service` | Runs Spark transformation job |
| `flight_dashboard` | Streamlit dashboard |

---

## Data Flow

### 1. Ingestion

The ingestion service connects to the OpenSky API and retrieves flight data in JSON format.

The raw JSON files are stored in MinIO:

```text
Bucket: flights-raw
```

Example raw file:

```text
usa_flights_20260517_140808.json
```

---

### 2. Processing

The processing layer uses Apache Spark to read the raw JSON files from MinIO:

```text
s3a://flights-raw/*.json
```

The Spark job performs the following operations:

- Parses raw array-based JSON records
- Creates structured columns
- Removes records with missing aircraft identifiers
- Removes records with missing or invalid latitude and longitude values
- Removes duplicate records
- Converts Unix timestamp fields into readable timestamp columns
- Writes the cleaned data into an Apache Iceberg table

Final Iceberg table:

```text
nessie.flights_db.clean_flights
```

The table is physically stored in MinIO:

```text
warehouse/flights_db/clean_flights/
```

---

### 3. Dashboard

The dashboard is built with Streamlit and reads the cleaned Iceberg table:

```text
nessie.flights_db.clean_flights
```

The dashboard provides:

- Total records count
- Unique aircraft count
- Number of origin countries
- Average velocity
- Top countries by aircraft count
- Ground vs airborne aircraft distribution
- Aircraft position map
- SQL Explorer
- Iceberg Time Travel / Snapshot section

---

## How to Run the Project

Open terminal in the project root folder:

```powershell
cd C:\Users\Dell\Desktop\Data_Eng
```

Start all containers:

```powershell
docker-compose up -d --build
```

Check running containers:

```powershell
docker ps
```

Expected containers:

```text
flight_minio
iceberg_postgres
iceberg_nessie
spark-master
spark-worker
flight_ingestion_service
flight_processing_service
flight_dashboard
```

---

## MinIO Access

Open MinIO in the browser:

```text
http://localhost:9001
```

Login credentials:

```text
Username: admin
Password: password123
```

Important buckets:

```text
flights-raw
warehouse
```

---

## Run Ingestion Manually

If the `flights-raw` bucket is empty, run:

```powershell
docker start -a flight_ingestion_service
```

This will fetch flight data from the API and store it in MinIO.

---

## Run Spark Transformation

To process the raw flight data and create the cleaned Iceberg table, run:

```powershell
docker-compose exec flight-processing /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.104.5 /app/spark_transform.py
```

Successful output example:

```text
Clean rows found in this batch: 33097
Creating Iceberg Table: nessie.flights_db.clean_flights
Spark transformation finished successfully.
```

---

## Open Dashboard

After all containers are running, open:

```text
http://localhost:8501
```

The dashboard reads the cleaned Iceberg table and displays analytics and visualizations.

---

## Spark UI

Spark Master UI is available at:

```text
http://localhost:8080
```

---

## Iceberg Table

Final cleaned table:

```text
nessie.flights_db.clean_flights
```

The table contains cleaned and structured flight records.

Main columns include:

```text
icao24
callsign
origin_country
longitude
latitude
baro_altitude
on_ground
velocity
true_track
vertical_rate
geo_altitude
time_position_ts
last_contact_ts
snapshot_time
event_date
processed_at
```

---

## Data Cleaning Rules

The processing layer applies the following cleaning rules:

```text
icao24 must not be null
icao24 must not be empty
latitude must not be null
longitude must not be null
latitude must be between -90 and 90
longitude must be between -180 and 180
```

Duplicate records are removed using:

```text
icao24
last_contact
latitude
longitude
```

---

## Dashboard Overview

The dashboard displays the main results of the cleaned Iceberg table.

Current successful run results:

```text
Total records: 33,097
Unique aircraft: 13,168
Countries: 48
Average velocity: 139.07
```

The dashboard also includes:

- Top 10 countries by aircraft count
- Ground vs airborne aircraft chart
- Aircraft position map
- SQL Explorer
- Iceberg Time Travel section

---

## Important Notes

Do not use the following command unless you want to delete stored data:

```powershell
docker-compose down -v
```

This can remove Docker volumes, including MinIO files and Nessie/PostgreSQL metadata.

For safe restart, use:

```powershell
docker-compose down
docker-compose up -d --build
```

---

## Project Result

The pipeline was successfully tested end-to-end.

The first successful processing run created:

```text
33,097 clean records
```

These records were stored in the Apache Iceberg table:

```text
nessie.flights_db.clean_flights
```

The Streamlit dashboard successfully visualizes the cleaned data from the Iceberg table.


## Final Summary

This project demonstrates an end-to-end data engineering pipeline using modern data lakehouse technologies. Raw flight data is collected from an API, stored in object storage, processed with Spark, saved as an Apache Iceberg table, registered in Nessie, and visualized through an interactive Streamlit dashboard.