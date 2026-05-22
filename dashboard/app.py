import socket

import pandas as pd
import plotly.express as px
import streamlit as st
from pyspark.sql import SparkSession


TABLE_NAME = "nessie.flights_db.clean_flights"


PACKAGES = ",".join([
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1",
    "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.104.5"
])


@st.cache_resource
def get_spark_session():
    spark = (
        SparkSession.builder
        .appName("Flight Analytics Dashboard")
        .master("local[*]")

        # Required packages
        .config("spark.jars.packages", PACKAGES)

        # Driver settings for Docker network
        # .config("spark.driver.host", "flight_dashboard")
        # .config("spark.driver.bindAddress", "0.0.0.0")
        # .config("spark.ui.port", "4041")
        
        # Performance settings for dashboard
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "1g")

        # Iceberg + Nessie extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
        )

        # Nessie catalog
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v2")
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.authentication.type", "NONE")
        .config("spark.sql.catalog.nessie.warehouse", "s3a://warehouse/")
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")

        # MinIO S3A settings
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run_query(query: str) -> pd.DataFrame:
    spark = get_spark_session()
    return spark.sql(query).toPandas()


def run_query_limited(query: str, limit: int = 1000) -> pd.DataFrame:
    spark = get_spark_session()
    return spark.sql(query).limit(limit).toPandas()


st.set_page_config(
    page_title="Flight Analytics Dashboard",
    page_icon="✈️",
    layout="wide"
)

st.title("✈️ Flight Analytics Dashboard")
st.caption("Data source: Apache Iceberg table stored in MinIO and registered in Nessie")

st.sidebar.header("Settings")

row_limit = st.sidebar.slider(
    "Maximum rows for map/table",
    min_value=500,
    max_value=20000,
    value=5000,
    step=500
)

if st.sidebar.button("Refresh dashboard"):
    st.cache_data.clear()
    st.cache_resource.clear()
    st.rerun()


tab_overview, tab_map, tab_sql, tab_time_travel = st.tabs([
    "Overview",
    "Map",
    "SQL Explorer",
    "Iceberg Time Travel"
])


with tab_overview:
    st.subheader("Dataset Overview")

    try:
        total_records = run_query(f"""
            SELECT COUNT(*) AS total_records
            FROM {TABLE_NAME}
        """)["total_records"][0]

        unique_aircraft = run_query(f"""
            SELECT COUNT(DISTINCT icao24) AS unique_aircraft
            FROM {TABLE_NAME}
        """)["unique_aircraft"][0]

        countries_count = run_query(f"""
            SELECT COUNT(DISTINCT origin_country) AS countries_count
            FROM {TABLE_NAME}
        """)["countries_count"][0]

        avg_velocity = run_query(f"""
            SELECT ROUND(AVG(velocity), 2) AS avg_velocity
            FROM {TABLE_NAME}
            WHERE velocity IS NOT NULL
        """)["avg_velocity"][0]

        col1, col2, col3, col4 = st.columns(4)

        col1.metric("Total records", f"{total_records:,}")
        col2.metric("Unique aircraft", f"{unique_aircraft:,}")
        col3.metric("Countries", f"{countries_count:,}")
        col4.metric("Average velocity", avg_velocity)

        st.divider()

        st.subheader("Top 10 countries by aircraft count")

        country_df = run_query(f"""
            SELECT origin_country, COUNT(*) AS aircraft_count
            FROM {TABLE_NAME}
            GROUP BY origin_country
            ORDER BY aircraft_count DESC
            LIMIT 10
        """)

        fig_country = px.bar(
            country_df,
            x="origin_country",
            y="aircraft_count",
            title="Top 10 Origin Countries"
        )

        st.plotly_chart(fig_country, use_container_width=True)

        st.subheader("Ground vs Airborne aircraft")

        ground_df = run_query(f"""
            SELECT 
                CAST(on_ground AS STRING) AS on_ground,
                COUNT(*) AS aircraft_count
            FROM {TABLE_NAME}
            GROUP BY on_ground
            ORDER BY aircraft_count DESC
        """)

        fig_ground = px.pie(
            ground_df,
            names="on_ground",
            values="aircraft_count",
            title="Ground vs Airborne"
        )

        st.plotly_chart(fig_ground, use_container_width=True)

    except Exception as e:
        st.error("Could not load overview data.")
        st.exception(e)


with tab_map:
    st.subheader("Aircraft Position Map")

    try:
        map_df = run_query_limited(f"""
            SELECT
                icao24,
                callsign,
                origin_country,
                latitude,
                longitude,
                velocity,
                baro_altitude,
                on_ground,
                last_contact_ts
            FROM {TABLE_NAME}
            WHERE latitude IS NOT NULL
              AND longitude IS NOT NULL
        """, limit=row_limit)

        if map_df.empty:
            st.warning("No data available for map.")
        else:
            countries = sorted(map_df["origin_country"].dropna().unique().tolist())

            selected_countries = st.multiselect(
                "Filter by origin country",
                options=countries,
                default=countries[:10] if len(countries) > 10 else countries
            )

            if selected_countries:
                filtered_map_df = map_df[map_df["origin_country"].isin(selected_countries)]
            else:
                filtered_map_df = map_df

            st.write(f"Showing {len(filtered_map_df):,} aircraft records on map")

            fig_map = px.scatter_mapbox(
                filtered_map_df,
                lat="latitude",
                lon="longitude",
                hover_name="callsign",
                hover_data=[
                    "icao24",
                    "origin_country",
                    "velocity",
                    "baro_altitude",
                    "on_ground",
                    "last_contact_ts"
                ],
                zoom=2,
                height=650,
                title="Aircraft Locations"
            )

            fig_map.update_layout(mapbox_style="open-street-map")
            fig_map.update_layout(margin={"r": 0, "t": 50, "l": 0, "b": 0})

            st.plotly_chart(fig_map, use_container_width=True)

            st.subheader("Sample mapped data")
            st.dataframe(filtered_map_df.head(100), use_container_width=True)

    except Exception as e:
        st.error("Could not load map data.")
        st.exception(e)


with tab_sql:
    st.subheader("SQL Explorer")

    st.info("Only SELECT queries should be used here.")

    default_query = f"""
SELECT callsign, origin_country, latitude, longitude, velocity, baro_altitude, last_contact_ts
FROM {TABLE_NAME}
WHERE latitude IS NOT NULL
  AND longitude IS NOT NULL
LIMIT 20
"""

    query = st.text_area("Write SQL query", value=default_query, height=220)

    if st.button("Run SQL"):
        try:
            clean_query = query.strip().lower()

            if not clean_query.startswith("select"):
                st.error("For safety, only SELECT queries are allowed.")
            else:
                result_df = run_query_limited(query, limit=1000)
                st.success(f"Query returned {len(result_df):,} rows")
                st.dataframe(result_df, use_container_width=True)

        except Exception as e:
            st.error("SQL query failed.")
            st.exception(e)


with tab_time_travel:
    st.subheader("Apache Iceberg Time Travel Demo")

    st.write(
        "This section shows Iceberg snapshots. "
        "If the table has multiple commits, you can query older snapshots."
    )

    try:
        snapshots_df = run_query(f"""
            SELECT
                committed_at,
                snapshot_id,
                operation
            FROM {TABLE_NAME}.snapshots
            ORDER BY committed_at DESC
        """)

        st.dataframe(snapshots_df, use_container_width=True)

        if snapshots_df.empty:
            st.warning("No snapshots found.")
        else:
            snapshot_ids = snapshots_df["snapshot_id"].astype(str).tolist()

            selected_snapshot = st.selectbox(
                "Select snapshot ID",
                options=snapshot_ids
            )

            if st.button("Read selected snapshot"):
                snapshot_count_df = run_query(f"""
                    SELECT COUNT(*) AS records_in_snapshot
                    FROM {TABLE_NAME} VERSION AS OF {selected_snapshot}
                """)

                st.metric(
                    "Records in selected snapshot",
                    f"{snapshot_count_df['records_in_snapshot'][0]:,}"
                )

                sample_snapshot_df = run_query_limited(f"""
                    SELECT callsign, origin_country, latitude, longitude, velocity, last_contact_ts
                    FROM {TABLE_NAME} VERSION AS OF {selected_snapshot}
                    LIMIT 20
                """)

                st.dataframe(sample_snapshot_df, use_container_width=True)

    except Exception as e:
        st.error(
            "Could not load Iceberg snapshot information. "
            "This can happen if the table was not created yet or if the catalog is not reachable."
        )
        st.exception(e)