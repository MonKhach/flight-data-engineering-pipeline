from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    explode,
    from_json,
    from_unixtime,
    input_file_name,
    regexp_extract,
    to_date,
    to_timestamp,
    trim
)
from pyspark.sql.types import ArrayType, StringType

RAW_PATH = "s3a://flights-raw/*.json"
TABLE_NAME = "nessie.flights_db.clean_flights"

packages = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1",
    "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.104.5",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
])

spark = (
    SparkSession.builder
    .appName('Flight Raw JSON to Iceberg')
    .config('spark.jars.packages', packages)
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
        "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
    )
    .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
    .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v2")
    .config("spark.sql.catalog.nessie.ref", "main")
    .config("spark.sql.catalog.nessie.authentication.type", "NONE")
    .config("spark.sql.catalog.nessie.warehouse", "s3a://warehouse/")
    .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

    .getOrCreate()
)

raw_files_df = (
    spark.read
    .option('wholetext', True)
    .text(RAW_PATH)
    .withColumn('source_file', input_file_name())
)

parsed_df = raw_files_df.withColumn(
    'records',
    from_json(
        col('value'),
        ArrayType(ArrayType(StringType())),
        {'primitivesAsString': 'true'}
    )
)

records_df = (
    parsed_df
    .filter(col('records').isNotNull())
    .select(
        col('source_file'),
        explode(col('records')).alias('r')
    )
)

flights_df = records_df.select(
    col('source_file'),

    col('r').getItem(0).alias('icao24'),
    trim(col('r').getItem(1)).alias('callsign'),
    col('r').getItem(2).alias('origin_country'),

    col('r').getItem(3).cast('long').alias('time_position'),
    col('r').getItem(4).cast('long').alias('last_contact'),

    col('r').getItem(5).cast('double').alias('longitude'),
    col('r').getItem(6).cast('double').alias('latitude'),
    col("r").getItem(7).cast('double').alias('baro_altitude'),

    col('r').getItem(8).cast('boolean').alias('on_ground'),
    col('r').getItem(9).cast('double').alias('velocity'),
    col('r').getItem(10).cast('double').alias('true_track'),
    col('r').getItem(11).cast('double').alias('vertical_rate'),

    col('r').getItem(13).cast('double').alias('geo_altitude'),
    col('r').getItem(14).alias('squawk'),
    col('r').getItem(15).cast('boolean').alias('spi'),
    col('r').getItem(16).cast('int').alias('position_source')
)

flights_df = (
    flights_df
    .withColumn('time_position_ts', to_timestamp(from_unixtime(col('time_position'))))
    .withColumn('last_contact_ts', to_timestamp(from_unixtime(col('last_contact'))))
    .withColumn(
        'snapshot_time',
        to_timestamp(
            regexp_extract(col('source_file'), r"usa_flights_(\d{8}_\d{6})\.json", 1),
            "yyyyMMdd_HHmmss"
        )
    )
    .withColumn('event_date', to_date(col('last_contact_ts')))
    .withColumn('processed_at', current_timestamp())
)

clean_df = (
    flights_df
    .filter(col('icao24').isNotNull())
    .filter(col('icao24') !="")
    .filter(col('latitude').isNotNull())
    .filter(col('longitude').isNotNull())
    .filter((col('latitude') >= -90) & (col('latitude') <=90))
    .filter((col('longitude') >= -180) & (col('longitude') <= 180))
    .dropDuplicates(['icao24', 'last_contact', 'latitude', 'longitude'])
    .cache()
)

row_count = clean_df.count()
print(f'Clean rows found in this batch: {row_count}')

spark.sql('CREATE NAMESPACE IF NOT EXISTS nessie.flights_db')

def iceberg_table_exists(table_name: str) -> bool:
    try:
        spark.table(table_name).limit(1).collect()
        return True
    except Exception:
        return False
    
if row_count == 0:
    print('No clean rows to write')
else:
    if not iceberg_table_exists(TABLE_NAME):
        print(f'Creating Iceberg Table: {TABLE_NAME}')
        (
            clean_df.writeTo(TABLE_NAME)
            .using('iceberg')
            .tableProperty('format-version', '2')
            .create()
        )
    else:
        print(f"Merging new records into existing Iceberg table: {TABLE_NAME}")
        clean_df.createOrReplaceTempView("incoming_flights")

        spark.sql(f"""
            MERGE INTO {TABLE_NAME} AS target
            USING incoming_flights AS source
            ON target.icao24 = source.icao24
               AND target.last_contact = source.last_contact
               AND target.latitude = source.latitude
               AND target.longitude = source.longitude
            WHEN NOT MATCHED THEN INSERT *
        """)

    print("Spark transformation finished successfully.")

spark.stop()
