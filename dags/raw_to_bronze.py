from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp


RAW_PATH = "s3a://warehouse/raw/vending_events/"
ICEBERG_TABLE = "iceberg.bronze.vending_events"


def build_spark():
    return (
        SparkSession.builder
        .appName("RawToIcebergBronze")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.iceberg",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(
            "spark.sql.catalog.iceberg.catalog-impl",
            "org.apache.iceberg.rest.RESTCatalog",
        )
        .config(
            "spark.sql.catalog.iceberg.uri",
            "http://iceberg:8181",
        )
        .config(
            "spark.sql.catalog.iceberg.warehouse",
            "s3://warehouse/",
        )
        .config(
            "spark.sql.catalog.iceberg.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config(
            "spark.sql.catalog.iceberg.s3.endpoint",
            "http://minio:9000",
        )
        .config(
            "spark.sql.catalog.iceberg.s3.access-key-id",
            "admin",
        )
        .config(
            "spark.sql.catalog.iceberg.s3.secret-access-key",
            "minioadmin",
        )
        .config(
            "spark.sql.catalog.iceberg.s3.region",
            "us-east-1",
        )
        .config(
            "spark.sql.catalog.iceberg.s3.path-style-access",
            "true",
        )
        .getOrCreate()
    )


def raw_to_bronze():
    spark = build_spark()

    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", "admin")
    hadoop_conf.set("fs.s3a.secret.key", "minioadmin")
    hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
    hadoop_conf.set("fs.s3a.path.style.access", "true")
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoop_conf.set(
        "fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem",
    )

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.bronze.vending_events (
            raw_value STRING,
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            loaded_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(kafka_timestamp))
    """)

    raw_df = spark.read.parquet(RAW_PATH)

    bronze_df = (
        raw_df
        .select(
            col("raw_value"),
            col("kafka_topic"),
            col("kafka_partition"),
            col("kafka_offset"),
            col("kafka_timestamp"),
            current_timestamp().alias("loaded_at"),
        )
        .dropDuplicates(
            ["kafka_topic", "kafka_partition", "kafka_offset"]
        )
    )

    bronze_df.writeTo(ICEBERG_TABLE).append()


with DAG(
    dag_id="raw_to_bronze",
    description="Load raw parquet from MinIO into Iceberg Bronze",
    start_date=datetime(2024, 1, 1),
    schedule='@hourly',
    catchup=False,
    tags=["spark", "minio", "iceberg", "bronze"],
) as dag:
    load_bronze = PythonOperator(
        task_id="load_raw_to_iceberg_bronze",
        python_callable=raw_to_bronze,
    )