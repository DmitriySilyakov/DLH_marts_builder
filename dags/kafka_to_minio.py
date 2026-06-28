from pyspark.sql import SparkSession
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


def conn_and_write():
    spark = SparkSession.builder.appName("KafkaToMinIOProducer").getOrCreate()

    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", "admin")
    hadoop_conf.set("fs.s3a.secret.key", "minioadmin")
    hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
    hadoop_conf.set("fs.s3a.path.style.access", "true")

    kafka_df = spark.readStream.format("kafka")\
        .option("kafka.bootstrap.servers", "kafka:9092")\
        .option("subscribe", "vending_messages")\
        .option("startingOffsets", "earliest")\
        .load()

    df_str = kafka_df.selectExpr(
        "CAST(value AS STRING) AS raw_value",
        "topic AS kafka_topic",
        "partition AS kafka_partition",
        "offset AS kafka_offset",
        "timestamp AS kafka_timestamp"
    )
    query_minio = df_str.writeStream\
        .format("parquet")\
        .option("checkpointLocation", "tmp/checkpoint")\
        .option("path", "s3a://warehouse/raw/vending_events/")\
        .start()
    return query_minio.awaitTermination()



with DAG(
    dag_id = "send_data",
    description="streaming from kafka to minio",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["spark", "streaming", "minio"]
) as dag:
    send_messages = PythonOperator(
        task_id = "send_data",
        python_callable = conn_and_write
    )