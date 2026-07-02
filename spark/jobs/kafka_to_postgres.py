import os
import re
from urllib.parse import urlparse

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    current_timestamp,
    from_json,
    lit,
    to_timestamp,
    when,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "raw-events")
POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/appdb")
POSTGRES_TABLE = os.getenv("POSTGRES_TABLE", "processed_events")
POSTGRES_USER = os.getenv("POSTGRES_USER", "app")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "app")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")
CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION",
    "hdfs://namenode:9000/spark-checkpoints/kafka-to-postgres",
)


def parse_postgres_jdbc_url(jdbc_url):
    parsed = urlparse(jdbc_url.replace("jdbc:", "", 1))
    return {
        "host": parsed.hostname or "postgres",
        "port": parsed.port or 5432,
        "dbname": parsed.path.lstrip("/") or "appdb",
    }


postgres_connection = parse_postgres_jdbc_url(POSTGRES_URL)

if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", POSTGRES_TABLE):
    raise ValueError("POSTGRES_TABLE must be a simple SQL identifier")


schema = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("amount", DoubleType(), True),
        StructField("event_ts", StringType(), True),
    ]
)


def upsert_partition(rows):
    values = [tuple(row) for row in rows]
    if not values:
        return

    connection = psycopg2.connect(
        host=postgres_connection["host"],
        port=postgres_connection["port"],
        dbname=postgres_connection["dbname"],
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )
    try:
        with connection:
            with connection.cursor() as cursor:
                execute_values(
                    cursor,
                    f"""
                    INSERT INTO {POSTGRES_TABLE} (
                      event_id,
                      user_id,
                      event_type,
                      amount,
                      event_time,
                      amount_bucket,
                      processed_at
                    )
                    VALUES %s
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    values,
                )
    finally:
        connection.close()


def write_to_postgres(batch_df, batch_id):
    cleaned = batch_df.dropDuplicates(["event_id"]).persist()

    if cleaned.rdd.isEmpty():
        print(f"Batch {batch_id}: no rows")
        cleaned.unpersist()
        return

    rows = cleaned.count()
    cleaned.foreachPartition(upsert_partition)
    cleaned.unpersist()
    print(f"Batch {batch_id}: processed {rows} rows")


spark = (
    SparkSession.builder.appName("kafka-to-postgres")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw_events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

parsed_events = (
    raw_events.select(from_json(col("value").cast("string"), schema).alias("event"))
    .select("event.*")
    .where(
        col("event_id").isNotNull()
        & col("user_id").isNotNull()
        & col("event_type").isNotNull()
    )
)

processed_events = (
    parsed_events.withColumn(
        "event_time",
        coalesce(to_timestamp(col("event_ts")), current_timestamp()),
    )
    .withColumn(
        "amount_bucket",
        when(col("amount").isNull(), lit("unknown"))
        .when(col("amount") < 20, lit("small"))
        .when(col("amount") < 100, lit("medium"))
        .otherwise(lit("large")),
    )
    .withColumn("processed_at", current_timestamp())
    .select(
        "event_id",
        "user_id",
        "event_type",
        "amount",
        "event_time",
        "amount_bucket",
        "processed_at",
    )
)

query = (
    processed_events.writeStream.foreachBatch(write_to_postgres)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start()
)

query.awaitTermination()
