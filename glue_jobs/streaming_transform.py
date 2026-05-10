"""
Glue Streaming PySpark Job — Real-Time ETL with Iceberg CDC
============================================================
Reads continuously from Kinesis Data Streams, validates and transforms
micro-batches, and writes to an Apache Iceberg table using MERGE INTO
for exactly-once CDC semantics.

Job parameters:
  --KINESIS_STREAM_NAME    Kinesis stream name
  --KINESIS_REGION         AWS region
  --ICEBERG_BUCKET         S3 bucket for Iceberg warehouse
  --CHECKPOINT_LOCATION    S3 path for Spark Structured Streaming checkpoint
  --DATABASE_NAME          Glue catalog database name
  --TABLE_NAME             Iceberg table name
  --JOB_NAME               Glue job name (auto-injected)
"""
from __future__ import annotations

import logging
import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# ── Event Schema ───────────────────────────────────────────────────────────────
EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), nullable=False),
        T.StructField("event_type", T.StringType(), nullable=True),
        T.StructField("user_id", T.StringType(), nullable=True),
        T.StructField("session_id", T.StringType(), nullable=True),
        T.StructField("timestamp", T.StringType(), nullable=True),
        T.StructField("properties", T.StringType(), nullable=True),  # JSON string
        T.StructField("_consumed_at", T.StringType(), nullable=True),
        T.StructField("_shard_id", T.StringType(), nullable=True),
        T.StructField("_sequence_number", T.StringType(), nullable=True),
    ]
)

REQUIRED_FIELDS = ["event_id", "event_type", "timestamp"]


def validate_and_cast(df: DataFrame) -> DataFrame:
    """Validate schema and apply canonical type casts."""
    # Parse JSON from Kinesis (records arrive as JSON strings in the "data" field)
    parsed = df.withColumn(
        "event",
        F.from_json(F.col("data").cast("string"), EVENT_SCHEMA),
    ).select("event.*", "partitionKey", "sequenceNumber", "approximateArrivalTimestamp")

    # Drop rows missing required fields
    for field in REQUIRED_FIELDS:
        parsed = parsed.filter(F.col(field).isNotNull() & (F.col(field) != ""))

    # Type casting
    parsed = (
        parsed
        .withColumn("event_timestamp", F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss[.SSS][Z]"))
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("event_id", F.trim(F.col("event_id")))
        .withColumn("user_id", F.trim(F.col("user_id")))
        .withColumn("event_date", F.to_date(F.col("event_timestamp")))
    )

    return parsed


def add_metadata(df: DataFrame) -> DataFrame:
    """Add ETL processing metadata columns."""
    return (
        df
        .withColumn("_etl_processed_at", F.current_timestamp())
        .withColumn("_kinesis_shard", F.col("partitionKey"))
        .withColumn("_kinesis_seq", F.col("sequenceNumber"))
        .withColumn("_kinesis_arrival", F.col("approximateArrivalTimestamp").cast(T.TimestampType()))
    )


def process_micro_batch(micro_batch_df: DataFrame, batch_id: int, args: dict) -> None:
    """
    Process each micro-batch from Kinesis.
    Uses Iceberg MERGE INTO for CDC deduplication on event_id.
    """
    spark = micro_batch_df.sparkSession
    database = args["DATABASE_NAME"]
    table = args["TABLE_NAME"]
    iceberg_table = f"glue_catalog.{database}.{table}"
    iceberg_bucket = args["ICEBERG_BUCKET"]

    record_count = micro_batch_df.count()
    if record_count == 0:
        logger.info("Micro-batch %d: empty batch, skipping.", batch_id)
        return

    logger.info("Micro-batch %d: processing %d records.", batch_id, record_count)

    # Validate and transform
    validated_df = validate_and_cast(micro_batch_df)
    enriched_df = add_metadata(validated_df)

    # Select final columns
    final_df = enriched_df.select(
        "event_id",
        "event_type",
        "user_id",
        "session_id",
        "event_timestamp",
        "event_date",
        "properties",
        "_etl_processed_at",
        "_kinesis_shard",
        "_kinesis_seq",
        "_kinesis_arrival",
    )

    # Create temp view for MERGE INTO
    final_df.createOrReplaceTempView("incoming_events")

    # Ensure Iceberg table exists
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {iceberg_table} (
            event_id        STRING NOT NULL,
            event_type      STRING,
            user_id         STRING,
            session_id      STRING,
            event_timestamp TIMESTAMP,
            event_date      DATE,
            properties      STRING,
            _etl_processed_at TIMESTAMP,
            _kinesis_shard  STRING,
            _kinesis_seq    STRING,
            _kinesis_arrival TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (event_date)
        LOCATION 's3://{iceberg_bucket}/warehouse/{database}/{table}/'
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.update.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
        )
    """)

    # MERGE INTO for CDC — deduplicate on event_id
    spark.sql(f"""
        MERGE INTO {iceberg_table} AS target
        USING (
            SELECT * FROM incoming_events
            QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _etl_processed_at DESC) = 1
        ) AS source
        ON target.event_id = source.event_id
        WHEN MATCHED THEN
          UPDATE SET
            event_type        = source.event_type,
            user_id           = source.user_id,
            session_id        = source.session_id,
            event_timestamp   = source.event_timestamp,
            event_date        = source.event_date,
            properties        = source.properties,
            _etl_processed_at = source._etl_processed_at,
            _kinesis_shard    = source._kinesis_shard,
            _kinesis_seq      = source._kinesis_seq,
            _kinesis_arrival  = source._kinesis_arrival
        WHEN NOT MATCHED THEN
          INSERT *
    """)

    output_count = validated_df.count()
    logger.info(
        '{"metric": "StreamingRecordsProcessed", "batch_id": %d, "input": %d, "output": %d}',
        batch_id,
        record_count,
        output_count,
    )


def main() -> None:
    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "KINESIS_STREAM_NAME",
            "KINESIS_REGION",
            "ICEBERG_BUCKET",
            "CHECKPOINT_LOCATION",
            "DATABASE_NAME",
            "TABLE_NAME",
        ],
    )

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    # Configure Iceberg catalog
    spark.conf.set(
        "spark.sql.catalog.glue_catalog.region",
        args["KINESIS_REGION"],
    )

    logger.info("Starting Glue Streaming job. stream=%s", args["KINESIS_STREAM_NAME"])

    # ── Read from Kinesis via Glue streaming ───────────────────────────────────
    kinesis_stream_df = (
        spark.readStream
        .format("kinesis")
        .option("streamName", args["KINESIS_STREAM_NAME"])
        .option("startingPosition", "LATEST")
        .option("region", args["KINESIS_REGION"])
        .option("checkpointLocation", args["CHECKPOINT_LOCATION"])
        .load()
    )

    # ── Write with foreachBatch + MERGE INTO ───────────────────────────────────
    query = (
        kinesis_stream_df.writeStream
        .foreachBatch(lambda df, batch_id: process_micro_batch(df, batch_id, args))
        .option("checkpointLocation", args["CHECKPOINT_LOCATION"])
        .trigger(processingTime="60 seconds")  # checkpoint every 60s
        .start()
    )

    logger.info("Streaming query started. Awaiting termination.")
    query.awaitTermination()
    job.commit()


if __name__ == "__main__":
    main()
