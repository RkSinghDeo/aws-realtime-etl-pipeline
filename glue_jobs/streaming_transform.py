"""
Glue streaming job: Kinesis to an Iceberg table.

Every 60 seconds Glue hands over the new events. The job cleans them, keeps one
row per event_id and merges them into the table, so an event that Kinesis
delivers twice still ends up as one row.

Job parameters:
  --STREAM_ARN            Kinesis stream to read
  --CHECKPOINT_LOCATION   S3 path where Glue remembers how far it has read
  --DATABASE_NAME         Glue catalog database
  --TABLE_NAME            Iceberg table name

The Iceberg settings come in through the --conf job argument (see
streaming_stack.py). spark.sql.extensions can only be set before Spark starts.
"""
from __future__ import annotations

import logging
import sys

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

EVENT_SCHEMA = (
    "`event_id` STRING, `event_type` STRING, `user_id` STRING, "
    "`session_id` STRING, `timestamp` STRING, `properties` STRING"
)
# Column Glue adds with addRecordTimestamp: when the event reached the stream
ARRIVAL = "__src_timestamp"


def clean_events(df: DataFrame) -> DataFrame:
    """Cast the types and drop rows without an id, a type or a readable time."""
    return (
        df.select(
            F.trim("event_id").alias("event_id"),
            F.lower(F.trim("event_type")).alias("event_type"),
            F.trim("user_id").alias("user_id"),
            "session_id",
            F.to_timestamp("timestamp").alias("event_timestamp"),
            "properties",
            F.col(ARRIVAL).cast("timestamp").alias("_arrived_at"),
        )
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("_processed_at", F.current_timestamp())
        .filter((F.col("event_id") != "") & (F.col("event_type") != ""))
        .filter(F.col("event_timestamp").isNotNull())
    )


def latest_per_event(df: DataFrame) -> DataFrame:
    """Keep one row per event_id. MERGE fails if two rows match the same target."""
    newest_first = Window.partitionBy("event_id").orderBy(
        F.col("event_timestamp").desc(), F.col("_arrived_at").desc()
    )
    return (
        df.withColumn("_rank", F.row_number().over(newest_first))
        .filter("_rank = 1")
        .drop("_rank")
    )


def merge_batch(df: DataFrame, table: str) -> None:
    """Clean one batch and merge it into the Iceberg table."""
    if df.isEmpty():
        logger.info("Empty batch, nothing to do")
        return

    spark = df.sparkSession
    latest_per_event(clean_events(df)).createOrReplaceTempView("incoming_events")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            event_id        STRING,
            event_type      STRING,
            user_id         STRING,
            session_id      STRING,
            event_timestamp TIMESTAMP,
            properties      STRING,
            _arrived_at     TIMESTAMP,
            event_date      DATE,
            _processed_at   TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')
    """)
    spark.sql(f"""
        MERGE INTO {table} t
        USING incoming_events s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def main() -> None:
    # awsglue only exists inside Glue, so it is imported here. That way the
    # functions above can be tested anywhere.
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "STREAM_ARN", "CHECKPOINT_LOCATION", "DATABASE_NAME", "TABLE_NAME"],
    )
    glue_context = GlueContext(SparkContext())
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    events = glue_context.create_data_frame.from_options(
        connection_type="kinesis",
        connection_options={
            "streamARN": args["STREAM_ARN"],
            "startingPosition": "latest",
            "classification": "json",
            "inferSchema": "false",
            "schema": EVENT_SCHEMA,
            "addRecordTimestamp": "true",
        },
    )
    table = f"glue_catalog.{args['DATABASE_NAME']}.{args['TABLE_NAME']}"
    glue_context.forEachBatch(
        frame=events,
        batch_function=lambda batch, _batch_id: merge_batch(batch, table),
        options={
            "windowSize": "60 seconds",
            "checkpointLocation": args["CHECKPOINT_LOCATION"],
        },
    )
    job.commit()


if __name__ == "__main__":
    main()
