import os

import pytest

# Versions that ship with Glue 4.0 when running on Spark 3.3
ICEBERG = {
    "3.3": "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.0.0",
    "3.5": "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1",
}


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if os.environ.get("ICEBERG_TESTS") == "1":
        catalog = "spark.sql.catalog.glue_catalog"
        builder = (
            builder.config("spark.jars.packages", ICEBERG[pyspark.__version__[:3]])
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{catalog}.type", "hadoop")
            .config(f"{catalog}.warehouse", str(tmp_path_factory.mktemp("warehouse")))
        )
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture(scope="session")
def make_batch(spark):
    """Build a batch the way Glue hands it over: event columns plus arrival time."""
    from glue_jobs.streaming_transform import ARRIVAL, EVENT_SCHEMA

    names = [c.split("`")[1] for c in EVENT_SCHEMA.split(", ")]

    def build(events, arrived="2026-12-22T10:00:05Z"):
        rows = [tuple(e.get(n) for n in names) + (arrived,) for e in events]
        return spark.createDataFrame(rows, f"{EVENT_SCHEMA}, `{ARRIVAL}` STRING")

    return build
