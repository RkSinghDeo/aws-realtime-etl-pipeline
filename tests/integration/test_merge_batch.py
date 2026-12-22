"""Merge batches into a real Iceberg table on local disk.

Spark downloads the Iceberg jar on first use, so this only runs when
ICEBERG_TESTS=1 (CI sets it).
"""

import os
import time

import pytest

from glue_jobs.streaming_transform import merge_batch
from producer.sample_producer import generate_event

if os.environ.get("ICEBERG_TESTS") != "1":
    pytest.skip("set ICEBERG_TESTS=1 to run", allow_module_level=True)


@pytest.fixture
def table(spark, request):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS glue_catalog.rt")
    return f"glue_catalog.rt.{request.node.name}"


def test_event_delivered_twice_ends_up_as_one_row(spark, make_batch, table):
    first, second, third = (generate_event() for _ in range(3))
    merge_batch(make_batch([first, second, second]), table)
    merge_batch(make_batch([second, third]), table)
    merge_batch(make_batch([]), table)

    ids = [r.event_id for r in spark.table(table).collect()]
    assert sorted(ids) == sorted(e["event_id"] for e in (first, second, third))


def test_full_minute_of_events_fits_in_the_window(spark, make_batch, table):
    """50,000 events, 5,000 of them sent twice, have to land within 60 seconds."""
    merge_batch(make_batch([generate_event() for _ in range(50_000)]), table)

    fresh = [generate_event() for _ in range(50_000)]
    batch = make_batch(fresh + fresh[:5_000]).cache()
    batch.count()  # build the input first, so only the job is timed

    start = time.perf_counter()
    merge_batch(batch, table)
    seconds = time.perf_counter() - start

    assert spark.table(table).count() == 100_000
    line = f"Merged 55,000 events (5,000 duplicates) into a 50,000 row table in {seconds:.1f}s"
    print(line)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as f:
            f.write(line + "\n")
    assert seconds < 60
