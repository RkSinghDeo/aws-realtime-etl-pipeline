#!/usr/bin/env python3
"""
Sample Kinesis Event Producer
==============================
Generates synthetic events and puts them to a Kinesis Data Stream
for local development and load testing.

Usage:
    python sample_producer.py --stream-name realtime-event-stream \\
        --records-per-second 100 --duration-seconds 60

    python sample_producer.py --help
"""
from __future__ import annotations

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

# ── Event templates ────────────────────────────────────────────────────────────
EVENT_TYPES = ["purchase", "page_view", "add_to_cart", "checkout", "refund", "subscription"]
CHANNELS = ["web", "mobile_ios", "mobile_android", "api", "partner"]
COUNTRIES = ["US", "GB", "DE", "CA", "AU", "FR", "JP", "SG"]


def generate_event() -> dict:
    """Generate a synthetic event payload."""
    event_type = random.choice(EVENT_TYPES)
    is_revenue = event_type in ("purchase", "subscription")

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": f"user_{random.randint(1000, 99999):05d}",
        "session_id": f"sess_{uuid.uuid4().hex[:12]}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "properties": json.dumps(
            {
                "channel": random.choice(CHANNELS),
                "country": random.choice(COUNTRIES),
                "product_id": f"prod_{random.randint(100, 9999):04d}" if is_revenue else None,
                "amount": round(random.uniform(9.99, 499.99), 2) if is_revenue else None,
                "currency": "USD" if is_revenue else None,
                "page": f"/page/{random.randint(1, 50)}" if event_type == "page_view" else None,
            }
        ),
    }
    return event


def build_kinesis_records(events: list[dict]) -> list[dict]:
    """Format events as Kinesis PutRecords entries."""
    records = []
    for event in events:
        records.append(
            {
                "Data": json.dumps(event).encode("utf-8"),
                "PartitionKey": event["user_id"],  # partition by user for ordering
            }
        )
    return records


def put_records_batch(
    kinesis_client,
    stream_name: str,
    records: list[dict],
) -> tuple[int, int]:
    """
    Put a batch of records to Kinesis.

    Returns:
        (success_count, failed_count)
    """
    response = kinesis_client.put_records(
        StreamName=stream_name,
        Records=records,
    )
    failed = response.get("FailedRecordCount", 0)
    success = len(records) - failed
    return success, failed


def run_producer(
    stream_name: str,
    records_per_second: int,
    duration_seconds: int,
    region: str,
    batch_size: int = 500,  # Kinesis max per PutRecords call
    dry_run: bool = False,
) -> None:
    """
    Main producer loop. Generates and sends events for the specified duration.

    Stats are printed every 10 seconds.
    """
    kinesis = boto3.client("kinesis", region_name=region)

    # Verify stream exists
    if not dry_run:
        try:
            kinesis.describe_stream_summary(StreamName=stream_name)
            logger.info("Connected to Kinesis stream: %s (region: %s)", stream_name, region)
        except ClientError as e:
            logger.error("Cannot connect to stream '%s': %s", stream_name, e)
            raise

    total_sent = 0
    total_failed = 0
    start_time = time.monotonic()
    last_report_time = start_time

    logger.info(
        "Starting producer. stream=%s rps=%d duration=%ds dry_run=%s",
        stream_name,
        records_per_second,
        duration_seconds,
        dry_run,
    )

    interval = 1.0 / records_per_second if records_per_second > 0 else 0
    end_time = start_time + duration_seconds

    buffer: list[dict] = []

    while time.monotonic() < end_time:
        loop_start = time.monotonic()

        # Generate one event per loop tick
        event = generate_event()
        buffer.append(
            {
                "Data": json.dumps(event).encode("utf-8"),
                "PartitionKey": event["user_id"],
            }
        )

        # Flush when buffer is full or at batch_size
        if len(buffer) >= min(batch_size, records_per_second):
            if dry_run:
                logger.debug("DRY RUN: would send %d records", len(buffer))
                total_sent += len(buffer)
            else:
                success, failed = put_records_batch(kinesis, stream_name, buffer)
                total_sent += success
                total_failed += failed
                if failed > 0:
                    logger.warning("Batch had %d failed records — Kinesis may be throttling", failed)
            buffer.clear()

        # Report throughput every 10 seconds
        now = time.monotonic()
        if now - last_report_time >= 10:
            elapsed = now - start_time
            actual_rps = total_sent / elapsed if elapsed > 0 else 0
            logger.info(
                "Stats — elapsed=%.1fs sent=%d failed=%d actual_rps=%.1f target_rps=%d",
                elapsed,
                total_sent,
                total_failed,
                actual_rps,
                records_per_second,
            )
            last_report_time = now

        # Rate limiting
        elapsed_tick = time.monotonic() - loop_start
        sleep_time = interval - elapsed_tick
        if sleep_time > 0:
            time.sleep(sleep_time)

    # Flush remaining buffer
    if buffer:
        if not dry_run:
            success, failed = put_records_batch(kinesis, stream_name, buffer)
            total_sent += success
            total_failed += failed

    total_elapsed = time.monotonic() - start_time
    logger.info(
        "\n=== Producer complete ===\n"
        "  Total sent:      %d\n"
        "  Total failed:    %d\n"
        "  Duration:        %.2f seconds\n"
        "  Avg throughput:  %.1f records/second\n"
        "  Success rate:    %.2f%%",
        total_sent,
        total_failed,
        total_elapsed,
        total_sent / total_elapsed if total_elapsed > 0 else 0,
        (total_sent / (total_sent + total_failed) * 100) if (total_sent + total_failed) > 0 else 0,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sample Kinesis producer for the real-time ETL pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--stream-name",
        default="realtime-event-stream",
        help="Kinesis stream name",
    )
    parser.add_argument(
        "--records-per-second",
        type=int,
        default=100,
        help="Target records per second (rate limiting)",
    )
    parser.add_argument(
        "--duration-seconds",
        type=int,
        default=60,
        help="How long to run the producer (seconds)",
    )
    parser.add_argument(
        "--region",
        default="us-east-1",
        help="AWS region",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Generate events but do not send to Kinesis",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_producer(
        stream_name=args.stream_name,
        records_per_second=args.records_per_second,
        duration_seconds=args.duration_seconds,
        region=args.region,
        dry_run=args.dry_run,
    )
