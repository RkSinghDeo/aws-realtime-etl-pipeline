"""
Lambda Kinesis Consumer
========================
Decodes, validates, enriches, and routes Kinesis stream records.

Processing steps per record:
  1. Base64 decode the Kinesis payload
  2. JSON parse the event
  3. Validate required fields (event_id, event_type, timestamp)
  4. Enrich with _consumed_at, _shard_id, _sequence_number metadata
  5. Send bad records to the SQS DLQ. Only a failed DLQ send is retried

Supports partial batch success (report_batch_item_failures=True) so that
valid records continue processing even when a subset of records are invalid.
"""
from __future__ import annotations

import base64
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# ── Configuration ─────────────────────────────────────────────────────────────
DLQ_URL = os.environ["DLQ_URL"]
REQUIRED_FIELDS_ENV = os.environ.get("REQUIRED_FIELDS", "event_id,event_type,timestamp")
REQUIRED_FIELDS = [f.strip() for f in REQUIRED_FIELDS_ENV.split(",")]
CW_NAMESPACE = os.environ.get("CW_NAMESPACE", "RealtimeETL/Consumer")
REGION = os.environ.get("REGION", "us-east-1")

sqs = boto3.client("sqs", region_name=REGION)
cw = boto3.client("cloudwatch", region_name=REGION)


# ── Core Functions ─────────────────────────────────────────────────────────────

def decode_kinesis_record(record: dict[str, Any]) -> tuple[dict[str, Any], str | None]:
    """
    Base64-decode and JSON-parse a Kinesis record payload.

    Returns:
        (parsed_event, error_message)
        - parsed_event is the decoded JSON dict on success
        - error_message is set on decode/parse failure
    """
    try:
        raw_data = base64.b64decode(record["kinesis"]["data"])
        event = json.loads(raw_data)
        return event, None
    except (base64.binascii.Error, UnicodeDecodeError) as e:
        return {}, f"Base64 decode failed: {e}"
    except json.JSONDecodeError as e:
        return {}, f"JSON parse failed: {e}"


def validate_event(event: dict[str, Any], required_fields: list[str]) -> list[str]:
    """
    Return a list of validation error strings.
    Empty list means the event is valid.
    """
    errors: list[str] = []

    for field in required_fields:
        if field not in event:
            errors.append(f"Missing required field: '{field}'")
        elif event[field] is None or event[field] == "":
            errors.append(f"Required field is null/empty: '{field}'")

    # Type validations
    if "timestamp" in event and event.get("timestamp") is not None:
        try:
            ts = event["timestamp"]
            if isinstance(ts, str):
                datetime.fromisoformat(ts.replace("Z", "+00:00"))
            elif not isinstance(ts, (int, float)):
                errors.append("Field 'timestamp' must be an ISO-8601 string or Unix epoch number")
        except (ValueError, TypeError):
            errors.append(f"Field 'timestamp' is not a valid timestamp: {event['timestamp']!r}")

    if "event_id" in event and event.get("event_id"):
        event_id = str(event["event_id"])
        if len(event_id) < 3 or len(event_id) > 128:
            errors.append(f"event_id length must be 3–128 chars, got {len(event_id)}")

    return errors


def enrich_event(
    event: dict[str, Any],
    shard_id: str,
    sequence_number: str,
    approximate_arrival: str,
) -> dict[str, Any]:
    """
    Add ETL metadata fields to the validated event dict.

    Added fields:
    - _consumed_at: ISO-8601 UTC timestamp of Lambda processing
    - _shard_id: Kinesis shard identifier
    - _sequence_number: Kinesis sequence number for dedup/ordering
    - _approximate_arrival: Kinesis server-side arrival timestamp
    """
    enriched = dict(event)
    enriched["_consumed_at"] = datetime.now(timezone.utc).isoformat()
    enriched["_shard_id"] = shard_id
    enriched["_sequence_number"] = sequence_number
    enriched["_approximate_arrival"] = approximate_arrival
    return enriched


def send_to_dlq(
    record: dict[str, Any],
    event: dict[str, Any],
    errors: list[str],
    sequence_number: str,
) -> bool:
    """Send an invalid record to the SQS Dead Letter Queue. False if that failed."""
    message_body = {
        "sequence_number": sequence_number,
        "shard_id": record["kinesis"].get("partitionKey", "unknown"),
        "event": event,
        "validation_errors": errors,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        sqs.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps(message_body),
            MessageAttributes={
                "ErrorType": {
                    "DataType": "String",
                    "StringValue": "ValidationError",
                }
            },
        )
        logger.warning(
            "Sent invalid record to DLQ. sequence=%s errors=%s",
            sequence_number,
            errors,
        )
        return True
    except Exception as e:
        logger.error("Failed to send record to DLQ: %s", e)
        return False


def publish_metrics(valid_count: int, invalid_count: int) -> None:
    """Publish batch processing metrics to CloudWatch."""
    try:
        cw.put_metric_data(
            Namespace=CW_NAMESPACE,
            MetricData=[
                {
                    "MetricName": "ValidRecords",
                    "Value": float(valid_count),
                    "Unit": "Count",
                    "Timestamp": datetime.now(timezone.utc),
                    "Dimensions": [{"Name": "Consumer", "Value": "kinesis-lambda"}],
                },
                {
                    "MetricName": "InvalidRecords",
                    "Value": float(invalid_count),
                    "Unit": "Count",
                    "Timestamp": datetime.now(timezone.utc),
                    "Dimensions": [{"Name": "Consumer", "Value": "kinesis-lambda"}],
                },
            ],
        )
    except Exception as e:
        logger.warning("Failed to publish CloudWatch metrics: %s", e)


# ── Lambda Handler ─────────────────────────────────────────────────────────────

def lambda_handler(event: dict[str, Any], context) -> dict[str, Any]:
    """
    Process a batch of Kinesis records with partial batch success support.

    Returns:
        {"batchItemFailures": [{"itemIdentifier": "<sequence_number>"}, ...]}

    Records in batchItemFailures will be retried on the next invocation.
    Valid records are enriched and logged (downstream consumers read from Kinesis directly).
    """
    records = event.get("Records", [])
    batch_item_failures: list[dict[str, str]] = []
    valid_count = 0
    invalid_count = 0

    logger.info("Processing batch of %d Kinesis records.", len(records))

    for record in records:
        sequence_number = record["kinesis"]["sequenceNumber"]
        shard_id = record.get("eventID", "").split(":")[0] if "eventID" in record else "unknown"
        approximate_arrival = record["kinesis"].get("approximateArrivalTimestamp", "")

        # Step 1 & 2: Decode and parse
        parsed_event, decode_error = decode_kinesis_record(record)

        if decode_error:
            logger.error("Decode error for seq=%s: %s", sequence_number, decode_error)
            # A retry can't repair broken data. Kinesis would also send every
            # record after this one again, so only retry if the DLQ send failed.
            if not send_to_dlq(record, {}, [decode_error], sequence_number):
                batch_item_failures.append({"itemIdentifier": sequence_number})
            invalid_count += 1
            continue

        # Step 3: Validate
        errors = validate_event(parsed_event, REQUIRED_FIELDS)

        if errors:
            logger.warning(
                "Validation failed for seq=%s event_id=%s errors=%s",
                sequence_number,
                parsed_event.get("event_id", "<missing>"),
                errors,
            )
            if not send_to_dlq(record, parsed_event, errors, sequence_number):
                batch_item_failures.append({"itemIdentifier": sequence_number})
            invalid_count += 1
            continue

        # Step 4: Enrich
        enriched = enrich_event(
            event=parsed_event,
            shard_id=shard_id,
            sequence_number=sequence_number,
            approximate_arrival=str(approximate_arrival),
        )

        # Step 5: Log (Glue streaming reads directly from Kinesis)
        logger.info(
            "Valid record: event_id=%s event_type=%s shard=%s",
            enriched.get("event_id"),
            enriched.get("event_type"),
            enriched.get("_shard_id"),
        )
        valid_count += 1

    # Publish metrics
    publish_metrics(valid_count=valid_count, invalid_count=invalid_count)

    logger.info(
        "Batch complete: valid=%d invalid=%d failures=%d",
        valid_count,
        invalid_count,
        len(batch_item_failures),
    )

    return {"batchItemFailures": batch_item_failures}
