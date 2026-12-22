"""The checker Lambda: good records pass, bad ones go to the queue once."""

import base64
import json
import os
from unittest.mock import MagicMock, patch

import pytest

os.environ.setdefault("DLQ_URL", "https://sqs.example/dlq")
with patch("boto3.client", side_effect=lambda *a, **k: MagicMock()):
    from lambdas.kinesis_consumer import handler as consumer


@pytest.fixture(autouse=True)
def sqs():
    consumer.sqs = MagicMock()
    return consumer.sqs


def record(seq, payload):
    raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    return {
        "eventID": f"shardId-000000000000:{seq}",
        "kinesis": {
            "sequenceNumber": seq,
            "partitionKey": "u1",
            "data": base64.b64encode(raw).decode(),
        },
    }


GOOD = {"event_id": "evt-1", "event_type": "purchase", "timestamp": "2026-12-22T10:00:00+00:00"}


def queued(sqs):
    return [json.loads(c.kwargs["MessageBody"]) for c in sqs.send_message.call_args_list]


def test_good_records_are_not_queued(sqs):
    assert consumer.lambda_handler({"Records": [record("1", GOOD)]}, None) == {"batchItemFailures": []}
    assert queued(sqs) == []


@pytest.mark.parametrize(
    "payload",
    [
        b"not json",
        {**GOOD, "event_id": ""},
        {"event_id": "evt-2", "timestamp": GOOD["timestamp"]},
        {**GOOD, "timestamp": "yesterday"},
    ],
)
def test_bad_record_is_queued_once_and_does_not_hold_up_the_rest(sqs, payload):
    batch = {"Records": [record("1", GOOD), record("2", payload), record("3", GOOD)]}
    assert consumer.lambda_handler(batch, None) == {"batchItemFailures": []}
    messages = queued(sqs)
    assert [m["sequence_number"] for m in messages] == ["2"]
    assert messages[0]["validation_errors"]


def test_record_is_retried_when_the_queue_is_down(sqs):
    sqs.send_message.side_effect = RuntimeError("queue is down")
    batch = {"Records": [record("1", GOOD), record("2", b"not json")]}
    assert consumer.lambda_handler(batch, None) == {"batchItemFailures": [{"itemIdentifier": "2"}]}
