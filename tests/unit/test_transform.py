"""Cleaning and deduplication, on real Spark."""

from datetime import date

from glue_jobs.streaming_transform import clean_events, latest_per_event
from producer.sample_producer import generate_event


def event(**changes):
    return {**generate_event(), **changes}


def test_events_from_the_sample_producer_keep_their_time(make_batch):
    # the producer writes microseconds and +00:00
    df = clean_events(make_batch([event(event_id="a", timestamp="2026-12-22T10:00:00.123456+00:00")]))
    (row,) = df.collect()
    assert row.event_date == date(2026, 12, 22)
    assert row.event_timestamp.microsecond == 123456


def test_unusable_rows_are_dropped(make_batch):
    batch = make_batch(
        [
            event(event_id="ok"),
            event(event_id=None),
            event(event_id="  "),
            event(event_id="b", event_type=None),
            event(event_id="c", timestamp="yesterday"),
        ]
    )
    assert [r.event_id for r in clean_events(batch).collect()] == ["ok"]


def test_one_row_per_event_and_the_newest_wins(make_batch):
    batch = make_batch(
        [
            event(event_id="a", user_id="old", timestamp="2026-12-22T10:00:00+00:00"),
            event(event_id="a", user_id="new", timestamp="2026-12-22T10:00:09+00:00"),
            event(event_id="b", user_id="only"),
        ]
    )
    rows = latest_per_event(clean_events(batch)).collect()
    assert {r.event_id: r.user_id for r in rows} == {"a": "new", "b": "only"}
