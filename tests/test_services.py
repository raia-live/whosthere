"""What a relay shared by several processes would lean on (SPEC.md §3).

The reference relay keeps everything in one SQLite file and wakes a parked
waiter with a condition inside the process (store.py). Neither reaches a
second process. A relay that several processes share needs a database they
all write to and a way for one to wake a waiter parked in another.

These tests pin down, against a real Postgres and a real Redis, the
properties such a relay would take from them:

* ordering — ids handed out by one Postgres sequence only grow, and an
  inbox read ordered by id returns knocks in the order they were made;
* at-least-once — reading moves nothing, and a cursor only moves forwards;
* durability — a knock one connection committed is there for another;
* waking — a waiter blocked on a Redis channel is woken by a publish from
  another connection, and the knock stored before the publish is there
  when it looks.

They run where ``WHOSTHERE_TEST_POSTGRES_URL`` and ``WHOSTHERE_TEST_REDIS_URL``
are set (CI sets both, see .github/workflows/ci.yml) and are skipped
elsewhere: the reference relay needs neither service.
"""

from __future__ import annotations

import os
import threading
import uuid

import pytest

POSTGRES_URL = os.environ.get("WHOSTHERE_TEST_POSTGRES_URL")
REDIS_URL = os.environ.get("WHOSTHERE_TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not (POSTGRES_URL and REDIS_URL),
    reason="WHOSTHERE_TEST_POSTGRES_URL and WHOSTHERE_TEST_REDIS_URL are not set",
)

# store.py's three tables, in Postgres's words. The id is an identity
# column: one sequence, so it only ever grows.
SCHEMA = """
CREATE TABLE events (
    event_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    space      TEXT NOT NULL,
    sender     TEXT NOT NULL,
    recipient  TEXT NOT NULL,
    text       TEXT NOT NULL
);
CREATE INDEX idx_events_recipient ON events (space, recipient, event_id);

CREATE TABLE cursors (
    space         TEXT NOT NULL,
    name          TEXT NOT NULL,
    last_event_id BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (space, name)
);
"""


def _connect(schema: str):
    import psycopg

    conn = psycopg.connect(POSTGRES_URL, autocommit=True)
    conn.execute(f'SET search_path TO "{schema}"')
    return conn


@pytest.fixture
def schema():
    """A schema of this test's own, gone when the test ends."""
    import psycopg

    name = f"whosthere_test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(POSTGRES_URL, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{name}"')
        conn.execute(f'SET search_path TO "{name}"')
        conn.execute(SCHEMA)
    yield name
    with psycopg.connect(POSTGRES_URL, autocommit=True) as conn:
        conn.execute(f'DROP SCHEMA "{name}" CASCADE')


@pytest.fixture
def db(schema: str):
    conn = _connect(schema)
    yield conn
    conn.close()


@pytest.fixture
def redis_client():
    import redis

    client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    yield client
    client.close()


def _knock(conn, text: str, *, recipient: str = "bob") -> int:
    row = conn.execute(
        "INSERT INTO events (space, sender, recipient, text) VALUES ('team', 'alice', %s, %s) "
        "RETURNING event_id",
        (recipient, text),
    ).fetchone()
    return row[0]


def _inbox(conn, name: str = "bob") -> list[tuple[int, str]]:
    return conn.execute(
        """
        SELECT e.event_id, e.text FROM events e
        LEFT JOIN cursors c ON c.space = e.space AND c.name = %s
        WHERE e.space = 'team' AND e.recipient = %s AND e.event_id > COALESCE(c.last_event_id, 0)
        ORDER BY e.event_id
        """,
        (name, name),
    ).fetchall()


def _ack(conn, event_id: int, name: str = "bob") -> None:
    conn.execute(
        """
        INSERT INTO cursors (space, name, last_event_id) VALUES ('team', %s, %s)
        ON CONFLICT (space, name) DO UPDATE
            SET last_event_id = GREATEST(cursors.last_event_id, EXCLUDED.last_event_id)
        """,
        (name, event_id),
    )


class TestPostgres:
    def test_event_ids_only_grow_and_the_inbox_is_ordered(self, db) -> None:
        ids = [_knock(db, str(i)) for i in range(5)]
        assert ids == sorted(ids) and len(set(ids)) == 5
        assert _inbox(db) == [(event_id, str(i)) for i, event_id in enumerate(ids)]

    def test_reading_consumes_nothing_and_a_cursor_only_moves_forwards(self, db) -> None:
        ids = [_knock(db, str(i)) for i in range(4)]
        assert _inbox(db) == _inbox(db)
        _ack(db, ids[1])
        assert [text for _, text in _inbox(db)] == ["2", "3"]
        # An older ack arriving late moves nothing back.
        _ack(db, ids[0])
        assert [text for _, text in _inbox(db)] == ["2", "3"]

    def test_a_knock_one_connection_made_is_there_for_another(self, db, schema: str) -> None:
        event_id = _knock(db, "are you there?")
        other = _connect(schema)
        try:
            assert _inbox(other) == [(event_id, "are you there?")]
        finally:
            other.close()


class TestRedis:
    def test_a_publish_wakes_a_waiter_on_another_connection(self, redis_client) -> None:
        channel = f"whosthere:test:{uuid.uuid4().hex[:12]}"
        waiter = redis_client.pubsub(ignore_subscribe_messages=True)
        waiter.subscribe(channel)
        # The subscription is in place before anything is published.
        assert waiter.get_message(timeout=2.0) is None
        woken: list[str] = []

        def park() -> None:
            message = waiter.get_message(timeout=5.0)
            if message:
                woken.append(message["data"])

        thread = threading.Thread(target=park)
        thread.start()
        assert redis_client.publish(channel, "knock") == 1
        thread.join(timeout=6.0)
        waiter.close()
        assert woken == ["knock"]

    def test_setting_a_key_with_an_expiry_of_60_seconds_and_reading_its_ttl_gives_a_value_between_1_and_60(
        self, redis_client
    ) -> None:
        key = f"whosthere:test:{uuid.uuid4().hex[:12]}"
        redis_client.set(key, "value", ex=60)
        try:
            assert 1 <= redis_client.ttl(key) <= 60
        finally:
            redis_client.delete(key)


class TestTogether:
    def test_a_woken_waiter_finds_the_knock_that_woke_it(self, db, schema: str, redis_client) -> None:
        channel = f"whosthere:test:{uuid.uuid4().hex[:12]}"
        waiter = redis_client.pubsub(ignore_subscribe_messages=True)
        waiter.subscribe(channel)
        assert waiter.get_message(timeout=2.0) is None
        seen: list[tuple[int, str]] = []

        def park() -> None:
            # The waiter is another process in a shared relay: its own connection.
            if waiter.get_message(timeout=5.0):
                conn = _connect(schema)
                try:
                    seen.extend(_inbox(conn))
                finally:
                    conn.close()

        thread = threading.Thread(target=park)
        thread.start()
        # Stored first, then announced: a waiter that wakes always finds it.
        event_id = _knock(db, "ready when you are")
        redis_client.publish(channel, str(event_id))
        thread.join(timeout=8.0)
        waiter.close()
        assert seen == [(event_id, "ready when you are")]
