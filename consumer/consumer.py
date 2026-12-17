import json
import os
import time

import psycopg
from confluent_kafka import Consumer, Producer
from dotenv import load_dotenv

from consumer.transform import mask_event, validate

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "member-events")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "member-events-dlq")
SALT = os.environ["EMAIL_HASH_SALT"]
BATCH_SIZE = 50
BATCH_SECONDS = 5

INSERT_SQL = """
    INSERT INTO member_events
        (event_id, member_id, email_hash, email_domain, name_masked,
         city, country, event_type, event_time)
    VALUES
        (%(event_id)s, %(member_id)s, %(email_hash)s, %(email_domain)s, %(name_masked)s,
         %(city)s, %(country)s, %(event_type)s, %(event_time)s)
    ON CONFLICT (event_id) DO NOTHING
"""


def send_to_dlq(dlq, raw_value, reasons):
    dlq.produce(DLQ_TOPIC, value=json.dumps({
        "reasons": reasons,
        "raw": raw_value.decode("utf-8", errors="replace"),
    }))


def handle(msg, batch, dlq):
    try:
        event = json.loads(msg.value())
    except json.JSONDecodeError:
        send_to_dlq(dlq, msg.value(), ["not valid JSON"])
        return

    errors = validate(event)
    if errors:
        send_to_dlq(dlq, msg.value(), errors)
    else:
        batch.append(mask_event(event, SALT))


def write_batch(conn, rows):
    for attempt in range(1, 4):
        try:
            with conn.cursor() as cur:
                cur.executemany(INSERT_SQL, rows)
            conn.commit()
            return
        except psycopg.OperationalError as e:
            if not conn.closed:
                conn.rollback()
            print(f"Write failed (attempt {attempt} of 3): {e}")
            time.sleep(2 ** attempt)
    raise RuntimeError("Could not write batch after 3 attempts")


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "member-events-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    dlq = Producer({"bootstrap.servers": BOOTSTRAP})
    conn = psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )

    batch = []
    handled_since_commit = 0
    last_flush = time.monotonic()
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                else:
                    handle(msg, batch, dlq)
                    handled_since_commit += 1

            batch_full = len(batch) >= BATCH_SIZE
            time_is_up = time.monotonic() - last_flush >= BATCH_SECONDS
            if handled_since_commit and (batch_full or time_is_up):
                if batch:
                    write_batch(conn, batch)
                    print(f"Wrote {len(batch)} rows to Postgres")
                dlq.flush()
                consumer.commit(asynchronous=False)
                batch.clear()
                handled_since_commit = 0
                last_flush = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()