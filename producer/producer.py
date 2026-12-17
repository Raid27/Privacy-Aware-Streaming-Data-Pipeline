import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from dotenv import load_dotenv
from faker import Faker

load_dotenv()

TOPIC = os.getenv("KAFKA_TOPIC", "member-events")
EVENT_TYPES = ["login", "logout", "view_page", "update_profile", "purchase"]

fake = Faker()
producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")})


def make_event():
    event = {
        "event_id": str(uuid.uuid4()),
        "member_id": random.randint(1, 500),
        "name": fake.name(),
        "email": fake.email(),
        "city": fake.city(),
        "country": fake.country_code(),
        "event_type": random.choice(EVENT_TYPES),
        "event_time": datetime.now(timezone.utc).isoformat(),
    }
    # About 1 in 20 events is broken on purpose, so the consumer has something to reject.
    if random.random() < 0.05:
        event.pop(random.choice(["email", "event_type", "member_id"]))
    return event


def on_delivery(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Sent to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")


def main():
    try:
        while True:
            event = make_event()
            producer.produce(
                TOPIC,
                key=str(event.get("member_id", "")),
                value=json.dumps(event),
                callback=on_delivery,
            )
            producer.poll(0)
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()


if __name__ == "__main__":
    main()