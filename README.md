# Privacy-Aware Streaming Data Pipeline

![CI](https://github.com/Raid27/Privacy-Aware-Streaming-Data-Pipeline/actions/workflows/ci.yml/badge.svg)

A small, end-to-end streaming pipeline that generates fake member activity, streams it through Kafka, validates it, removes personal data, and loads it into Postgres in batches. It runs entirely on a laptop with Docker, and its tests run in GitHub Actions on every push.

The goal is to show how a real data pipeline behaves (queues, offsets, batching, retries, bad data) and how to keep personal information out of the places where it doesn't belong.

## Architecture

```mermaid
flowchart LR
    P[Producer<br/>Faker member events] -->|JSON, key = member_id| K[(Kafka topic<br/>member-events)]
    K --> C[Consumer<br/>validate + mask]
    C -->|valid, masked, batched| DB[(Postgres<br/>member_events)]
    C -->|invalid + reasons| DLQ[(Kafka topic<br/>member-events-dlq)]
```

1. **Producer** (`producer/producer.py`) creates a fake event every 0.5 seconds: name, email, city, country, event type and a UTC timestamp. About 5% of events are deliberately broken, so the validation path is always exercised.
2. **Kafka** (`member-events`, 3 partitions) stores the stream. Events are keyed by `member_id`, so each member's events stay in order within one partition.
3. **Consumer** (`consumer/consumer.py`) reads events, validates them, masks personal data and writes them to Postgres in batches. Events that fail validation go to a dead-letter topic along with the reasons they were rejected.
4. **Postgres** (`sql/schema.sql`) holds only masked data in the `member_events` table.

## Privacy design

Raw personal data never reaches the database. The masking happens in the consumer, before any write.

| Field | Stored as | Why |
|---|---|---|
| `email` | `email_hash`: HMAC-SHA256 with a secret salt | The same email always gives the same hash, so unique members can still be counted and joined, but the email itself can't be recovered. The secret salt stops someone from hashing a list of known emails and matching them. |
| `email` | `email_domain`, e.g. `gmail.com` | Useful for analytics and doesn't identify a person. |
| `name` | `name_masked`: initials, e.g. `J. S.` | Keeps a readable hint without the full name. |
| `city`, `country` | kept as is | Coarse enough to be low risk. |

Emails are normalized (trimmed, lowercased) before hashing, so `Jane@X.com` and `jane@x.com ` count as the same person. The salt lives in `.env`, which is excluded from git. A unit test checks that a masked event contains no raw name or email, so a future change that breaks masking fails CI.

## Reliability design

- **At-least-once delivery with no duplicates.** Automatic offset commits are turned off. The consumer commits its Kafka offset only *after* Postgres has saved the batch. If it crashes in between, Kafka re-delivers those events, and `event_id` as the primary key with `ON CONFLICT DO NOTHING` drops the duplicates. The write is idempotent.
- **Batching.** Rows are written when 50 are waiting or 5 seconds have passed, whichever comes first. This gives fast bulk inserts under load and low delay when traffic is light.
- **Retries with exponential backoff.** A failed database write is retried 3 times, waiting 2, 4 and 8 seconds. If it still fails, the consumer stops *without* committing, so no events are lost.
- **Dead-letter queue.** Invalid JSON and events that fail validation (missing fields, unknown event type, bad timestamp) are sent to `member-events-dlq` with a list of reasons, instead of being dropped silently or crashing the consumer.
- **Database constraints as a second safety net.** `NOT NULL` columns reject incomplete rows even if the Python validation has a bug.
- **Lag visibility.** `ingested_at` records when each row arrived. Comparing it with `event_time` shows how far behind the pipeline is.

## Project structure

```
producer/producer.py       Fake event generator
consumer/transform.py      Validation and masking (pure functions, unit tested)
consumer/consumer.py       Kafka → Postgres loop: batching, retries, DLQ, offset commits
sql/schema.sql             member_events table and index
tests/test_transform.py    Unit tests for validation and masking
docker-compose.yml         Kafka (KRaft mode, no Zookeeper) and Postgres
.github/workflows/ci.yml   Runs the tests on every push and pull request
```

## Running it locally

Requires Docker Desktop and Python 3.12.

```bash
# 1. Configure (then set your own EMAIL_HASH_SALT in .env)
cp .env.example .env

# 2. Start Kafka and Postgres
docker compose up -d

# 3. Create the topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic member-events --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic member-events-dlq --partitions 1

# 4. Python environment
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 5. Run the producer and consumer (in two terminals)
python producer/producer.py
python -m consumer.consumer
```

The schema is applied automatically the first time Postgres starts. To apply it by hand:

```bash
docker compose exec -T postgres psql -U pipeline -d pipeline < sql/schema.sql
```

### Checking the results

```bash
# Masked rows in Postgres
docker compose exec postgres psql -U pipeline -d pipeline -c \
  "SELECT name_masked, email_domain, left(email_hash, 12) AS hash, event_type FROM member_events LIMIT 5;"

# Rejected events and the reasons
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic member-events-dlq --from-beginning
```

### Tests

```bash
python -m pytest -v
```

## Known tradeoffs and next steps

- **The DLQ stores the raw event**, including the real email, so failures can be debugged. In production I would mask the DLQ copy as well, or restrict access to that topic and set a short `retention.ms`.
- **Masking happens in the consumer**, so raw data does pass through Kafka. A stricter design masks at the source, before data ever leaves the producing service.
- **Tests cover the transform logic only.** An integration test that runs Kafka and Postgres as GitHub Actions service containers would test the full path.
- **Single broker, replication factor 1.** That's fine for local development. A production cluster would use 3 or more brokers.
- **Monitoring** (consumer lag, DLQ rate, batch write time) would be the next addition.

## Tech stack

Python · Apache Kafka 4.4 (KRaft) · PostgreSQL 17 · Docker Compose · confluent-kafka · psycopg 3 · Faker · pytest · GitHub Actions
