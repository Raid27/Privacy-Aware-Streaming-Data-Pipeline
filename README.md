# Privacy-Aware-Streaming-Data-Pipeline
A producer generates fake "member events" (name, email, location, app activity) with Faker → Kafka topic → a Python consumer that validates, masks personal data, and writes in batches → Postgres tables you design → GitHub Actions runs tests on every push.
