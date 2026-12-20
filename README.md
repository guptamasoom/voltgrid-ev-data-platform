# VoltGrid EV Charging Data Platform

Australia ki franchise EV charging company ke liye banaya gaya lakehouse
platform — 28 sources ka design, AWS + Kafka + PySpark par.

## Architecture
- **Bronze (S3):** raw data, audit columns ke saath, kabhi badla nahi jata
- **Silver (Delta):** validation, quarantine, dedupe, incremental MERGE,
  processed-files control table se late-arriving data bhi pakda jata hai
- **Gold (Delta star schema):** 10 dims, 5 facts, 7 marts —
  billing reconciliation mart ne har session mein rate mismatch pakda
- **Streaming:** Kafka topics (telemetry, faults, session events,
  live payments, RFID)
- **Quality:** DQ audit table, row level security demo
- **Scale test:** 2,000 stations, 8,000 chargers, 10 lakh sessions —
  Silver pipeline 48 second mein

## CI
Har push par GitHub Actions: lint (ruff), syntax check, unit tests.

## Stack
AWS S3, Lambda, Step Functions, DynamoDB, SNS, Athena, IAM ·
Apache Kafka · PySpark · Delta Lake · Databricks (Glue fallback)
