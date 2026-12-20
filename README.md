# VoltGrid EV Charging Data Platform

Australia ki franchise EV charging company ke liye banaya gaya lakehouse
platform — 28 sources ka design, AWS + Kafka + PySpark par.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        CSV[12 CSV files]
        API[3 REST APIs]
        XML[3 XML feeds]
        KAFKA[5 Kafka streams]
    end
    subgraph AWS
        LAMBDA[Lambda ingestion]
        SF[Step Functions + retry]
        SNS[SNS failure alerts]
        DDB[DynamoDB control table]
    end
    subgraph Lakehouse
        BRONZE[Bronze S3 raw + audit]
        SILVER[Silver Delta MERGE + quarantine]
        GOLD[Gold star schema]
    end
    CSV --> BRONZE
    API --> LAMBDA --> BRONZE
    XML --> BRONZE
    KAFKA --> SILVER
    SF --> LAMBDA
    SF -.fail.-> SNS
    DDB --- LAMBDA
    BRONZE --> SILVER --> GOLD
```

- **Bronze (S3):** raw data, audit columns ke saath, kabhi badla nahi jata
- **Silver (Delta):** validation, quarantine, dedupe, incremental MERGE,
  processed-files control table se late-arriving data bhi pakda jata hai
- **Gold (Delta star schema):** 10 dims, 5 facts, 7 marts —
  billing reconciliation mart ne har session mein rate mismatch pakda
- **SCD Type 2:** tariffs aur customers ki history,
  effective_from / effective_to / is_current ke saath
- **Streaming:** Kafka topics (telemetry, faults, session events,
  live payments, RFID), 10-minute watermark, overheating alerts
- **Quality:** DQ audit table, row level security demo
- **Scale test:** 2,000 stations, 8,000 chargers, 1 crore sessions —
  quarantine + dedupe ke baad 1,00,00,000 saaf Silver rows Delta mein
  S3 par, 108 second mein, read-back verified

## CI
Har push par GitHub Actions: lint (ruff), syntax check, unit tests.

## Stack
AWS S3, Lambda, Step Functions, DynamoDB, SNS, Athena, IAM ·
Apache Kafka · PySpark · Delta Lake · Databricks (Glue fallback)
