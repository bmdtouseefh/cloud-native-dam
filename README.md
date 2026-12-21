# Database Audit Logs: Reporting and Alerting

Hybrid ingest (Database Activity Streams, Fluent Bit or Vector, CloudWatch fallback) → shared Collector Lambda → Apache Parquet on S3 with time-only partitions, plus stateless inline alerting to a SIEM or pager.

## 1. Goals

- **Complete, tamper-resistant audit trail** in S3 stored as columnar Apache Parquet (Snappy)—fast, cheap Athena scans with zero warehouse required at launch (Snowflake, Redshift, or Iceberg remain optional later).
- **Near real-time stateless alerts (seconds)** on self-contained DML/DDL events with mandatory exclusions; optional async SQS/SNS handoff ensures SIEM slowdowns or 429s never stall S3 archival.
- **Monthly and ad-hoc reporting** via Athena over the `audit_events_reportable` view (separate reporting exclusions applied at query time so underlying evidence is never dropped).
- **Dual-key separation:** random UUID per batch on Kinesis for flat shard routing, low-cardinality UTC `dt=/hh=` on Firehose/S3 with Dynamic Partitioning disabled, and `db_instance` / `engine` as regular typed columns inside Apache Parquet files for predicate pushdown.

## 2. Architecture

![Architecture](architecture.svg)


Orange: ingest and control plane. Green: Collector and Parquet data lake. Red: real-time alerting. Dashed boxes are optional; dashed lines are control, config and failure links. S3 reports and the S3 failure store are never connected. Control-plane outages go to CloudWatch alarms and SNS, outside the Admin UI; Athena query errors are tracked as job status in DynamoDB.

## 3. How it works

1. **Hybrid Ingest:**
   - **AWS High-Volume / Compliance DBs (RDS Oracle, RDS SQL Server, Aurora):** enable Database Activity Streams (DAS) → per-DB KMS-encrypted Kinesis streams (`aws-rds-das-*`, 24h default retention).
   - **EC2 / On-Prem DBs:** ship via Fluent Bit / Vector with local disk buffering, micro-batching (~250–500 KB compressed *or* 250 ms–1 s max wait), and a random UUID per batch Kinesis partition key (or direct to Collector/Firehose).
   - **Unsupported Standard RDS (PostgreSQL, MySQL, MariaDB, Db2) & Quiet DBs (<~22–80 GB/mo):** retain CloudWatch Logs (30d+ retention) + empty-pattern Subscription Filter as the cost-effective fallback.
2. **Shared Collector Lambda (per account / region / tier):** handles double-batching (AWS inner `databaseActivityEventList` + Lambda `BatchSize` up to 10,000, `MaximumBatchingWindowInSeconds` 0–1 s, 6 MiB payload limit). Caches the KMS DEK at module scope, decrypts once, drops heartbeat records, normalizes all engines into one canonical JSON schema, evaluates stateless alert rules inline, and packs concatenated JSON records (~100–500 KB) for Firehose `PutRecordBatch`.
3. **Reporting Path:** Firehose Direct PUT converts packed JSON natively into Apache Parquet (Snappy) using the Glue Data Catalog table—no transform Lambda and no Dynamic Partitioning—landing directly under `s3://<bucket>/audit/dt=/hh=/` with Object Lock.
4. **Querying & Exclusions:** Athena queries Parquet directly via partition projection; `audit_events_reportable` applies versioned, dated reporting exclusions at query time so full audit evidence is never dropped.
5. **Alert Path:** Collector Lambda checks single-event rules (cached ~60 s from DynamoDB) and sends matches to SIEM / Pager (dedup key: `event_id`). Optionally decouple via SQS / SNS so SIEM 429s or outages never stall Firehose archival.
