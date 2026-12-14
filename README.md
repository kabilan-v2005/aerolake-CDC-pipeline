# 🚀 AeroLake: Real-Time CDC Data Lakehouse

An industry-grade, real-time Change Data Capture (CDC) pipeline that streams database changes into an Apache Iceberg Data Lake on AWS S3. Built to solve the real-world problem of keeping analytical data lakes synchronized with operational databases with zero data loss and sub-second latency.

## 🏗️ Architecture

```text
[PostgreSQL] ──(WAL)──► [Debezium] ──► [Apache Kafka] ──► [PySpark Streaming]
                                                             │
                                                             ├─► [Bad Data] ──► S3 Quarantine (DLQ)
                                                             │
                                                             └─► [Good Data] ──► [Apache Iceberg on AWS S3]
                                                                                   (Format V2, Upserts, Time Travel)

