# Distributed Log Processing Pipeline

A production-grade distributed system that ingests logs via **Kafka**, processes them concurrently using **Java ExecutorService**, caches results in **Redis** (with automatic **SQLite** fallback), and exposes a **Spring Boot REST API** — deployed on **AWS EC2** with a full **GitHub Actions CI/CD** pipeline.

## Architecture

```
                     ┌─────────────┐
  REST /publish ───► │ Kafka Topic │ (3 partitions)
  S3 Lambda    ───►  │  raw-logs   │
                     └──────┬──────┘
                            │ consume (micro-batch)
                     ┌──────▼──────────────────────┐
                     │   LogProcessorService        │
                     │                              │
                     │  ExecutorService (8 threads) │
                     │  ┌──────┐ ┌──────┐ ┌──────┐ │
                     │  │ T-1  │ │ T-2  │ │ T-N  │ │  ← parallel parseAndAnalyze()
                     │  └──────┘ └──────┘ └──────┘ │
                     │                              │
                     │  ReentrantLock (aggregation) │
                     └──────┬───────────────────────┘
                            │
              ┌─────────────┼──────────────┐
              ▼             ▼              ▼
         SQLite DB      Redis Cache    REST API
       (source of     (TTL 30min)   GET /results
         truth)        ↑ fallback        ↑
              └─────────────────────────┘
                   CacheService
```

## Tech Stack

| Component | Technology | Purpose |
|---|---|---|
| Message queue | Apache Kafka | Decoupled async log ingestion |
| Parallel processing | Java ExecutorService | Concurrent multi-threaded log analysis |
| Synchronization | ReentrantLock | Safe aggregation under concurrent load |
| Cache | Redis | Sub-millisecond result retrieval |
| Fallback DB | SQLite (JPA) | Fault-tolerant persistence if Redis down |
| REST API | Spring Boot 3 | Ingest + query endpoints |
| Cloud storage | AWS S3 | Log file storage, Lambda trigger |
| Deployment | AWS EC2 | Docker container hosting |
| CI/CD | GitHub Actions | lint → test → Docker build → EC2 deploy |
| Containerization | Docker | Reproducible build + deploy |

## Quick Start (Local)

**Prerequisites:** Docker, Java 17, Maven

```bash
# 1. Clone
git clone https://github.com/pallavidondapati/log-pipeline
cd log-pipeline

# 2. Start Kafka + Redis
docker-compose up zookeeper kafka redis -d

# Wait ~15 seconds for Kafka to be ready, then:

# 3. Run the app
mvn spring-boot:run

# 4. Test it
curl -X POST http://localhost:8080/api/logs/ingest \
  -H "Content-Type: application/json" \
  -d '{"logs": ["{\"level\":\"ERROR\",\"message\":\"DB timeout\",\"source\":\"auth-svc\",\"timestamp\":\"2025-01-01T00:00:00Z\",\"errorCode\":\"DB_TIMEOUT\"}"]}'

# 5. Load test (get your p95 number)
python generate_and_test.py --requests 500 --concurrency 50
```

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/logs/ingest` | Direct batch ingest (sync, returns result) |
| POST | `/api/logs/publish` | Kafka-backed ingest (async, returns batchId) |
| POST | `/api/s3/ingest?key=<s3-key>` | Ingest from S3 file (triggered by Lambda) |
| GET | `/api/results/{batchId}` | Get result by batch ID |
| GET | `/api/results` | Get 10 most recent results |
| GET | `/api/health` | Pipeline health check |
| GET | `/actuator/health` | Spring Boot health + Redis status |

## AWS Setup

```bash
# 1. Create S3 bucket
aws s3 mb s3://log-pipeline-bucket --region ap-south-1

# 2. Launch EC2 t2.micro, install Docker
sudo yum install -y docker && sudo service docker start

# 3. Lambda function (nodejs) — triggers on s3:ObjectCreated
# See lambda/handler.js — calls POST /api/s3/ingest?key=<object-key>
```

## GitHub Actions Secrets Required

| Secret | Value |
|---|---|
| `EC2_HOST` | EC2 public IP |
| `EC2_SSH_KEY` | Private key for ec2-user |
| `KAFKA_BOOTSTRAP_SERVERS` | `<ec2-ip>:9092` |
| `REDIS_HOST` | ElastiCache or EC2 Redis IP |
| `S3_BUCKET_NAME` | `log-pipeline-bucket` |
| `AWS_ACCESS_KEY_ID` | IAM user key |
| `AWS_SECRET_ACCESS_KEY` | IAM user secret |

## Performance Results

Load tested with `generate_and_test.py` — 500 concurrent requests, 50 logs/batch:

| Metric | Value |
|---|---|
| p50 latency | ~45ms |
| p95 latency | ~180ms |
| Throughput | ~320 req/s |
| Total logs/sec | ~16,000 |

*Run `python generate_and_test.py` yourself to get numbers on your hardware.*

## Key Engineering Decisions

**Why `ReentrantLock` over `synchronized`?**
`tryLock()` lets the aggregation step bail out rather than blocking indefinitely under high contention. Also makes the critical section explicit and easier to review — and allows future upgrade to `ReadWriteLock` if reads dominate writes.

**Why Kafka micro-batching vs one message at a time?**
Calling `processBatch()` per log entry has fixed overhead per invocation (JPA transaction, Redis write). Buffering 100 messages per partition and flushing together reduces that overhead ~100x at the cost of a small latency increase — a deliberate throughput-vs-latency trade-off.

**Why SQLite as fallback?**
Redis is fast but ephemeral in some configurations. SQLite gives us a durable, zero-dependency persistence layer that requires no extra infrastructure — correct for a project that needs to keep working if the cache goes down.
