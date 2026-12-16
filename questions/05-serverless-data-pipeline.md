# 05. Design a Serverless Data Pipeline System

## 1. Problem Framing & Clarifying Assumptions

Think of a modern serverless ETL/ELT platform (like AWS Glue Serverless, Databricks Serverless DLT, or Cloudflare Pipelines): users define data transformations (SQL or Python/DataFrame) over streaming (Kafka/Kinesis) or batch (S3/Parquet) sources, and the platform **scales compute from 0 to 1,000+ workers automatically** without the user provisioning clusters, tuning JVM heap sizes, or managing checkpoints.

Let's scope the requirements:
- **Functional Requirements:**
  - Support both **streaming** (continuous, < 5s end-to-end latency) and **micro-batch/batch** (scheduled or event-driven) pipelines using a unified DAG/SQL API.
  - **Exactly-once** output semantics to Lakehouse sinks (Apache Iceberg / Delta Lake).
  - Automatic schema evolution (additive columns, safe type widening) and Dead-Letter Queue (DLQ) routing for malformed records.
  - Scale-to-zero for idle pipelines; sub-2-second cold start for bursty triggers.
- **Non-Functional Requirements:**
  - **Scale:** 10,000 active customer pipelines; aggregate throughput up to 5M events/sec (~5 GB/sec).
  - **Isolation:** Multi-tenant compute isolation (one tenant's OOM or infinite loop cannot affect another).
  - **Cost Efficiency:** Pay-per-GB-processed / CPU-second with zero idle cluster tax.

---

## 2. Scale & Back-of-the-Envelope Math

- **Aggregate Peak Throughput:** 5M events/sec × 1 KB/event = **5 GB/sec** (~430 TB/day if sustained, though serverless workloads are bursty).
- **Compute Sizing:** A modern vectorized C++/Rust engine (DataFusion / Velox / DuckDB-based worker) processes ~200–400 MB/sec per vCPU for typical filter/project/aggregate transforms.
  - 5 GB/sec / 250 MB/s/vCPU ≈ **20–30 vCPUs** for simple transforms, or **200–500 vCPUs** for heavy joins/repartitioning.
- **Warm Pool Math:** To guarantee < 2s cold starts without keeping 500 idle nodes, maintain a **warm pool of generic Firecracker/container workers** (~5–10% headroom) running a shared vectorized binary that dynamically loads tenant SQL/Wasm/Python plans.

---

## 3. High-Level Architecture

```mermaid
flowchart LR
    Sources["Sources<br/>(Kafka / S3 / CDC)"] --> Planner["Control Plane<br/>(DAG Compiler & Autoscaler)"]
    
    Planner -->|Assign Partitions & Plans| WarmPool["Warm Serverless Worker Pool<br/>(DataFusion / Velox + Arrow Flight)"]
    
    subgraph Execution["Data Plane (Stateless Workers + Ephemeral Shuffle)"]
        WarmPool <-->|Zero-Copy Arrow Flight| Shuffle["Distributed Shuffle / Spill<br/>(NVMe + S3 Express)"]
    end
    
    WarmPool -->|Checkpoint State| StateStore["Distributed State Backend<br/>(RocksDB -> S3 Snapshots)"]
    WarmPool -->|2PC Atomic Commit| Sink["Lakehouse Sink<br/>(Iceberg / Parquet on S3)"]
    WarmPool -->|Bad Records| DLQ["Dead-Letter Queue (S3 / Kafka)"]
```

### Full End-to-End Serverless Execution & 2PC Commit Flowchart

```mermaid
flowchart TD
    Trigger(["Kafka Event / S3 Arrival / Cron"]) --> Compile["Compile SQL/Python to Substrait Plan"]
    Compile --> Acquire["Acquire Idle Firecracker MicroVM (< 200ms)"]
    Acquire --> Inject["Inject Plan + Virtual Key-Group Assignments + IAM Token"]
    Inject --> LazyLoad["Lazy-Load Assigned RocksDB SSTables from S3"]

    LazyLoad --> ReadSrc["Read Batch via Vectorized Arrow Engine"]
    ReadSrc --> Validate{"Schema / Type Valid?"}
    Validate -->|Bad Rows| RouteDLQ["Write Bad Rows + Offset to Tenant DLQ"]
    Validate -->|Valid Rows| Transform["Execute Filter / Join / Window (Spill to NVMe if OOM)"]

    Transform --> SkewCheck{"Hot Key Skew Detected?"}
    SkewCheck -->|Yes| SaltAgg["Salted 2-Stage Aggregation"]
    SkewCheck -->|No| NormalAgg["Standard Vectorized Aggregation"]

    SaltAgg --> WriteParquet["Write Uncommitted UUID Parquet Files to S3 (Prepare)"]
    NormalAgg --> WriteParquet
    WriteParquet --> Barrier{"All Workers Pass\nCheckpoint Barrier?"}
    Barrier -->|Crash / Timeout| Rollback["GC Uncommitted Files & Replay Last Committed Offset"]
    Barrier -->|Success| AtomicCAS["Coordinator Atomic CAS on Iceberg Catalog (Commit)"]
    AtomicCAS --> IdleCheck{"Idle > 60s?"}
    IdleCheck -->|Yes| Scrub["Scrub & Return MicroVM to Warm Pool (Scale to 0)"]
    IdleCheck -->|No| ReadSrc
```

---

## 4. Core Data Models & APIs

### Pipeline Spec (Declarative)
Users write declarative SQL or Python transforms rather than imperative cluster code:
```yaml
pipeline: clickstream_enrichment
mode: streaming
source:
  type: kafka
  topic: raw_clicks
transform:
  sql: |
    SELECT user_id, url, country, TUMBLE_END(ts, INTERVAL '1' MINUTE) as window_end, COUNT(*) as hits
    FROM raw_clicks
    GROUP BY 1, 2, 3, TUMBLE(ts, INTERVAL '1' MINUTE)
sink:
  type: iceberg
  table: analytics.click_counts
  commit_interval_sec: 30
  dlq_path: s3://tenant-dlq/clickstream/
```

---

## 5. Deep Dives (The Hard Parts)

### A. Eliminating Cold Starts Without Paying Idle Taxes
Traditional Spark/JVM serverless takes 30–90 seconds to spin up a driver + executors. That's unusable for event-driven pipelines.
- **Shared Warm Worker Pool + MicroVM Isolation:** Pre-boot generic **Firecracker microVMs** (or lightweight Kata containers) containing a pre-warmed native **Arrow/DataFusion** execution engine (no JVM startup).
- **Dynamic Plan Injection:** When a pipeline triggers, the Control Plane sends the serialized logical/physical query plan (Substrait protobuf) + short-lived IAM credentials to an idle warm worker in **< 200ms**. When the pipeline finishes or goes idle for 60s, the microVM's memory is scrubbed/recycled (or destroyed if untrusted Python UDFs ran).

### B. Exactly-Once Semantics to S3 / Iceberg
In distributed pipelines, workers crash mid-batch. Writing directly to S3 produces partial/duplicate Parquet files.
- **Two-Phase Commit (2PC) via Lakehouse Metadata:**
  1. **Prepare Phase:** Workers write new Parquet data files to S3 with unique UUIDs (`part-uuid-123.parquet`). At this point, they are **invisible** to readers because Iceberg's metadata pointer hasn't updated.
  2. **Checkpoint & Commit Phase:** Workers persist their Kafka offsets / source watermarks alongside the list of written file paths to the Coordinator. Once all workers in the checkpoint barrier succeed, the Coordinator performs a single **atomic Compare-And-Swap (CAS)** on the Iceberg catalog to publish the new snapshot + offsets together.
  3. **Recovery:** If a crash occurs before CAS, uncommitted Parquet files are garbage-collected asynchronously, and workers replay from the last committed offset.

### C. Stateful Joins & Windowing in a "Serverless" World
Stateless `SELECT ... WHERE` is easy to autoscale; a 24-hour `JOIN` or `GROUP BY` has gigabytes of in-flight state.
- **Disaggregated State Backend (Local NVMe + S3):** Workers keep hot window/join state in local **RocksDB** on fast NVMe for microsecond lookups, and asynchronously stream incremental **SSTable checkpoints** to S3 every 10–30 seconds.
- **Elastic Rescaling (Key-Group Partitioning):** Don't bind state to physical workers. Partition state into a fixed large number of logical **key-groups** (e.g., 1,024 virtual shards). Scaling from 4 workers to 16 workers simply reassigns key-group ranges (e.g., 64 groups per worker), and new workers lazy-load only their assigned SSTables from S3.

### D. Backpressure & Skew-Aware Autoscaling
- **Credit-Based Flow Control:** If the Iceberg sink slows down, downstream operators stop granting Arrow Flight buffer credits to upstream readers, naturally pausing Kafka consumption without OOMing workers.
- **Data Skew Detection:** If 1 of 20 partitions has 80% of the keys (e.g., `user_id = NULL` or a celebrity tenant), scaling out blindly doesn't help. The autoscaler detects skewed key-group CPU/memory metrics and triggers **salted two-stage aggregation** (split hot key with random salt `0..N`, pre-aggregate, then merge).

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **Poison Pill Record (Schema Mismatch)** | Per-record `try/catch` in vectorized batches routes only the bad rows to the tenant's DLQ with error reason + offset, keeping the pipeline green. |
| **Worker OOM on Large Shuffle** | Automatic **out-of-core spill to local NVMe** (and S3 Express if NVMe fills) in Arrow/DataFusion instead of crashing the worker. |
| **Small Files Problem in Iceberg** | Background **serverless compaction service** periodically merges small 30-second streaming Parquet files into optimal 256 MB–512 MB files. |

**Trade-off: Native Vectorized Engine (Rust/C++ Arrow) vs. JVM Spark**
I'd bet on a **native Arrow/DataFusion/Velox engine** over JVM Spark for a greenfield serverless platform: 5–10x lower memory overhead, sub-second cold starts, and zero GC pauses—while still supporting Python UDFs via Arrow IPC / PyO3 when users need custom ML libraries.