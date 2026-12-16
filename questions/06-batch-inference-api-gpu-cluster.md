# 06. Design a Batch Inference API for a GPU Cluster

## 1. Problem Framing & Clarifying Assumptions

Think OpenAI Batch API, Anthropic Message Batches, or an internal ML platform running nightly embeddings/scoring over millions of rows. Unlike real-time inference where you optimize for **Time-to-First-Token (TTFT) and p99 latency**, batch inference is a **throughput-per-dollar ($/million tokens)** optimization problem: callers upload a JSONL/Parquet file of 10k–10M prompts and expect results within a relaxed SLA (e.g., 1 hour, 12 hours, or 24 hours).

Let's scope the requirements:
- **Functional Requirements:**
  - Async job submission via object-store manifest (JSONL/Parquet) with SLA tiers (`FAST_1H`, `STANDARD_24H`).
  - Support heterogeneous models (8B, 70B LLMs, embedding models, vision models) across a shared GPU cluster (A100/H100).
  - Job progress tracking, partial failure reporting (per-record `custom_id` errors), cancellation, and webhook notification on completion.
  - Automatic checkpointing & resume across GPU preemptions (Spot instances).
- **Non-Functional Requirements:**
  - **Scale:** 500M–1B prompts/day across 500–2,000 GPUs (mix of reserved + spot/preemptible).
  - **Utilization:** > 85% GPU compute/HBM utilization (vs. ~25–40% in latency-bound online serving).
  - **Fairness:** Prevent one giant 50M-row job from starving 100 small tenant jobs.

---

## 2. Scale & Back-of-the-Envelope Math

- **Daily Volume:** 500M requests/day. Avg 800 input tokens + 200 output tokens = **500B tokens/day**.
- **GPU Throughput:** A 70B FP8 model on an 8×H100 node running offline high-batch-size vLLM/SGLang achieves ~15,000–20,000 total tokens/sec/node (much higher than online serving because we can saturate batch size without caring about 50ms inter-token latency).
  - `500B tokens / 86,400s ≈ 5.8M tokens/sec` average → **~300–400 8×H100 nodes** sustained (or ~2,400–3,200 GPUs).
- **Input/Output Storage:** 500M rows × 2 KB = **1 TB/day** input + 1 TB/day output → trivial for S3/GCS, **not** something you pass through an API server or Postgres!

---

## 3. High-Level Architecture

```mermaid
flowchart TB
    Client["Client / Caller"] -->|1. Upload JSONL to Presigned S3| S3In["S3 Input Bucket"]
    Client -->|2. POST /v1/batches (s3_uri, sla)| API["Batch Control Plane API"]
    API -->|Validate & Register Job| MetaDB[(Postgres: Job & Shard State)]
    
    API -->|Split into 10k-row Shards| Splitter["Shard Splitter Worker"]
    Splitter -->|Enqueue Shard Tasks| Scheduler["Fair-Share Queue & GPU Scheduler<br/>(Kueue / Ray + Priority Tiers)"]
    
    Scheduler -->|Bin-Pack & Preemptible Scheduling| GPUCluster["GPU Worker Pool<br/>(vLLM / SGLang Offline Engines)"]
    
    GPUCluster -->|Pull Model Weights| ModelCache["Local NVMe / Lustre Model Cache"]
    GPUCluster -->|Checkpoint Every 1k Rows| S3Out["S3 Output / Checkpoint Bucket"]
    GPUCluster -->|Heartbeat & Progress| MetaDB
    
    MetaDB -->|All Shards Complete| Finalizer["Manifest Merger & Webhook Notifier"]
    Finalizer -->|Notify| Client
```

### Full End-to-End Batch Scheduling & Spot Recovery Flowchart

```mermaid
flowchart TD
    Upload["Client Uploads JSONL to S3"] --> Submit["POST /v1/batches (model_id, sla_tier)"]
    Submit --> Split["Splitter Chunks Input into 10k-Row Byte-Range Shards"]
    Split --> Queue["Enqueue into Fair-Share + EDF Priority Queue"]

    Queue --> Sched{"GPU Scheduler:\nModel Affinity + Slack?"}
    Sched -->|SLA Threat & No Spot| ScaleOnDemand["Provision On-Demand GPU Node"]
    Sched -->|Match Found| Lease["Lease Shard (30s Heartbeat TTL) to GPU Worker"]

    Lease --> Sort["Sort Rows by Prompt Length & Group Shared Prefixes"]
    Sort --> Infer["Run vLLM/SGLang Offline Batch + Radix Prefix Cache"]
    Infer --> SpotSig{"Spot SIGTERM or\n500 Rows Done?"}

    SpotSig -->|Checkpoint| FlushS3["Flush Partial JSONL to S3 + Update checkpoint_row"]
    SpotSig -->|Spot Preemption| Drain["Drain In-Flight (< 5s) -> Flush S3 -> Release Lease"]
    Drain --> Queue

    FlushS3 --> RowErr{"Poison Pill Row?"}
    RowErr -->|Yes| Isolate["Log custom_id Error & Continue"]
    RowErr -->|No| ShardDone{"Shard Complete?"}
    Isolate --> ShardDone
    ShardDone -->|No| Infer
    ShardDone -->|Yes| MarkDone["Mark Shard DONE in Postgres"]
    MarkDone --> AllDone{"All Shards DONE?"}
    AllDone -->|Yes| Merge["Publish S3 Output Manifest & Fire Webhook"]
```

---

## 4. Core Data Models & APIs

### Sharded Job State (Postgres)
Never track 10M individual rows in Postgres—shard each job into **work units of 5,000–10,000 rows** (~10–20 MB each):

```sql
CREATE TABLE batch_jobs (
    job_id          UUID PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    model_id        TEXT NOT NULL,
    sla_tier        TEXT NOT NULL,       -- 'FAST_1H' | 'STANDARD_24H'
    deadline_at     TIMESTAMPTZ NOT NULL,
    status          TEXT NOT NULL,       -- QUEUED | RUNNING | COMPLETED | FAILED | CANCELLED
    total_shards    INT NOT NULL,
    completed_shards INT NOT NULL DEFAULT 0,
    input_uri       TEXT NOT NULL,
    output_uri      TEXT
);

CREATE TABLE batch_shards (
    shard_id        UUID PRIMARY KEY,
    job_id          UUID REFERENCES batch_jobs(job_id),
    byte_range      INT8RANGE NOT NULL,  -- e.g. [0, 10485760) in input JSONL
    status          TEXT NOT NULL,       -- PENDING | LEASED | DONE | FAILED
    lease_owner     TEXT,
    lease_expires   TIMESTAMPTZ,
    checkpoint_row  INT NOT NULL DEFAULT 0,
    output_part_uri TEXT
);
```

---

## 5. Deep Dives (The Hard Parts)

### A. Maximizing GPU Utilization (Why Batch Needs Different Scheduling)
1. **Length-Sorted Micro-Batching:** In a random 10,000-row shard, one prompt has 100 tokens and another has 8,000 tokens. If you batch them naively, short prompts finish fast while the batch slot waits or fragments. The worker **pre-sorts/buckets rows by `(prompt_length, max_tokens)`** before feeding vLLM, keeping continuous batching at near-100% saturation with minimal KV-cache padding/eviction.
2. **Prefix-Aware Grouping:** Many batch jobs share a massive 2,000-token system prompt or few-shot examples across all 100,000 rows (e.g., "Classify this support ticket using these 50 rules..."). By grouping shards of the same job onto the same GPU workers and enabling **Automatic Prefix Caching (RadixAttention)**, the shared 2,000-token prefix is computed **once** and reused across thousands of rows—cutting compute by 40–70%!
3. **Co-locating Batch with Online Spare Capacity (Slack Harvesting):** Online traffic has a 2x–3x diurnal trough at night. We run batch workers at **low priority** on idle online GPU nodes; if online traffic spikes, Kubernetes/Kueue gracefully preempts the batch pod (which checkpoints its current shard in < 5 seconds) and gives the GPU back to online serving.

### B. Surviving Spot Preemptions Without Losing Work
Running batch on **Spot/Preemptible GPUs** cuts compute bills by 60–75%, but nodes get reclaimed with a 30–120s notice (or suddenly).
- **Streaming Row-Level Checkpointing:** As a worker completes rows in a shard, it writes completed JSONL lines to a local buffer and flushes a checkpoint part to S3 every **500 rows or 30 seconds**, updating `checkpoint_row` in Postgres.
- **Preemption Signal Handler:** On `SIGTERM` / cloud spot-termination notice, the worker stops pulling new prompts, drains in-flight GPU requests (takes ~2–5s), flushes the partial output to S3, and releases its shard lease immediately so another worker picks up at `checkpoint_row + 1`.

### C. Fair Scheduling & SLA-Aware Bin-Packing
- **Deficit Round Robin (DRR) + EDF (Earliest Deadline First):**
  - Within each model queue, jobs are prioritized by **slack time** (`deadline_at - estimated_remaining_runtime`). A `FAST_1H` job with 20 minutes left jumps ahead of a `STANDARD_24H` job with 18 hours left.
  - Across tenants, **Weighted Fair Queuing** ensures a single tenant submitting 100M rows gets at most their fair share (or burst capacity only when idle) so small 1,000-row jobs finish in minutes.
- **Model Affinity & Weight Caching:** Loading a 70B model (140 GB) from S3 takes 30–90 seconds. The scheduler uses **model-affinity bin-packing** (prefer nodes that already have `llama-3-70b` loaded in HBM or local NVMe cache) and only swaps models when queue depth justifies the cold-load penalty.

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **Poison Pill Row (OOM / Infinite Generation)** | Enforce strict `max_tokens` cap + per-request timeout; if a single row crashes the engine, isolate via binary-search/single-row retry and mark only that `custom_id` as `FAILED` in the output file. |
| **Worker Silent Hang (NCCL / CUDA Deadlock)** | Lease-based heartbeats (30s TTL). If a worker stops updating `lease_expires`, the shard is automatically reclaimed and re-queued; a node health daemon runs `nvidia-smi` / DCGM checks and cordons bad GPUs. |
| **SLA Breach Risk** | Predictive autoscaler monitors `total_queued_tokens / current_cluster_tokens_per_sec` vs. earliest `deadline_at` and spins up on-demand GPUs if spot capacity dries up. |

**Trade-off: Separate Output Files vs. Merging into One Giant File**
For a 10M-row job (20 GB output), merging all shard files into a single 20 GB JSONL file on a single node is slow and memory-heavy. Better: use **S3 Multipart Upload / Compose** (each shard uploads as a part or is concatenated server-side) OR return a **manifest of part URIs** (`output_parts/*.jsonl`) for large jobs, which Spark/DuckDB/Snowflake consumers actually prefer anyway.