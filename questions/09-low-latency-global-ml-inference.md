# 09. Design a Low-Latency Global ML Inference System

## 1. Problem Framing & Clarifying Assumptions

Think real-time fraud scoring at checkout (Stripe/Visa), ad-click prediction (CTR/CVR), or TikTok/Instagram feed ranking—where a user in Tokyo, São Paulo, or Frankfurt triggers a request and the ML model must fetch dozens of real-time user/merchant features, run inference, and return a score in **< 50ms p99 worldwide**.

At 50ms global p99, **speed-of-light network RTT alone kills you** if a user in Singapore has to cross the Pacific to `us-east-1` (~180ms RTT). Both **compute** AND **hot feature state** must live close to the user.

Let's scope the requirements:
- **Functional Requirements:**
  - Real-time feature hydration + multi-model inference (e.g., two-stage retrieval/embedding + heavy ranking/fraud GBDT or deep tabular/transformer model).
  - Global model rollout with canarying, shadow traffic, and instant rollback.
  - Feature consistency between offline training and online serving (no training-serving skew).
- **Non-Functional Requirements:**
  - **Latency:** p50 < 15ms, **p99 < 50ms** end-to-end globally (including feature lookup + model execution).
  - **Scale:** 500,000 QPS global peak across 6+ regions (US-East, US-West, EU-Central, APAC-Tokyo, APAC-Singapore, SA-East).
  - **Availability:** 99.99% (inference downtime directly blocks checkouts/feeds).

---

## 2. Scale & Back-of-the-Envelope Math

- **Global QPS:** 500k QPS peak (e.g., 100k–150k QPS in largest region).
- **Latency Budget (50ms p99):**
  - Edge TLS termination + Geo-routing to regional POP: ~8–12ms
  - Feature Store hydration (batch `MGET` of 50–100 features): ~5–8ms
  - Model Inference (ONNX / TensorRT / Triton): ~8–15ms
  - Network/serialization + safety headroom: ~10–15ms
- **Feature Store Size:** 500M active entities × 2 KB hot feature vector = **1 TB** per regional Redis/Dragonfly/Aerospike cluster (easily fits in RAM/NVMe).
- **Cross-Region Feature Replication:** 200k feature writes/sec × 500 B delta = ~100 MB/sec global replication stream.

---

## 3. High-Level Architecture

```mermaid
flowchart TB
    User["Global Clients"] -->|Anycast / Geo-DNS| EdgeLB["Regional Edge LB<br/>(Envoy / Cloudflare)"]
    
    subgraph Region["Regional Inference Cell (x6 Regions)"]
        EdgeLB --> Orch["Inference Gateway / Orchestrator<br/>(Go / Rust)"]
        Orch <-->|Parallel Batch MGET < 8ms| FeatStore[(Regional Online Feature Store<br/>Redis Cluster / Aerospike)]
        Orch -->|gRPC + Dynamic Batching| Triton["Model Serving Pool<br/>(Triton / ONNX Runtime / TensorRT)"]
        Orch -.->|Async Shadow Traffic| Shadow["Canary / Shadow Model"]
    end
    
    subgraph Control["Global Control & Feature Sync Plane"]
        Kafka["Global Feature Event Bus<br/>(Kafka MirrorMaker2 / Confluent)"] -->|Async Replicate| FeatStore
        Registry["Model Registry (S3 + OCI)"] -->|Signed Model Rollout| Triton
        LogStream["Prediction & Feature Logger"] --> Lakehouse["Offline Training Store<br/>(Zero Skew Replay)"]
    end
```

### Full End-to-End Global < 50ms Inference & Hedged Fallback Flowchart

```mermaid
flowchart TD
    Req(["Global Client Request"]) --> GeoDNS["Anycast / Geo-DNS Routes to Nearest Regional POP"]
    GeoDNS --> Gateway["Regional Inference Gateway"]
    Gateway --> L1Check{"In-Process L1 RAM Cache\n(Static Features)?"}

    L1Check -->|Partial Hit| MGET["Parallel Batch MGET to Regional Redis/Aerospike"]
    MGET --> Hedge{"Response > 10ms?"}
    Hedge -->|Yes| FireHedge["Fire Hedged Read to Regional Replica (Take First)"]
    Hedge -->|No| MergeFeat["Assemble Hydrated Feature Vector"]
    FireHedge --> TimeoutCheck{"Missing Keys?"}
    TimeoutCheck -->|Yes| Impute["Impute Regional Defaults + Tag degraded_features=true"]
    TimeoutCheck -->|No| MergeFeat
    Impute --> MergeFeat

    MergeFeat --> TritonCall["Send via UDS/gRPC to Triton (2ms Dynamic Micro-Batch)"]
    TritonCall -.->|Async 1% Mirror| Shadow["Shadow Model v15 (Drift Check)"]
    TritonCall --> HealthCheck{"Latency < 45ms &\nNo Error?"}

    HealthCheck -->|Yes| LogVec["Async Log Exact Feature Vector + Score to Kafka"]
    HealthCheck -->|Degraded| Fallback["Fallback to Warm v14 or In-Process Heuristic"]
    LogVec --> Resp(["Return Score (< 50ms p99)"])
    Fallback --> Resp
```

---

## 4. Core Data Models & APIs

### Request & Feature Hydration Contract
Callers send only the **immutable request context** (`user_id`, `merchant_id`, `amount`, `device_ip`); the Inference Gateway hydrates the 80+ historical features locally in-region so clients don't pay mobile upload bandwidth.

```json
{
  "model_name": "fraud_scorer_v14",
  "routing_key": "usr_88219",
  "context_features": {
    "tx_amount_usd": 149.99,
    "currency": "JPY",
    "ip_country": "JP"
  }
}
```

---

## 5. Deep Dives (The Hard Parts)

### A. Geo-Distributed Feature Freshness vs. Global Latency
If a user just made 3 fraudulent transactions in London and 10 seconds later tries a 4th in Frankfurt (or via VPN), how does the Frankfurt feature store know?
- **Regional Write + Async Global Replication:** All feature updates (e.g., `tx_count_last_10m`) are computed by regional Flink stream processors, written to the local regional Feature Store in < 2ms, and replicated asynchronously across regions via Kafka/DynamoDB Global Tables (~100–300ms cross-region lag).
- **Sticky Session / Region Pinning (When Strong Consistency Matters):** For ultra-sensitive fraud/auth, hash `user_id` to a primary home region or carry a compact signed **edge token / recent-event bloom filter** in the client session so cross-region hops don't miss the last 500ms of events.

### B. Hitting < 50ms p99: Cutting Tail Latency
Averages lie; **p99 is where distributed systems fail**.
1. **Hedged Requests for Feature Lookups:** If a Redis/Aerospike shard takes > 10ms (due to a GC pause or noisy neighbor), fire a **hedged read** to a read-replica in the same region. Cancel whichever finishes second. This slashes feature-fetch p99 by 40–60%.
2. **In-Process L1 Embedding/Static Feature Cache:** Static or slowly changing entity embeddings (merchant category, item embeddings) are cached directly in the Inference Gateway's local RAM (LRU with 60s TTL), eliminating 50% of network round-trips to the Feature Store.
3. **Co-Located Model & Gateway / Shared Memory:** For ultra-tight SLAs, run the Inference Gateway and ONNX/TensorRT sidecar on the same Kubernetes pod/node communicating over **Unix Domain Sockets or shared memory**, saving serialization and TCP overhead.
4. **Dynamic Micro-Batching (Tight 2ms Window):** On GPU-backed models, Triton waits at most **1–2ms** to batch 4–16 concurrent requests together, boosting throughput 4x without blowing the 50ms budget.

### C. Eliminating Training-Serving Skew
The #1 silent killer of ML systems: offline Python computes `avg_spend_7d` slightly differently than online Java/Go.
- **Log-and-Wait (Feature Logging at Inference Time):** Instead of recomputing features offline from raw logs, the Inference Gateway **logs the exact hydrated feature vector** used at prediction time directly to Kafka → Iceberg. Offline training joins those exact logged feature vectors with delayed ground-truth labels (e.g., chargeback after 30 days). Zero skew by construction.

### D. Safe Global Model Rollouts (Shadow + Canary + Instant Rollback)
Never push a new model binary to all 6 regions at once:
1. **Shadow Mode (0% user impact):** Mirror 1% of live traffic asynchronously to `v15` in one region; compare latency, null-feature rates, and score distribution drift (PSI/KL-divergence) against `v14`.
2. **Regional Canary (1% → 10% → 50% → 100%):** Roll out one region at a time (starting with a smaller region like SA-East or APAC-SG).
3. **Fallback Cascade:** If `v15` p99 > 45ms or error rate > 0.1%, the Gateway automatically fails back to `v14` (kept warm in memory) or, if the entire ML tier is degraded, falls back to a **lightweight in-process heuristic/logistic model** compiled directly into the Gateway binary.

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **Feature Store Partial Outage / Missing Keys** | Never fail the whole prediction if 2 of 80 features time out at 12ms. Impute missing features with pre-computed regional defaults and tag `degraded_features=true` in logs. |
| **Entire Region Overload / Outage** | Geo-DNS/Anycast health checks drain traffic to the next closest region (e.g., Tokyo → Singapore, ~70ms RTT—slightly degraded latency, 100% availability). |
| **Cold Model Load Spike** | Pre-warm model weights on local NVMe + run dummy warmup batches during pod startup **before** marking the K8s readiness probe healthy. |

**Trade-off: Centralized Global Feature Store vs. Regional Replicas**
Centralizing features in one region guarantees strong consistency but adds 80–200ms WAN RTT to every global request, making < 50ms p99 physically impossible. **Regional Feature Store replicas with async cross-region CDC** is the only viable architecture for global < 50ms p99.