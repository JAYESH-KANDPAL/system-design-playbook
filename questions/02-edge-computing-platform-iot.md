# 02. Design an Edge Computing Platform for IoT

## 1. Problem Framing & Clarifying Assumptions

Designing an Edge Computing Platform for IoT (similar to AWS IoT Greengrass or Azure IoT Edge) is fundamentally a **distributed systems problem over hostile, unreliable networks**. Unlike cloud microservices, edge nodes sit in factories, wind turbines, or delivery trucks: they lose internet for hours, run on constrained ARM hardware (2–8 GB RAM), and cannot be SSH'd into when a bad deploy bricks them.

Let's lock down the scope:
- **Functional Requirements:**
  - **Local-First Compute:** Run containerized or Wasm workloads (anomaly detection, video filtering, local rules) at the edge even when completely disconnected from the cloud.
  - **Bidirectional Telemetry & Commands:** Ingest sensor telemetry at the edge, aggregate/filter locally, and sync to the cloud; receive cloud-to-device commands and desired state updates.
  - **Fleet Management & Safe OTA Updates:** Deploy OS/runtime/app updates to 100,000+ edge gateways with automatic rollback if health checks fail.
  - **Device Shadow (Digital Twin):** Maintain eventual consistency between cloud "desired state" and edge "reported state."
- **Non-Functional Requirements:**
  - **Scale:** 100,000 edge gateways, each managing ~50 local sensors (5M total sensors).
  - **Offline Resilience:** Survive 24+ hours of WAN disconnection without losing critical telemetry or failing local control loops.
  - **Security:** Mutual TLS (mTLS) with hardware-backed keys (TPM/HSM), signed artifacts, zero-trust workload isolation.

---

## 2. Scale & Back-of-the-Envelope Math

- **Sensors & Raw Data:** 5M sensors emitting 100 bytes every 1 second = 500 MB/s raw globally (~43 TB/day).
- **Edge Filtering/Aggregation Ratio:** Edge nodes filter noise and downsample/compress by 10x–20x before WAN upload → **25–50 MB/s** sustained cloud ingestion (~2.5–4.3 TB/day).
- **Per-Gateway Local Storage:** At 50 sensors × 100 B/s = 5 KB/s raw. Over a 24-hour outage: `5 KB/s × 86,400s ≈ 432 MB`. A 32 GB industrial eMMC/NVMe easily buffers weeks of data.
- **Control Plane Connections:** 100,000 persistent mTLS MQTT/QUIC connections. A single tuned broker node handles ~50k–100k concurrent TLS connections, so a 4–6 node clustered broker easily handles the fleet with HA.

---

## 3. High-Level Architecture

```mermaid
flowchart LR
    subgraph Edge["Edge Gateway (Factory / Vehicle)"]
        Sensors["Local Sensors<br/>(BLE / Modbus / OPC-UA)"] --> LocalBroker["Local MQTT Broker"]
        LocalBroker --> Wasm["Edge Runtime<br/>(Wasm / Micro-Containers)"]
        Wasm -->|Critical Control Loop| Actuators["Local Actuators"]
        Wasm -->|Buffer & Compress| RingBuf["Local Disk Ring Buffer<br/>(SQLite / RocksDB)"]
        RingBuf <-->|mTLS + MQTT/QUIC| Agent["Edge Sync & OTA Agent"]
    end

    subgraph Cloud["Cloud Control & Data Plane"]
        Agent <--> CloudGW["IoT Edge Gateway<br/>(EMQX / VerneMQ Cluster)"]
        CloudGW -->|Telemetry Stream| Kafka["Kafka"] --> TSDB["Time-Series DB / Lakehouse"]
        CloudGW <--> Shadow["Device Shadow Service<br/>(Desired vs Reported)"]
        OTA["OTA Rollout Controller<br/>(Canary Rings)"] -->|Signed Manifests| CloudGW
        ArtifactCDN["Signed Artifact CDN"] -.->|Pull Bundles| Agent
    end
```

### Full End-to-End Edge Sync & Unbrickable OTA Flowchart

```mermaid
flowchart TD
    Sensor["Local Sensor Emits Event"] --> LocalBus["Local MQTT Broker"]
    LocalBus --> WasmRule["Wasm / Container Edge Runtime"]
    WasmRule -->|Critical Threshold| Actuator["Trigger Local Actuator (< 5ms)"]
    WasmRule -->|Classify Priority| QueueTier{"Event Priority?"}

    QueueTier -->|P0 Alert| P0Disk["Write P0 RocksDB Queue (Protected)"]
    QueueTier -->|P1 Telemetry| DiskCheck{"Disk > 80%?"}
    DiskCheck -->|Yes| Evict["FIFO Evict Oldest P1"] --> P1Disk["Write P1 Ring Buffer"]
    DiskCheck -->|No| P1Disk

    P0Disk --> WanCheck{"WAN Connected?"}
    P1Disk --> WanCheck
    WanCheck -->|Offline| BufferWait["Stay Buffered Locally (24h+ Safe)"]
    WanCheck -->|Online| Drain["Jittered Token-Bucket Drain (P0 First)"]
    Drain --> CloudIngest["Cloud Broker -> Idempotent Dedup -> Kafka/TSDB"]

    OTACtrl["OTA Controller Canary Ring"] -->|Signed Delta Bundle| Download["Edge Downloads & Verifies Signature"]
    Download --> FlashB["Write to Inactive Partition B"]
    FlashB --> Reboot["Reboot into Partition B (Pending)"]
    Reboot --> Watchdog{"Health + Cloud mTLS\nWithin 5 Min?"}
    Watchdog -->|Pass| CommitB["Mark Partition B Permanent"]
    Watchdog -->|Fail / Timeout| RollbackA["Bootloader Auto-Rollback to Partition A"]
```

---

## 4. Core Data Models & APIs

### Device Shadow (Digital Twin)
Every gateway has a versioned JSON document split into `desired` (written by cloud) and `reported` (written by edge):

```json
{
  "device_id": "gw-factory-berlin-042",
  "version": 184,
  "desired": {
    "sampling_hz": 10,
    "firmware_version": "2.4.1",
    "model_hash": "sha256:9b1f..."
  },
  "reported": {
    "sampling_hz": 10,
    "firmware_version": "2.4.0",
    "model_hash": "sha256:9b1f...",
    "disk_free_mb": 14200
  },
  "delta": { "firmware_version": "2.4.1" }
}
```
Using monotonically increasing `version` numbers prevents stale out-of-order updates from overwriting newer state after a reconnect.

---

## 5. Deep Dives (The Hard Parts)

### A. Offline Buffering, Prioritization & Thundering Herd on Reconnect
When a factory loses internet for 12 hours and reconnects, 1,000 gateways dumping 12 hours of buffered data simultaneously will DDoS your cloud ingestion tier.
- **Priority-Tiered Ring Buffers:** On the edge, store telemetry in **two separate local queues** (backed by RocksDB or WAL-mode SQLite):
  1. **P0 (Alerts/Anomalies/Audit):** Never dropped; synced first on reconnect.
  2. **P1 (Raw/Aggregated Telemetry):** Ring buffer with FIFO eviction if disk hits 80% capacity.
- **Token-Bucket Backpressure & Jittered Drain:** When connectivity returns, the edge agent does *not* blast at full NIC speed. It drains P0 first, then drains P1 at a capped rate (e.g., 2x normal steady-state) with randomized jitter across gateways so the cloud broker scales smoothly.
- **Idempotent Cloud Ingestion:** Every batch carries `(device_id, batch_seq_id)`. The cloud ingestion layer deduplicates retries using a short-lived Redis/RocksDB window so intermittent drops don't double-count metrics.

### B. Safe, Unbrickable OTA Updates at Fleet Scale
Pushing a bad config or binary to 100,000 remote devices without physical access is fatal if you don't design for self-healing.
- **A/B Partitioning & Watchdog Rollback:** For OS/agent updates, use dual A/B root partitions. The new image boots into `pending` state. A hardware/systemd **watchdog** requires the edge agent to successfully: (1) start all critical local workloads, and (2) establish an mTLS heartbeat with the cloud within 5 minutes. If it fails, the bootloader automatically flips back to the known-good partition.
- **Phased Canary Rings:** Rollouts never go to 100% at once.
  - Ring 0: Internal lab devices (10 nodes) → soak 2h
  - Ring 1: 1% of fleet across diverse hardware/regions → soak 6h
  - Ring 2: 10% → Ring 3: 50% → Ring 4: 100%
  - **Automated Halt Trigger:** If heartbeat loss rate or error rate in Ring $N$ exceeds baseline by > 0.5%, the OTA controller auto-pauses the rollout.
- **Delta Binary Diffs (bsdiff/ostree):** Over cellular/satellite links, sending a 500 MB container image costs real money. Content-addressed layer caching + binary deltas shrink typical updates by 85–95%.

### C. Workload Isolation: Wasm vs. Containers at the Edge
On a 2 GB RAM gateway, running 15 Docker containers eats half the RAM in overhead.
- **Two-Tier Runtime:**
  - Use **WebAssembly (Wasm / Wasmtime)** for lightweight data-processing plugins, protocol translators, and rule engines (< 5 MB memory footprint, sub-millisecond cold start, capability-based sandboxing).
  - Use **rootless OCI containers (containerd)** only for heavy workloads that need native C++/CUDA/GPU drivers (e.g., local CV inference).

### D. Zero-Touch Provisioning & Identity
You cannot hardcode shared secrets into 100,000 devices.
- Each gateway ships with an immutable **TPM 2.0 / Secure Element** containing a manufacturer-signed birth certificate.
- On first boot, it connects to a Provisioning Service, proves possession via TPM challenge-response, and receives a short-lived operational X.509 certificate (rotated automatically every 30 days via EST/ACME-like flow). Compromised devices are revoked via CRL/OCSP stapling at the cloud broker.

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **Disk Full During Extended Outage** | Hard 80% disk watermark triggers P1 FIFO eviction; P0 alerts and OTA staging space are reserved on a separate quota. |
| **Clock Drift on Air-Gapped Edge** | Use monotonic clocks for local intervals/TTLs and hybrid logical clocks (HLC) or cloud-assigned `ingest_ts` alongside `device_ts` so skewed clocks don't corrupt time-series queries. |
| **Rogue/Noisy Sensor Flooding Bus** | Per-sensor rate limits at the local edge broker so one broken sensor doesn't starve critical actuators. |

**Trade-off: MQTT over TCP vs. QUIC**
I'd default to **MQTT 5.0 over mTLS/TCP** for broad firewall compatibility in industrial networks, with **QUIC** as an opt-in transport for mobile/cellular gateways (trucks, drones) where connection migration across cell towers eliminates TCP+TLS handshake storms.