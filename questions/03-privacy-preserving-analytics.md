# 03. Design a Privacy-Preserving Analytics System

## 1. Problem Framing & Clarifying Assumptions

Think of Apple's telemetry, Chrome's Privacy Sandbox / RAPPOR, or Meta's Private Lift: you want product and ad-attribution analytics across millions of users (DAU, conversion funnels, crash rates, histograms), **without ever being able to reconstruct an individual user's behavior**, even if a database is subpoenaed or compromised.

Simply stripping `user_id` ("anonymization") fails in 2026—linkage attacks and differencing queries (`COUNT(users in ZIP 94043 with rare condition)` before and after a user joins) trivially re-identify people.

Let's scope the requirements:
- **Functional Requirements:**
  - Support aggregate analytics: counts, sums, averages, quantiles, and heavy-hitters (top-K URLs/crashes) over arbitrary time windows and cohorts.
  - Enforce mathematical **Differential Privacy (DP)** guarantees ($\epsilon, \delta$) per query and across cumulative queries.
  - Prevent raw user-level events from ever sitting in a single trusted server in plaintext (using **Prio / Distributed Aggregation Protocol** or **Local DP + Shuffling**).
- **Non-Functional Requirements:**
  - **Scale:** 50M DAU, ~200 events/user/day = 10 billion events/day (~115k events/sec avg, ~350k/sec peak).
  - **Latency:** Near-real-time dashboards (5–15 min freshness) + ad-hoc SQL analyst queries (< 10s).
  - **Compliance:** Strict GDPR/CCPA data-minimization; automatic privacy-budget enforcement so analysts cannot "query away" privacy.

---

## 2. Scale & Back-of-the-Envelope Math

- **Events/sec:** 10B/day ≈ 115k QPS average, 350k QPS peak.
- **Client-side encrypted share / DP report size:** ~500 bytes (using compact Prio/secret-shared vectors or RAPPOR bit-arrays).
  - Bandwidth: `350k/sec × 500 B ≈ 175 MB/s` peak ingress.
- **Aggregation compression:** Because we aggregate into fixed-dimension histograms/sketches per 5-minute tumbling window before storing, 10B daily events collapse into a few million aggregated buckets (~500 MB/day in the analytics warehouse).

---

## 3. High-Level Architecture

```mermaid
flowchart LR
    Client["Client SDK<br/>(Clip + Local DP / Secret Share)"] -->|Share A + Share B| Collector["Ingestion Edge<br/>(Strips IP / Metadata)"]
    
    subgraph MPC["2-Party Aggregation (DAP / Prio)"]
        Collector -->|Share A| Agg1["Aggregator 1 (Leader)<br/>(Org / Cloud A)"]
        Collector -->|Share B| Agg2["Aggregator 2 (Helper)<br/>(Independent Org / Cloud B)"]
        Agg1 <-->|Zero-Knowledge Proof<br/>& Partial Sums| Agg2
    end
    
    Agg1 -->|Noisy Aggregate Sketches| Warehouse["Private Analytics Warehouse<br/>(DP-SQL Engine: Tumult / OpenDP)"]
    Agg2 -->|Partial Sum| Warehouse
    
    Analyst["Analyst / Dashboard"] -->|SQL Query| BudgetMgr["Privacy Budget Accountant<br/>(Epsilon Ledger)"]
    BudgetMgr -->|Approved + Noise Scale| Warehouse
    Warehouse -->|DP-Noised Result| Analyst
```

Notice the two-layer defense:
1. **Collection Layer (Distributed Aggregation / Prio):** Clients split their telemetry vector into two cryptographic secret shares ($S_1, S_2$) so neither Aggregator 1 nor Aggregator 2 ever sees a single user's raw event—only the *sum* of a batch of ≥ $k$ users is ever reconstructed.
2. **Query Layer (Central DP + Privacy Budget Accountant):** Even on aggregated data, an analyst could run 1,000 overlapping queries to isolate one user. The DP-SQL engine adds calibrated Laplace/Gaussian noise and debits a strict **privacy budget ($\epsilon$)** per dataset/epoch.

### Full End-to-End Private Collection & DP Query Flowchart

```mermaid
flowchart TD
    Client["Client Device"] --> Bound["Clip User Contribution (Max C Events/Day)"]
    Bound --> Split["Split Vector into Secret Shares S1, S2 + SNIP Proof"]
    Split -->|Via OHTTP Relay| Strip["Edge Relay Strips IP & Shuffles (10-30s Jitter)"]
    Strip --> AuthTok{"Valid Privacy Pass Token?"}
    AuthTok -->|No| DropSybil["Drop Sybil Report"]
    AuthTok -->|Yes| Route["Send S1 -> Aggregator 1, S2 -> Aggregator 2"]

    Route --> ZKP{"Joint MPC SNIP Proof Valid?"}
    ZKP -->|Invalid / Poisoned| DropPoison["Discard Report Without Decrypting"]
    ZKP -->|Valid| SumBatch["Accumulate into 5-Min Tumbling Batch"]
    SumBatch --> CohortCheck{"Batch Size >= k?"}
    CohortCheck -->|Yes| Reconstruct["Reconstruct Aggregate Histogram + Add DP Noise"]
    Reconstruct --> Warehouse[("Private Analytics Warehouse")]

    Analyst["Analyst Submits SQL Query"] --> Budget{"Atomic Epsilon Check:\nspent + cost <= total?"}
    Budget -->|Exhausted| Reject["Reject Query (Wait for Next Epoch)"]
    Budget -->|Approved| RunDP["Execute DP-SQL + Suppress Buckets < tau"]
    RunDP --> Return["Return Noisy Aggregates + Confidence Intervals"]
```

---

## 4. Core Data Models & APIs

### Privacy Budget Ledger (Postgres)
```sql
CREATE TABLE privacy_budget_ledger (
    dataset_id      TEXT NOT NULL,
    epoch_window    TSTZRANGE NOT NULL,      -- e.g. 2026-12-16
    total_epsilon   DOUBLE PRECISION NOT NULL, -- e.g. 4.0
    spent_epsilon   DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    delta           DOUBLE PRECISION NOT NULL DEFAULT 1e-7,
    PRIMARY KEY (dataset_id, epoch_window)
);
```

### Client Report Envelope (DAP-style)
- `batch_window_id`: 5-minute bucket
- `leader_share`: Encrypted blob readable only by Aggregator 1
- `helper_share`: Encrypted blob readable only by Aggregator 2
- `zk_proof_share`: Lightweight SNIP (Secret-shared Non-Interactive Proof) proving the client's vector is valid (e.g., value is 0 or 1, not `10,000,000` to poison the sum).

---

## 5. Deep Dives (The Hard Parts)

### A. Preventing Data Poisoning Without Seeing the Data
If clients send encrypted secret shares, what stops a malicious client from sending `purchase_amount = 999,999,999` and ruining everyone's average?
- **Zero-Knowledge Range Proofs (Prio SNIPs):** Alongside the secret shares, the client generates a fast arithmetic proof showing `0 <= value <= MAX_BOUND` (e.g., `value in {0, 1}`). Aggregator 1 and 2 verify the proof jointly *without decrypting the value*. Invalid reports are dropped before summing.

### B. Privacy Budget Exhaustion & Composition
Every query leaks a tiny bit of information. Under basic composition, $k$ queries of $\epsilon_i$ cost $\sum \epsilon_i$ (or $\approx \sqrt{k} \cdot \epsilon$ under Rényi DP / zCDP, which gives much tighter bounds).
- **Atomic Budget Reservation:** Before executing any ad-hoc query, the Budget Accountant runs an atomic `UPDATE ... SET spent_epsilon = spent_epsilon + cost WHERE spent_epsilon + cost <= total_epsilon`.
- **Two-Tier Budget Allocation:**
  1. **Scheduled Dashboards (80% of budget):** Pre-computed daily/hourly cubes published once per epoch with a known, fixed $\epsilon$ cost. Analysts can slice and dice those published noisy cubes infinitely for **zero additional privacy cost** (post-processing invariance of DP!).
  2. **Ad-Hoc Queries (20% of budget):** Reserved for exploratory investigations. If exhausted, analysts must wait for the next epoch or use synthetic DP data.

### C. Cohort & Small-Bucket Suppression (Differencing Attacks)
If an analyst queries `GROUP BY country, browser, os_version`, some buckets will have only 1 or 2 users. Adding Gaussian noise to a count of `1` can either destroy utility or, if unclipped, leak presence.
- **Contribution Bounding (User-Level DP):** A single user can contribute at most $C$ events per day (excess events are dropped/clipped client-side or before aggregation). This bounds the **sensitivity** $\Delta f$ of any query.
- **$\tau$-Thresholding (Key Suppression):** Any `GROUP BY` bucket whose noisy count falls below a threshold $\tau$ (calibrated from $\delta$, e.g., $\tau \approx 50$) is **omitted entirely** from the output, preventing an attacker from learning that a rare combination exists.

### D. Stripping Network-Level Metadata (IP & Timing)
Cryptographic secret sharing is pointless if Aggregator 1 logs `IP: 203.0.113.5` next to `Share A`.
- **Oblivious HTTP (OHTTP) / Ingestion Relay:** Clients send reports through an edge relay (operated by a CDN or separate entity) that terminates TLS, strips IP/User-Agent headers, shuffles/batches reports over a 10–30 second jitter window to defeat timing correlation, and forwards only the payloads to the aggregators.

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **Aggregator 2 (Helper) Down** | Ingestion edge buffers shares in encrypted Kafka partitions (7-day retention); aggregation resumes automatically when Helper recovers without losing batches. |
| **Sybil Attack (Fake Clients)** | Require lightweight blind-signed **Privacy Pass** tokens (rate-limited per device/account) at the ingestion relay so attackers can't flood fake shares. |
| **Noisy Results on Low-Traffic Slices** | Display explicit confidence intervals / standard error ($\pm \sigma$) in the BI UI so product managers don't mistake DP noise for a real metric regression. |

**Trade-off: Local DP vs. Central DP vs. Prio (MPC)**
Pure **Local DP** (adding noise on each phone before sending) requires massive noise ($\propto \sqrt{N}$) and ruins accuracy for cohorts under ~100k users. Pure **Central DP** (raw events in a trusted server) has great accuracy but creates a toxic plaintext honeypot. **Prio / 2-party DAP** hits the sweet spot: we get **Central-DP-grade accuracy** while ensuring no single server ever sees a raw user event.