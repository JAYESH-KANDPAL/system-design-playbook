# 07. Design a Webhook Delivery System

## 1. Problem Framing & Clarifying Assumptions

Think Stripe, GitHub, or Twilio webhooks. On the surface, "POST a JSON payload to a customer's URL" sounds like a 50-line script. In production, a webhook system is a **hostile multi-tenant egress engine**: your workers are making outbound HTTP calls to thousands of unreliable, slow, misconfigured, or even malicious customer endpoints—and one customer's 30-second timeout cannot be allowed to back up deliveries for everyone else.

Let's scope the requirements:
- **Functional Requirements:**
  - At-least-once delivery of event payloads to tenant-registered HTTPS endpoints, filtered by subscribed event types.
  - Cryptographic payload signing (HMAC-SHA256 with timestamp to prevent replay attacks) and zero-downtime secret rotation.
  - Configurable retries with exponential backoff + jitter (e.g., up to 72 hours), plus a Dead-Letter Queue (DLQ) and manual/API replay.
  - Delivery logs & observability dashboard for tenants (status codes, latency, response snippets).
- **Non-Functional Requirements:**
  - **Scale:** 50,000 events/sec average, 250,000 deliveries/sec peak (accounting for fan-out to multiple endpoints).
  - **Latency:** p95 < 500ms from event ingestion to first delivery attempt.
  - **Security:** Strict **SSRF (Server-Side Request Forgery)** protection—tenants must not trick our workers into hitting internal metadata IPs (`169.254.169.254`) or private VPCs.

---

## 2. Scale & Back-of-the-Envelope Math

- **Peak Deliveries:** 250,000 req/sec × 4 KB avg payload = **1 GB/sec** outbound egress.
- **Worker Concurrency (Little's Law):**
  - Suppose healthy customer endpoints respond in 150ms avg: `250,000 × 0.15s = 37,500` concurrent outbound connections.
  - **The Trap:** If 5% of endpoints start timing out at 10 seconds: `12,500 req/s × 10s = 125,000` blocked connections! Without **per-endpoint concurrency limits and circuit breakers**, your entire worker fleet saturates and healthy tenants suffer.
- **Delivery Log Storage:** 50k/s avg × 86,400s ≈ 4.3B attempts/day × 300 bytes metadata ≈ **1.3 TB/day** (ClickHouse / partitioned time-series store with 30-day TTL).

---

## 3. High-Level Architecture

```mermaid
flowchart LR
    Producer["Internal Services<br/>(Payments / Git / Auth)"] -->|Publish Event| Kafka["Kafka (Events Topic)"]
    Kafka --> Fanout["Fan-out & Router Service"]
    Fanout -->|Lookup Subscriptions| SubCache[(Redis + Postgres<br/>Endpoint Configs)]
    
    Fanout -->|Healthy Endpoints| FastQ["Fast Delivery Queues<br/>(Partitioned by Tenant/Endpoint)"]
    Fanout -->|Throttled / Retrying| RetrySched["Delay / Retry Scheduler<br/>(Timing Wheels / Kafka Delay Topics)"]
    
    FastQ --> Workers["Stateless Delivery Workers<br/>(Per-Endpoint Semaphores + Circuit Breakers)"]
    RetrySched -->|Due Retries| Workers
    
    Workers -->|SSRF-Safe Egress Proxy| Internet["Customer HTTPS Endpoints"]
    Workers -->|Async Log Stream| ClickHouse[(ClickHouse: Delivery Logs)]
    Workers -->|Max Retries Exhausted| DLQ["Dead-Letter Store (Postgres/S3)"]
```

### Full End-to-End Delivery, Circuit Breaker & Retry Flowchart

```mermaid
flowchart TD
    Event(["Internal Service Publishes Event"]) --> Fanout["Fan-Out Service Resolves Subscribed Endpoints"]
    Fanout --> Circuit{"Endpoint Circuit\nBreaker State?"}
    Circuit -->|OPEN| DelayQ["Defer Directly to Tiered Delay Queue (Skip Workers)"]
    Circuit -->|CLOSED / HALF-OPEN| Sem{"Per-Endpoint\nConcurrency Cap OK?"}
    Sem -->|Saturated| DelayQ
    Sem -->|Acquired| Sign["Sign Body with HMAC-SHA256 + Timestamp"]

    Sign --> DNS["Egress Proxy: Single DNS Resolve & Validate IP"]
    DNS --> SSRF{"Private / Link-Local /\nLoopback IP?"}
    SSRF -->|Yes| BlockSSRF["Block Request & Log Security Violation"]
    SSRF -->|No| Post["HTTPS POST (5s Connect / 10s Read / No Redirects)"]

    Post --> Status{"Response Status?"}
    Status -->|2xx Success| LogOK["Log Success to ClickHouse & Close Half-Open"]
    Status -->|4xx/5xx/Timeout| UpdateCB["Update Failure Window (Trip OPEN if >= 95%)"]
    UpdateCB --> RetryCheck{"Retries < Max (72h)?"}
    RetryCheck -->|Yes| Backoff["Schedule in Bucketed Delay Topic + +-20% Jitter"]
    RetryCheck -->|No| MoveDLQ["Move to DLQ & Alert Tenant"]
    Backoff --> DelayQ
```

---

## 4. Core Data Models & APIs

### Webhook Signing Header (Stripe-Style)
Every HTTP POST includes:
- `X-Webhook-Id: evt_01J...` (so receivers can deduplicate at-least-once deliveries)
- `X-Webhook-Signature: t=1734320000,v1=<hex_hmac_sha256(t + "." + raw_body)>`

Supporting **multiple active secrets** (`primary` + `previous` with a 24h expiry) lets customers rotate secrets without dropping in-flight webhooks.

---

## 5. Deep Dives (The Hard Parts)

### A. Noisy-Neighbor Isolation & Poison Endpoints
This is the #1 operational challenge in webhook systems. If Tenant X's server goes down or starts taking 30s per request, a shared FIFO queue will fill up with Tenant X's retries and starve Tenant Y.
- **Per-Endpoint Concurrency Caps & Token Buckets:** Enforce a hard cap on in-flight requests per `endpoint_id` (e.g., max 20 concurrent connections or customer-configured rate limit). Use a fast Redis/in-memory semaphore; if an endpoint is saturated, **defer** excess messages to the delay queue immediately instead of blocking a worker thread.
- **Adaptive Circuit Breaker (Per Endpoint):** Track sliding-window error/timeout rate per `endpoint_id`.
  - If an endpoint fails 95%+ of requests over 1 minute (e.g., 5xx or TCP timeout), trip the circuit to `OPEN` for 5 minutes: immediately route new events for that endpoint to the retry/delay tier without wasting worker sockets.
  - Send a single `HALF-OPEN` probe every few minutes; if it succeeds, smoothly ramp concurrency back up.
  - If an endpoint stays dead for 5+ days, auto-disable it and email the tenant.

### B. Scalable Delayed Retries (Without Polling a Giant DB)
Retrying 10M failed webhooks across `1m, 5m, 30m, 2h, 6h, 24h` breaks naive `SELECT * FROM retries WHERE next_run <= NOW()` Postgres queries.
- **Tiered Delay Queues / Hierarchical Timing Wheels:**
  - Use **bucketed delay topics** in Kafka/Pulsar (`retry_1m`, `retry_5m`, `retry_30m`, `retry_2h`, `retry_6h`) or a Redis-backed **Sorted Set (ZSET)** sharded by time bucket (`retry_bucket:{minute_ts}`).
  - Workers in each delay tier only pop messages whose `scheduled_at <= now` (since a `retry_5m` topic is naturally ordered by time, consumers simply pause/sleep until the head message's timestamp arrives!).
- **Full Jitter:** Always add $\pm 20\%$ random jitter to backoff intervals so a recovered customer server isn't hit by a synchronized thundering herd of 50,000 queued retries at the exact same second.

### C. SSRF & Security Hardening at Egress
If a tenant registers `https://169.254.169.254/latest/meta-data/` or `https://evil.com` (which resolves via DNS to `10.0.0.5` — DNS rebinding attack!):
- **Custom Egress Proxy + DNS Resolution Check:** Never use standard HTTP client defaults. Route all webhook traffic through a dedicated **egress proxy** (or custom `net.Dialer` in Go/Rust) that:
  1. Resolves DNS *once*, validates the resolved IP is **not** in RFC1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), loopback (`127.0.0.0/8`), link-local (`169.254.0.0/16`), or IPv6 ULA.
  2. Connects directly to that validated IP (preventing TOCTOU DNS rebinding).
  3. Disables HTTP `301/302` redirects (or re-validates redirect targets) and enforces TLS 1.2+ with strict 5s connect / 10s read timeouts.

### D. Strict Ordering vs. Throughput
Customers often ask for "strict FIFO ordering" (e.g., `invoice.created` before `invoice.paid`).
- **Reality Check:** Strict global FIFO per endpoint means **1 failed event blocks every subsequent event** for that customer.
- **Pragmatic Design:** Default to **best-effort unordered delivery** with `event_timestamp` and `sequence_num` in the payload so receivers handle out-of-order idempotently (or fetch current state via API). Offer an explicit opt-in `ordered_partition_key` (e.g., per `subscription_id`) only for low-throughput tenants, with a clear warning about head-of-line blocking.

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **Customer Endpoint Slow (Tarpit)** | Hard 5s TCP connect timeout + 10s total request timeout + 1 MB response body cap (drop/close socket if customer streams gigabytes back). |
| **Customer Requests Replay After Outage** | Because raw events are retained in Kafka/S3 for 7–30 days, a `POST /webhooks/replay?from=...&to=...` job streams historical events into a separate `backfill` low-priority queue so replays don't delay live webhooks. |
| **Kafka Consumer Lag Spike** | Autoscale stateless delivery workers on queue lag + separate `fast_lane` vs `retry_lane` worker pools so retries never starve fresh events. |

**Trade-off: Dedicated Egress IPs**
Enterprise customers often ask for static allowlist IPs. Routing all egress through a small pool of **NAT Gateways / Envoy Egress Proxies** with published static Elastic IPs makes enterprise onboarding painless while keeping the worker fleet elastic behind them.