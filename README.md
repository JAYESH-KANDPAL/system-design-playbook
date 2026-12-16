# FAANG System Design Playbook: AI, Distributed Systems & Infrastructure

A curated collection of **12 senior-level system design deep dives** covering modern AI/ML infrastructure, distributed data systems, edge computing, and high-reliability platform engineering.

Each design is written the way a senior engineer actually reasons through a 45–60 minute architecture review or FAANG interview: starting with clarifying questions and scale math, moving into a concrete architecture, and spending most of the time on the **hardest bottlenecks, failure modes, and real-world trade-offs**.

---

## How Each Design Is Structured

1. **Problem Framing & Clarifying Assumptions** — Scope, SLAs, and what we intentionally leave out.
2. **Scale & Back-of-the-Envelope Math** — QPS, payload sizes, memory/GPU/network budgets that drive the architecture.
3. **High-Level Architecture** — End-to-end data and control planes with Mermaid diagrams.
4. **Core Data Models & APIs** — Concrete schemas, state machines, and wire contracts.
5. **Deep Dives (The Hard Parts)** — Where systems actually break in production (tail latency, backpressure, state recovery, GPU memory fragmentation, etc.).
6. **Failure Modes, Observability & Trade-offs** — What happens when dependencies degrade, what metrics trigger pages, and why alternative designs were rejected.

---

## Index of System Designs

| # | System | Core Engineering Challenge | Key Patterns & Tech |
|---|--------|----------------------------|---------------------|
| 01 | [Multi-Agent AI Orchestration System](./questions/01-multi-agent-ai-orchestration.md) | Durable stateful DAG execution, tool sandboxing, loop/cost guardrails | Temporal-style event sourcing, capability tokens, semantic caching |
| 02 | [Edge Computing Platform for IoT](./questions/02-edge-computing-platform-iot.md) | Intermittent connectivity, fleet OTA rollouts, local-first stream processing | MQTT/QUIC, CRDT/delta sync, canary ring deployments, eBPF/Wasm sandboxing |
| 03 | [Privacy-Preserving Analytics System](./questions/03-privacy-preserving-analytics.md) | Useful aggregate insights without leaking individual PII or exceeding privacy budget | Differential Privacy (DP), Prio/MPC aggregation, privacy budget accounting |
| 04 | [Real-Time AI-Assisted Coding Platform](./questions/04-realtime-ai-coding-platform.md) | Sub-150ms inline autocomplete + multi-file repo context | Speculative decoding, FIM KV-cache prefix sharing, incremental AST/LSP indexing |
| 05 | [Serverless Data Pipeline System](./questions/05-serverless-data-pipeline.md) | Zero-ops auto-scaling, cold-start elimination, exactly-once semantics | Arrow Flight, micro-batching + checkpointing, Iceberg/Delta commits |
| 06 | [Batch Inference API for a GPU Cluster](./questions/06-batch-inference-api-gpu-cluster.md) | Maximizing GPU utilization across heterogeneous jobs with SLA tiers | Gang scheduling, spot/preemptible checkpointing, bin-packing, Ray/Kueue |
| 07 | [Webhook Delivery System](./questions/07-webhook-delivery-system.md) | Noisy-neighbor isolation, poison endpoints, at-least-once delivery at scale | Per-tenant token buckets, circuit breakers, exponential backoff + jitter, HMAC |
| 08 | [LLM Review Summarization Pipeline](./questions/08-llm-review-summarization-pipeline.md) | Processing millions of noisy reviews cheaply without hallucinating facts | Map-reduce hierarchical summarization, aspect clustering, grounded citation checks |
| 09 | [Low-Latency Global ML Inference System](./questions/09-low-latency-global-ml-inference.md) | <50ms p99 worldwide for feature-heavy models | Geo-DNS/Anycast routing, regional feature store replicas, shadow deployments |
| 10 | [LLM Inference Batching (Single GPU, Sync)](./questions/10-llm-inference-batching-single-gpu.md) | Up to 100 synchronous callers sharing 1 GPU without blowing tail latency | Continuous (iteration-level) batching, PagedAttention, chunked prefill |
| 11 | [Hallucination-Free Banking Chatbot](./questions/11-hallucination-free-banking-chatbot.md) | Zero fabricated balances/policies; strict compliance and deterministic actions | Tool-grounded state machine, NLI entailment verifier, deterministic policy engine |
| 12 | [Perplexity.ai / LLM-Powered Search Engine](./questions/12-perplexity-llm-search-engine.md) | Real-time web freshness + fast RAG synthesis with inline verifiable citations | Hybrid BM25+vector retrieval, streaming citation alignment, query decomposition |

---

## Repository Structure

```text
.
├── README.md
└── questions/
    ├── 01-multi-agent-ai-orchestration.md
    ├── 02-edge-computing-platform-iot.md
    ├── 03-privacy-preserving-analytics.md
    ├── 04-realtime-ai-coding-platform.md
    ├── 05-serverless-data-pipeline.md
    ├── 06-batch-inference-api-gpu-cluster.md
    ├── 07-webhook-delivery-system.md
    ├── 08-llm-review-summarization-pipeline.md
    ├── 09-low-latency-global-ml-inference.md
    ├── 10-llm-inference-batching-single-gpu.md
    ├── 11-hallucination-free-banking-chatbot.md
    └── 12-perplexity-llm-search-engine.md
```
