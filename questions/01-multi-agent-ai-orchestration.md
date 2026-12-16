# 01. Design a Multi-Agent AI Orchestration System

## 1. Problem Framing & Clarifying Assumptions

When someone asks to design a "Multi-Agent AI Orchestration System" (think LangGraph/AutoGen/CrewAI at production scale), the trap is treating it like a stateless request-response LLM wrapper. In reality, multi-agent workflows are **long-running, non-deterministic, stateful distributed workflows** where individual steps can take anywhere from 200ms (a cache lookup) to 10 minutes (a human-in-the-loop approval or deep code-execution sandbox), and where an LLM can decide at runtime to branch, loop, or spawn sub-agents.

Let's scope the requirements cleanly:
- **Functional Requirements:**
  - Support dynamic agent graphs: sequential, parallel fan-out/fan-in, conditional routing, and bounded agent-to-agent handoffs.
  - Tool execution (HTTP APIs, SQL, sandboxed Python/shell) with strict permission scoping and idempotency.
  - Human-in-the-loop (HITL) pause/resume (e.g., "approve before sending email or charging card").
  - Real-time streaming of intermediate agent thoughts, tool calls, and final tokens to the client.
  - Full observability: deterministic replay, step-level cost/token attribution, and audit logs.
- **Non-Functional Requirements:**
  - **Durability:** Zero lost workflow state if a worker crashes mid-reasoning.
  - **Scale:** 10,000 concurrent active agent runs; ~50,000 LLM/tool steps per minute.
  - **Cost & Loop Safety:** Hard guarantees against infinite agent loops and runaway token spend.
  - **Latency:** Control-plane scheduling overhead < 50ms per step (LLM latency dominates, so orchestration must stay invisible).

---

## 2. Scale & Back-of-the-Envelope Math

- **Active runs:** 10,000 concurrent workflows.
- **Average steps per run:** 12 steps (mix of LLM calls and tool calls).
- **Average run duration:** 30–120 seconds (excluding HITL pauses, which can last hours).
- **Step throughput:** 10,000 runs / 60s * 12 ≈ 2,000 steps/sec peak, ~830 steps/sec average.
- **State size per run:** Each step appends ~2–5 KB of prompt/response/tool-output metadata. Over 12 steps, ~60 KB per run.
  - 10,000 active runs × 60 KB = ~600 MB of hot working state (easily fits in Redis/Postgres + object storage for large tool blobs).
  - At 1M runs/day × 60 KB = ~60 GB/day of event history → ~22 TB/year (compresses 4x in Parquet/S3 for cold audit).

**Key architectural insight from the math:** The state per run is small, but the *duration* and *branching* mean you cannot hold workflow state in a single API server's memory. You need **event-sourced durable execution** (the Temporal/Cadence pattern) paired with an **ephemeral event bus** for streaming UI updates.

---

## 3. High-Level Architecture

```mermaid
flowchart TB
    Client["Client (Web/SDK)"] -->|WebSocket / SSE| Gateway["API & Streaming Gateway"]
    Gateway -->|Start / Signal Run| Orch["Durable Orchestrator<br/>(Temporal / Event-Sourced Engine)"]
    
    Orch -->|Dispatch LLM Task| LLMQueue["LLM Task Queue"]
    Orch -->|Dispatch Tool Task| ToolQueue["Tool Task Queue"]
    
    LLMQueue --> LLMWorker["LLM Router & Worker Pool"]
    LLMWorker -->|Token Budgets & Semantic Cache| Redis[(Redis: Cache + Budgets)]
    LLMWorker -->|Model Calls + Fallbacks| Models["LLM Providers<br/>(OpenAI / Anthropic / vLLM)"]
    
    ToolQueue --> ToolWorker["Sandboxed Tool Workers<br/>(Firecracker / gVisor)"]
    ToolWorker -->|Scoped Capability Token| External["External APIs / DBs"]
    
    Orch -->|Append Step Events| EventStore[(Postgres / Cassandra<br/>Workflow Event Log)]
    Orch -->|Large Payloads >64KB| Blob[(S3 / Blob Store)]
    
    LLMWorker -->|Stream Chunks| PubSub["Redis Streams / NATS"]
    ToolWorker -->|Step Status| PubSub
    PubSub --> Gateway
```

I would split the system into two cleanly separated planes:
1. **Control & Durability Plane (Event-Sourced Orchestrator):** Owns the state machine, retries, timers, HITL pauses, and budgets. Every state transition is persisted before dispatching the next step.
2. **Execution & Streaming Plane (Stateless Workers + Pub/Sub):** LLM workers and sandboxed tool workers execute individual steps, stream tokens directly to a low-latency Pub/Sub (NATS/Redis Streams) for the client, and report the final step outcome back to the orchestrator.

### Full End-to-End Execution & Guardrail Flowchart

```mermaid
flowchart TD
    Start(["Client Submits Prompt / Goal"]) --> Auth["Auth & Mint Run ID + Budget Cap"]
    Auth --> InitLog["Persist WORKFLOW_STARTED in Event Log"]
    InitLog --> NextStep{"Scheduler: Next Step?"}

    NextStep -->|Budget / Max Steps Hit| Synth["Force SynthesizeBestEffort Node"]
    NextStep -->|Loop Detected| Breaker["Inject Circuit-Breaker System Prompt"]
    Breaker --> Synth

    NextStep -->|LLM Reasoning Step| BudgetCheck["Atomic Redis DECRBYFLOAT Budget"]
    BudgetCheck -->|Insufficient Budget| Synth
    BudgetCheck -->|OK| SemCache{"Semantic Cache Hit?"}
    SemCache -->|Hit| EmitCache["Stream Cached Response via NATS"]
    SemCache -->|Miss| CallLLM["Call Primary LLM (Fallback on 429/5xx)"]
    CallLLM --> StreamTok["Stream Tokens to Client + Record Cost"]
    StreamTok --> Decide{"LLM Output Action?"}

    Decide -->|Final Answer| Complete(["Persist WORKFLOW_COMPLETED & Return"])
    Decide -->|HITL Approval Needed| WaitSig["Persist WAITING_FOR_SIGNAL & Evict Memory"]
    WaitSig -->|Human Approves/Rejects| NextStep
    Decide -->|Tool Call| MintToken["Mint 60s Scoped Capability Token + Idempotency Key"]
    MintToken --> Sandbox["Execute in Firecracker MicroVM"]
    Sandbox --> SizeCheck{"Output > 4KB?"}
    SizeCheck -->|Yes| StoreS3["Store in S3 & Pass Artifact Handle"]
    SizeCheck -->|No| InlineOut["Append Inline Tool Output"]
    StoreS3 --> NextStep
    InlineOut --> NextStep
    EmitCache --> NextStep
    Synth --> Complete
```

---

## 4. Core Data Models & APIs

### Workflow Event Log (Append-Only)
Instead of mutating a giant JSON blob on every step, we append immutable events:

```json
{
  "run_id": "run_98f2a1",
  "seq": 7,
  "event_type": "TOOL_CALL_COMPLETED",
  "agent_id": "sql_analyst",
  "idempotency_key": "run_98f2a1:step_7:hash(args)",
  "payload_ref": "s3://agent-blobs/run_98f2a1/step_7.json",
  "tokens_in": 1420,
  "tokens_out": 310,
  "cost_usd": 0.0042,
  "timestamp": "2026-12-16T10:15:02Z"
}
```

### Agent Definition & Guardrail Contract
Every agent node in a graph declares strict bounds at registration time:
- `max_steps`: e.g., `15` (hard stop)
- `max_budget_usd`: e.g., `$0.50` per run
- `allowed_tools`: explicit allowlist + read/write scope
- `handoff_targets`: which agents it may delegate to (prevents arbitrary cycles)

---

## 5. Deep Dives (The Hard Parts)

### A. Preventing Infinite Loops & Runaway Spend
Agents love to get stuck in polite loops ("Agent A: Please verify this." → "Agent B: Looks good, please double-check X." → repeat).
- **Structural Guardrails:** Enforce a **step budget** and **token/dollar budget** atomically in Redis (`DECRBYFLOAT`) *before* every LLM call. If the budget hits zero, the orchestrator forces a transition to a `SynthesizeBestEffort` terminal node rather than crashing raw.
- **Semantic Loop Detection:** Maintain a rolling window of the last $k=4$ `(agent_id, tool_name, normalized_args_hash)` tuples. If the exact same tool+args is invoked twice, or if two consecutive agent outputs have cosine similarity > 0.96, inject a system-level circuit-breaker message ("You are repeating yourself; summarize what you have and terminate") or halt the branch.

### B. Tool Sandboxing & Idempotency
If an LLM worker crashes *after* calling `send_refund_email` or `charge_stripe` but *before* committing `TOOL_CALL_COMPLETED` to the orchestrator, a naive retry executes the side effect twice.
- **Deterministic Idempotency Keys:** Every tool invocation receives `idempotency_key = sha256(run_id + step_seq + tool_name + canonical_args)`. Downstream side-effecting tools must honor this key (or wrap it in an outbox/dedup table with a 24h TTL).
- **Sandboxing Untrusted Code Execution:** When an agent generates Python or bash, never run it in the worker container. Spin up microVMs (**Firecracker** or **Kata Containers**) with pre-warmed snapshot pools (~120ms boot), zero host network access (egress only through an audited proxy), and strict CPU/memory cgroups.
- **Scoped Capability Tokens:** Workers never hold global API keys. The orchestrator mints a short-lived (60s) JWT/macaroon scoped to `(tenant_id, run_id, allowed_tool, read_only/write)` for that single step.

### C. Human-in-the-Loop (HITL) Without Tying Up Compute
If a workflow pauses for 4 hours waiting for a manager to click "Approve" in Slack:
- **Zero-Memory-Footprint Wait:** The orchestrator writes `WAITING_FOR_SIGNAL(signal_name="approval")` to the event log, schedules a SLA timeout timer (e.g., 24h), and **evicts the run from worker memory**.
- When the user clicks Approve, an API call sends `SignalWorkflow(run_id, "approval", {approved: true})`. The orchestrator replays the event log (or loads the latest snapshot) onto any available worker and resumes seamlessly.

### D. Context Window Management & Memory Bloat
In a 20-step multi-agent run, passing the entire raw conversation history + every tool's 50KB JSON output into every agent's prompt blows up context limits and costs.
- **Pass-by-Reference Artifacts:** Large tool outputs (> 4 KB) are stored in S3/Redis and replaced in the prompt with an artifact handle (`[Artifact: query_result_7, 1,240 rows, schema: (id, revenue)]`) plus a small head/summary. Agents use a `peek_artifact(id, filter)` tool if they need specifics.
- **Scoped Sub-Agent Context:** When Supervisor Agent delegates to Researcher Agent, Researcher only receives the task brief and relevant artifacts—not the Supervisor's entire internal scratchpad.

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **LLM Provider 429 / Outage** | Multi-provider router with circuit breakers (e.g., Anthropic → OpenAI → self-hosted vLLM) + jittered exponential backoff. |
| **Worker Crash Mid-Stream** | Client sees partial tokens; orchestrator times out step heartbeat (15s), retries step on a healthy worker, and emits a `STEP_REPLACED` UI event so the frontend cleans up partial output. |
| **Poison Pill Tool Output** | Strict schema validation (Pydantic/JSON Schema) on tool outputs + truncation caps before feeding back to the LLM. |

**Key Metrics to Alert On:**
- `orchestrator_step_dispatch_latency_p99` (> 100ms means scheduler bottleneck)
- `agent_loop_circuit_breaker_rate` (spike indicates bad prompt/model regression)
- `cost_per_completed_run_p95` (catches silent token bloat)

**Trade-off: Custom State Machine vs. Temporal**
I would build on **Temporal** (or a lightweight Postgres-backed equivalent if team ops budget is tiny) rather than rolling a custom Redis-queue state machine. Writing durable timers, retries, and replay from scratch takes months and hides subtle race conditions; Temporal gives us deterministic replay out of the box so our team can focus on agent routing, sandboxing, and evals.