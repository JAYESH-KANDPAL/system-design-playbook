# 10. Design an LLM Inference Batching System (Single GPU, Up to 100 Inputs, Synchronous Callers)

## 1. Problem Framing & Clarifying Assumptions

This is a classic **systems & GPU internals** interview question (essentially: *"Design the core engine of vLLM / TensorRT-LM / SGLang for one GPU"*). Unlike Question 06 (async cluster-wide batching), here we have **one GPU** (say an 80 GB H100), **up to 100 synchronous HTTP/gRPC callers** waiting in real time for their tokens, and we must maximize throughput **without** letting one 4,000-token request stall 99 short callers.

Let's pin down the mechanics and constraints:
- **Hardware:** 1× NVIDIA H100 (80 GB HBM3, ~3.35 TB/s memory bandwidth, ~989 TFLOPS FP16/BF16).
- **Model:** Say Llama-3-8B (16 GB in BF16, 8 GB in FP8) or quantized 70B-AWQ (~40 GB), leaving ~40–64 GB of HBM for **KV-cache** and activations.
- **Workload:** Up to 100 concurrent synchronous callers (streaming SSE or full response), variable prompt lengths (50 to 4,096 tokens) and variable output lengths (20 to 1,024 tokens).
- **Two Fundamental Bottlenecks of LLM Inference:**
  1. **Prefill phase** (processing the prompt): **Compute-bound** (high arithmetic intensity, saturates Tensor Cores).
  2. **Decode phase** (generating 1 token at a time): **Memory-bandwidth-bound** (every generated token must read all model weights + KV-cache from HBM; batching 64 requests together costs almost the *same* time per step as batching 1!).

---

## 2. Scale & KV-Cache Math (Why Naive Batching OOMs)

Suppose we serve an 8B FP16 model (16 GB weights) on an 80 GB H100, leaving **~60 GB** for KV-cache (after ~4 GB activation/CUDA overhead).
- How big is the KV-cache per token for Llama-3-8B (32 layers, 8 KV heads via GQA, head_dim 128, FP16)?
  - `2 (K+V) × 32 layers × 8 heads × 128 dim × 2 bytes = 131,072 bytes ≈ 128 KB / token`.
- With 60 GB available: `60 GB / 128 KB ≈ 480,000 tokens` total KV-cache capacity.
- **The Naive Batching Trap:** If you pre-allocate a contiguous max-length buffer (say 4,096 tokens) for each of 100 callers:
  - `100 × 4,096 × 128 KB = 52.4 GB`—even if most callers only use 300 tokens, **> 85% of your GPU memory is wasted on internal fragmentation!**
- **With Paged KV-Cache (16-token blocks):** 100 callers averaging 1,000 tokens use only `100 × 1,000 × 128 KB = 12.8 GB`, leaving plenty of headroom for bursts without OOM.

---

## 3. High-Level Architecture (Single-GPU Engine)

```mermaid
flowchart TB
    Callers["Up to 100 Synchronous Callers<br/>(HTTP SSE / gRPC Streams)"] --> Ingress["Async Request Queue & Tokenizer<br/>(CPU Thread Pool)"]
    
    Ingress --> Sched["Iteration-Level Scheduler<br/>(Every ~15-30ms Step)"]
    
    subgraph GPU["Single GPU Execution Loop"]
        Sched -->|"1. Chunked Prefill + Decode Batch"| Engine["Transformer Forward Pass<br/>(FlashAttention + PagedAttention)"]
        KVPool["Paged KV-Cache Block Table<br/>(16-Token Physical Blocks in HBM)"] <--> Engine
        Engine -->|Logits| Sampler["GPU Sampler<br/>(Top-K / Top-P / Temp)"]
    end
    
    Sampler -->|1 Token per Active Request| Detok["Async Detokenizer & Streamer"]
    Detok -->|Push Token Immediately| Callers
    Sampler -->|EOS / Max Tokens| Sched
```

### Full End-to-End Iteration-Level Scheduler & Paged KV Flowchart

```mermaid
flowchart TD
    Arrive(["Caller Arrives (Up to 100 Sync)"]) --> CapCheck{"Active + Waiting >= Cap?"}
    CapCheck -->|Yes| Reject429["Fail Fast: 429 Too Many Requests"]
    CapCheck -->|No| Tokenize["Async Rust/C++ Tokenizer -> Waiting Queue"]

    Tokenize --> StepLoop["Start Next GPU Step (~20ms Iteration)"]
    StepLoop --> Disconnect{"Any Active Client\nDisconnected?"}
    Disconnect -->|Yes| FreeKV["Abort Request & Free Physical KV Blocks"]
    Disconnect -->|No| KVWater{"Free KV Blocks > 15%?"}

    FreeKV --> KVWater
    KVWater -->|Yes| Admit["Admit Waiting Request + Check Radix Prefix Tree"]
    KVWater -->|No (Memory Pressure)| Preempt["LIFO Preempt Newest Request (Swap CPU or Recompute)"]

    Admit --> Budget["Pack Step Batch <= 512 Tokens:\nAll Active Decodes + 1 Prefill Chunk"]
    Preempt --> Budget
    Budget --> Forward["Single GPU Forward Pass (FlashAttention + PagedAttention)"]
    Forward --> Sample["GPU Sample 1 Token per Request"]
    Sample --> DoneCheck{"Hit EOS or max_tokens?"}
    DoneCheck -->|Yes| Evict["Free KV Blocks & Close Stream"]
    DoneCheck -->|No| StreamTok["Async Detokenize & Push SSE Token"]
    StreamTok --> StepLoop
```

---

## 4. Deep Dives (The Hard Parts)

### A. Continuous (Iteration-Level) Batching vs. Static Batching
In **static batching**, if you batch 100 requests together and 99 finish at 50 tokens while 1 request generates 1,000 tokens, the 99 callers sit waiting (or their GPU slots sit idle) until the 1,000th token finishes!
- **Iteration-Level Scheduling:** The scheduler runs on **every single forward pass** (~15–30ms):
  1. Requests that hit `EOS` or `max_tokens` (or whose client disconnected!) are **evicted immediately**, freeing their KV-cache blocks on that exact step and returning their final response.
  2. New waiting requests from the queue are **admitted immediately** into the freed slots on the very next iteration.

### B. Solving the "Prefill Stalls Decode" Problem (Chunked Prefill)
Here is a subtle killer in single-GPU synchronous serving: suppose 60 callers are happily streaming decode tokens at 25ms/token. Suddenly, Caller #61 arrives with a **4,000-token prompt**.
- A naive continuous batcher runs the 4,000-token prefill in one shot, which takes **~400ms** on the GPU—causing a **400ms stutter/freeze** in token streaming for all 60 active callers!
- **Solution — Chunked Prefill (Sarathi-Serve pattern):**
  - Set a strict **token budget per iteration** (e.g., `max_num_batched_tokens = 512`).
  - Slice Caller #61's 4,000-token prompt into **8 chunks of ~450 tokens**, and **piggyback** one prefill chunk alongside the 60 active decode tokens in each forward pass!
  - Result: Decode callers see smooth, jitter-free ~30ms inter-token latency, while the GPU stays compute-saturated.

### C. PagedAttention & Copy-on-Write Prefix Caching
- **Non-Contiguous Physical Blocks:** Divide HBM KV-cache into fixed-size blocks (e.g., 16 tokens = 2 MB). Each request maintains a tiny **Block Table** mapping logical token indices to physical GPU memory blocks—zero external fragmentation and zero pre-allocation waste.
- **Prefix Sharing (Radix Tree):** If 50 of the 100 callers share the same 1,000-token system prompt (e.g., a RAG template or JSON extraction schema), store that prefix's KV blocks once in a **Radix/Hash tree** with reference counts. All 50 callers point to the same physical blocks (Copy-on-Write if branched), saving 50× KV memory and skipping prefill compute!

### D. Handling Memory Pressure & Preemption (When 100 Callers Exceed HBM)
Even with PagedAttention, if all 100 callers suddenly generate 4,000-token essays simultaneously, the free KV-block pool can hit zero mid-generation.
- **Admission Control (Watermark):** Stop admitting *new* requests from the waiting queue when KV-cache utilization > 85%, reserving 15% headroom for active decodes to finish.
- **LIFO Preemption (Swap or Recompute):** If HBM still hits 100%, preempt the **most recently admitted** request (lowest sunk cost):
  - Either **evict** its KV blocks and re-queue it (recompute prefill later—often faster on H100 than PCIe transfer for short prompts), OR **swap** its KV blocks asynchronously to pinned CPU RAM over PCIe Gen5 (~64 GB/s) and swap back in when a slot frees.

### E. Client Disconnects & CPU Overhead
- **Immediate Abort on Disconnect:** Synchronous callers frequently time out or cancel (especially in UI/coding apps). Check gRPC/HTTP stream liveness on every iteration; if the client closed the socket, **abort generation immediately** and free KV blocks.
- **Keep CPU Out of the Critical Path:** At 20ms per GPU step, Python GIL / tokenization overhead can easily become the bottleneck! Run tokenization/detokenization in **Rust/C++ async worker threads** and overlap CPU scheduling for step $N+1$ with GPU execution of step $N$ (async lookahead scheduling).

---

## 5. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **Queue Saturation (> 100 Callers)** | Reject excess callers immediately with `429 Too Many Requests` + `Retry-After` rather than letting 500 callers queue and all time out at 30s (fail fast). |
| **Starvation of Long Prompts** | Under chunked prefill, reserve at least 25% of the per-step token budget for waiting prefill chunks so new arrivals don't starve behind 100 long decodes. |
| **CUDA OOM** | Pre-allocate the entire KV-cache pool **once at server startup** (e.g., 90% of free HBM). Because no dynamic `cudaMalloc` happens at runtime, runtime CUDA OOM is impossible. |

**Key Metrics:** **TTFT (Time to First Token)** p99, **ITL (Inter-Token Latency / TPOT)** p99, **KV-Cache Utilization %**, and **Preemption Rate** (if > 1%, reduce `max_num_seqs` from 100 to 80).