# 04. Design a Real-Time AI-Assisted Coding Platform

## 1. Problem Framing & Clarifying Assumptions

Think Cursor, GitHub Copilot, or Windsurf. There are two very different workloads wearing the same "AI coding" label:
1. **Inline Ghost-Text Autocomplete (FIM — Fill-in-the-Middle):** Triggered on every keystroke pause. If it takes > 200ms, the developer has already typed past it and the suggestion feels laggy.
2. **Multi-File Agentic Chat / Edit:** Developer asks "Refactor auth middleware to use JWT rotation across the repo." Latency budget is 2–15 seconds, but **repo-wide context accuracy** matters most.

Let's scope the requirements:
- **Functional Requirements:**
  - Low-latency inline code completion (FIM) with open-tab + imported-symbol context.
  - Repo-scale semantic + lexical search for chat/refactoring.
  - Incremental client-side file indexing (never re-upload a 100k-file repo on every edit).
  - Enterprise privacy: zero retention of customer code on third-party model logs, plus tenant-isolated vector indexes.
- **Non-Functional Requirements:**
  - **Autocomplete Latency:** p50 < 100ms, p95 < 180ms end-to-end (client → model → client).
  - **Scale:** 1M active developers; 50,000 autocomplete QPS peak; 3,000 chat/edit QPS peak.
  - **Availability:** 99.95% for autocomplete (graceful degradation to smaller local/edge model if needed).

---

## 2. Scale & Back-of-the-Envelope Math

- **Autocomplete QPS:** 50,000 QPS peak (after client-side debouncing + cancellation).
- **Prompt size per FIM request:** ~1,500 tokens (prefix + suffix + 2–3 relevant snippets from open tabs).
- **Output size per FIM request:** ~25 tokens avg (1–3 lines of code).
- **Throughput math:** 50,000 QPS × 25 output tokens = **1.25M output tokens/sec** globally.
  - A tuned 7B–14B quantized (FP8) code model on an H100 node (8×H100) with speculative decoding can serve ~15,000–25,000 output tokens/sec at < 150ms latency → **~60–80 H100 nodes** (distributed across US/EU/APAC) for peak autocomplete.
- **Repo Index Storage:** 1M developers × ~50 MB avg compressed repo embeddings/Merkle metadata = ~50 TB total vector + metadata index.

---

## 3. High-Level Architecture

```mermaid
flowchart TB
    IDE["IDE Extension / Client<br/>(Debouncer, Local AST, Merkle Tree)"] -->|gRPC / HTTP2 + Cancel| Edge["Geo-Routed Edge Gateway"]
    
    Edge -->|FIM Autocomplete| FIMRouter["FIM Router<br/>(Prefix-Hash Consistent Hashing)"]
    FIMRouter --> FIMCluster["Small Fast Model Cluster<br/>(7B-14B FP8 + Speculative Decoding)"]
    
    Edge -->|Chat / Multi-File Edit| ContextSvc["Context & Retrieval Service"]
    ContextSvc -->|Lexical + AST Symbols| CodeSearch["Zoekt / Trigram + Tree-Sitter Index"]
    ContextSvc -->|Semantic Chunks| VectorDB["Tenant-Isolated Vector DB<br/>(Qdrant / Turbopuffer)"]
    ContextSvc --> BigLLM["Frontier Reasoning LLM<br/>(Streaming SSE)"]
    
    IDE -->|Incremental File Diffs<br/>via Merkle Sync| SyncSvc["Repo Sync & Indexer"]
    SyncSvc --> CodeSearch
    SyncSvc --> VectorDB
```

### Full End-to-End Autocomplete & Repo Context Flowchart

```mermaid
flowchart TD
    Keystroke["Developer Types in IDE"] --> LocalCache{"Matches Local\nType-Ahead Buffer?"}
    LocalCache -->|Yes| InstantShow["Render Buffered Ghost Text (< 1ms)"]
    LocalCache -->|No| Debounce["Wait 50-75ms Debounce"]

    Debounce -->|New Keystroke| Cancel["Send HTTP/2 RST_STREAM to Abort Prior"]
    Debounce -->|Pause| Assemble["Assemble Context: Prefix/Suffix + LSP Types + Open Tabs"]
    Assemble --> EdgeGW["Geo-Routed Edge Gateway (ZDR Mode)"]
    EdgeGW --> HashRoute["Consistent Hash (user_id, file_path) -> GPU Replica"]

    HashRoute --> ShedCheck{"GPU Load > 90%?"}
    ShedCheck -->|Yes| TrimCtx["Trim Prompt Context 2000 -> 800 Tokens"]
    ShedCheck -->|No| FullCtx["Keep Full Prompt Context"]

    TrimCtx --> RadixHit{"KV-Cache Prefix Hit?"}
    FullCtx --> RadixHit
    RadixHit -->|Hit| SkipPrefill["Reuse Warm Prefix KV Blocks"]
    RadixHit -->|Miss| Prefill["Run Prefill"]

    SkipPrefill --> SpecDecode["Speculative Decoding (0.5B Draft + 14B Target)"]
    Prefill --> SpecDecode
    SpecDecode --> StreamIDE["Stream Tokens to IDE Ghost Text (< 150ms p95)"]
```

---

## 4. Core Data Models & APIs

### Merkle-Tree Incremental Repo Sync
Instead of uploading files repeatedly, the IDE maintains a **Merkle tree** of `(relative_path, sha256(content))`:
1. Client sends `root_hash` to `SyncSvc`.
2. If it matches, zero bytes uploaded.
3. If it differs, client and server walk only the dirty subtrees (typically 1–3 modified files) and upload encrypted chunks for re-indexing.

### FIM Autocomplete Request
```json
{
  "request_id": "req_771a",
  "language": "typescript",
  "prefix": "...function verifyToken(tok: string) {\n  ",
  "suffix": "\n  return decoded;\n}",
  "recent_snippets": [
    {"file": "src/types/auth.ts", "symbols": ["JwtPayload"], "text": "..."}
  ],
  "max_tokens": 64
}
```

---

## 5. Deep Dives (The Hard Parts)

### A. Hitting Sub-150ms Autocomplete Latency
At 50k QPS, every millisecond counts:
1. **Aggressive Client-Side Cancellation & Debouncing:** Wait 50–75ms after a keystroke before firing. If the user types another character while an HTTP/2 request is in flight, **cancel the stream immediately** (`RST_STREAM`), which propagates to the vLLM worker to abort decoding and free GPU slots.
2. **Client-Side Prefix Cache (Type-Ahead Reuse):** If the AI suggested `const user = await db.users.findById(id);` and the user types `const u`, don't fire a new LLM request—filter and serve the already-buffered suggestion locally in < 1ms!
3. **Speculative Decoding & Draft Models:** For code, 70%+ of tokens are boilerplate (`return`, `const`, brackets, types). Running a tiny 0.5B draft model (or Medusa/EAGLE heads) alongside the 14B target model verifies 4–6 tokens per forward pass, cutting decode latency by ~2.5x.
4. **KV-Cache Prefix Routing:** Route requests for the same `(user_id, file_path)` to the same GPU replica via **consistent hashing**. Because the top 1,200 tokens of the file prefix barely change between keystrokes, the GPU hits a warm **Radix/Paged KV-cache**, skipping 90% of the prefill compute!

### B. Smart Context Assembly (Why Naive RAG Fails for Code)
Naive fixed-500-token chunking slices functions in half and misses import definitions.
- **AST-Aware Chunking (Tree-sitter):** Parse files into syntactic boundaries (functions, classes, interfaces) so chunks are always complete logical units.
- **LSP + Dependency Graph Expansion:** When the user's cursor is in `checkout.ts` calling `calculateTax()`, vector similarity alone might miss `tax_rules.ts` if the names differ. We query the IDE's local **Language Server (LSP)** for "go-to-definition" and "type signatures" of symbols near the cursor and inject those exact signatures into the prompt.
- **Token Budget Packing:** Rank context sources in strict priority: (1) Cursor file prefix/suffix, (2) LSP type definitions of referenced symbols, (3) Recently edited tabs, (4) Semantic/lexical repo search results.

### C. Security & Multi-Tenant Isolation
Enterprise customers will not adopt the platform if there's any risk of Tenant A's proprietary code leaking into Tenant B's completions.
- **Zero-Data-Retention (ZDR) Inference:** Prompts/completions are never written to disk or training logs; KV-cache blocks are tagged with `tenant_id` (or scrubbed on eviction) and never shared across tenants.
- **Namespaced Vector Indexes:** Use physical partition/namespace isolation per organization in Turbopuffer/Qdrant, encrypted with tenant-specific KMS keys (BYOK for enterprise).

---

## 6. Failure Modes, Observability & Trade-offs

| Failure Mode | Mitigation |
|---|---|
| **GPU Cluster Saturation** | Dynamic context-length shedding: under high load, trim FIM prompt context from 2,000 tokens → 800 tokens (cuts prefill compute by 60%) before dropping requests. |
| **Hallucinated APIs / Imports** | Post-generation lightweight AST/LSP check in the IDE flags non-existent symbols or offers a one-click fix loop in agent mode. |
| **Large Monorepo (500k files) Indexing Stall** | Respect `.gitignore` + `.aiignore`, skip generated/minified artifacts, and prioritize indexing files touched in the last 30 days of `git log`. |

**Key Metric:** **Acceptance Rate per Shown Suggestion (and Characters Accepted / Total)** is the North Star—never optimize latency by serving garbage completions, and never optimize quality if p95 > 200ms causes developers to disable the extension.