# System Architecture: Visual AI Workflow & Agent Canvas 

## 1. Executive Summary & Architectural Philosophy

This document specifies the complete end-to-end system architecture for a production-grade, multi-tenant **Visual AI Workflow & Agent Studio** engineered to demonstrate senior-level frontend systems engineering, deterministic graph state management, real-time streaming telemetry, and resilient AI agent orchestration.

### Core Design Principles

1. **Deterministic Graph-First State:** The workflow canvas is modeled as a strict, normalized Directed Acyclic Graph (DAG) with compile-time and runtime port-type checking, preventing invalid data flows before execution begins.
2. **60fps Canvas Isolation:** High-frequency viewport transformations (pan/zoom) and node dragging are decoupled from React reconciliation and undo/redo history snapshots via batched mutation commits.
3. **Structured AI Pipelines Over Raw Text:** Every AI node enforces typed input/output contracts (JSON Schema / Pydantic / Zod), multi-step validation-and-repair loops, and deterministic tool execution rather than fragile string parsing.
4. **End-to-End Streaming Observability:** Execution state propagates in real time from the Python/Node execution runtime down to individual canvas nodes and edges via Server-Sent Events (SSE), giving users token-level visibility, latency metrics, and replayable execution traces.
5. **Single-Source Workflow Serialization:** A versioned, portable JSON Intermediate Representation (IR) powers canvas persistence, undo/redo snapshots, API deployment endpoints, and deterministic replay debugging.

---

## 2. Tech Stack & Runtime Responsibilities

| Layer | Technology | Responsibility |
| :--- | :--- | :--- |
| **Frontend Canvas & UI** | **React 19 + TypeScript (Strict) + Next.js (App Router)** | Infinite node canvas (`@xyflow/react`), schema-driven node inspector, live execution console, keyboard shortcut engine, and SSR/routing shell. |
| **Client State & History** | **Zustand + Immer + Custom Temporal Middleware** | Normalized graph store (`nodesById`, `edgesById`), transient drag state isolation, batched undo/redo command stack, and optimistic UI updates. |
| **API Gateway & Realtime BFF** | **Node.js (Fastify / Next.js Route Handlers) + TypeScript** | Auth/RBAC enforcement, rate limiting, workflow CRUD, SSE stream multiplexing, and webhook/API trigger ingress. |
| **AI Execution & Agent Runtime** | **Python 3.12 + FastAPI + Pydantic v2 + AsyncIO** | Topological DAG scheduler, async node execution pool, LLM provider abstraction, tool-calling loops, structured output repair, and sandboxing. |
| **Primary Persistence & Versioning** | **PostgreSQL 16 (JSONB + Relational + pgvector)** | Multi-tenant workspaces, immutable workflow snapshots, execution run histories, per-node telemetry logs, and RAG document embeddings. |
| **Ephemeral State & Queue** | **Redis 7 (Streams + Pub/Sub + Rate Limiter)** | Live execution event bus bridging Python workers to Node.js SSE connections, distributed locks, and async background workflow queues. |

---

## 3. High-Level System Topology

```
+---------------------------------------------------------------------------------------------------+
|                                   CLIENT TIER (React + TypeScript)                                |
|                                                                                                   |
|  +---------------------------+   +-----------------------------+   +---------------------------+  |
|  |   Infinite Node Canvas    |   |  Schema-Driven Inspector    |   |   Live Execution Drawer   |  |
|  |  (@xyflow/react + Custom  |   |  (Dynamic Form Renderer +   |   |  (SSE Stream Consumer +   |  |
|  |   Port Validation Hooks)  |   |   JSON Mapping Expressions) |   |   Node Payload Inspector) |  |
|  +-------------+-------------+   +--------------+--------------+   +-------------+-------------+  |
|                |                                |                                ^                |
|                +----------------+---------------+                                |                |
|                                 v                                                |                |
|  +-----------------------------------------------------------------------------+ |                |
|  |                    Zustand Normalized Graph & Telemetry Store               | |                |
|  |  - graphSlice (nodes, edges)          - historySlice (batched undo/redo)    | |                |
|  |  - transientSlice (drag/hover 60fps)  - executionSlice (node statuses/logs) | |                |
|  +--------------------------------------+--------------------------------------+ |                |
+-----------------------------------------|----------------------------------------|----------------+
                                          | HTTPS (REST / JSON)                    | SSE (text/event-stream)
                                          v                                        |
+---------------------------------------------------------------------------------------------------+
|                               API GATEWAY & BFF TIER (Node.js + TypeScript)                       |
|                                                                                                   |
|  +---------------------------+   +-----------------------------+   +---------------------------+  |
|  |   Auth & Tenant Guard     |   |   Workflow Version Service  |   |    SSE Stream Multiplexer |  |
|  |  (JWT / API Key + RLS)    |   |  (Graph Diff & Validation)  |   |   (Redis Pub/Sub -> HTTP) |  |
|  +-------------+-------------+   +--------------+--------------+   +-------------+-------------+  |
+----------------|--------------------------------|--------------------------------^----------------+
                 |                                |                                |
                 v                                v                                | Redis Streams /
+----------------------------------+  +------------------------------------------+ | Pub/Sub
|        PostgreSQL 16             |  |   AI EXECUTION ENGINE (Python FastAPI)   | |
|                                  |  |                                          | |
|  - workspaces & users            |  |  +------------------------------------+  | |
|  - workflows & workflow_versions |  |  |  DAG Compiler & Cycle Detector     |  | |
|  - execution_runs                |  |  +-----------------+------------------+  | |
|  - node_execution_logs           |  |                    v                     | |
|  - knowledge_chunks (pgvector)   |  |  +------------------------------------+  | |
|  - encrypted_secrets             |  |  |  Async Topological Wave Scheduler  |  | |
+----------------------------------+  |  +-----------------+------------------+  | |
                                      |                    v                     | |
                                      |  +------------------------------------+  | |
                                      |  |  Node Executors & Agent Loop       |--+-+
                                      |  |  (LLM, Tool, RAG, Router, Code)    |  |
                                      |  +------------------------------------+  |
                                      +------------------------------------------+
```

---

## 4. Workflow Intermediate Representation (IR) & Type System

All canvas interactions, backend validations, and runtime executions operate on a single canonical, versioned JSON schema (`WorkflowIR`).

### 4.1 Canonical Graph Schema

```json
{
  "schemaVersion": "1.0.0",
  "workflowId": "wf_98a7bc65",
  "versionNumber": 14,
  "metadata": {
    "name": "Support Triage & RAG Agent",
    "description": "Classifies ticket intent, queries pgvector docs, and drafts structured reply",
    "updatedAt": "2026-12-01T05:30:00Z"
  },
  "viewport": { "x": 120, "y": 80, "zoom": 0.95 },
  "nodes": [
    {
      "id": "node_input_1",
      "type": "trigger.chat_input",
      "position": { "x": 100, "y": 240 },
      "config": {
        "inputKey": "user_message",
        "defaultValue": ""
      },
      "ports": {
        "inputs": [],
        "outputs": [
          { "id": "out_text", "name": "message", "dataType": "string" },
          { "id": "out_meta", "name": "sessionContext", "dataType": "json" }
        ]
      }
    },
    {
      "id": "node_agent_1",
      "type": "ai.structured_agent",
      "position": { "x": 460, "y": 240 },
      "config": {
        "provider": "openai",
        "model": "gpt-4.1",
        "temperature": 0.1,
        "maxRetries": 2,
        "systemPrompt": "Classify the user inquiry and invoke retrieval tools if technical.",
        "outputSchema": {
          "type": "object",
          "required": ["category", "confidence", "answer"],
          "properties": {
            "category": { "type": "string", "enum": ["billing", "technical", "general"] },
            "confidence": { "type": "number" },
            "answer": { "type": "string" }
          }
        }
      },
      "ports": {
        "inputs": [
          { "id": "in_prompt", "name": "prompt", "dataType": "string", "required": true },
          { "id": "in_tools", "name": "tools", "dataType": "tool[]", "required": false }
        ],
        "outputs": [
          { "id": "out_structured", "name": "result", "dataType": "json" },
          { "id": "out_trace", "name": "agentTrace", "dataType": "json" }
        ]
      }
    }
  ],
  "edges": [
    {
      "id": "edge_1",
      "sourceNodeId": "node_input_1",
      "sourcePortId": "out_text",
      "targetNodeId": "node_agent_1",
      "targetPortId": "in_prompt",
      "mappingTransform": null
    }
  ]
}
```

### 4.2 Port Data Type Compatibility Matrix

Connections are validated both on hover/drop in React (`isValidConnection`) and during backend DAG compilation:

| Source Port Type | Compatible Target Port Types | Coercion / Validation Rule |
| :--- | :--- | :--- |
| `string` | `string`, `any` | Direct pass-through. |
| `number` / `boolean` | `number` / `boolean`, `string`, `any` | Explicit string serialization allowed when targeting `string`. |
| `json` | `json`, `any`, `string` (via JSONPath selector) | Requires `mappingTransform` (e.g., `$.answer`) if target expects `string`. |
| `tool` | `tool[]`, `tool` | Fan-in allowed on `tool[]` input ports (multiple tools attach to one Agent node). |
| `embedding` | `embedding` | Strict vector dimension match checked at compile time (e.g., `1536 == 1536`). |
| `boolean_branch` | `control_trigger` | Used exclusively by conditional Router nodes to activate downstream branches. |

---

## 5. Frontend Architecture (React + TypeScript + Zustand)

### 5.1 State Partitioning for 60fps Canvas Performance

A naive single-store React setup re-renders every node and inspector panel on every mouse move or streamed token. The client store is split into **four isolated slices**:

1. **`graphSlice` (Structural Source of Truth):**
   * Stores normalized maps (`nodes: Record<string, WorkflowNode>`, `edges: Record<string, WorkflowEdge>`) and ordered ID arrays.
   * Subscribed to only by specific node components via selector equality (`useStore(s => s.nodes[id], shallow)`).
2. **`transientSlice` (High-Frequency Ephemeral State):**
   * Stores active drag coordinates, candidate connection line hover validation state (`valid | invalid_type | cycle_detected`), and marquee selection boxes.
   * Excluded completely from persistence and undo/redo history.
3. **`historySlice` (Command-Pattern Undo/Redo Stack):**
   * Stores immutable structural deltas (`past: GraphSnapshot[]`, `future: GraphSnapshot[]`, max depth `50`).
   * **Drag Coalescing:** When `onNodeDragStart` fires, a pre-drag snapshot is captured in memory. During 60fps `onNodeDrag` events, only `transientSlice` updates. Only on `onNodeDragStop` is a single entry pushed to `past[]`.
4. **`executionSlice` (Streaming Telemetry State):**
   * Keyed by `nodeId`: `{ status: 'idle' | 'queued' | 'running' | 'retrying' | 'success' | 'error', streamedTokens: string, durationMs: number, tokenUsage: TokenStats, outputPreview: unknown }`.
   * Token chunks are buffered via `requestAnimationFrame` (flushing every ~32ms) so high-speed LLM streams (100+ tokens/sec) never choke React's main thread.

### 5.2 Client-Side Graph Algorithms

* **Incremental Cycle Detection (DFS Reachability):** Before committing an edge `(u -> v)`, run a bounded Depth-First Search starting from `v` following outgoing edges. If `u` is reachable from `v`, reject the connection immediately with visual feedback (`"Cycle detected: workflows must be acyclic"`).
* **Auto-Layout Engine (Dagre / ELKjs Web Worker):** Auto-formatting large graphs runs inside a dedicated Web Worker so layout calculation never blocks UI interaction.
* **Keyboard Shortcut & Command Palette Engine:** Supports `Cmd/Ctrl + Z` (Undo), `Cmd/Ctrl + Shift + Z` (Redo), `Cmd/Ctrl + D` (Duplicate subgraph with remapped IDs), `Backspace` (Delete selected nodes + cascade-clean dangling edges), and `Cmd/Ctrl + Enter` (Execute workflow).

---

## 6. Backend API Gateway & Realtime Multiplexer (Node.js + TypeScript)

The Node.js tier acts as the control plane and streaming proxy between the browser and the Python AI runtime:

### 6.1 Core Responsibilities

* **Authentication & Tenant Isolation:** Validates session JWTs or workspace API keys (`sk_live_...`), injecting `tenant_id` into every PostgreSQL query (backed by Row-Level Security policies).
* **Optimistic Concurrency Control (OCC):** Every workflow save includes `expectedVersion`. If two tabs edit the same workflow concurrently, PostgreSQL rejects stale writes with `409 Conflict`, prompting a clean diff resolution.
* **SSE Stream Multiplexing:**
  1. Client triggers `POST /api/v1/workflows/:id/runs` with input payload and current graph snapshot.
  2. Node.js creates an `execution_runs` record (`status = 'pending'`), dispatches the job to the Python execution runtime, and returns `{ runId, streamUrl }`.
  3. Client opens `EventSource('/api/v1/runs/:runId/stream')`.
  4. Node.js subscribes to Redis channel `run_events:{runId}` and forwards structured SSE frames to the browser with heartbeat pings (`: keepalive

` every 15s) and `Last-Event-ID` replay support on reconnect.

---

## 7. AI Execution & Agent Orchestration Engine (Python + FastAPI)

The Python runtime executes the compiled DAG asynchronously with strict schema enforcement and self-healing agent loops.

### 7.1 Topological Wave Execution Pipeline

```
[WorkflowIR JSON]
       |
       v
1. Graph Validator & Compiler
   - Verify acyclic property (Kahn's Algorithm in-degree check)
   - Validate all required input ports have incoming edges or default values
   - Resolve workspace secrets (API keys) into ephemeral memory context
       |
       v
2. Topological Layer Grouping (Execution Waves)
   - Wave 0: Nodes with in-degree == 0 (Triggers / Constants)
   - Wave 1: Nodes whose dependencies are all in Wave 0 (executed concurrently via asyncio.gather)
   - Wave N: Downstream nodes unblocked as parent waves complete
       |
       v
3. Conditional Branch Pruning
   - When a Router node outputs `false` on branch B, mark all nodes exclusively reachable
     from branch B as `SKIPPED` without executing them.
       |
       v
4. Event Emission (Redis Stream -> Node.js SSE -> React Canvas)
   - Emit `node:start`, `node:token`, `node:tool_call`, `node:retry`, `node:complete`, `node:error`
```

### 7.2 Structured Output & Self-Healing Validation Loop

To prevent downstream node crashes caused by malformed LLM responses, every AI node runs inside a deterministic validation wrapper:

```
+-----------------------------------------------------------------------+
|                    AI NODE EXECUTION & REPAIR LOOP                    |
|                                                                       |
|  1. Render Prompt Template (inject upstream port variables safely)    |
|  2. Call LLM Provider with JSON Schema / Tool Definitions             |
|  3. Validate response payload against node's Pydantic / JSON Schema   |
|       |                                                               |
|       +--- [VALID] ---> Emit `node:complete` & pass to downstream     |
|       |                                                               |
|       +--- [INVALID & attempt < maxRetries]                           |
|               |                                                       |
|               v                                                       |
|         4. Emit `node:retry` telemetry event to canvas                |
|         5. Append exact Pydantic validation error + invalid JSON      |
|            to message history ("Fix schema errors: missing field X")  |
|         6. Re-invoke LLM (loop back to Step 2)                        |
|       |                                                               |
|       +--- [INVALID & attempt == maxRetries]                          |
|               |                                                       |
|               v                                                       |
|         7. Fail node cleanly (`node:error`), halt dependent branch,   |
|            and preserve partial trace in PostgreSQL for inspection    |
+-----------------------------------------------------------------------+
```

### 7.3 Bounded Tool-Calling Agent Loop

For `ai.structured_agent` nodes connected to `tool` nodes (HTTP API caller, PostgreSQL Vector Retriever, Python Sandbox Calculator):

* **Iteration Guardrail:** Enforces `maxToolIterations` (default `6`) and a per-run token/cost ceiling to prevent infinite agent loops.
* **Parallel Tool Dispatch:** When the model emits multiple independent tool calls in one turn, Python executes them concurrently via `asyncio.gather` with per-tool timeouts (`10s`).
* **Full Trace Capture:** Every thought, tool invocation argument, tool response, and latency measurement is recorded in `agentTrace` so the user can inspect the exact decision chain on the canvas.

---

## 8. Database Schema Design (PostgreSQL 16)

PostgreSQL serves as the unified store for relational tenant data, versioned workflow graphs (`JSONB`), execution telemetry, and `pgvector` RAG embeddings.

```sql
-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE EXTENSION IF NOT EXISTS "vector";

-- 1. Multi-Tenant Workspaces
CREATE TABLE workspaces (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    slug TEXT UNIQUE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Workflows (Logical Container)
CREATE TABLE workflows (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT,
    current_version INT NOT NULL DEFAULT 1,
    published_version INT,
    is_archived BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Immutable Workflow Snapshots (Enables instant rollback & reproducible runs)
CREATE TABLE workflow_versions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    version_number INT NOT NULL,
    graph_ir JSONB NOT NULL,
    checksum TEXT NOT NULL,
    created_by UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workflow_id, version_number)
);

-- 4. Execution Runs
CREATE TABLE execution_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    version_number INT NOT NULL,
    trigger_type TEXT NOT NULL CHECK (trigger_type IN ('manual_canvas', 'api_webhook', 'replay')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled')),
    input_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    output_payload JSONB,
    total_tokens INT NOT NULL DEFAULT 0,
    total_cost_usd NUMERIC(10, 6) NOT NULL DEFAULT 0,
    duration_ms INT,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Per-Node Execution Telemetry & Replay Cache
CREATE TABLE node_execution_logs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id UUID NOT NULL REFERENCES execution_runs(id) ON DELETE CASCADE,
    node_id TEXT NOT NULL,
    node_type TEXT NOT NULL,
    wave_index INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'retrying', 'success', 'error', 'skipped')),
    attempt_count INT NOT NULL DEFAULT 1,
    input_data JSONB,
    output_data JSONB,
    error_detail JSONB,
    prompt_tokens INT DEFAULT 0,
    completion_tokens INT DEFAULT 0,
    latency_ms INT,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

-- 6. RAG Knowledge Base Embeddings (pgvector)
CREATE TABLE knowledge_chunks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    document_name TEXT NOT NULL,
    chunk_index INT NOT NULL,
    content TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    embedding vector(1536) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Performance Indexes
CREATE INDEX idx_workflows_workspace ON workflows(workspace_id) WHERE is_archived = FALSE;
CREATE INDEX idx_runs_workflow_created ON execution_runs(workflow_id, created_at DESC);
CREATE INDEX idx_node_logs_run ON node_execution_logs(run_id, wave_index);
CREATE INDEX idx_knowledge_embedding_hnsw ON knowledge_chunks USING hnsw (embedding vector_cosine_ops);
```

---

## 9. End-to-End Lifecycle Workflows

### 9.1 Workflow 1: Interactive Graph Editing & Undo/Redo Lifecycle

```
User Drags Node / Connects Port / Edits Inspector Field
       |
       +--> [High-Frequency Drag] -> Mutate `transientSlice` only (60fps, zero history noise)
       |        |
       |        +--> On MouseUp -> Commit final coordinates to `graphSlice` + push 1 snapshot to `historySlice`
       |
       +--> [Edge Connection] -> Run DFS Cycle Check + Port DataType Check
       |        |
       |        +--> Valid -> Add edge to `graphSlice` + push snapshot to `historySlice`
       |        +--> Invalid -> Reject edge + render inline tooltip reason on target port
       |
       +--> [Auto-Save Debounce (1200ms)] -> PUT /api/v1/workflows/:id (with `expectedVersion`)
                |
                +--> PostgreSQL increments `current_version`, inserts immutable `workflow_versions` row
```

### 9.2 Workflow 2: Live Streaming Execution & Replay Lifecycle

```
1. User clicks "Run Flow" (or sends POST to published `/api/v1/hooks/:workflowSlug`)
2. Node.js inserts `execution_runs` row & dispatches job to Python FastAPI worker
3. React opens SSE stream `/api/v1/runs/:runId/stream`
4. Python worker compiles DAG -> executes Wave 0..N concurrently:
     - Publishes `node:start`  -> Node border pulses blue on canvas
     - Publishes `node:token`  -> Tokens stream live into Node preview & Inspector drawer (rAF batched)
     - Publishes `node:retry`  -> Amber badge displays schema self-repair attempt
     - Publishes `node:output` -> Edge animates data transfer; green badge shows latency & token count
5. Python persists all `node_execution_logs` + final `execution_runs` status to PostgreSQL
6. Replay Mode: User clicks any historical run -> loads exact `workflow_versions.graph_ir` +
   hydrates `executionSlice` from `node_execution_logs` for step-by-step post-mortem inspection
```

### 9.3 Workflow 3: Subgraph Replay & Partial Re-Execution ("Run From Here")

1. User inspects a failed or suboptimal node `N_k` in a completed run and tweaks its prompt or model config.
2. User clicks **"Run From This Node"** on `N_k`.
3. Backend loads `output_data` from `node_execution_logs` for all upstream ancestor nodes `{N_0 ... N_{k-1}}` from the prior run.
4. Python runtime skips upstream LLM calls (zero redundant token cost), injects cached ancestor outputs into `N_k`'s input ports, and executes only the downstream subgraph `{N_k ... N_end}`.

---

## 10. Security, Sandboxing & Reliability Guardrails

| Threat / Failure Mode | Architectural Mitigation |
| :--- | :--- |
| **Untrusted Code / Expression Execution** | Custom transform or Python/JS code nodes execute inside isolated ephemeral sandboxes (restricted subprocess / V8 isolate with no network/filesystem access, strict CPU/memory caps, and 5s hard timeout). |
| **SSRF via HTTP Tool Nodes** | Outbound HTTP tool requests resolve DNS prior to connection and block private RFC-1918 IP ranges (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `169.254.169.254`). |
| **Secret Leakage in Graph JSON or Logs** | API keys and credentials are stored encrypted at rest (AES-256-GCM) in a dedicated secrets table; `graph_ir` stores only `secretRef` IDs, and log serializers redact secret patterns before persistence or SSE emission. |
| **LLM Rate Limits & Transient Failures** | Exponential backoff with jitter on `429`/`503` provider responses, per-workspace concurrency semaphores, and graceful cancellation via `AbortController` / `asyncio.Task.cancel()` when a user clicks "Stop Run". |
| **SSE Disconnects Mid-Run** | Every Redis Stream event carries a monotonic `event_id`; reconnecting clients pass `Last-Event-ID` to replay missed events from Redis before resuming live tailing. |

---

## 11. Engineering Tradeoffs & Architectural Decisions

1. **Why Dual-Runtime (Node.js BFF + Python AI Worker) Instead of Monolithic Node.js?**
   * *Decision:* Keep TypeScript/Node.js for API gateway, auth, and high-concurrency SSE connection multiplexing, while running DAG execution and AI orchestration in Python FastAPI.
   * *Tradeoff:* Adds inter-service Redis messaging overhead (~2–5ms), but unlocks Python's native AI/Pydantic/data ecosystem without blocking the Node.js event loop during heavy schema validation, tokenization, or embedding generation.
2. **Why PostgreSQL JSONB + Normalized Logs Instead of a Graph Database (Neo4j)?**
   * *Decision:* Store `graph_ir` as versioned `JSONB` snapshots alongside relational `execution_runs` and `node_execution_logs`.
   * *Tradeoff:* Workflows are small-to-medium DAGs (typically 5–100 nodes) loaded and saved atomically as complete versioned documents. PostgreSQL provides ACID transactions across workflow versions, execution logs, and `pgvector` embeddings with zero extra infrastructure.
3. **Why Normalized Client Store + Transient Slice Over Raw React Flow Internal State?**
   * *Decision:* Own the canonical graph in Zustand (`nodesById` / `edgesById`) and project into `@xyflow/react`.
   * *Tradeoff:* Requires bidirectional sync adapters, but guarantees deterministic undo/redo snapshots, O(1) node status updates during token streaming, and clean separation between transient 60fps drag coordinates and persisted graph state.
