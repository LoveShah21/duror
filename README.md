# Duror: Resilient, Cost-Controlled Agentic Workflow Orchestration Engine

Duror is a production-grade, highly resilient agentic workflow orchestration engine designed to run, scale, and monitor complex GenAI and LLM agent workloads with strict cost ceilings, zero-drift state checkpointing, and absolute execution observability.

```mermaid
graph TD
    User(["User Client"]) -->|Register and Launch| Orchestrator["TypeScript Orchestrator / Fastify"]
    Orchestrator -->|State Updates| Postgres[("PostgreSQL DB")]
    Orchestrator -->|Enqueue Steps| Redis[("Redis Queue / BullMQ")]
    
    subgraph workers_pool ["Python Workers (Execution Pool)"]
        Worker1["Python Worker 1"]
        Worker2["Python Worker 2"]
    end
    
    Redis -->|Claim Steps| Worker1
    Redis -->|Claim Steps| Worker2
    
    Worker1 -->|Read/Write Checkpoints| Postgres
    Worker1 -->|Side-Effects Outbox| Postgres
    
    Worker1 -->|Trace Spans| Jaeger(["Jaeger OTLP Traces"])
    Worker1 -->|Metrics| Prometheus(["Prometheus Server"])
    
    Worker1 -->|Mock/Real LLM Calls| LLM["Large Language Models"]
```

## Core Features

- **Zero-Drift Resiliency**: Built-in state-checkpointing and database-backed outbox pattern ensure zero duplicate side-effects and perfect crash recovery under worker crash (SIGKILL).
- **Per-Workflow Cost Ceilings**: Strict cost policies that dynamically track and limit LLM spend, providing graceful aborts (`hard_fail` or `pause_needs_review`) and early warnings.
- **Smart Prompt Caching**: Step-level deterministic SHA-256 prompt caching that short-circuits LLM calls on identical inputs, reducing execution cost and latency to zero.
- **Full Observability**: Integrated OpenTelemetry tracing following GenAI semantic conventions, with Prometheus latency and spend metric counters.
- **In-Loop Evaluations**: Automated offline and online evaluation framework utilizing LLM-as-a-judge scorers and deterministic assertions.

---

## 📊 10k Production-Scale Benchmark Results

To validate the resilience, throughput, and correctness of the Duror engine under heavy concurrent loads and chaotic runtime environments, we executed a synthetic benchmark of **10,000 workflows** (30,000 individual step runs) under continuous crash injection (SIGKILL) and transient errors.

| Metric | Target / SLA | Benchmark Result | Status |
| :--- | :--- | :--- | :--- |
| **Workflows Launched** | 10,000 | **10,000** | 🟢 Passed |
| **Success Rate** | ≥ 99.5% | **100.0%** (10,000 / 10,000) | 🟢 Passed |
| **Crash Recovery (SIGKILL)** | 100% Auto-Resume | **100.0%** (100 / 100 crashed workers successfully resumed) | 🟢 Passed |
| **Deduplicated Outbox Deliveries** | 0 Duplicates | **0** duplicate side-effect deliveries | 🟢 Passed |
| **Orphaned Checkpoints** | 0 Orphans | **0** orphaned checkpoints | 🟢 Passed |
| **Cost Ceiling Enforcement** | Auto-Abort | ✅ Graceful abort on exceeding workflow spend limits | 🟢 Passed |
| **Average Cost per Workflow** | Cost Optimized | **$0.0001099 USD** ($1.099 total spend for 10k runs) | 🟢 Passed |
| **Mean Evaluation Score** | Score ≥ 0.85 | **0.9488** (3,133 automated online eval samples) | 🟢 Passed |

### 📈 Execution Latency Profile
- **p50 (Median) Latency**: 4,538.09 seconds (~75.6 minutes total lifespan)
- **p95 Latency**: 4,556.92 seconds
- **p99 Latency**: 4,558.57 seconds

> Full benchmark logs and results are stored in [`benchmark_results/`](./benchmark_results/) and detailed in the [Section 12 of the Architecture Guide](./docs/ARCHITECTURE.md).



## Tech Stack

| Component | Technology | Description |
| :--- | :--- | :--- |
| **Orchestrator** | Node.js, TypeScript, Fastify | Fast, lightweight REST API & state transition engine |
| **Worker Pool** | Python 3.10+, Psycopg2 | Scalable polling worker pool for heavy agent execution |
| **Queueing** | Redis, BullMQ | High-throughput, distributed step-level execution queues |
| **Database** | PostgreSQL | Source of truth for state checkpoints, runs, outbox, and prompt cache |
| **Telemetry** | OpenTelemetry, Jaeger, Prometheus | Full-stack execution tracing and operational metrics |

---

## Project Structure

```
duror/
├── .evals/                 # Evaluation suite YAML files
├── docs/                   # Advanced architecture and developer narratives
│   └── ARCHITECTURE.md     # In-depth architectural blueprint
│   └── RESUME_NARRATIVE.md  # Interview talking points and metrics
├── orchestrator/           # Fastify + TypeScript Orchestration Engine
│   ├── src/
│   │   ├── api/            # API routes and controllers
│   │   ├── db/             # PostgreSQL client
│   │   ├── jobs/           # Stale-worker detection and janitorial loops
│   │   └── state-machine/  # Workflow interpreter and transition logic
│   └── workflows/          # YAML workflow definition templates
├── worker/                 # Python Execution Worker
│   ├── duror_worker/
│   │   ├── eval/           # Evaluation scorers and sampler logic
│   │   ├── llm/            # LLM clients and token pricing configurations
│   │   ├── tools/          # Extensible tool binding registry (file, http, echo)
│   │   ├── executor.py     # Main step execution, checkpointing, and caching loop
│   │   └── outbox.py       # Resilient Outbox pattern relayer
│   └── tests/              # Python Pytest unit and integration test suites
├── scripts/                # Verification, benchmark, and chaos inject scripts
│   └── benchmark_10k.py    # 10,000 runs chaos validation script
└── migrations/             # Sequential Flyway-style SQL schema migrations
```

---

## Quick Start

Get Duror up and running locally in under 10 minutes with Docker Compose.

### 1. Launch the Infrastructure
From the project root, launch PostgreSQL, Redis, Jaeger, and Prometheus:
```bash
docker-compose up -d
```

### 2. Set Up Environment Variables
Create a `.env` file in the root directory (based on `.env.example`):
```ini
DATABASE_URL=postgresql://duror:duror_password@localhost:5432/duror
REDIS_URL=redis://localhost:6379
ORCHESTRATOR_URL=http://localhost:3000
METRICS_PORT=9090
OPENAI_API_KEY=your-actual-api-key
```

### 3. Start the Orchestrator
```bash
cd orchestrator
npm install
npm run dev
```

### 4. Start the Worker
In a new terminal window:
```bash
cd worker
python -m venv .venv
source .venv/bin/activate  # Or .venv\Scripts\activate on Windows
pip install -e .
python duror_worker/main.py
```

### 5. Launch a Workflow Run
Submit a sample customer support workflow:
```bash
curl -X POST http://localhost:3000/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "workflow_name": "customer_support_escalation",
    "workflow_version": "1.0.0",
    "input_payload": {
      "text": "I need a refund for my order #1234",
      "customer_id": "cust_alice_99"
    }
  }'
```

### 6. View Traces in Jaeger
Open your browser and navigate to `http://localhost:16686` to explore complete trace diagrams, spans, and detailed GenAI semantics.

---

## Advanced Documentation

For deep-dives into the architecture, design choices, and developer workflows, refer to:
* **[Architecture Guide](file:///e:/duror/docs/ARCHITECTURE.md)**: Deep dive into the schemas, checkpoint recovery protocols, and outbox delivery guarantees.
* **[Contributing Guide](file:///e:/duror/CONTRIBUTING.md)**: Standard workflow for adding new tools, running test suites, and executing offline evaluations.
* **[Resume & Interview Talking Points](file:///e:/duror/docs/RESUME_NARRATIVE.md)**: Key metrics, system claims, and preparing for system design interviews.
