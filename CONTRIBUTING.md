# Contributing to Duror

Thank you for contributing to Duror! This guide outlines developer workflows, environment setup, testing procedures, and best practices for extending the engine.

---

## 1. Environment Setup

To set up a local development environment:

### Prerequisites
- **Node.js** v18+ (for orchestrator)
- **Python** 3.10+ (for workers and CLI)
- **Docker & Docker Compose** (for backing infrastructure: Postgres, Redis, Jaeger, Prometheus)

### Step 1: Clone and Start Infrastructure
```bash
docker-compose up -d
```
This spins up:
- PostgreSQL on port `5432`
- Redis on port `6379`
- Jaeger OTLP on port `16686` (UI) and `4317`/`4318` (OTLP ingestion)
- Prometheus on port `9090`

### Step 2: Set Up Environment Variables
Create a `.env` file in the root directory:
```ini
DATABASE_URL=postgresql://duror:duror_password@localhost:5432/duror
REDIS_URL=redis://localhost:6379
ORCHESTRATOR_URL=http://localhost:3000
METRICS_PORT=9090
```

### Step 3: Initialize Orchestrator (TypeScript)
```bash
cd orchestrator
npm install
npm run dev
```

### Step 4: Initialize Worker (Python)
In a new terminal window:
```bash
cd worker
python -m venv .venv
source .venv/bin/activate  # Or .venv\Scripts\activate on Windows
pip install -e .[dev]
```

---

## 2. Developer Workflows

### How to Run Tests
Duror uses `pytest` for Python worker unit and integration tests.
```bash
cd worker
pytest
```
To run tests with full logging output:
```bash
pytest -s -vv
```

### How to Run the Offline Evaluation CLI
Duror's offline evaluation runner executes configured test suites against workflow runs to verify quality and score metrics.
Run the evaluation suite:
```bash
duror eval run --suite customer_support_v1 --definition customer_support_escalation --version 1.0.0
```
This will exit with code `0` if all test cases pass and scores exceed thresholds, or `1` on failure, surfacing flaky LLM evaluations and errors.

### How to Run Chaos Tests
Chaos tests validate worker resilience, outbox delivery, and automatic checkpoint-based crash recovery.
```bash
python scripts/chaos_test.py --worker-pid-file worker.pid --worker-cmd "python worker/duror_worker/main.py"
```
The chaos harness launches workflows, forcefully kills worker processes mid-step via `SIGKILL`, respawns them, and asserts that 100% of workflows complete successfully with **zero duplicate outbox tool deliveries** and **zero orphaned checkpoints**.

---

## 3. Extending Duror: Adding a New Tool

All custom tool bindings are registered inside `worker/duror_worker/tools/`.

### Step 1: Create the Tool Logic
Create a new file under `worker/duror_worker/tools/` or add to an existing module (e.g., `worker/duror_worker/tools/my_new_tool.py`):

```python
from typing import Dict, Any
from duror_worker.tools.base import BaseTool

class SendSlackMessageTool(BaseTool):
    """
    Sends a message to a Slack channel.
    """
    
    def name(self) -> str:
        return "send_slack"

    def is_idempotent(self) -> bool:
        # Crucial: Declare if this tool has side-effects.
        # Non-idempotent tools are routed through the Resilient Outbox.
        return False

    def execute(self, arguments: Dict[str, Any]) -> Dict[str, Any]:
        channel = arguments.get("channel")
        message = arguments.get("message")
        
        if not channel or not message:
            raise ValueError("Both 'channel' and 'message' arguments are required.")
            
        # Simulate Slack API call
        print(f"[SLACK] Sending to {channel}: {message}")
        
        return {
            "success": True,
            "timestamp": "2026-05-25T12:00:00Z"
        }
```

### Step 2: Register the Tool
Register the new tool in `worker/duror_worker/tools/registry.py`:

```python
from duror_worker.tools.registry import tool_registry
from duror_worker.tools.my_new_tool import SendSlackMessageTool

# Register instance
tool_registry.register(SendSlackMessageTool())
```

### Step 3: Reference in DSL Workflows
You can now reference your tool directly in the YAML workflow definition DSL under `type: tool_step`:

```yaml
  - name: notify_team
    type: tool_step
    tool_identifier: send_slack
    arguments:
      channel: "#escalations"
      message: "Alert: Customer support request escalated!"
    checkpoint_boundary: true
```
