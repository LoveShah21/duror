from typing import Tuple

def generate_idempotency_key(workflow_run_id: str, step_name: str, attempt: int) -> str:
    """
    Generate idempotency key in the structure: {workflow_run_id}:{step_name}:{attempt}
    """
    return f"{workflow_run_id}:{step_name}:{attempt}"

def parse_idempotency_key(key: str) -> Tuple[str, str, int]:
    """
    Parse the idempotency key back into components.
    """
    parts = key.split(":")
    if len(parts) < 3:
        raise ValueError(f"Invalid idempotency key: {key}")
    # In case step_name contains colons, we take workflow_run_id (first) and attempt (last)
    workflow_run_id = parts[0]
    attempt = int(parts[-1])
    step_name = ":".join(parts[1:-1])
    return workflow_run_id, step_name, attempt
