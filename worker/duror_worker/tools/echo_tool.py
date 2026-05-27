import time
from typing import Dict, Any
from duror_worker.tools.registry import tool_registry, ToolClassification
from duror_worker.telemetry import trace_tool_call

@tool_registry.register("echo_tool", default_classification=ToolClassification.DETERMINISTIC_READ)
def echo_tool(**kwargs) -> Dict[str, Any]:
    """Echo tool that returns its arguments, supporting simulated timeouts."""
    with trace_tool_call(tool_name="echo_tool") as span:
        if kwargs.get("simulate_timeout") is True:
            # Sleep 35s to exceed worker heartbeat timeout
            time.sleep(35)
        return kwargs
