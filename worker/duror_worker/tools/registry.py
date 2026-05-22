from typing import Callable, Dict, Any, Optional

class ToolClassification:
    DETERMINISTIC_READ = "deterministic_read"
    NONDETERMINISTIC_READ = "nondeterministic_read"
    SIDE_EFFECTING = "side_effecting"

class Tool:
    def __init__(
        self,
        name: str,
        default_classification: str,
        func: Callable[..., Any]
    ):
        self.name = name
        self.default_classification = default_classification
        self.func = func

class ToolRegistry:
    def __init__(self):
        self._registry: Dict[str, Tool] = {}

    def register(self, name: str, default_classification: str) -> Callable:
        """Decorator to register a tool."""
        def decorator(func: Callable[..., Any]) -> Callable:
            self._registry[name] = Tool(name, default_classification, func)
            return func
        return decorator

    def get_tool(self, name: str) -> Optional[Tool]:
        return self._registry.get(name)

    def resolve_classification(
        self,
        tool_name: str,
        override_classification: Optional[str] = None
    ) -> str:
        """
        Resolution priority:
        1. Per-instance override (override_classification)
        2. Tool-level default from registry
        3. Fail safe -> SIDE_EFFECTING
        """
        if override_classification:
            return override_classification
        
        tool = self.get_tool(tool_name)
        if tool:
            return tool.default_classification
            
        return ToolClassification.SIDE_EFFECTING

    def execute(self, tool_name: str, **kwargs) -> Any:
        tool = self.get_tool(tool_name)
        if not tool:
            raise ValueError(f"Tool '{tool_name}' not found in registry")
        return tool.func(**kwargs)

# Global registry instance
tool_registry = ToolRegistry()
