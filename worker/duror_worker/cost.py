import yaml
from pathlib import Path
from typing import Optional

PRICING_PATH = Path(__file__).parent / "config" / "pricing.yaml"

def load_pricing_config() -> dict:
    with open(PRICING_PATH, "r") as f:
        return yaml.safe_load(f)

def estimate_cost(
    model: str,
    input_tokens: int,
    output_tokens: int,
    provider: Optional[str] = None,
) -> float:
    """
    Estimate USD cost for a model call.

    Parameters
    ----------
    model: str
        Model identifier (e.g., "gpt-4o", "claude-3-5-sonnet-20241022")
    input_tokens: int
        Number of input tokens
    output_tokens: int
        Number of output tokens
    provider: str | None
        Explicit provider ("openai", "anthropic", "openai_compatible").
        If None, inferred from model name patterns.

    Returns
    -------
    float
        Estimated cost in USD. Returns 0.0 if model/provider not found (graceful degradation).
    """
    try:
        pricing = load_pricing_config()
    except Exception:
        # If config missing or malformed, fail open to zero cost (observability still works)
        return 0.0

    # Infer provider if not given
    if provider is None:
        if model.startswith("gpt-") or model.startswith("text-"):
            provider = "openai"
        elif model.startswith("claude-"):
            provider = "anthropic"
        else:
            provider = "openai_compatible"

    # Get provider pricing table
    provider_pricing = pricing.get(provider)
    if not provider_pricing:
        return 0.0

    # Get model-specific pricing; fall back to provider default if defined
    model_pricing = provider_pricing.get(model)
    if not model_pricing:
        # Check for a "default" key in provider pricing (e.g., for openai_compatible)
        model_pricing = provider_pricing.get("default")
        if not model_pricing:
            return 0.0

    input_cost = (input_tokens / 1000.0) * model_pricing["input_usd_per_1k"]
    output_cost = (output_tokens / 1000.0) * model_pricing["output_usd_per_1k"]

    return input_cost + output_cost
