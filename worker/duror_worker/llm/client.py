import os
import yaml
import time
import json
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple
from openai import OpenAI
from duror_worker.telemetry import trace_llm_call

PRICING_PATH = Path(__file__).parent.parent / "config" / "pricing.yaml"

def load_pricing_config() -> dict:
    """Load pricing coefficients from config file."""
    try:
        with open(PRICING_PATH, "r") as f:
            return yaml.safe_load(f)
    except Exception as e:
        print(f"Warning: Failed to load pricing config: {e}")
        return {}

def estimate_cost(
    model: str,
    input_tokens: int,
    output_tokens: int,
    provider: Optional[str] = None,
) -> float:
    """
    Estimate USD cost for an LLM call.
    """
    try:
        pricing = load_pricing_config()
    except Exception:
        return 0.0

    if provider is None:
        if model.startswith("gpt-") or model.startswith("text-"):
            provider = "openai"
        elif model.startswith("claude-"):
            provider = "anthropic"
        else:
            return 0.0

    provider_pricing = pricing.get(provider)
    if not provider_pricing:
        return 0.0

    model_pricing = provider_pricing.get(model)
    if not model_pricing:
        model_pricing = provider_pricing.get("default")
        if not model_pricing:
            return 0.0

    input_cost = (input_tokens / 1000) * model_pricing.get("input_usd_per_1k", 0.0)
    output_cost = (output_tokens / 1000) * model_pricing.get("output_usd_per_1k", 0.0)

    return input_cost + output_cost

class LlmClient:
    def __init__(self, api_key: Optional[str] = None, base_url: Optional[str] = None):
        # We default to standard environment variables if not passed explicitly
        self.api_key = api_key or os.getenv("OPENAI_API_KEY")
        self.base_url = base_url or os.getenv("OPENAI_BASE_URL")
        
        # Initialize OpenAI client
        self.client = OpenAI(
            api_key=self.api_key or "mock-key-for-testing",
            base_url=self.base_url
        )

    def chat_completion(
        self,
        model: str,
        messages: List[Dict[str, str]],
        temperature: float = 0.7,
        max_tokens: Optional[int] = None,
        top_p: Optional[float] = None,
        provider: Optional[str] = None,
        seed: Optional[int] = None,
        response_format: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Execute a chat completion call with OpenTelemetry tracing and cost estimation.
        """
        inferred_provider = provider
        if inferred_provider is None:
            if model.startswith("gpt-") or model.startswith("text-"):
                inferred_provider = "openai"
            elif model.startswith("claude-"):
                inferred_provider = "anthropic"
            else:
                inferred_provider = "openai_compatible"

        with trace_llm_call(
            provider_name=inferred_provider,
            model=model,
            temperature=temperature,
            max_tokens=max_tokens,
            top_p=top_p
        ) as span:
            # Add inputs as trace events for visibility
            for msg in messages:
                role = msg.get("role", "user")
                content = msg.get("content", "")
                if role == "user":
                    span.add_event("gen_ai.user.message", {
                        "content": content[:2000],
                        "role": "user"
                    })
                else:
                    span.add_event("gen_ai.assistant.message", {
                        "content": content[:2000],
                        "role": "assistant"
                    })

            # Call API
            kwargs = {
                "model": model,
                "messages": messages,
                "temperature": temperature
            }
            if max_tokens is not None:
                kwargs["max_tokens"] = max_tokens
            if top_p is not None:
                kwargs["top_p"] = top_p
            if seed is not None:
                kwargs["seed"] = seed
            if response_format is not None:
                kwargs["response_format"] = response_format

            try:
                if model == "mock-gpt-4o-mini" or model.startswith("mock-"):
                    import random
                    import re
                    # Sleep 50-200ms to simulate real latency
                    time.sleep(random.uniform(0.05, 0.20))
                    
                    class MockChoice:
                        class MockMessage:
                            def __init__(self, content):
                                self.role = "assistant"
                                self.content = content
                        def __init__(self, content):
                            self.message = self.MockMessage(content)
                            self.finish_reason = "stop"
                            self.index = 0

                    class MockUsage:
                        def __init__(self):
                            self.prompt_tokens = 15
                            self.completion_tokens = 20
                            self.total_tokens = 35

                    prompt_content = messages[-1]["content"]
                    is_judge_call = "Criteria" in prompt_content or "evaluator" in prompt_content or "score" in prompt_content

                    if is_judge_call:
                        # Extract benchmark index if present
                        benchmark_idx = None
                        match = re.search(r'(?:benchmark_index|index)":?\s*(\d+)', prompt_content, re.IGNORECASE)
                        if match:
                            benchmark_idx = int(match.group(1))
                        else:
                            match = re.search(r'(?:benchmark_index|index):\s*(\d+)', prompt_content, re.IGNORECASE)
                            if match:
                                benchmark_idx = int(match.group(1))
                        
                        # If benchmark_index % 200 == 0, make it flaky (non-consensus)
                        if benchmark_idx is not None and benchmark_idx % 200 == 0:
                            # Alternate scores to trigger non-consensus (range > 0.15)
                            # LLM Judge does 3 runs, seeds will be different.
                            score = 0.9 if (seed or 0) % 2 == 0 else 0.4
                            try:
                                import redis
                                r = redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379"))
                                r.incr("duror:benchmark:flaky_eval_count")
                            except Exception:
                                pass
                        else:
                            score = 0.95
                        
                        content_str = json.dumps({
                            "score": score,
                            "reasoning": f"Mock evaluator consensus score of {score}",
                            "flags": []
                        })
                    else:
                        benchmark_idx = None
                        match = re.search(r'(?:benchmark_index|index)":?\s*(\d+)', prompt_content, re.IGNORECASE)
                        if match:
                            benchmark_idx = int(match.group(1))
                        else:
                            match = re.search(r'(?:benchmark_index|index):\s*(\d+)', prompt_content, re.IGNORECASE)
                            if match:
                                benchmark_idx = int(match.group(1))

                        if "Summarize" in prompt_content and benchmark_idx is not None and benchmark_idx % 100 == 0:
                            import signal
                            import sys
                            print(f"[CHAOS] Worker PID {os.getpid()} self-killing (SIGKILL) mid-step-2 for benchmark_index {benchmark_idx}", flush=True)
                            # Flush all outputs before terminating
                            sys.stdout.flush()
                            sys.stderr.flush()
                            os.kill(os.getpid(), signal.SIGKILL)
                            sys.exit(1) # fallback

                        content_str = "positive" if "Classify" in prompt_content else "Summarized content from mock gpt-4o-mini."

                    class MockResponse:
                        def __init__(self):
                            self.id = "chatcmpl-mock-12345"
                            self.object = "chat.completion"
                            self.created = int(time.time())
                            self.model = model
                            self.choices = [MockChoice(content_str)]
                            self.usage = MockUsage()
                    
                    response = MockResponse()
                else:
                    response = self.client.chat.completions.create(**kwargs)
            except Exception as e:
                span.record_exception(e)
                raise e

            # Extract output
            choice = response.choices[0]
            output_content = choice.message.content or ""
            finish_reason = choice.finish_reason or "stop"
            response_id = getattr(response, "id", "")

            # Get token usage
            usage = getattr(response, "usage", None)
            if usage:
                input_tokens = usage.prompt_tokens
                output_tokens = usage.completion_tokens
                total_tokens = usage.total_tokens
            else:
                # Fallback token estimation
                input_text = "".join(m.get("content", "") for m in messages)
                input_tokens = len(input_text) // 4
                output_tokens = len(output_content) // 4
                total_tokens = input_tokens + output_tokens

            # Calculate cost
            response_model = getattr(response, "model", model)
            cost = estimate_cost(response_model, input_tokens, output_tokens, inferred_provider)

            # Record telemetry attributes
            span.set_attribute("gen_ai.usage.input_tokens", input_tokens)
            span.set_attribute("gen_ai.usage.output_tokens", output_tokens)
            span.set_attribute("gen_ai.usage.total_tokens", total_tokens)
            span.set_attribute("gen_ai.response.id", response_id)
            span.set_attribute("gen_ai.response.model", response_model)
            span.set_attribute("gen_ai.response.finish_reasons", [finish_reason])
            span.set_attribute("gen_ai.cost_usd", cost)

            span.add_event("gen_ai.assistant.message", {
                "content": output_content[:2000],
                "role": "assistant"
            })

            return {
                "content": output_content,
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": total_tokens,
                "cost_usd": cost,
                "model": model,
                "provider": inferred_provider,
                "finish_reason": finish_reason,
            }
