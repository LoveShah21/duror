import json
import statistics
from dataclasses import dataclass
from typing import Tuple, Dict, Any, List
from duror_worker.llm.client import LlmClient

class FlakyEvalError(Exception):
    """Raised when LLM judge scores do not reach consensus."""
    pass

@dataclass
class LLMJudgeConfig:
    model: str              # exact version: gpt-4o-mini-2024-07-18
    temperature: float      # 0.0
    run_count: int          # 3
    require_consensus: bool # True
    consensus_threshold: float  # 0.15 — max acceptable range
    prompt_template: str

class LLMJudgeScorer:
    def __init__(self, llm_client: LlmClient = None):
        self.llm_client = llm_client or LlmClient()

    def score(
        self,
        config: LLMJudgeConfig,
        input_data: dict,
        output_data: dict,
        task_description: str,
        criteria_text: str,
    ) -> Tuple[float, dict]:
        if isinstance(output_data, dict) and "result" in output_data and isinstance(output_data["result"], dict):
            output_data = {**output_data, **output_data["result"]}

        scores = []
        reasonings = []
        all_flags = []
        total_cost = 0.0

        for i in range(config.run_count):
            # Compute process-independent, deterministic seed based on content + index
            # Wait, standard hash() is salted. To ensure we have deterministic seed across restarts:
            # We can use hashlib.md5 to compute a deterministic seed!
            import hashlib
            seed_str = json.dumps(output_data, sort_keys=True) + str(i)
            seed = int(hashlib.md5(seed_str.encode("utf-8")).hexdigest(), 16) % (2**31)

            # Format the prompt with double curly brace placeholders
            prompt = config.prompt_template
            prompt = prompt.replace("{{input_json}}", json.dumps(input_data))
            prompt = prompt.replace("{{output_json}}", json.dumps(output_data))
            prompt = prompt.replace("{{task_description}}", task_description)
            prompt = prompt.replace("{{criteria_text}}", criteria_text)

            # Call OpenAI API
            response = self.llm_client.chat_completion(
                model=config.model,
                messages=[{"role": "user", "content": prompt}],
                temperature=config.temperature,
                seed=seed,
                response_format={"type": "json_object"}
            )
            total_cost += response.get("cost_usd", 0.0)

            content = response["content"].strip()
            # Clean up markdown code blocks if any
            if content.startswith("```json"):
                content = content[7:]
            if content.endswith("```"):
                content = content[:-3]
            content = content.strip()

            result = json.loads(content)
            scores.append(float(result.get("score", 0.0)))
            reasonings.append(result.get("reasoning", ""))
            all_flags.extend(result.get("flags", []))

        # Take median of all scores
        median_score = float(statistics.median(scores))
        
        # Calculate variance as standard deviation if run_count > 1 else 0.0
        variance = float(statistics.stdev(scores)) if config.run_count > 1 else 0.0

        # Check for consensus
        score_range = max(scores) - min(scores)
        if config.require_consensus and score_range > config.consensus_threshold:
            raise FlakyEvalError(f"Judge scores not in consensus: {scores}, range={score_range:.3f}")

        metadata = {
            "scores": scores,
            "median": median_score,
            "variance": variance,
            "reasoning": reasonings[0] if reasonings else "",
            "flags": list(set(all_flags)),
            "judge_model_version": config.model,
            "flaky": False,
            "cost_usd": total_cost
        }

        return median_score, metadata
