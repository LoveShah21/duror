import datetime
from dataclasses import dataclass
from typing import List

@dataclass
class ScorerResult:
    scorer_type: str        # llm_judge | deterministic
    weight: float
    score: float            # 0.0-1.0
    passed: bool            # score >= suite.pass_threshold
    metadata: dict

@dataclass  
class EvalResult:
    test_case_id: str
    workflow_run_id: str
    step_run_id: str
    scorer_results: List[ScorerResult]
    weighted_score: float   # sum(s.score * s.weight) / sum(s.weight)
    passed: bool            # weighted_score >= suite.pass_threshold
    duration_ms: float
    cost_usd: float         # cost of judge LLM calls only
    judge_model_version: str
    flaky: bool
    created_at: datetime.datetime

def aggregate_scores(scorer_results: List[ScorerResult]) -> float:
    total_weight = sum(r.weight for r in scorer_results)
    if total_weight == 0.0:
        return 0.0
    return sum(r.score * r.weight for r in scorer_results) / total_weight

def write_eval_result_to_db(conn, step_run_id: str, result: EvalResult):
    reasoning = "Deterministic evaluation completed."
    for r in result.scorer_results:
        if r.scorer_type == "llm_judge" and r.metadata.get("reasoning"):
            reasoning = r.metadata["reasoning"]
            break

    with conn.cursor() as cur:
        cur.execute("""
            UPDATE step_runs SET
                eval_score = %s,
                eval_passed = %s,
                eval_reasoning = %s,
                eval_judge_model = %s,
                eval_ran_at = %s
            WHERE id = %s;
        """, (
            result.weighted_score,
            result.passed,
            reasoning,
            result.judge_model_version,
            result.created_at,
            step_run_id
        ))
