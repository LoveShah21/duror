import time
import random
import datetime
import threading
import logging
import psycopg2
from typing import Optional
from dataclasses import dataclass
from enum import Enum

from duror_worker.eval.suite import EvalSuite
from duror_worker.eval.scorers.llm_judge import LLMJudgeScorer, LLMJudgeConfig, FlakyEvalError
from duror_worker.eval.scorers.deterministic import DeterministicScorer
from duror_worker.eval.aggregator import ScorerResult, EvalResult, aggregate_scores, write_eval_result_to_db
from duror_worker.metrics import EVAL_SCORE, EVAL_JUDGE_VARIANCE, EVAL_ERRORS
from duror_worker.telemetry import trace_eval_span

logger = logging.getLogger(__name__)

class StepStatus(str, Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"
    CANCELLED = "cancelled"

@dataclass
class StepRun:
    id: str
    workflow_run_id: str
    step_name: str
    step_type: str
    step_index: int
    status: StepStatus
    input_payload: dict
    output_payload: dict
    tenant_id: str

def run_all_scorers(
    suite: EvalSuite,
    input_payload: dict,
    output_payload: dict,
    workflow_name: str,
    step_name: str,
    tenant_id: str,
    workflow_run_id: str,
    step_run_id: str,
) -> EvalResult:
    eval_run_id = f"eval_{int(time.time())}"
    with trace_eval_span(eval_run_id, suite.name, suite.version) as span:
        scorer_results = []
        llm_scorer = LLMJudgeScorer()
        det_scorer = DeterministicScorer()
        tc_cost = 0.0
        judge_model = "unknown"
        flaky = False

        for s_config in suite.scorers:
            if s_config.type == "llm_judge" and s_config.llm_judge:
                judge_model = s_config.llm_judge.model
                try:
                    config = LLMJudgeConfig(
                        model=s_config.llm_judge.model,
                        temperature=s_config.llm_judge.temperature,
                        run_count=s_config.llm_judge.run_count,
                        require_consensus=s_config.llm_judge.require_consensus,
                        consensus_threshold=s_config.llm_judge.consensus_threshold,
                        prompt_template=s_config.llm_judge.prompt_template
                    )
                    score, metadata = llm_scorer.score(
                        config=config,
                        input_data=input_payload,
                        output_data=output_payload,
                        task_description=f"Evaluate step execution for {step_name}",
                        criteria_text="Verify correctness of the output based on the input."
                    )
                    tc_cost += metadata.get("cost_usd", 0.0)
                    
                    # Set OTel span attributes for LLM judge
                    span.set_attribute("eval.scorer.llm_judge.score", score)
                    if metadata.get("variance") is not None:
                        EVAL_JUDGE_VARIANCE.labels(
                            workflow_name=workflow_name,
                            step_name=step_name,
                            eval_suite_name=suite.name,
                            tenant_id=tenant_id
                        ).observe(metadata["variance"])
                    
                    scorer_results.append(ScorerResult(
                        scorer_type="llm_judge",
                        weight=s_config.weight,
                        score=score,
                        passed=score >= suite.pass_threshold,
                        metadata=metadata
                    ))
                except FlakyEvalError as fe:
                    flaky = True
                    raise fe
            elif s_config.type == "deterministic" and s_config.checks:
                checks_dict = [c.model_dump() for c in s_config.checks]
                score, details = det_scorer.score(checks_dict, output_payload)
                span.set_attribute("eval.scorer.deterministic.score", score)
                scorer_results.append(ScorerResult(
                    scorer_type="deterministic",
                    weight=s_config.weight,
                    score=score,
                    passed=score >= suite.pass_threshold,
                    metadata={"checks": details}
                ))

        weighted_score = aggregate_scores(scorer_results)
        passed = weighted_score >= suite.pass_threshold

        # Set final OTel span attributes on eval_span
        span.set_attribute("eval.total_score", weighted_score)
        span.set_attribute("eval.judge_model_version", judge_model)
        span.set_attribute("eval.passed", passed)

        EVAL_SCORE.labels(
            workflow_name=workflow_name,
            step_name=step_name,
            eval_suite_name=suite.name,
            tenant_id=tenant_id
        ).observe(weighted_score)

        return EvalResult(
            test_case_id="online_eval",
            workflow_run_id=workflow_run_id,
            step_run_id=step_run_id,
            scorer_results=scorer_results,
            weighted_score=weighted_score,
            passed=passed,
            duration_ms=0.0,
            cost_usd=tc_cost,
            judge_model_version=judge_model,
            flaky=flaky,
            created_at=datetime.datetime.now(datetime.timezone.utc)
        )

class OnlineEvalSampler:
    def __init__(self, db_url: str):
        self.db_url = db_url

    def should_eval(
        self,
        step_run: StepRun,
        suite: EvalSuite,
    ) -> bool:
        if step_run.status == StepStatus.FAILED:
            return random.random() < suite.failure_sample_rate
        return random.random() < suite.sample_rate

    def eval_and_store(
        self,
        step_run: StepRun,
        suite: EvalSuite,
        workflow_name: str,
    ) -> Optional[EvalResult]:
        if not self.should_eval(step_run, suite):
            return None

        # Execute inline to allow synchronous return but wrap in a background thread for non-blocking worker Advance
        # Wait, inside executor.py execution loop, we will start a background thread to call this
        # so it doesn't block the execution!
        try:
            eval_res = run_all_scorers(
                suite=suite,
                input_payload=step_run.input_payload,
                output_payload=step_run.output_payload,
                workflow_name=workflow_name,
                step_name=step_run.step_name,
                tenant_id=step_run.tenant_id,
                workflow_run_id=step_run.workflow_run_id,
                step_run_id=step_run.id
            )
            conn = psycopg2.connect(self.db_url)
            try:
                write_eval_result_to_db(conn, step_run.id, eval_res)
                conn.commit()
            finally:
                conn.close()
            return eval_res
        except Exception as e:
            logger.error(f"Online evaluation error: {e}")
            EVAL_ERRORS.labels(
                workflow_name=workflow_name,
                step_name=step_run.step_name,
                error_type=type(e).__name__,
                tenant_id=step_run.tenant_id
            ).inc()
            return None
