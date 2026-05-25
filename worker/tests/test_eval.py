import pytest
import os
import json
from unittest.mock import MagicMock
from duror_worker.eval.suite import EvalSuite
from duror_worker.eval.scorers.llm_judge import LLMJudgeScorer, LLMJudgeConfig, FlakyEvalError
from duror_worker.eval.scorers.deterministic import DeterministicScorer
from duror_worker.eval.aggregator import ScorerResult, aggregate_scores

def test_eval_suite_parsing():
    suite_path = "e:/duror/.evals/customer_support_v1.yaml"
    assert os.path.exists(suite_path), "Sample eval suite YAML must exist"
    
    suite = EvalSuite.from_yaml(suite_path)
    assert suite.name == "customer_support_eval_suite"
    assert suite.version == "1.2.0"
    assert suite.sampler == "sample"
    assert suite.sample_rate == 0.1
    assert suite.pass_threshold == 0.8
    
    assert len(suite.scorers) == 2
    assert suite.scorers[0].type == "llm_judge"
    assert suite.scorers[0].weight == 1.5
    assert suite.scorers[0].llm_judge.model == "gpt-4o-mini-2024-07-18"
    
    assert suite.scorers[1].type == "deterministic"
    assert suite.scorers[1].weight == 0.5
    assert len(suite.scorers[1].checks) == 4
    
    assert len(suite.test_cases) == 2
    assert suite.test_cases[0].id == "tc001"
    assert suite.test_cases[0].input["customer_id"] == "cust_123"
    assert suite.test_cases[0].expected["classification"] == "small"

def test_deterministic_scorer():
    scorer = DeterministicScorer()
    
    checks = [
        {"field": "output.classification", "op": "in", "values": ["small", "medium", "large", "escalate"]},
        {"field": "output.confidence", "op": "gte", "value": 0.0},
        {"field": "output.confidence", "op": "lte", "value": 1.0},
        {"field": "output.requires_human_approval", "op": "type", "value": "boolean"},
        {"field": "output.missing_field", "op": "exists"}
    ]
    
    # 1. Successful output data
    output_ok = {
        "classification": "small",
        "confidence": 0.85,
        "requires_human_approval": False,
        "missing_field": "present"
    }
    score, details = scorer.score(checks, output_ok)
    assert score == 1.0
    for detail in details:
        assert detail["passed"] is True
        
    # 2. Failed operator check (classification not in allowed list)
    output_bad_class = {
        "classification": "huge",
        "confidence": 0.85,
        "requires_human_approval": False,
        "missing_field": "present"
    }
    score, details = scorer.score(checks, output_bad_class)
    assert score == 0.8  # 4/5 passed
    assert details[0]["passed"] is False
    
    # 3. Missing field fails check but does not raise exception
    output_missing = {
        "classification": "small",
        "confidence": 0.85,
        "requires_human_approval": False
        # missing_field is missing entirely
    }
    score, details = scorer.score(checks, output_missing)
    assert score == 0.8  # 4/5 passed
    assert details[4]["passed"] is False

def test_llm_judge_scorer_success():
    mock_llm_client = MagicMock()
    # Mock return values for run_count = 3
    mock_llm_client.chat_completion.side_effect = [
        {"content": json.dumps({"score": 0.9, "reasoning": "Correct classification", "flags": []}), "cost_usd": 0.01},
        {"content": json.dumps({"score": 0.85, "reasoning": "Mostly correct", "flags": []}), "cost_usd": 0.01},
        {"content": json.dumps({"score": 0.92, "reasoning": "Good output", "flags": []}), "cost_usd": 0.01}
    ]
    
    scorer = LLMJudgeScorer(llm_client=mock_llm_client)
    config = LLMJudgeConfig(
        model="gpt-4o-mini-2024-07-18",
        temperature=0.0,
        run_count=3,
        require_consensus=True,
        consensus_threshold=0.15,
        prompt_template="Input: {{input_json}}\nOutput: {{output_json}}"
    )
    
    score, metadata = scorer.score(
        config=config,
        input_data={"customer_id": "cust_123"},
        output_data={"classification": "small"},
        task_description="Classify refund request",
        criteria_text="Classification should be small for refunds under $50"
    )
    
    assert score == 0.9  # median of [0.85, 0.9, 0.92] is 0.9
    assert metadata["scores"] == [0.9, 0.85, 0.92]
    assert metadata["flaky"] is False
    assert metadata["judge_model_version"] == "gpt-4o-mini-2024-07-18"
    assert metadata["cost_usd"] == 0.03
    assert metadata["reasoning"] == "Correct classification"

def test_llm_judge_scorer_flaky():
    mock_llm_client = MagicMock()
    # Mock return values causing wide range: 0.95 - 0.7 = 0.25 (> 0.15 consensus_threshold)
    mock_llm_client.chat_completion.side_effect = [
        {"content": json.dumps({"score": 0.95, "reasoning": "Correct", "flags": []})},
        {"content": json.dumps({"score": 0.70, "reasoning": "Incorrect", "flags": []})},
        {"content": json.dumps({"score": 0.92, "reasoning": "Good", "flags": []})}
    ]
    
    scorer = LLMJudgeScorer(llm_client=mock_llm_client)
    config = LLMJudgeConfig(
        model="gpt-4o-mini-2024-07-18",
        temperature=0.0,
        run_count=3,
        require_consensus=True,
        consensus_threshold=0.15,
        prompt_template="Input: {{input_json}}\nOutput: {{output_json}}"
    )
    
    with pytest.raises(FlakyEvalError, match="Judge scores not in consensus"):
        scorer.score(
            config=config,
            input_data={"customer_id": "cust_123"},
            output_data={"classification": "small"},
            task_description="Classify refund request",
            criteria_text="Classification should be small for refunds under $50"
        )

def test_weighted_aggregator():
    scorer_results = [
        ScorerResult(scorer_type="llm_judge", weight=1.5, score=0.9, passed=True, metadata={}),
        ScorerResult(scorer_type="deterministic", weight=0.5, score=1.0, passed=True, metadata={})
    ]
    
    # weighted mean: (0.9 * 1.5 + 1.0 * 0.5) / 2.0 = (1.35 + 0.5) / 2.0 = 1.85 / 2.0 = 0.925
    weighted_score = aggregate_scores(scorer_results)
    assert abs(weighted_score - 0.925) < 1e-6
