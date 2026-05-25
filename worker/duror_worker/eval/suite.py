from typing import List, Dict, Any, Optional, Literal
from pydantic import BaseModel, Field, model_validator
import yaml

class LLMJudgeConfig(BaseModel):
    model: str
    temperature: float = 0.0
    run_count: int = 3
    require_consensus: bool = True
    consensus_threshold: float = 0.15
    prompt_template: str

class DeterministicCheck(BaseModel):
    field: str
    op: Literal["in", "eq", "gte", "lte", "gt", "lt", "type", "regex", "exists"]
    values: Optional[List[Any]] = None
    value: Optional[Any] = None

    @model_validator(mode="after")
    def validate_check_fields(self) -> "DeterministicCheck":
        op = self.op
        if op == "in" and self.values is None:
            raise ValueError("'in' operator requires 'values' list")
        if op in ["eq", "gte", "lte", "gt", "lt", "type", "regex"] and self.value is None:
            raise ValueError(f"'{op}' operator requires 'value'")
        return self

class ScorerConfig(BaseModel):
    type: Literal["llm_judge", "deterministic"]
    weight: float = 1.0
    llm_judge: Optional[LLMJudgeConfig] = None
    checks: Optional[List[DeterministicCheck]] = None

    @model_validator(mode="after")
    def validate_scorer_fields(self) -> "ScorerConfig":
        if self.type == "llm_judge":
            if self.llm_judge is None:
                raise ValueError("scorer of type 'llm_judge' requires 'llm_judge' configuration")
        elif self.type == "deterministic":
            if self.checks is None:
                raise ValueError("scorer of type 'deterministic' requires 'checks' list")
        return self

class TestCase(BaseModel):
    id: str
    name: str
    input: Dict[str, Any]
    expected: Optional[Dict[str, Any]] = None
    task_description: str
    criteria_text: str

class EvalSuite(BaseModel):
    name: str
    version: str
    sampler: str = "sample"
    sample_rate: float = 0.1
    failure_sample_rate: float = 1.0
    pass_threshold: float = 0.8
    alert_threshold: float = 0.9
    scorers: List[ScorerConfig] = Field(default_factory=list)
    test_cases: List[TestCase] = Field(default_factory=list)

    @classmethod
    def from_yaml(cls, path: str) -> "EvalSuite":
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        return cls.model_validate(data)
