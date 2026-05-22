import pytest
from duror_worker.llm.client import estimate_cost
from duror_worker.idempotency import generate_idempotency_key, parse_idempotency_key
from duror_worker.tools.registry import tool_registry, ToolClassification
from duror_worker.executor import render_template, render_value, evaluate_expression

def test_cost_estimation():
    # OpenAI gpt-4o: $0.005 input / 1k, $0.015 output / 1k
    # 2000 input, 1000 output -> 2.0 * 0.005 + 1.0 * 0.015 = 0.01 + 0.015 = 0.025
    cost = estimate_cost("gpt-4o", 2000, 1000)
    assert abs(cost - 0.025) < 1e-6

    # OpenAI gpt-4o-mini: $0.00015 input / 1k, $0.0006 output / 1k
    # 10000 input, 5000 output -> 10.0 * 0.00015 + 5.0 * 0.0006 = 0.0015 + 0.003 = 0.0045
    cost_mini = estimate_cost("gpt-4o-mini", 10000, 5000)
    assert abs(cost_mini - 0.0045) < 1e-6

    # Fallback to default/zero for unknown models
    cost_unknown = estimate_cost("unknown-model", 1000, 1000)
    assert cost_unknown == 0.0

def test_idempotency_keys():
    wf_id = "wf-123"
    step = "classify_support"
    attempt = 2
    
    key = generate_idempotency_key(wf_id, step, attempt)
    assert key == "wf-123:classify_support:2"
    
    r_wf, r_step, r_attempt = parse_idempotency_key(key)
    assert r_wf == wf_id
    assert r_step == step
    assert r_attempt == attempt

def test_template_rendering():
    context = {
        "inputs": {"customer_id": "cust_999"},
        "steps": {
            "get_status": {
                "output": {"status": "active", "tier": "gold"}
            }
        },
        "variables": {"prefix": "User"}
    }
    
    # Simple property lookup
    res = render_template("Hello {{ inputs.customer_id }}", context)
    assert res == "Hello cust_999"
    
    # Nested property lookup
    res_nested = render_template("Tier: {{ steps.get_status.output.tier }}", context)
    assert res_nested == "Tier: gold"
    
    # Missing property -> returns empty string
    res_missing = render_template("Age: {{ inputs.age }}", context)
    assert res_missing == "Age: "

def test_render_value():
    context = {"inputs": {"name": "Alice"}}
    args = {
        "greeting": "Hello {{ inputs.name }}",
        "nested": {"param": "{{ inputs.name }}"},
        "list": ["{{ inputs.name }}", 123]
    }
    rendered = render_value(args, context)
    assert rendered["greeting"] == "Hello Alice"
    assert rendered["nested"]["param"] == "Alice"
    assert rendered["list"] == ["Alice", 123]

def test_evaluate_expression():
    context = {
        "steps": {
            "check_refund": {
                "output": {"is_valid": True, "amount": 150}
            }
        }
    }
    
    # Boolean evaluations using JMESPath literal expressions
    assert evaluate_expression("steps.check_refund.output.is_valid == `true`", context) is True
    assert evaluate_expression("steps.check_refund.output.amount > `100`", context) is True
    assert evaluate_expression("steps.check_refund.output.amount < `50`", context) is False
    
    # Enforces exception if expression doesn't return boolean
    with pytest.raises(ValueError, match="must be bool"):
        evaluate_expression("steps.check_refund.output.amount", context)

    # Enforces rejection of comparing string 'true' / 'false'
    with pytest.raises(ValueError, match="Must use boolean literal"):
        evaluate_expression("steps.check_refund.output.is_valid == 'true'", context)

def test_tool_registry():
    # Verify built-in tools are registered
    assert tool_registry.get_tool("http_get") is not None
    assert tool_registry.get_tool("http_post") is not None
    assert tool_registry.get_tool("file_read") is not None
    assert tool_registry.get_tool("file_write") is not None
    
    # Verify classification resolution
    # http_get defaults to NONDETERMINISTIC_READ
    assert tool_registry.resolve_classification("http_get") == ToolClassification.NONDETERMINISTIC_READ
    # Override
    assert tool_registry.resolve_classification("http_get", ToolClassification.DETERMINISTIC_READ) == ToolClassification.DETERMINISTIC_READ
    # Non-existent falls back to SIDE_EFFECTING
    assert tool_registry.resolve_classification("non-existent") == ToolClassification.SIDE_EFFECTING
