import re
from typing import Tuple, List, Dict, Any
import jmespath

class DeterministicScorer:
    def score(
        self,
        checks: List[Dict[str, Any]],
        output_data: Dict[str, Any],
    ) -> Tuple[float, List[Dict[str, Any]]]:
        if not checks:
            return 1.0, []

        if isinstance(output_data, dict) and "result" in output_data and isinstance(output_data["result"], dict):
            output_data = {**output_data, **output_data["result"]}

        # Wrap output_data so "output.classification" searches inside {"output": output_data}
        data = {"output": output_data}
        passed_count = 0
        details = []

        for check in checks:
            field = check.get("field")
            op = check.get("op")
            expected_values = check.get("values")
            expected_value = check.get("value")

            # Search with JMESPath
            actual = jmespath.search(field, data)

            passed = False
            if op == "exists":
                passed = actual is not None
            elif actual is None:
                # Field missing, check fails
                passed = False
            else:
                try:
                    if op == "in":
                        passed = actual in (expected_values or [])
                    elif op == "eq":
                        passed = actual == expected_value
                    elif op == "gte":
                        passed = isinstance(actual, (int, float)) and actual >= expected_value
                    elif op == "lte":
                        passed = isinstance(actual, (int, float)) and actual <= expected_value
                    elif op == "gt":
                        passed = isinstance(actual, (int, float)) and actual > expected_value
                    elif op == "lt":
                        passed = isinstance(actual, (int, float)) and actual < expected_value
                    elif op == "type":
                        expected_type = str(expected_value).lower()
                        if expected_type == "boolean":
                            passed = isinstance(actual, bool)
                        elif expected_type == "string":
                            passed = isinstance(actual, str) and not isinstance(actual, bool)
                        elif expected_type == "number":
                            passed = isinstance(actual, (int, float)) and not isinstance(actual, bool)
                        elif expected_type == "array":
                            passed = isinstance(actual, list)
                        elif expected_type == "object":
                            passed = isinstance(actual, dict)
                        elif expected_type == "null":
                            passed = actual is None
                    elif op == "regex":
                        passed = bool(re.search(str(expected_value), str(actual)))
                except Exception:
                    passed = False

            if passed:
                passed_count += 1

            details.append({
                "field": field,
                "op": op,
                "expected": expected_values if op == "in" else expected_value,
                "actual": actual,
                "passed": passed
            })

        final_score = passed_count / len(checks)
        return final_score, details
