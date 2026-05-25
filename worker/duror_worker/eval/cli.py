import os
import sys
import time
import json
import yaml
import argparse
import datetime
import urllib.request
import urllib.error
import statistics
from typing import List, Dict, Any

from duror_worker.eval.suite import EvalSuite
from duror_worker.eval.scorers.llm_judge import LLMJudgeScorer, FlakyEvalError, LLMJudgeConfig
from duror_worker.eval.scorers.deterministic import DeterministicScorer
from duror_worker.eval.aggregator import ScorerResult, EvalResult, aggregate_scores

def register_workflow_definition(orchestrator_url: str, definition_path: str) -> dict:
    with open(definition_path, "r", encoding="utf-8") as f:
        wf_def = yaml.safe_load(f)

    url = f"{orchestrator_url}/workflows/definitions"
    req = urllib.request.Request(
        url,
        data=json.dumps(wf_def).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return wf_def
    except Exception as e:
        print(f"Warning: Failed to register workflow definition: {e}", file=sys.stderr)
        return wf_def

def launch_workflow(orchestrator_url: str, wf_name: str, wf_version: str, input_payload: dict) -> str:
    url = f"{orchestrator_url}/workflows"
    payload = {
        "workflow_name": wf_name,
        "workflow_version": wf_version,
        "input_payload": input_payload
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        res = json.loads(resp.read().decode("utf-8"))
        return res["workflow_run_id"]

def poll_workflow_completion(orchestrator_url: str, workflow_run_id: str, timeout_seconds: int = 300) -> dict:
    url = f"{orchestrator_url}/workflows/{workflow_run_id}"
    start_time = time.time()
    while True:
        if time.time() - start_time > timeout_seconds:
            raise TimeoutError(f"Workflow run {workflow_run_id} timed out after {timeout_seconds}s")

        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                status = data["workflow"]["status"]
                if status in ("completed", "failed", "cancelled", "rolled_back"):
                    return data
        except Exception as e:
            # Poll errors can be transient
            pass

        time.sleep(2)

def run_eval(args):
    orchestrator_url = os.getenv("ORCHESTRATOR_URL", "http://localhost:3000")
    
    # 1. Load and validate eval suite
    try:
        suite = EvalSuite.from_yaml(args.suite)
    except Exception as e:
        print(f"Validation Error in Eval Suite: {e}", file=sys.stderr)
        sys.exit(1)

    # 2. Load and register workflow definition
    wf_def = register_workflow_definition(orchestrator_url, args.definition)
    wf_name = wf_def["name"]
    wf_version = wf_def["version"]

    started_at = datetime.datetime.now(datetime.timezone.utc)
    test_results = []
    
    total = len(suite.test_cases)
    passed = 0
    failed = 0
    errored = 0
    flaky = 0
    costs = []
    weighted_scores = []

    # Map scorers
    llm_scorer = LLMJudgeScorer()
    det_scorer = DeterministicScorer()

    judge_model = "unknown"
    for s_config in suite.scorers:
        if s_config.type == "llm_judge" and s_config.llm_judge:
            judge_model = s_config.llm_judge.model

    for tc in suite.test_cases:
        if args.verbose:
            print(f"Running test case: {tc.id} ({tc.name})...")
        
        tc_start = time.time()
        tc_flaky = False
        tc_errored = False
        tc_passed = False
        tc_weighted_score = 0.0
        tc_cost = 0.0
        scorer_results = []
        workflow_run_id = ""
        step_run_id = ""

        try:
            # Launch and poll workflow
            workflow_run_id = launch_workflow(orchestrator_url, wf_name, wf_version, tc.input)
            run_data = poll_workflow_completion(orchestrator_url, workflow_run_id)

            steps = run_data.get("steps", [])
            if steps:
                step_run_id = steps[-1]["id"]
            
            output_payload = run_data["workflow"].get("output_payload") or {}

            # Run scorers
            for s_config in suite.scorers:
                if s_config.type == "llm_judge" and s_config.llm_judge:
                    try:
                        # Instantiate config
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
                            input_data=tc.input,
                            output_data=output_payload,
                            task_description=tc.task_description,
                            criteria_text=tc.criteria_text
                        )
                        tc_cost += metadata.get("cost_usd", 0.0)
                        scorer_results.append(ScorerResult(
                            scorer_type="llm_judge",
                            weight=s_config.weight,
                            score=score,
                            passed=score >= suite.pass_threshold,
                            metadata=metadata
                        ))
                    except FlakyEvalError as fe:
                        print(f"WARNING: Flaky Eval detected for test case {tc.id}: {fe}", file=sys.stderr)
                        tc_flaky = True
                        flaky += 1
                        raise fe
                elif s_config.type == "deterministic" and s_config.checks:
                    checks_dict = [c.model_dump() for c in s_config.checks]
                    score, details = det_scorer.score(checks_dict, output_payload)
                    scorer_results.append(ScorerResult(
                        scorer_type="deterministic",
                        weight=s_config.weight,
                        score=score,
                        passed=score >= suite.pass_threshold,
                        metadata={"checks": details}
                    ))

            tc_weighted_score = aggregate_scores(scorer_results)
            tc_passed = tc_weighted_score >= suite.pass_threshold
            if tc_passed:
                passed += 1
            else:
                failed += 1
            
            weighted_scores.append(tc_weighted_score)

        except FlakyEvalError:
            tc_errored = True
            errored += 1
        except Exception as e:
            if args.verbose:
                print(f"Error in test case {tc.id}: {e}", file=sys.stderr)
            tc_errored = True
            errored += 1

        tc_duration = int((time.time() - tc_start) * 1000)
        costs.append(tc_cost)

        test_results.append({
            "test_case_id": tc.id,
            "test_case_name": tc.name,
            "passed": tc_passed if not tc_errored else False,
            "weighted_score": tc_weighted_score if not tc_errored else 0.0,
            "flaky": tc_flaky,
            "errored": tc_errored,
            "duration_ms": tc_duration,
            "cost_usd": tc_cost,
            "scorer_results": [
                {
                    "scorer_type": r.scorer_type,
                    "weight": r.weight,
                    "score": r.score,
                    "passed": r.passed,
                    "metadata": r.metadata
                } for r in scorer_results
            ]
        })

    completed_at = datetime.datetime.now(datetime.timezone.utc)
    duration_seconds = int((completed_at - started_at).total_seconds())

    # Compute summaries
    valid_count = passed + failed
    pass_rate = float(passed / valid_count) if valid_count > 0 else 0.0
    median_score = float(statistics.median(weighted_scores)) if weighted_scores else 0.0
    score_variance = float(statistics.stdev(weighted_scores)) if len(weighted_scores) > 1 else 0.0
    total_cost_usd = sum(costs)

    # Scorer summary
    scorer_summaries = []
    for s_config in suite.scorers:
        s_type = s_config.type
        s_scores = []
        s_passed = 0
        for tr in test_results:
            if tr["errored"]:
                continue
            for sr in tr["scorer_results"]:
                if sr["scorer_type"] == s_type:
                    s_scores.append(sr["score"])
                    if sr["passed"]:
                        s_passed += 1
        
        if s_scores:
            s_mean = float(statistics.mean(s_scores))
            s_median = float(statistics.median(s_scores))
            s_stddev = float(statistics.stdev(s_scores)) if len(s_scores) > 1 else 0.0
            s_pass_rate = float(s_passed / len(s_scores))
        else:
            s_mean, s_median, s_stddev, s_pass_rate = 0.0, 0.0, 0.0, 0.0

        scorer_summaries.append({
            "scorer_type": s_type,
            "weight": s_config.weight,
            "mean_score": s_mean,
            "median_score": s_median,
            "stddev": s_stddev,
            "pass_rate": s_pass_rate
        })

    report = {
        "eval_run_id": f"eval_{started_at.strftime('%Y%m%d_%H%M%S')}",
        "suite_name": suite.name,
        "suite_version": suite.version,
        "workflow_definition": wf_name,
        "workflow_version": wf_version,
        "judge_model": judge_model,
        "run_count": len(suite.test_cases),
        "started_at": started_at.isoformat().replace("+00:00", "Z"),
        "completed_at": completed_at.isoformat().replace("+00:00", "Z"),
        "duration_seconds": duration_seconds,
        "summary": {
            "total": total,
            "passed": passed,
            "failed": failed,
            "errored": errored,
            "flaky": flaky,
            "pass_rate": pass_rate,
            "median_score": median_score,
            "score_variance": score_variance,
            "total_cost_usd": total_cost_usd
        },
        "scorer_summary": scorer_summaries,
        "test_results": test_results
    }

    # Write report
    os.makedirs(os.path.dirname(args.output), exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    if args.verbose:
        print(f"Evaluation finished. Pass rate: {pass_rate:.3f}. Report written to {args.output}")

    # Exit code
    if pass_rate >= suite.pass_threshold:
        sys.exit(0)
    else:
        sys.exit(1)

def main():
    parser = argparse.ArgumentParser(description="Duror CLI")
    subparsers = parser.add_subparsers(dest="command")

    eval_parser = subparsers.add_parser("eval")
    eval_subparsers = eval_parser.add_subparsers(dest="subcommand")

    run_parser = eval_subparsers.add_parser("run")
    run_parser.add_argument("--suite", required=True, help="Path to eval suite YAML")
    run_parser.add_argument("--definition", required=True, help="Path to workflow definition YAML")
    run_parser.add_argument("--workers", type=int, default=4, help="Number of concurrent workers")
    run_parser.add_argument("--output", required=True, help="Output path for JSON report")
    run_parser.add_argument("--format", default="json", choices=["json"], help="Output format")
    run_parser.add_argument("--verbose", action="store_true", help="Verbose output")

    args = parser.parse_args()
    if args.command == "eval" and args.subcommand == "run":
        run_eval(args)
    else:
        parser.print_help()

if __name__ == "__main__":
    main()
