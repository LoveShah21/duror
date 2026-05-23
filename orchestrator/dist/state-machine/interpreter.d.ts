import { EventEmitter } from 'events';
export declare class NotImplementedInV1Error extends Error {
    constructor(message: string);
}
export declare class ExpressionEvaluationError extends Error {
    constructor(message: string);
}
export declare enum WorkflowFailureMode {
    HARD_FAIL = "hard_fail",
    PAUSED_NEEDS_REVIEW = "paused",
    ROLLBACK = "rollback"
}
export declare const workflowEvents: EventEmitter<[never]>;
export interface WorkflowDefinition {
    name: string;
    version: string;
    steps: any[];
    defaults?: {
        retry_policy?: any;
        timeout_seconds?: number;
    };
    checkpoint_policy?: {
        mode: 'all_steps' | 'explicit';
    };
}
/**
 * Validates a workflow definition against the JSON schema
 */
export declare function validateWorkflowDefinition(definition: any): {
    valid: boolean;
    errors?: any;
};
/**
 * Register a workflow definition programmatically
 */
export declare function registerWorkflowDefinition(definition: WorkflowDefinition): void;
/**
 * Retrieve a registered workflow definition
 */
export declare function getWorkflowDefinition(name: string, version: string): WorkflowDefinition | undefined;
/**
 * Load workflow definitions from a folder
 */
export declare function loadWorkflowDefinitionsFromFolder(folderPath: string): void;
/**
 * Executes a single state transition for a workflow run using advisory locks.
 */
export declare function runTransition(workflowRunId: string): Promise<void>;
/**
 * Handles atomic checkpoint writes and steps completion
 */
export declare function completeStepRun(workflowRunId: string, stepRunId: string, params: {
    output_payload: any;
    memory_summary: string;
    memory_variables: any;
    pending_tool_results?: any;
    recent_messages?: any;
    checkpoint_reason?: 'boundary' | 'manual' | 'pre_retry' | 'timeout_warning';
    eval_score?: number;
    eval_reasoning?: string;
}): Promise<void>;
/**
 * Handles marking a step run as failed
 */
export declare function failStepRun(workflowRunId: string, stepRunId: string, error: {
    message: string;
    type?: string;
}): Promise<void>;
/**
 * Handles workflow cancellation
 */
export declare function cancelWorkflowRun(workflowRunId: string): Promise<void>;
