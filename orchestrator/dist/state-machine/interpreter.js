"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.workflowEvents = exports.WorkflowFailureMode = exports.ExpressionEvaluationError = exports.NotImplementedInV1Error = void 0;
exports.validateWorkflowDefinition = validateWorkflowDefinition;
exports.registerWorkflowDefinition = registerWorkflowDefinition;
exports.getWorkflowDefinition = getWorkflowDefinition;
exports.loadWorkflowDefinitionsFromFolder = loadWorkflowDefinitionsFromFolder;
exports.runTransition = runTransition;
exports.completeStepRun = completeStepRun;
exports.failStepRun = failStepRun;
exports.cancelWorkflowRun = cancelWorkflowRun;
const events_1 = require("events");
const ajv_1 = __importDefault(require("ajv"));
const ajv_formats_1 = __importDefault(require("ajv-formats"));
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const yaml = __importStar(require("yaml"));
const client_1 = require("../db/client");
const producer_1 = require("../queue/producer");
const telemetry_1 = require("../telemetry");
const metrics_1 = require("../metrics");
// Custom V1 Errors
class NotImplementedInV1Error extends Error {
    constructor(message) {
        super(message);
        this.name = 'NotImplementedInV1Error';
    }
}
exports.NotImplementedInV1Error = NotImplementedInV1Error;
class ExpressionEvaluationError extends Error {
    constructor(message) {
        super(message);
        this.name = 'ExpressionEvaluationError';
    }
}
exports.ExpressionEvaluationError = ExpressionEvaluationError;
// ── Workflow Failure Modes (ARCHITECTURE.md Section 1) ─────────────────────
var WorkflowFailureMode;
(function (WorkflowFailureMode) {
    WorkflowFailureMode["HARD_FAIL"] = "hard_fail";
    WorkflowFailureMode["PAUSED_NEEDS_REVIEW"] = "paused";
    WorkflowFailureMode["ROLLBACK"] = "rollback";
})(WorkflowFailureMode || (exports.WorkflowFailureMode = WorkflowFailureMode = {}));
// EventEmitter for streaming real-time workflow run event updates via WebSockets
exports.workflowEvents = new events_1.EventEmitter();
const definitionsRegistry = new Map();
const ajv = new ajv_1.default({ allErrors: true, allowUnionTypes: true });
(0, ajv_formats_1.default)(ajv);
let schemaValidator = null;
/**
 * Load the workflow JSON schema and compile the AJV validator
 */
function getValidator() {
    if (!schemaValidator) {
        const schemaPath = path.resolve(__dirname, '../../../schemas/workflow-definition.schema.json');
        if (fs.existsSync(schemaPath)) {
            const schemaContent = JSON.parse(fs.readFileSync(schemaPath, 'utf8'));
            schemaValidator = ajv.compile(schemaContent);
        }
        else {
            console.warn(`Workflow definition schema not found at ${schemaPath}. Skipping JSON Schema validation.`);
        }
    }
    return schemaValidator;
}
/**
 * Validates a workflow definition against the JSON schema
 */
function validateWorkflowDefinition(definition) {
    const validator = getValidator();
    if (!validator)
        return { valid: true };
    const valid = validator(definition);
    if (!valid) {
        return { valid: false, errors: validator.errors };
    }
    return { valid: true };
}
/**
 * Register a workflow definition programmatically
 */
function registerWorkflowDefinition(definition) {
    const validationResult = validateWorkflowDefinition(definition);
    if (!validationResult.valid) {
        throw new Error(`Invalid workflow definition: ${JSON.stringify(validationResult.errors)}`);
    }
    const key = `${definition.name}:${definition.version}`;
    definitionsRegistry.set(key, definition);
    console.log(`Registered workflow definition: ${key}`);
}
/**
 * Retrieve a registered workflow definition
 */
function getWorkflowDefinition(name, version) {
    return definitionsRegistry.get(`${name}:${version}`);
}
/**
 * Load workflow definitions from a folder
 */
function loadWorkflowDefinitionsFromFolder(folderPath) {
    if (!fs.existsSync(folderPath)) {
        console.warn(`Workflows folder ${folderPath} does not exist. Created it.`);
        fs.mkdirSync(folderPath, { recursive: true });
        return;
    }
    const files = fs.readdirSync(folderPath);
    for (const file of files) {
        const filePath = path.join(folderPath, file);
        const ext = path.extname(file).toLowerCase();
        if (ext === '.yaml' || ext === '.yml' || ext === '.json') {
            try {
                const content = fs.readFileSync(filePath, 'utf8');
                const definition = ext === '.json' ? JSON.parse(content) : yaml.parse(content);
                registerWorkflowDefinition(definition);
            }
            catch (err) {
                console.error(`Failed to load workflow definition from ${file}:`, err.message);
            }
        }
    }
}
/**
 * Calculates retry delay based on retry policy and attempt index
 */
function calculateRetryDelay(retryPolicy, attempt) {
    const initialInterval = retryPolicy.initial_interval_seconds ?? 1;
    const backoffRate = retryPolicy.backoff_rate ?? 2;
    const maxInterval = retryPolicy.max_interval_seconds ?? 60;
    const delaySeconds = Math.min(initialInterval * Math.pow(backoffRate, attempt - 1), maxInterval);
    return delaySeconds * 1000; // Return in milliseconds
}
/**
 * Helper to build the step execution context passed to workers
 */
async function buildWorkflowContext(client, workflowRun, stepRuns) {
    let variables = {};
    if (workflowRun.last_checkpoint_id) {
        const cpRes = await client.query('SELECT memory_variables FROM checkpoints WHERE id = $1', [workflowRun.last_checkpoint_id]);
        if (cpRes.rows.length > 0) {
            variables = cpRes.rows[0].memory_variables;
        }
    }
    const completedSteps = {};
    for (const sr of stepRuns) {
        if (sr.status === 'completed') {
            completedSteps[sr.step_name] = {
                output: sr.output_payload,
                eval_score: sr.eval_score
            };
        }
    }
    return {
        inputs: workflowRun.input_payload,
        steps: completedSteps,
        variables
    };
}
/**
 * Streams updates to active WebSocket connections for a given workflow
 */
function notifyWorkflowUpdate(workflowRunId, eventData) {
    exports.workflowEvents.emit(workflowRunId, eventData);
}
/**
 * HARD_FAIL: Marks workflow as failed with OTel event and WebSocket notification.
 * Per ARCHITECTURE.md: emit workflow.failed span event, update DB, notify clients.
 */
async function hardFail(client, workflowRunId, workflowRun, stepName, errorMessage, errorType = 'GENERIC_ERROR') {
    const failureReason = `Step "${stepName}" failed (${errorType}): ${errorMessage}`;
    await client.query(`UPDATE workflow_runs
     SET status = 'failed',
         failed_at = NOW(),
         failure_reason = $1,
         error_message = $2,
         updated_at = NOW()
     WHERE id = $3`, [failureReason, errorMessage, workflowRunId]);
    // OTel span event for workflow.failed and closure
    const span = telemetry_1.activeWorkflowSpans.get(workflowRunId);
    if (span) {
        span.addEvent('workflow.failed', {
            'failure_mode': WorkflowFailureMode.HARD_FAIL,
            'step_name': stepName,
            'error': errorMessage,
            'error_type': errorType
        });
        span.recordException(new Error(errorMessage));
    }
    await (0, telemetry_1.closeWorkflowSpan)(workflowRunId, 'failed', client);
    metrics_1.workflowRunsCounter.labels({
        workflow_name: workflowRun.workflow_name,
        workflow_version: workflowRun.workflow_version,
        tenant_id: workflowRun.tenant_id,
        outcome: 'failed',
    }).inc();
    const start = new Date(workflowRun.created_at).getTime();
    const durationSec = (Date.now() - start) / 1000;
    metrics_1.workflowDurationHistogram.labels({
        workflow_name: workflowRun.workflow_name,
        workflow_version: workflowRun.workflow_version,
        tenant_id: workflowRun.tenant_id,
        outcome: 'failed',
    }).observe(durationSec);
    notifyWorkflowUpdate(workflowRunId, {
        type: 'workflow.failed',
        id: workflowRunId,
        status: 'failed',
        failure_mode: WorkflowFailureMode.HARD_FAIL,
        step_name: stepName,
        error_message: errorMessage
    });
}
/**
 * PAUSED_NEEDS_REVIEW: Parks workflow, creates human_tasks row.
 * Per ARCHITECTURE.md: write human_tasks with context, set workflow paused.
 */
async function pauseForReview(client, workflowRunId, workflowRun, stepRunId, stepName, errorMessage) {
    await client.query(`UPDATE workflow_runs
     SET status = 'paused',
         paused_at = NOW(),
         updated_at = NOW()
     WHERE id = $1`, [workflowRunId]);
    await client.query(`INSERT INTO human_tasks (
       workflow_run_id, step_run_id, task_type, context, tenant_id
     ) VALUES ($1, $2, 'review_failure', $3, $4)`, [
        workflowRunId,
        stepRunId,
        JSON.stringify({
            step_name: stepName,
            error_message: errorMessage,
            paused_at: new Date().toISOString(),
            required_action: 'retry|skip|abort'
        }),
        workflowRun.tenant_id
    ]);
    notifyWorkflowUpdate(workflowRunId, {
        type: 'workflow.paused',
        id: workflowRunId,
        status: 'paused',
        step_name: stepName,
        error_message: errorMessage
    });
}
/**
 * Executes a single state transition for a workflow run using advisory locks.
 */
async function runTransition(workflowRunId) {
    await (0, client_1.withTransaction)(async (client) => {
        // 1. Acquire transaction-level advisory lock scoped to workflow_run_id
        await (0, client_1.acquireWorkflowLock)(client, workflowRunId);
        // 2. Fetch the current state of the workflow run
        const runResult = await client.query('SELECT * FROM workflow_runs WHERE id = $1', [workflowRunId]);
        if (runResult.rows.length === 0) {
            throw new Error(`Workflow run ${workflowRunId} not found`);
        }
        const workflowRun = runResult.rows[0];
        // If workflow run is in a terminal state, no transitions are needed
        // Note: 'paused' is NOT terminal — it resumes via PATCH /workflows/:id/resume
        if (['completed', 'failed', 'cancelled', 'rolled_back'].includes(workflowRun.status)) {
            if (telemetry_1.activeWorkflowSpans.has(workflowRunId)) {
                await (0, telemetry_1.closeWorkflowSpan)(workflowRunId, workflowRun.status, client);
                metrics_1.workflowRunsCounter.labels({
                    workflow_name: workflowRun.workflow_name,
                    workflow_version: workflowRun.workflow_version,
                    tenant_id: workflowRun.tenant_id,
                    outcome: workflowRun.status,
                }).inc();
                const start = new Date(workflowRun.created_at).getTime();
                const durationSec = (Date.now() - start) / 1000;
                metrics_1.workflowDurationHistogram.labels({
                    workflow_name: workflowRun.workflow_name,
                    workflow_version: workflowRun.workflow_version,
                    tenant_id: workflowRun.tenant_id,
                    outcome: workflowRun.status,
                }).observe(durationSec);
            }
            return;
        }
        // 3. Retrieve the workflow definition
        // Note: workflow_version column represents definition_version and is set once at creation
        const definition = getWorkflowDefinition(workflowRun.workflow_name, workflowRun.workflow_version);
        if (!definition) {
            throw new Error(`Workflow definition "${workflowRun.workflow_name}" version "${workflowRun.workflow_version}" not found`);
        }
        // 4. Enforce V1 Sequential execution constraints
        for (const step of definition.steps) {
            if (step.type === 'branch_step') {
                throw new NotImplementedInV1Error(`Branch steps are not supported in V1 (encountered step: "${step.name}")`);
            }
        }
        // 5. Fetch step runs for this workflow
        const stepsResult = await client.query('SELECT * FROM step_runs WHERE workflow_run_id = $1 ORDER BY step_index ASC, attempt ASC', [workflowRunId]);
        const stepRuns = stepsResult.rows;
        const currentStepIndex = workflowRun.current_step_index;
        // Check if we have completed all steps in the sequence
        if (currentStepIndex >= definition.steps.length) {
            let outputPayload = null;
            if (stepRuns.length > 0) {
                const lastStepRun = stepRuns[stepRuns.length - 1];
                if (lastStepRun.status === 'completed') {
                    outputPayload = lastStepRun.output_payload;
                }
            }
            // Mark workflow run completed
            await client.query(`UPDATE workflow_runs 
         SET status = 'completed', output_payload = $1, updated_at = NOW() 
         WHERE id = $2`, [outputPayload, workflowRunId]);
            await (0, telemetry_1.closeWorkflowSpan)(workflowRunId, 'completed', client);
            metrics_1.workflowRunsCounter.labels({
                workflow_name: workflowRun.workflow_name,
                workflow_version: workflowRun.workflow_version,
                tenant_id: workflowRun.tenant_id,
                outcome: 'completed',
            }).inc();
            const start = new Date(workflowRun.created_at).getTime();
            const durationSec = (Date.now() - start) / 1000;
            metrics_1.workflowDurationHistogram.labels({
                workflow_name: workflowRun.workflow_name,
                workflow_version: workflowRun.workflow_version,
                tenant_id: workflowRun.tenant_id,
                outcome: 'completed',
            }).observe(durationSec);
            notifyWorkflowUpdate(workflowRunId, {
                id: workflowRunId,
                status: 'completed',
                current_step_index: currentStepIndex,
                output_payload: outputPayload
            });
            return;
        }
        const currentStep = definition.steps[currentStepIndex];
        // Check if there is an active (pending/in_progress) step_run for this index
        const activeStepRun = stepRuns.find((sr) => sr.step_index === currentStepIndex && ['pending', 'in_progress'].includes(sr.status));
        if (activeStepRun) {
            // Step run is already active (processed by worker).
            if (workflowRun.status === 'pending') {
                await client.query(`UPDATE workflow_runs SET status = 'running', updated_at = NOW() WHERE id = $1`, [workflowRunId]);
                notifyWorkflowUpdate(workflowRunId, {
                    id: workflowRunId,
                    status: 'running',
                    current_step_index: currentStepIndex
                });
            }
            return;
        }
        // Get step runs at this index to handle failure retries
        const stepRunsAtIndex = stepRuns.filter((sr) => sr.step_index === currentStepIndex);
        const completedStep = stepRunsAtIndex.find((sr) => sr.status === 'completed');
        const failedStep = stepRunsAtIndex.find((sr) => sr.status === 'failed');
        if (completedStep) {
            // If completed, but index hasn't advanced, advance it and trigger transition
            const nextIndex = currentStepIndex + 1;
            await client.query(`UPDATE workflow_runs SET current_step_index = $1, updated_at = NOW() WHERE id = $2`, [nextIndex, workflowRunId]);
            setImmediate(() => runTransition(workflowRunId).catch(console.error));
            return;
        }
        if (failedStep) {
            const retryPolicy = currentStep.retry_policy ?? definition.defaults?.retry_policy ?? {};
            const maxAttempts = retryPolicy.max_attempts ?? 1;
            const currentAttempt = failedStep.attempt;
            const failedErrorType = failedStep.error_type ?? '';
            const nonRetryableErrors = retryPolicy.non_retryable_errors ?? [];
            const stepFailureMode = currentStep.failure_mode ?? 'hard_fail';
            // Non-retryable error check: even if attempts remain, HARD_FAIL immediately
            const isNonRetryable = nonRetryableErrors.includes(failedErrorType);
            if (!isNonRetryable && currentAttempt < maxAttempts) {
                // Schedule next retry attempt
                const nextAttempt = currentAttempt + 1;
                const newStepRunId = crypto.randomUUID();
                const workflowContext = await buildWorkflowContext(client, workflowRun, stepRuns);
                const delayMs = calculateRetryDelay(retryPolicy, currentAttempt);
                const idempotencyKey = `${workflowRunId}:${currentStep.name}:${nextAttempt}`;
                const traceparent = (telemetry_1.activeWorkflowSpans.get(workflowRunId) ? (0, telemetry_1.serializeSpanContext)(telemetry_1.activeWorkflowSpans.get(workflowRunId)) : null) || workflowRun.input_payload?._otel_context?.traceparent || undefined;
                const stepPayloadWithTrace = traceparent
                    ? { ...workflowContext, ...currentStep, _otel_context: { traceparent } }
                    : { ...workflowContext, ...currentStep };
                await client.query(`INSERT INTO step_runs (
             id, workflow_run_id, step_name, step_type, step_index,
             idempotency_key, status, attempt, input_payload, retry_policy, retry_count, tenant_id
           ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`, [
                    newStepRunId,
                    workflowRunId,
                    currentStep.name,
                    currentStep.type,
                    currentStepIndex,
                    idempotencyKey,
                    'pending',
                    nextAttempt,
                    stepPayloadWithTrace,
                    retryPolicy,
                    currentAttempt,
                    workflowRun.tenant_id
                ]);
                await (0, producer_1.enqueueStepRun)(newStepRunId, currentStep.name, stepPayloadWithTrace, delayMs, workflowRun.tenant_id, traceparent);
                notifyWorkflowUpdate(workflowRunId, {
                    id: workflowRunId,
                    status: 'running',
                    current_step_index: currentStepIndex,
                    latest_step_run_id: newStepRunId,
                    retry_attempt: nextAttempt
                });
                return;
            }
            // HARD_FAIL or PAUSED_NEEDS_REVIEW based on step's failure_mode
            const errorMsg = failedStep.error_message ?? 'Unknown error';
            if (stepFailureMode === WorkflowFailureMode.PAUSED_NEEDS_REVIEW) {
                await pauseForReview(client, workflowRunId, workflowRun, failedStep.id, currentStep.name, errorMsg);
            }
            else if (stepFailureMode === WorkflowFailureMode.ROLLBACK) {
                // V1 ROLLBACK stub: log and hard fail
                console.warn(`[Duror] ROLLBACK failure mode not fully implemented in V1. Falling back to HARD_FAIL for workflow ${workflowRunId}`);
                await hardFail(client, workflowRunId, workflowRun, currentStep.name, errorMsg, failedErrorType);
            }
            else {
                // Default: HARD_FAIL
                await hardFail(client, workflowRunId, workflowRun, currentStep.name, errorMsg, failedErrorType);
            }
            return;
        }
        // First attempt for this step
        const stepRunId = crypto.randomUUID();
        const workflowContext = await buildWorkflowContext(client, workflowRun, stepRuns);
        const idempotencyKey = `${workflowRunId}:${currentStep.name}:1`;
        const retryPolicy = currentStep.retry_policy ?? definition.defaults?.retry_policy ?? {};
        const traceparent = (telemetry_1.activeWorkflowSpans.get(workflowRunId) ? (0, telemetry_1.serializeSpanContext)(telemetry_1.activeWorkflowSpans.get(workflowRunId)) : null) || workflowRun.input_payload?._otel_context?.traceparent || undefined;
        const stepPayloadWithTrace = traceparent
            ? { ...workflowContext, ...currentStep, _otel_context: { traceparent } }
            : { ...workflowContext, ...currentStep };
        await client.query(`INSERT INTO step_runs (
         id, workflow_run_id, step_name, step_type, step_index, 
         idempotency_key, status, attempt, input_payload, retry_policy, tenant_id
       ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`, [
            stepRunId,
            workflowRunId,
            currentStep.name,
            currentStep.type,
            currentStepIndex,
            idempotencyKey,
            'pending',
            1,
            stepPayloadWithTrace,
            retryPolicy,
            workflowRun.tenant_id
        ]);
        if (workflowRun.status === 'pending') {
            await client.query(`UPDATE workflow_runs SET status = 'running', updated_at = NOW() WHERE id = $1`, [workflowRunId]);
        }
        await (0, producer_1.enqueueStepRun)(stepRunId, currentStep.name, stepPayloadWithTrace, 0, workflowRun.tenant_id, traceparent);
        notifyWorkflowUpdate(workflowRunId, {
            id: workflowRunId,
            status: 'running',
            current_step_index: currentStepIndex,
            latest_step_run_id: stepRunId
        });
    });
}
/**
 * Handles atomic checkpoint writes and steps completion
 */
async function completeStepRun(workflowRunId, stepRunId, params) {
    await (0, client_1.withTransaction)(async (client) => {
        // Acquire transactional advisory lock
        await (0, client_1.acquireWorkflowLock)(client, workflowRunId);
        const wrRes = await client.query('SELECT * FROM workflow_runs WHERE id = $1', [workflowRunId]);
        if (wrRes.rows.length === 0)
            throw new Error(`Workflow run not found: ${workflowRunId}`);
        const workflowRun = wrRes.rows[0];
        const srRes = await client.query('SELECT * FROM step_runs WHERE id = $1', [stepRunId]);
        if (srRes.rows.length === 0)
            throw new Error(`Step run not found: ${stepRunId}`);
        const stepRun = srRes.rows[0];
        if (stepRun.status === 'completed') {
            if (!stepRun.checkpoint_id) {
                throw new Error(`Step run ${stepRunId} is completed but has no checkpoint_id`);
            }
            return;
        }
        if (stepRun.status !== 'in_progress' && stepRun.status !== 'pending') {
            throw new Error(`Step run ${stepRunId} is not active (current status: ${stepRun.status})`);
        }
        // Determine sequence number for the checkpoint
        const seqRes = await client.query('SELECT COALESCE(MAX(sequence_num), 0) as max_seq FROM checkpoints WHERE workflow_run_id = $1', [workflowRunId]);
        const nextSeqNum = seqRes.rows[0].max_seq + 1;
        const checkpointId = crypto.randomUUID();
        const memorySummary = params.memory_summary ?? '';
        const memoryVariables = params.memory_variables ?? {};
        const pendingToolResults = params.pending_tool_results ?? {};
        const recentMessages = params.recent_messages ?? [];
        const checkpointReason = params.checkpoint_reason ?? 'boundary';
        // 1. Write the checkpoint record
        await client.query(`INSERT INTO checkpoints (
         id, workflow_run_id, step_run_id, memory_summary, memory_variables,
         pending_tool_results, recent_messages, next_step_name, checkpoint_reason, sequence_num, tenant_id
       ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`, [
            checkpointId,
            workflowRunId,
            stepRunId,
            memorySummary,
            memoryVariables,
            pendingToolResults,
            recentMessages,
            stepRun.step_name, // Record step name
            checkpointReason,
            nextSeqNum,
            workflowRun.tenant_id
        ]);
        // 2. Mark step complete & associate checkpoint
        await client.query(`UPDATE step_runs 
       SET status = 'completed', output_payload = $1, checkpoint_id = $2, 
           completed_at = NOW(), eval_score = $3, eval_reasoning = $4
       WHERE id = $5`, [params.output_payload, checkpointId, params.eval_score ?? null, params.eval_reasoning ?? null, stepRunId]);
        // 3. Advance workflow current_step_index and last_checkpoint_id
        const nextStepIndex = stepRun.step_index + 1;
        await client.query(`UPDATE workflow_runs 
       SET current_step_index = $1, last_checkpoint_id = $2, updated_at = NOW() 
       WHERE id = $3`, [nextStepIndex, checkpointId, workflowRunId]);
    });
    // Trigger next transition asynchronously outside of the completion transaction
    setImmediate(() => runTransition(workflowRunId).catch(console.error));
}
/**
 * Handles marking a step run as failed
 */
async function failStepRun(workflowRunId, stepRunId, error) {
    await (0, client_1.withTransaction)(async (client) => {
        await (0, client_1.acquireWorkflowLock)(client, workflowRunId);
        const srRes = await client.query('SELECT * FROM step_runs WHERE id = $1', [stepRunId]);
        if (srRes.rows.length === 0)
            throw new Error(`Step run not found: ${stepRunId}`);
        const stepRun = srRes.rows[0];
        if (stepRun.status === 'failed') {
            // Already marked failed by worker. Keep details updated.
            await client.query(`UPDATE step_runs 
         SET error_message = COALESCE(error_message, $1), 
             error_type = COALESCE(error_type, $2), 
             completed_at = COALESCE(completed_at, NOW()) 
         WHERE id = $3`, [error.message, error.type ?? 'GENERIC_ERROR', stepRunId]);
            return;
        }
        if (stepRun.status !== 'in_progress' && stepRun.status !== 'pending') {
            throw new Error(`Step run ${stepRunId} is not active (current status: ${stepRun.status})`);
        }
        await client.query(`UPDATE step_runs 
       SET status = 'failed', error_message = $1, error_type = $2, completed_at = NOW() 
       WHERE id = $3`, [error.message, error.type ?? 'GENERIC_ERROR', stepRunId]);
    });
    setImmediate(() => runTransition(workflowRunId).catch(console.error));
}
/**
 * Handles workflow cancellation
 */
async function cancelWorkflowRun(workflowRunId) {
    await (0, client_1.withTransaction)(async (client) => {
        await (0, client_1.acquireWorkflowLock)(client, workflowRunId);
        const wrRes = await client.query('SELECT * FROM workflow_runs WHERE id = $1', [workflowRunId]);
        if (wrRes.rows.length === 0)
            throw new Error(`Workflow run not found: ${workflowRunId}`);
        const workflowRun = wrRes.rows[0];
        if (['completed', 'failed', 'cancelled'].includes(workflowRun.status)) {
            throw new Error(`Workflow run is already in terminal state: ${workflowRun.status}`);
        }
        // Cancel active step runs
        await client.query(`UPDATE step_runs 
       SET status = 'cancelled', completed_at = NOW() 
       WHERE workflow_run_id = $1 AND status IN ('pending', 'in_progress')`, [workflowRunId]);
        // Cancel workflow run
        await client.query(`UPDATE workflow_runs 
       SET status = 'cancelled', updated_at = NOW() 
       WHERE id = $1`, [workflowRunId]);
        await (0, telemetry_1.closeWorkflowSpan)(workflowRunId, 'cancelled', client);
        metrics_1.workflowRunsCounter.labels({
            workflow_name: workflowRun.workflow_name,
            workflow_version: workflowRun.workflow_version,
            tenant_id: workflowRun.tenant_id,
            outcome: 'cancelled',
        }).inc();
        const start = new Date(workflowRun.created_at).getTime();
        const durationSec = (Date.now() - start) / 1000;
        metrics_1.workflowDurationHistogram.labels({
            workflow_name: workflowRun.workflow_name,
            workflow_version: workflowRun.workflow_version,
            tenant_id: workflowRun.tenant_id,
            outcome: 'cancelled',
        }).observe(durationSec);
        notifyWorkflowUpdate(workflowRunId, {
            id: workflowRunId,
            status: 'cancelled'
        });
    });
}
