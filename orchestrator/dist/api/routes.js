"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.registerRoutes = registerRoutes;
const client_1 = require("../db/client");
const interpreter_1 = require("../state-machine/interpreter");
const telemetry_1 = require("../telemetry");
async function registerRoutes(fastify) {
    // 1. WebSocket Route to Stream Event Updates
    fastify.get('/workflows/:id/events', { websocket: true }, (connection, req) => {
        const { id: workflowRunId } = req.params;
        fastify.log.info(`WebSocket client connected for workflow: ${workflowRunId}`);
        // Send initial status check
        (0, client_1.query)('SELECT status, current_step_index FROM workflow_runs WHERE id = $1', [workflowRunId])
            .then((res) => {
            if (res.rows.length > 0) {
                connection.socket.send(JSON.stringify({
                    event: 'init',
                    workflow_run_id: workflowRunId,
                    status: res.rows[0].status,
                    current_step_index: res.rows[0].current_step_index
                }));
            }
        })
            .catch((err) => {
            fastify.log.error(`Error querying initial state for WS: ${err.message}`);
        });
        const updateListener = (eventData) => {
            if (connection.socket.readyState === connection.socket.OPEN) {
                connection.socket.send(JSON.stringify({
                    event: 'update',
                    ...eventData
                }));
            }
        };
        // Register listener on interpreter events
        interpreter_1.workflowEvents.on(workflowRunId, updateListener);
        connection.socket.on('close', () => {
            fastify.log.info(`WebSocket client disconnected for workflow: ${workflowRunId}`);
            interpreter_1.workflowEvents.off(workflowRunId, updateListener);
        });
        connection.socket.on('error', (err) => {
            fastify.log.error(`WebSocket error for workflow ${workflowRunId}: ${err.message}`);
            interpreter_1.workflowEvents.off(workflowRunId, updateListener);
        });
    });
    // 2. Launch/Create Workflow Run
    fastify.post('/workflows', async (request, reply) => {
        const { workflow_name, workflow_version, input_payload = {}, tenant_id = '00000000-0000-0000-0000-000000000001' } = request.body;
        if (!workflow_name || !workflow_version) {
            return reply.status(400).send({ error: 'workflow_name and workflow_version are required' });
        }
        // Resolve definition first
        const definition = (0, interpreter_1.getWorkflowDefinition)(workflow_name, workflow_version);
        if (!definition) {
            return reply.status(404).send({
                error: `Workflow definition for "${workflow_name}" version "${workflow_version}" not found`
            });
        }
        // Start OpenTelemetry root span
        const span = (0, telemetry_1.startWorkflowSpan)(workflow_name, workflow_version, 'temp-id', tenant_id);
        const traceparent = (0, telemetry_1.serializeSpanContext)(span);
        // Inject span context into input_payload to propagate trace down to worker steps
        const enrichedInputPayload = {
            ...input_payload,
            _otel_context: traceparent ? { traceparent } : undefined
        };
        const workflowRunId = crypto.randomUUID();
        // Insert into database
        await (0, client_1.query)(`INSERT INTO workflow_runs (
        id, tenant_id, workflow_name, workflow_version, status, current_step_index, input_payload
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)`, [
            workflowRunId,
            tenant_id,
            workflow_name,
            workflow_version,
            'pending',
            0,
            enrichedInputPayload
        ]);
        // Update span attributes with actual workflow run ID
        span.setAttribute('workflow.id', workflowRunId);
        span.end(); // Keep it short, or keep active. We end it, and transitions will link.
        // Run transition asynchronously so HTTP response is instant
        setImmediate(() => {
            (0, interpreter_1.runTransition)(workflowRunId).catch((err) => {
                fastify.log.error(`Error during initial transition of ${workflowRunId}: ${err.message}`);
            });
        });
        return reply.status(201).send({
            workflow_run_id: workflowRunId,
            status: 'pending'
        });
    });
    // 3. Get Workflow Run Status & Execution History
    fastify.get('/workflows/:id', async (request, reply) => {
        const { id: workflowRunId } = request.params;
        const runRes = await (0, client_1.query)('SELECT * FROM workflow_runs WHERE id = $1', [workflowRunId]);
        if (runRes.rows.length === 0) {
            return reply.status(404).send({ error: `Workflow run ${workflowRunId} not found` });
        }
        const workflowRun = runRes.rows[0];
        const stepsRes = await (0, client_1.query)('SELECT * FROM step_runs WHERE workflow_run_id = $1 ORDER BY step_index ASC, attempt ASC', [workflowRunId]);
        const checkpointsRes = await (0, client_1.query)('SELECT id, step_run_id, checkpoint_reason, sequence_num, created_at FROM checkpoints WHERE workflow_run_id = $1 ORDER BY sequence_num ASC', [workflowRunId]);
        return {
            workflow: workflowRun,
            steps: stepsRes.rows,
            checkpoints: checkpointsRes.rows
        };
    });
    // 4. Cancel Workflow Run
    fastify.post('/workflows/:id/cancel', async (request, reply) => {
        const { id: workflowRunId } = request.params;
        try {
            await (0, interpreter_1.cancelWorkflowRun)(workflowRunId);
            return { message: `Workflow run ${workflowRunId} cancelled successfully` };
        }
        catch (err) {
            return reply.status(400).send({ error: err.message });
        }
    });
    // 5. Register Workflow Definition
    fastify.post('/workflows/definitions', async (request, reply) => {
        const definition = request.body;
        try {
            (0, interpreter_1.registerWorkflowDefinition)(definition);
            return {
                message: `Workflow definition registered: ${definition.name}:${definition.version}`,
                name: definition.name,
                version: definition.version
            };
        }
        catch (err) {
            return reply.status(400).send({ error: err.message });
        }
    });
    // 6. Worker Endpoint: Complete a Step Run
    fastify.post('/workflows/:id/steps/:stepRunId/complete', async (request, reply) => {
        const { id: workflowRunId, stepRunId } = request.params;
        const params = request.body;
        try {
            await (0, interpreter_1.completeStepRun)(workflowRunId, stepRunId, params);
            return { status: 'success' };
        }
        catch (err) {
            return reply.status(400).send({ error: err.message });
        }
    });
    // 7. Worker Endpoint: Fail a Step Run
    fastify.post('/workflows/:id/steps/:stepRunId/fail', async (request, reply) => {
        const { id: workflowRunId, stepRunId } = request.params;
        const error = request.body;
        try {
            await (0, interpreter_1.failStepRun)(workflowRunId, stepRunId, error);
            return { status: 'success' };
        }
        catch (err) {
            return reply.status(400).send({ error: err.message });
        }
    });
}
