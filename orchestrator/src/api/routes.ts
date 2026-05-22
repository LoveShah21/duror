import { FastifyInstance, FastifyRequest, FastifyReply } from 'fastify';
import { trace } from '@opentelemetry/api';
import { query } from '../db/client';
import {
  runTransition,
  completeStepRun,
  failStepRun,
  cancelWorkflowRun,
  getWorkflowDefinition,
  registerWorkflowDefinition,
  validateWorkflowDefinition,
  workflowEvents,
  NotImplementedInV1Error
} from '../state-machine/interpreter';
import { startWorkflowSpan, serializeSpanContext } from '../telemetry';

export async function registerRoutes(fastify: FastifyInstance) {
  
  // 1. WebSocket Route to Stream Event Updates
  fastify.get('/workflows/:id/events', { websocket: true }, (connection, req) => {
    const { id: workflowRunId } = req.params as { id: string };
    fastify.log.info(`WebSocket client connected for workflow: ${workflowRunId}`);

    // Send initial status check
    query('SELECT status, current_step_index FROM workflow_runs WHERE id = $1', [workflowRunId])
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

    const updateListener = (eventData: any) => {
      if (connection.socket.readyState === connection.socket.OPEN) {
        connection.socket.send(JSON.stringify({
          event: 'update',
          ...eventData
        }));
      }
    };

    // Register listener on interpreter events
    workflowEvents.on(workflowRunId, updateListener);

    connection.socket.on('close', () => {
      fastify.log.info(`WebSocket client disconnected for workflow: ${workflowRunId}`);
      workflowEvents.off(workflowRunId, updateListener);
    });

    connection.socket.on('error', (err: any) => {
      fastify.log.error(`WebSocket error for workflow ${workflowRunId}: ${err.message}`);
      workflowEvents.off(workflowRunId, updateListener);
    });
  });

  // 2. Launch/Create Workflow Run
  fastify.post('/workflows', async (request: FastifyRequest, reply: FastifyReply) => {
    const {
      workflow_name,
      workflow_version,
      input_payload = {},
      tenant_id = '00000000-0000-0000-0000-000000000001'
    } = request.body as {
      workflow_name: string;
      workflow_version: string;
      input_payload?: any;
      tenant_id?: string;
    };

    if (!workflow_name || !workflow_version) {
      return reply.status(400).send({ error: 'workflow_name and workflow_version are required' });
    }

    // Resolve definition first
    const definition = getWorkflowDefinition(workflow_name, workflow_version);
    if (!definition) {
      return reply.status(404).send({
        error: `Workflow definition for "${workflow_name}" version "${workflow_version}" not found`
      });
    }

    // Start OpenTelemetry root span
    const span = startWorkflowSpan(workflow_name, workflow_version, 'temp-id', tenant_id);
    const traceparent = serializeSpanContext(span);
    
    // Inject span context into input_payload to propagate trace down to worker steps
    const enrichedInputPayload = {
      ...input_payload,
      _otel_context: traceparent ? { traceparent } : undefined
    };

    const workflowRunId = crypto.randomUUID();

    // Insert into database
    await query(
      `INSERT INTO workflow_runs (
        id, tenant_id, workflow_name, workflow_version, status, current_step_index, input_payload
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [
        workflowRunId,
        tenant_id,
        workflow_name,
        workflow_version,
        'pending',
        0,
        enrichedInputPayload
      ]
    );

    // Update span attributes with actual workflow run ID
    span.setAttribute('workflow.id', workflowRunId);
    span.end(); // Keep it short, or keep active. We end it, and transitions will link.

    // Run transition asynchronously so HTTP response is instant
    setImmediate(() => {
      runTransition(workflowRunId).catch((err) => {
        fastify.log.error(`Error during initial transition of ${workflowRunId}: ${err.message}`);
      });
    });

    return reply.status(201).send({
      workflow_run_id: workflowRunId,
      status: 'pending'
    });
  });

  // 3. Get Workflow Run Status & Execution History
  fastify.get('/workflows/:id', async (request: FastifyRequest, reply: FastifyReply) => {
    const { id: workflowRunId } = request.params as { id: string };

    const runRes = await query('SELECT * FROM workflow_runs WHERE id = $1', [workflowRunId]);
    if (runRes.rows.length === 0) {
      return reply.status(404).send({ error: `Workflow run ${workflowRunId} not found` });
    }

    const workflowRun = runRes.rows[0];

    const stepsRes = await query(
      'SELECT * FROM step_runs WHERE workflow_run_id = $1 ORDER BY step_index ASC, attempt ASC',
      [workflowRunId]
    );

    const checkpointsRes = await query(
      'SELECT id, step_run_id, checkpoint_reason, sequence_num, created_at FROM checkpoints WHERE workflow_run_id = $1 ORDER BY sequence_num ASC',
      [workflowRunId]
    );

    return {
      workflow: workflowRun,
      steps: stepsRes.rows,
      checkpoints: checkpointsRes.rows
    };
  });

  // 4. Cancel Workflow Run
  fastify.post('/workflows/:id/cancel', async (request: FastifyRequest, reply: FastifyReply) => {
    const { id: workflowRunId } = request.params as { id: string };
    
    try {
      await cancelWorkflowRun(workflowRunId);
      return { message: `Workflow run ${workflowRunId} cancelled successfully` };
    } catch (err: any) {
      return reply.status(400).send({ error: err.message });
    }
  });

  // 5. Register Workflow Definition
  fastify.post('/workflows/definitions', async (request: FastifyRequest, reply: FastifyReply) => {
    const definition = request.body as any;
    
    try {
      registerWorkflowDefinition(definition);
      return {
        message: `Workflow definition registered: ${definition.name}:${definition.version}`,
        name: definition.name,
        version: definition.version
      };
    } catch (err: any) {
      return reply.status(400).send({ error: err.message });
    }
  });

  // 6. Worker Endpoint: Complete a Step Run
  fastify.post('/workflows/:id/steps/:stepRunId/complete', async (request: FastifyRequest, reply: FastifyReply) => {
    const { id: workflowRunId, stepRunId } = request.params as { id: string; stepRunId: string };
    const params = request.body as {
      output_payload: any;
      memory_summary: string;
      memory_variables: any;
      pending_tool_results?: any;
      recent_messages?: any;
      checkpoint_reason?: 'boundary' | 'manual' | 'pre_retry' | 'timeout_warning';
      eval_score?: number;
      eval_reasoning?: string;
    };

    try {
      await completeStepRun(workflowRunId, stepRunId, params);
      return { status: 'success' };
    } catch (err: any) {
      return reply.status(400).send({ error: err.message });
    }
  });

  // 7. Worker Endpoint: Fail a Step Run
  fastify.post('/workflows/:id/steps/:stepRunId/fail', async (request: FastifyRequest, reply: FastifyReply) => {
    const { id: workflowRunId, stepRunId } = request.params as { id: string; stepRunId: string };
    const error = request.body as { message: string; type?: string };

    try {
      await failStepRun(workflowRunId, stepRunId, error);
      return { status: 'success' };
    } catch (err: any) {
      return reply.status(400).send({ error: err.message });
    }
  });
}
