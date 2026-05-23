import { Queue } from 'bullmq';
export declare function getQueueForTenant(tenantId: string, queueName?: string): Queue;
/**
 * Enqueues a step run execution job.
 * @param stepRunId UUID of the step run
 * @param stepName Name of the step from the workflow definition
 * @param context Reconstructed workflow execution context
 * @param delayMs Optional delay before processing the job (e.g. for backoff retries)
 * @param tenantId UUID of the tenant
 */
export declare function enqueueStepRun(stepRunId: string, stepName: string, context: any, delayMs: number, tenantId: string, traceparent?: string): Promise<void>;
/**
 * Clean up connections on shutdown
 */
export declare function closeQueues(): Promise<void>;
