import { Queue } from 'bullmq';
import IORedis from 'ioredis';
import * as dotenv from 'dotenv';

dotenv.config();

const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';

// Map to cache Queue instances by tenantId and queueName to avoid connection leaks
const queues = new Map<string, Queue>();
const redisConnections = new Map<string, IORedis>();

export function getQueueForTenant(tenantId: string, queueName = 'steps'): Queue {
  const cacheKey = `${tenantId}:${queueName}`;
  if (!queues.has(cacheKey)) {
    // BullMQ requires maxRetriesPerRequest: null
    const connection = new IORedis(redisUrl, {
      maxRetriesPerRequest: null,
    });
    
    connection.on('error', (err) => {
      console.error(`Redis connection error for tenant ${tenantId}:`, err);
    });

    const prefix = `duror:tenant:${tenantId}:queues`;
    const queue = new Queue(queueName, {
      connection,
      prefix,
      defaultJobOptions: {
        removeOnComplete: true,
        removeOnFail: false,
      }
    });

    queues.set(cacheKey, queue);
    redisConnections.set(cacheKey, connection);
  }
  return queues.get(cacheKey)!;
}

/**
 * Enqueues a step run execution job.
 * @param stepRunId UUID of the step run
 * @param stepName Name of the step from the workflow definition
 * @param context Reconstructed workflow execution context
 * @param delayMs Optional delay before processing the job (e.g. for backoff retries)
 * @param tenantId UUID of the tenant
 */
export async function enqueueStepRun(
  stepRunId: string,
  stepName: string,
  context: any,
  delayMs: number,
  tenantId: string,
  traceparent?: string
): Promise<void> {
  const queue = getQueueForTenant(tenantId, 'steps');
  
  await queue.add(
    stepName,
    {
      stepRunId,
      stepName,
      context,
      traceparent
    },
    {
      jobId: stepRunId, // Use stepRunId as the jobId to ensure uniqueness
      delay: delayMs > 0 ? delayMs : undefined,
      attempts: 1,      // Retries are orchestrated at the state machine level
    }
  );
  
  console.log(`Enqueued job for step run ${stepRunId} (step: ${stepName}) with delay ${delayMs}ms, traceparent: ${traceparent}`);
}

/**
 * Clean up connections on shutdown
 */
export async function closeQueues(): Promise<void> {
  for (const queue of queues.values()) {
    await queue.close();
  }
  for (const conn of redisConnections.values()) {
    await conn.quit();
  }
  queues.clear();
  redisConnections.clear();
}
