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
exports.getQueueForTenant = getQueueForTenant;
exports.enqueueStepRun = enqueueStepRun;
exports.closeQueues = closeQueues;
const bullmq_1 = require("bullmq");
const ioredis_1 = __importDefault(require("ioredis"));
const dotenv = __importStar(require("dotenv"));
dotenv.config();
const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';
// Map to cache Queue instances by tenantId and queueName to avoid connection leaks
const queues = new Map();
const redisConnections = new Map();
function getQueueForTenant(tenantId, queueName = 'steps') {
    const cacheKey = `${tenantId}:${queueName}`;
    if (!queues.has(cacheKey)) {
        // BullMQ requires maxRetriesPerRequest: null
        const connection = new ioredis_1.default(redisUrl, {
            maxRetriesPerRequest: null,
        });
        connection.on('error', (err) => {
            console.error(`Redis connection error for tenant ${tenantId}:`, err);
        });
        const prefix = `duror:tenant:${tenantId}:queues`;
        const queue = new bullmq_1.Queue(queueName, {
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
    return queues.get(cacheKey);
}
/**
 * Enqueues a step run execution job.
 * @param stepRunId UUID of the step run
 * @param stepName Name of the step from the workflow definition
 * @param context Reconstructed workflow execution context
 * @param delayMs Optional delay before processing the job (e.g. for backoff retries)
 * @param tenantId UUID of the tenant
 */
async function enqueueStepRun(stepRunId, stepName, context, delayMs, tenantId, traceparent) {
    const queue = getQueueForTenant(tenantId, 'steps');
    await queue.add(stepName, {
        stepRunId,
        stepName,
        context,
        traceparent
    }, {
        jobId: stepRunId, // Use stepRunId as the jobId to ensure uniqueness
        delay: delayMs > 0 ? delayMs : undefined,
        attempts: 1, // Retries are orchestrated at the state machine level
    });
    console.log(`Enqueued job for step run ${stepRunId} (step: ${stepName}) with delay ${delayMs}ms, traceparent: ${traceparent}`);
}
/**
 * Clean up connections on shutdown
 */
async function closeQueues() {
    for (const queue of queues.values()) {
        await queue.close();
    }
    for (const conn of redisConnections.values()) {
        await conn.quit();
    }
    queues.clear();
    redisConnections.clear();
}
