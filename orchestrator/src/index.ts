import fastify from 'fastify';
import fastifyWebsocket from '@fastify/websocket';
import * as path from 'path';
import * as dotenv from 'dotenv';
import { registerRoutes } from './api/routes';
import { loadWorkflowDefinitionsFromFolder } from './state-machine/interpreter';
import { pool } from './db/client';
import { closeQueues } from './queue/producer';

dotenv.config();

const server = fastify({ logger: true });

async function main() {
  try {
    // 1. Register Fastify WebSocket support
    await server.register(fastifyWebsocket);

    // 2. Register application routes
    await server.register(registerRoutes);

    // 3. Load existing workflow definitions from local directory
    const workflowsDir = path.resolve(__dirname, '../workflows');
    console.log(`Scanning directory for workflow definitions: ${workflowsDir}`);
    loadWorkflowDefinitionsFromFolder(workflowsDir);

    const port = parseInt(process.env.PORT || '3000', 10);
    const host = process.env.HOST || '0.0.0.0';

    // 4. Start the Fastify server
    await server.listen({ port, host });
    console.log(`Duror Orchestrator running on http://${host}:${port}`);

    // 5. Start stale-worker detector (every 60s, reclaims steps with stale heartbeats)
    const { startStaleWorkerDetector } = await import('./jobs/stale-worker-detector');
    startStaleWorkerDetector(60_000);
    console.log('Stale-worker detector started.');
  } catch (err) {
    server.log.error(err);
    process.exit(1);
  }
}

// 5. Graceful shutdown handler
async function gracefulShutdown(signal: string) {
  console.log(`Received signal ${signal}. Starting graceful shutdown...`);
  
  try {
    // Stop accepting new HTTP requests
    await server.close();
    console.log('HTTP server closed.');

    // Close BullMQ producer queues
    await closeQueues();
    console.log('BullMQ queues closed.');

    // Drain and close PostgreSQL connection pool
    await pool.end();
    console.log('PostgreSQL pool drained.');

    process.exit(0);
  } catch (err) {
    console.error('Error during graceful shutdown:', err);
    process.exit(1);
  }
}

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));

main();
