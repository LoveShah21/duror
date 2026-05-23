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
const fastify_1 = __importDefault(require("fastify"));
const websocket_1 = __importDefault(require("@fastify/websocket"));
const path = __importStar(require("path"));
const dotenv = __importStar(require("dotenv"));
const routes_1 = require("./api/routes");
const interpreter_1 = require("./state-machine/interpreter");
const client_1 = require("./db/client");
const producer_1 = require("./queue/producer");
dotenv.config();
const server = (0, fastify_1.default)({ logger: true });
async function main() {
    try {
        // 1. Register Fastify WebSocket support
        await server.register(websocket_1.default);
        // 2. Register application routes
        await server.register(routes_1.registerRoutes);
        // 3. Load existing workflow definitions from local directory
        const workflowsDir = path.resolve(__dirname, '../workflows');
        console.log(`Scanning directory for workflow definitions: ${workflowsDir}`);
        (0, interpreter_1.loadWorkflowDefinitionsFromFolder)(workflowsDir);
        const port = parseInt(process.env.PORT || '3000', 10);
        const host = process.env.HOST || '0.0.0.0';
        // 4. Start the Fastify server
        await server.listen({ port, host });
        console.log(`Duror Orchestrator running on http://${host}:${port}`);
        // 5. Start stale-worker detector (every 60s, reclaims steps with stale heartbeats)
        const { startStaleWorkerDetector } = await Promise.resolve().then(() => __importStar(require('./jobs/stale-worker-detector')));
        startStaleWorkerDetector(60_000);
        console.log('Stale-worker detector started.');
    }
    catch (err) {
        server.log.error(err);
        process.exit(1);
    }
}
// 5. Graceful shutdown handler
async function gracefulShutdown(signal) {
    console.log(`Received signal ${signal}. Starting graceful shutdown...`);
    try {
        // Stop accepting new HTTP requests
        await server.close();
        console.log('HTTP server closed.');
        // Close BullMQ producer queues
        await (0, producer_1.closeQueues)();
        console.log('BullMQ queues closed.');
        // Drain and close PostgreSQL connection pool
        await client_1.pool.end();
        console.log('PostgreSQL pool drained.');
        process.exit(0);
    }
    catch (err) {
        console.error('Error during graceful shutdown:', err);
        process.exit(1);
    }
}
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));
main();
