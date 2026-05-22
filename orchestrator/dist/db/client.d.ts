import { Pool, PoolClient } from 'pg';
export declare const pool: Pool;
export declare function query(text: string, params?: any[]): Promise<import("pg").QueryResult<any>>;
export declare function withTransaction<T>(callback: (client: PoolClient) => Promise<T>): Promise<T>;
/**
 * Acquire a transaction-level advisory lock on a workflow run ID (UUID).
 * The lock will be automatically released when the transaction commits or rolls back.
 */
export declare function acquireWorkflowLock(client: PoolClient, workflowRunId: string): Promise<void>;
