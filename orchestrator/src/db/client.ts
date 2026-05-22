import { Pool, PoolClient } from 'pg';
import * as dotenv from 'dotenv';

dotenv.config();

const connectionString = process.env.DATABASE_URL || 'postgresql://duror:duror_password@localhost:5432/duror';

export const pool = new Pool({
  connectionString,
  max: 20, // Dedicated pool size for orchestrator as per architecture recommendation
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 2000,
});

pool.on('error', (err) => {
  console.error('Unexpected error on idle PostgreSQL client', err);
});

export async function query(text: string, params?: any[]) {
  const start = Date.now();
  const res = await pool.query(text, params);
  const duration = Date.now() - start;
  // Can add basic log / metrics instrumentation here
  return res;
}

export async function withTransaction<T>(
  callback: (client: PoolClient) => Promise<T>
): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await callback(client);
    await client.query('COMMIT');
    return result;
  } catch (e) {
    await client.query('ROLLBACK');
    throw e;
  } finally {
    client.release();
  }
}

/**
 * Acquire a transaction-level advisory lock on a workflow run ID (UUID).
 * The lock will be automatically released when the transaction commits or rolls back.
 */
export async function acquireWorkflowLock(client: PoolClient, workflowRunId: string): Promise<void> {
  // Convert UUID to 64-bit bigint by stripping dashes and converting first 16 hex characters to bigint
  const lockQuery = `
    SELECT pg_advisory_xact_lock(
      ('x' || substr(replace($1::text, '-', ''), 1, 16))::bit(64)::bigint
    )
  `;
  await client.query(lockQuery, [workflowRunId]);
}
