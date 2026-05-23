/**
 * Duror Stale-Worker Detector
 * ============================
 * Runs every 60 seconds. Finds step_runs WHERE status='in_progress' AND
 * last_heartbeat_at < NOW() - INTERVAL '2 minutes'. Resets them to 'pending'
 * and triggers runTransition() for each affected workflow.
 *
 * Per ARCHITECTURE.md Section 1: "Background heartbeat thread extends lock at
 * 1/3 of duration. If not stale → let original worker continue."
 */

import { query } from '../db/client';
import { runTransition } from '../state-machine/interpreter';

export function startStaleWorkerDetector(intervalMs: number = 60_000): NodeJS.Timeout {
  console.log(`Stale-worker detector started (interval: ${intervalMs}ms, timeout: 2 min heartbeat)`);

  return setInterval(async () => {
    try {
      const result = await query(`
        UPDATE step_runs
        SET
          status = 'pending',
          worker_id = NULL,
          worker_instance_id = NULL,
          claimed_at = NULL,
          next_retry_at = NULL
        WHERE
          status = 'in_progress'
          AND last_heartbeat_at < NOW() - INTERVAL '2 minutes'
        RETURNING id, workflow_run_id, step_name
      `);

      if (result.rows.length > 0) {
        console.warn(
          `[StaleWorkerDetector] Reclaimed ${result.rows.length} stale step run(s): ` +
          result.rows.map((r: any) => `${r.step_name}(${r.id})`).join(', ')
        );

        // Collect unique workflow_run_ids to trigger transitions
        const uniqueWorkflowIds = [...new Set(result.rows.map((r: any) => r.workflow_run_id as string))];

        for (const workflowRunId of uniqueWorkflowIds) {
          setImmediate(() =>
            runTransition(workflowRunId).catch((err: Error) =>
              console.error(`[StaleWorkerDetector] runTransition failed for ${workflowRunId}:`, err.message)
            )
          );
        }
      }
    } catch (err: any) {
      console.error('[StaleWorkerDetector] Error during stale detection sweep:', err.message);
    }
  }, intervalMs);
}
