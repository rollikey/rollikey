import type pg from 'pg';
import type { Airlock } from './airlock.js';
import type { S3Proxy } from './s3.js';
import type { GitHubProxy } from './github.js';
import type { SlackProxy } from './slack.js';
import { LATE_SIDE_EFFECT, RollikeyError, assertRunId, fenceRun, runLockKey, type OnDrift, type SnapshotRow } from './ledger.js';
import type { PostgresProxy } from './postgres.js';
import type { StripeProxy } from './stripe.js';

export interface RevertStep {
  seq: number;
  snapshotId: string;
  actionType: SnapshotRow['action_type'];
  target: string;
  status: 'reverted' | 'revert_failed';
  compensation?: Record<string, unknown>;
  error?: string;
  /** Error code (e.g. row_drift, object_drift, item_drift, in_flight, run_busy). */
  code?: string;
  /** Ids / keys / numbers whose live state changed after the agent's action. */
  drifted?: unknown[];
}

export interface AirlockCancelReport {
  cancelled: string[];
  /** Released or being released (kept for backward compatibility: includes inFlight). */
  alreadySent: string[];
  /** Claimed by the worker and possibly mid-delivery: outcome not yet known. */
  inFlight: string[];
}

export interface RevertReport {
  runId: string;
  /** true when every applied action in the run has been compensated. */
  complete: boolean;
  /** The run is fenced: no new mutation or airlock message can be added to it. */
  fenced: true;
  onDrift: OnDrift;
  emails: AirlockCancelReport;
  slack: AirlockCancelReport;
  steps: RevertStep[];
  /** seqs still un-reverted because LIFO halted at the first failure. */
  remaining: number[];
}

export interface RevertOptions {
  /** 'halt' (default): stop LIFO for review when live state changed after the agent. 'overwrite': restore anyway. */
  onDrift?: OnDrift;
}

export interface RevertDeps {
  pool: pg.Pool;
  airlock: Airlock;
  postgres: PostgresProxy;
  stripe: StripeProxy;
  s3: S3Proxy;
  github: GitHubProxy;
  slack: SlackProxy;
}

const REVERTABLE = `('applied', 'pending', 'revert_failed', 'reverting')`;

/**
 * Deterministic LIFO revert:
 *   0. fence the run (no new mutation / airlock message can join it);
 *   1. cancel every still-held airlock email and Slack post of the run;
 *   2. walk the ledger in strict reverse `seq` order, claiming each external
 *      snapshot ('reverting') before calling its compensating inverse.
 * Halts at the first failure or drift so later inverses never run on top of an
 * un-reverted earlier state. Idempotent and resumable.
 */
export async function revertRun(deps: RevertDeps, runId: string, opts: RevertOptions = {}): Promise<RevertReport> {
  assertRunId(runId);
  const onDrift: OnDrift = opts.onDrift ?? 'halt';
  if (onDrift !== 'halt' && onDrift !== 'overwrite') throw new RollikeyError('invalid_on_drift', `onDrift must be "halt" or "overwrite"`);
  const client = await deps.pool.connect();
  let locked = false;
  try {
    // Session-level lock: blocks new mutations in this run for the whole revert.
    await client.query(`SET lock_timeout = '10s'`);
    try {
      await client.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(runId)]);
      locked = true;
    } catch (err) {
      throw new RollikeyError('run_busy', `Could not lock run "${runId}" (another revert or mutation holds it): ${(err as Error).message}`);
    }
    await client.query('SET lock_timeout = 0');
    await fenceRun(client, runId);

    // Stop everything outbound first: held emails and held Slack posts.
    const emails = await deps.airlock.cancelRun(runId);
    const slack = await deps.slack.cancelRun(runId);

    const { rows: snaps } = await client.query<SnapshotRow>(
      `SELECT * FROM rollikey_snapshots WHERE run_id = $1 AND status IN ${REVERTABLE} ORDER BY seq DESC`,
      [runId],
    );

    const steps: RevertStep[] = [];
    let haltedAt = -1;
    for (const [i, listed] of snaps.entries()) {
      const base = { seq: listed.seq, snapshotId: listed.id, actionType: listed.action_type, target: listed.target };
      try {
        let compensation: Record<string, unknown>;
        if (listed.action_type.startsWith('pg.')) {
          await client.query('BEGIN');
          const { rows } = await client.query<SnapshotRow>(
            `SELECT * FROM rollikey_snapshots WHERE id = $1 AND status IN ${REVERTABLE} FOR UPDATE`,
            [listed.id],
          );
          if (!rows[0]) { await client.query('ROLLBACK'); continue; }
          compensation = await deps.postgres.restore(client, rows[0], { onDrift });
          await markReverted(client, listed.id, compensation, ['applied', 'pending', 'revert_failed', 'reverting']);
          await client.query('COMMIT');
        } else {
          // Atomic claim before any external call; the claimed row carries the freshest after_state.
          const { rows } = await client.query<SnapshotRow>(
            `UPDATE rollikey_snapshots SET status = 'reverting' WHERE id = $1 AND status IN ${REVERTABLE} RETURNING *`,
            [listed.id],
          );
          const snap = rows[0];
          if (!snap) continue; // resolved (e.g. failed) since we listed it
          if (snap.action_type.startsWith('stripe.')) compensation = await deps.stripe.compensate(snap);
          else if (snap.action_type.startsWith('s3.')) compensation = await deps.s3.restore(snap, { onDrift });
          else if (snap.action_type.startsWith('github.')) compensation = await deps.github.restore(snap, { onDrift });
          else if (snap.action_type.startsWith('slack.')) compensation = await deps.slack.compensate(snap);
          else throw new RollikeyError('unknown_action', `No inverse for ${snap.action_type}`);
          await markReverted(client, snap.id, compensation, ['reverting']);
        }
        steps.push({ ...base, status: 'reverted', compensation });
      } catch (err) {
        await client.query('ROLLBACK').catch(() => {});
        const e = err as Error & { code?: string; details?: Record<string, unknown> };
        const details = e instanceof RollikeyError ? e.details : undefined;
        await client.query(
          `UPDATE rollikey_snapshots
              SET status = 'revert_failed',
                  error = CASE WHEN error = $4 THEN error ELSE $2 END,
                  compensation = COALESCE($3::jsonb, compensation)
            WHERE id = $1 AND status <> 'reverted'`,
          [listed.id, e.message, details ? JSON.stringify({ halted: true, onDrift, ...details }) : null, LATE_SIDE_EFFECT],
        );
        const drifted = Array.isArray(details?.drifted) ? (details.drifted as unknown[]) : undefined;
        steps.push({
          ...base, status: 'revert_failed', error: e.message,
          ...(typeof e.code === 'string' ? { code: e.code } : {}), ...(drifted ? { drifted } : {}),
        });
        haltedAt = i;
        break;
      }
    }

    const remaining = haltedAt < 0 ? [] : snaps.slice(haltedAt).map((s) => s.seq);
    return { runId, complete: haltedAt < 0, fenced: true, onDrift, emails, slack, steps, remaining };
  } finally {
    if (locked) await client.query('SELECT pg_advisory_unlock(hashtext($1))', [runLockKey(runId)]).catch(() => {});
    await client.query('RESET lock_timeout').catch(() => {});
    client.release();
  }
}

/** Compare-and-set: only a row still in one of `from` may become 'reverted'. */
async function markReverted(client: pg.PoolClient, id: string, compensation: unknown, from: string[]): Promise<void> {
  const res = await client.query(
    `UPDATE rollikey_snapshots SET status = 'reverted', reverted_at = now(), compensation = $2, error = NULL
      WHERE id = $1 AND status = ANY($3::text[])`,
    [id, JSON.stringify(compensation), from],
  );
  if (!res.rowCount) {
    throw new RollikeyError('state_changed', `Snapshot ${id} changed while it was being reverted (late side effect?); manual review required`, { compensation });
  }
}
