import type pg from 'pg';
import type { Airlock } from './airlock.js';
import type { S3Proxy } from './s3.js';
import type { GitHubProxy } from './github.js';
import type { SlackProxy } from './slack.js';
import { LATE_SIDE_EFFECT, RollikeyError, assertRunId, fenceRun, isLocalDbAction, runLockKey, type OnDrift, type SnapshotRow } from './ledger.js';
import type { PostgresProxy } from './postgres.js';
import type { StripeProxy } from './stripe.js';

export interface RevertStep {
  seq: number;
  snapshotId: string;
  actionType: SnapshotRow['action_type'];
  target: string;
  /** 'skipped': an acknowledged revert_failed snapshot the operator chose to skip (skipStepIds). */
  status: 'reverted' | 'revert_failed' | 'skipped';
  compensation?: Record<string, unknown>;
  error?: string;
  /** Error code (e.g. row_drift, object_drift, item_drift, message_drift, pull_merged, in_flight, run_busy). */
  code?: string;
  /** Ids / keys / numbers / message ts whose live state changed after the agent's action. */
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
  /** true when LIFO ran to the end: every step was compensated (or explicitly skipped via skipStepIds). */
  complete: boolean;
  /** The run is fenced: no new mutation or airlock message can be added to it. */
  fenced: true;
  onDrift: OnDrift;
  emails: AirlockCancelReport;
  slack: AirlockCancelReport;
  steps: RevertStep[];
  /** seqs still un-reverted because LIFO halted at the first failure. */
  remaining: number[];
  /** Snapshot ids skipped by the operator (still 'revert_failed'; their side effect was NOT undone). */
  skipped: string[];
  /** Side effects that cannot be recalled (e.g. a Slack post already sent via incoming webhook). */
  unrecallable: { seq: number; snapshotId: string; actionType: SnapshotRow['action_type']; target: string; compensation: Record<string, unknown> }[];
}

export interface RevertOptions {
  /** 'halt' (default): stop LIFO for review when live state changed after the agent. 'overwrite': restore anyway. */
  onDrift?: OnDrift;
  /**
   * Snapshot ids of acknowledged 'revert_failed' steps to skip, so LIFO can continue past them.
   * Only 'revert_failed' rows are skippable; the row stays 'revert_failed' and is reported in `skipped`.
   */
  skipStepIds?: string[];
}

export interface RevertDeps {
  pool: pg.Pool;
  airlock: Airlock;
  postgres: PostgresProxy;
  stripe: StripeProxy;
  s3: S3Proxy;
  github: GitHubProxy;
  slack: SlackProxy;
  /** Lazy per-connector setup (e.g. S3 buckets) run just before a step of that connector. */
  prepare?: (actionType: SnapshotRow['action_type']) => Promise<void>;
}

const REVERTABLE = `('applied', 'pending', 'revert_failed', 'reverting')`;

/** S3 / GitHub calls whose outbound request may still be in flight while the row is young. */
const IN_FLIGHT_CONNECTORS = /^(s3|github)\./;
const DEFAULT_IN_FLIGHT_WINDOW_MS = 60_000;

/**
 * ROLLIKEY_INFLIGHT_WINDOW_MS (default 60000): a 'pending' S3 / GitHub snapshot with no receipt
 * younger than this is treated as still in flight, and LIFO halts on it. Read on every revert.
 */
export function inflightWindowMs(raw = process.env.ROLLIKEY_INFLIGHT_WINDOW_MS): number {
  if (raw === undefined || raw === '') return DEFAULT_IN_FLIGHT_WINDOW_MS;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 0) throw new RollikeyError('invalid_config', `ROLLIKEY_INFLIGHT_WINDOW_MS must be a non-negative integer, got "${raw}"`);
  return n;
}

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
  const skipIds = opts.skipStepIds ?? [];
  if (!Array.isArray(skipIds) || skipIds.some((id) => typeof id !== 'string' || !/^\d{1,19}$/.test(id))) {
    throw new RollikeyError('invalid_skip_step_ids', 'skipStepIds must be an array of snapshot ids');
  }
  const skipSet = new Set(skipIds);
  const windowMs = inflightWindowMs();
  const client = await deps.pool.connect();
  // The client is held across S3 / GitHub / Stripe / Slack calls: a connection dropped by the server
  // meanwhile emits 'error' on it, which must not crash the process (the failing query still throws).
  const onClientError = () => {};
  client.on('error', onClientError);
  // Tracked separately from success: a lock_timeout (55P03) can race the lock grant (Postgres bug
  // #17686), leaving the session holding a lock whose acquisition reported failure.
  let lockAttempted = false;
  try {
    // Session-level lock: blocks new mutations in this run for the whole revert.
    await client.query(`SET lock_timeout = '10s'`);
    try {
      lockAttempted = true;
      await client.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(runId)]);
    } catch (err) {
      throw new RollikeyError('run_busy', `Could not lock run "${runId}" (another revert or mutation holds it): ${(err as Error).message}`);
    }
    await client.query('SET lock_timeout = 0');
    await fenceRun(client, runId);

    // Stop everything outbound first: held emails and held Slack posts.
    // All on the checked-out client: a revert never needs a second pool connection to get here,
    // so many concurrent reverts cannot deadlock on pool checkout.
    const emails = await deps.airlock.cancelRun(runId, client);
    const slack = await deps.slack.cancelRun(runId, client);

    const { rows: snaps } = await client.query<SnapshotRow>(
      `SELECT * FROM rollikey_snapshots WHERE run_id = $1 AND status IN ${REVERTABLE} ORDER BY seq DESC`,
      [runId],
    );

    const steps: RevertStep[] = [];
    const skipped: string[] = [];
    const unrecallable: RevertReport['unrecallable'] = [];
    let haltedAt = -1;
    for (const [i, listed] of snaps.entries()) {
      const base = { seq: listed.seq, snapshotId: listed.id, actionType: listed.action_type, target: listed.target };
      if (skipSet.has(String(listed.id)) && listed.status === 'revert_failed') {
        const note = { skipped: true, by: 'operator', at: new Date().toISOString() };
        await client.query(
          `UPDATE rollikey_snapshots SET compensation = COALESCE(compensation, '{}'::jsonb) || $2::jsonb WHERE id = $1 AND status = 'revert_failed'`,
          [listed.id, JSON.stringify(note)],
        );
        skipped.push(String(listed.id));
        steps.push({ ...base, status: 'skipped', compensation: note, ...(listed.error ? { error: listed.error } : {}) });
        continue;
      }
      let claimed = false;
      try {
        let compensation: Record<string, unknown>;
        if (isLocalDbAction(listed.action_type)) {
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
          if (IN_FLIGHT_CONNECTORS.test(listed.action_type)) {
            // The agent's S3 / GitHub request may still be on the wire: never revert the earlier
            // steps underneath it. Halt (row untouched, still 'pending') until it lands or the window
            // passes (crashed process), then restore as usual. A partial batch receipt whose failing
            // request may still land (inFlight: true) is held the same way. Checked before prepare(),
            // so a connector setup failure can never be what decides an in-flight row's fate.
            const { rowCount } = await client.query(
              `SELECT 1 FROM rollikey_snapshots
                WHERE id = $1 AND status = 'pending'
                  AND (after_state IS NULL OR (jsonb_typeof(after_state) = 'object' AND after_state->'inFlight' = 'true'::jsonb))
                  AND created_at > now() - make_interval(secs => $2::double precision / 1000)`,
              [listed.id, windowMs],
            );
            if (rowCount) {
              throw new RollikeyError(
                'in_flight',
                `${listed.action_type} (snapshot ${listed.id}) may still be in flight; retry the revert once it lands (or after ${windowMs} ms)`,
              );
            }
          }
          await deps.prepare?.(listed.action_type);
          // Atomic claim before any external call; the claimed row carries the freshest after_state.
          const { rows } = await client.query<SnapshotRow>(
            `UPDATE rollikey_snapshots SET status = 'reverting' WHERE id = $1 AND status IN ${REVERTABLE} RETURNING *`,
            [listed.id],
          );
          const snap = rows[0];
          if (!snap) continue; // resolved (e.g. failed) since we listed it
          claimed = true;
          // Ledger / queue reads of the inverses reuse this client: no nested pool checkout.
          if (snap.action_type.startsWith('stripe.')) compensation = await deps.stripe.compensate(snap, client);
          else if (snap.action_type.startsWith('s3.')) compensation = await deps.s3.restore(snap, { onDrift });
          else if (snap.action_type.startsWith('github.')) compensation = await deps.github.restore(snap, { onDrift });
          else if (snap.action_type.startsWith('slack.')) compensation = await deps.slack.compensate(snap, client, { onDrift });
          else throw new RollikeyError('unknown_action', `No inverse for ${snap.action_type}`);
          await markReverted(client, snap.id, compensation, ['reverting']);
        }
        steps.push({ ...base, status: 'reverted', compensation });
        if (compensation.unrecallable === true) unrecallable.push({ ...base, compensation });
      } catch (err) {
        await client.query('ROLLBACK').catch(() => {});
        const e = err as Error & { code?: string; details?: Record<string, unknown> };
        const details = e instanceof RollikeyError ? e.details : undefined;
        // A step that failed before it was claimed keeps its status when it is an in-flight hold, or
        // a receiptless 'pending' row (e.g. prepare() failed): the next revert checks it afresh
        // (window, receipt) instead of finding a 'revert_failed' row that bypasses the hold.
        const unclaimed = !claimed && !isLocalDbAction(listed.action_type);
        const leavePending = unclaimed && (e.code === 'in_flight' || (listed.status === 'pending' && listed.after_state === null));
        if (!leavePending) await client.query(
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

    // Authoritative completion check, still under the run lock: a late receipt or a reopen that
    // landed while LIFO was running is not in the initial worklist, so `complete` is decided by
    // what the ledger holds now, never by that worklist.
    const { rows: left } = await client.query<{ seq: number }>(
      `SELECT seq FROM rollikey_snapshots
        WHERE run_id = $1 AND status IN ${REVERTABLE}
          AND NOT (status = 'revert_failed' AND id::text = ANY($2::text[]))
        ORDER BY seq DESC`,
      [runId, skipped],
    );
    const remaining = left.map((r) => Number(r.seq));
    return { runId, complete: haltedAt < 0 && remaining.length === 0, fenced: true, onDrift, emails, slack, steps, remaining, skipped, unrecallable };
  } finally {
    // Unlocking a lock that was never granted is a harmless no-op (returns false).
    if (lockAttempted) await client.query('SELECT pg_advisory_unlock(hashtext($1))', [runLockKey(runId)]).catch(() => {});
    await client.query('RESET lock_timeout').catch(() => {});
    client.off('error', onClientError);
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
