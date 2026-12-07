import type pg from 'pg';

export type ActionType =
  | 'pg.update' | 'pg.delete' | 'db.insert' | 'stripe.refund' | 'stripe.authorize_hold'
  | 's3.put' | 's3.delete' | 's3.acl'
  | 'github.issue_update' | 'github.pr_update' | 'github.branch_delete' | 'github.create_item'
  | 'slack.post' | 'slack.archive' | 'slack.edit_message'
  /** Only ever 'blocked': an airlock email refused by a per-run cap. */
  | 'email.send';
export type SnapshotStatus = 'pending' | 'applied' | 'blocked' | 'failed' | 'reverting' | 'reverted' | 'revert_failed';

/** What revert() does when the live state no longer matches what the agent left behind. */
export type OnDrift = 'halt' | 'overwrite';
export interface RestoreOptions { onDrift: OnDrift }

export interface SnapshotRow {
  id: string;
  run_id: string;
  seq: number;
  action_type: ActionType;
  target: string;
  status: SnapshotStatus;
  request: unknown;
  before_state: unknown;
  after_state: unknown | null;
  rows_affected: number | null;
  amount_cents: string | null;
  block_reason: string | null;
  error: string | null;
  compensation: unknown | null;
  /** pg.* / db.*: format_type() of every column when the snapshot was taken (null on older snapshots). */
  column_types?: Record<string, string> | null;
  created_at: Date;
  reverted_at: Date | null;
}

export interface NewSnapshot {
  runId: string;
  seq: number;
  actionType: ActionType;
  target: string;
  status: SnapshotStatus;
  request: unknown;
  beforeState: unknown;
  afterState?: unknown;
  rowsAffected?: number;
  amountCents?: number;
  blockReason?: string;
  /** pg.*: format_type() per column, verified again before a restore writes anything. */
  columnTypes?: Record<string, string>;
}

export const RUN_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

export function runLockKey(runId: string): string {
  return `rollikey:run:${runId}`;
}

/**
 * Serialises every mutation (and revert) within one run, so per-run `seq` is
 * gap-free and LIFO order is exactly the order the calls were applied in.
 * Refuses runs that have been fenced by revert(): checked before waiting on the lock (a fenced
 * run fails fast instead of queueing behind a long revert) and again once the lock is held.
 * Must be called inside a transaction.
 */
export async function lockRunXact(client: pg.PoolClient, runId: string): Promise<void> {
  await assertNotFenced(client, runId);
  await client.query(`SET LOCAL lock_timeout = '5s'`);
  try {
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [runLockKey(runId)]);
  } catch (err) {
    throw asRunBusy(err, runId);
  }
  await assertNotFenced(client, runId);
}

/** Postgres lock_not_available (lock_timeout expired). */
export const LOCK_NOT_AVAILABLE = '55P03';

/** Map a lock_timeout expiry to RollikeyError('run_busy'); any other error passes through unchanged. */
export function asRunBusy(err: unknown, runId: string): unknown {
  if ((err as { code?: unknown })?.code === LOCK_NOT_AVAILABLE) {
    return new RollikeyError('run_busy', `Run "${runId}" is busy (another revert or mutation holds its lock); retry shortly`);
  }
  return err;
}

export async function assertNotFenced(client: pg.PoolClient | pg.Pool, runId: string): Promise<void> {
  const { rowCount } = await client.query('SELECT 1 FROM rollikey_runs WHERE run_id = $1', [runId]);
  if (rowCount) {
    throw new RollikeyError('run_fenced', `Run "${runId}" has been reverted and is fenced; start a new runId for new actions`);
  }
}

/** Record a run as reverted: from now on no mutation, airlock enqueue or airlock release may happen in it. */
export async function fenceRun(client: pg.PoolClient | pg.Pool, runId: string): Promise<void> {
  await client.query('INSERT INTO rollikey_runs (run_id) VALUES ($1) ON CONFLICT DO NOTHING', [runId]);
}

export async function nextSeq(client: pg.PoolClient, runId: string): Promise<number> {
  const { rows } = await client.query<{ seq: number }>(
    'SELECT COALESCE(MAX(seq), 0) + 1 AS seq FROM rollikey_snapshots WHERE run_id = $1',
    [runId],
  );
  return rows[0]!.seq;
}

export async function insertSnapshot(client: pg.PoolClient | pg.Pool, s: NewSnapshot): Promise<SnapshotRow> {
  const { rows } = await client.query<SnapshotRow>(
    `INSERT INTO rollikey_snapshots
       (run_id, seq, action_type, target, status, request, before_state, after_state,
        rows_affected, amount_cents, block_reason, column_types)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
     RETURNING *`,
    [
      s.runId,
      s.seq,
      s.actionType,
      s.target,
      s.status,
      JSON.stringify(s.request),
      JSON.stringify(s.beforeState),
      s.afterState === undefined ? null : JSON.stringify(s.afterState),
      s.rowsAffected ?? null,
      s.amountCents ?? null,
      s.blockReason ?? null,
      s.columnTypes === undefined ? null : JSON.stringify(s.columnTypes),
    ],
  );
  return rows[0]!;
}

/** Snapshots whose forward change and inverse both run in the local Postgres transaction. */
export const isLocalDbAction = (actionType: string): boolean => actionType.startsWith('pg.') || actionType.startsWith('db.');

export function assertRunId(runId: string): void {
  if (!RUN_ID_PATTERN.test(runId)) {
    throw new RollikeyError('invalid_run_id', `runId must match ${RUN_ID_PATTERN}`);
  }
}

export class RollikeyError extends Error {
  constructor(
    readonly code: string,
    message: string,
    /** Structured context (e.g. drifted ids) persisted on the snapshot when a revert step halts. */
    readonly details?: Record<string, unknown>,
  ) {
    super(message);
    this.name = 'RollikeyError';
  }
}

/**
 * Connector write-ahead pattern: commit a ledger row (seq reserved under the run lock)
 * BEFORE the external side effect, so a crash mid-call still leaves a revertable record.
 */
export async function recordAction(pool: pg.Pool, s: Omit<NewSnapshot, 'seq'>): Promise<SnapshotRow> {
  assertRunId(s.runId);
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await lockRunXact(client, s.runId);
    const seq = await nextSeq(client, s.runId);
    const row = await insertSnapshot(client, { ...s, seq });
    await client.query('COMMIT');
    return row;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

export const LATE_SIDE_EFFECT = 'side effect landed after revert started; re-run revert()';

/** Rows a late side effect can still land on (everything except applied / blocked / failed). */
const LATE_STATUSES = `('pending', 'reverting', 'revert_failed', 'reverted')`;

/**
 * pending -> applied, compare-and-set, and only while the run is not fenced.
 *
 * When the CAS misses (the run was fenced, or a revert already claimed / reverted the row) the
 * side effect landed after the revert started:
 *   - the provider receipt is ALWAYS persisted (after_state), so a later revert() can undo it;
 *   - the row ALWAYS becomes 'revert_failed', whatever compensation an earlier revert recorded:
 *     a revert that ran before the write landed (e.g. an S3 put or GitHub PATCH found "unchanged")
 *     never undid it, and every connector inverse is idempotent against an already-undone effect;
 *   - 'late_side_effect' is always thrown, so the caller never reports 'applied' in a fenced run.
 * A duplicate completion of an already-'applied' row is a no-op.
 */
export async function completeAction(pool: pg.Pool, id: string, afterState: unknown): Promise<void> {
  const after = afterState === undefined ? null : JSON.stringify(afterState);
  const res = await pool.query(
    `UPDATE rollikey_snapshots SET status = 'applied', after_state = $2, error = NULL
      WHERE id = $1 AND status = 'pending'
        AND NOT EXISTS (SELECT 1 FROM rollikey_runs r WHERE r.run_id = rollikey_snapshots.run_id)`,
    [id, after],
  );
  if (res.rowCount === 1) return;
  const { rows } = await pool.query<{ status: SnapshotStatus }>(
    `WITH flipped AS (
       UPDATE rollikey_snapshots
          SET after_state = COALESCE($2::jsonb, after_state), status = 'revert_failed', error = $3
        WHERE id = $1 AND status IN ${LATE_STATUSES}
        RETURNING run_id, seq, action_type, status
     ),${reopenEarlier('$4')}
     SELECT status FROM flipped`,
    [id, after, LATE_SIDE_EFFECT, REOPENED_BY_LATE_SIDE_EFFECT],
  );
  if (rows.length === 0) return; // duplicate completion of an applied row (or a blocked / failed row)
  throw new RollikeyError('late_side_effect', `Snapshot ${id}: ${LATE_SIDE_EFFECT}`);
}

export const REOPENED_BY_LATE_SIDE_EFFECT = 'reopened: a later step of this run changed the same state after revert started; re-run revert()';
/** Connectors whose inverse restores a saved state (unlike Stripe / Slack compensations). */
const stateBased = (col: string) => `(${col} LIKE 'pg.%' OR ${col} LIKE 'db.%' OR ${col} LIKE 's3.%' OR ${col} LIKE 'github.%')`;

/**
 * CTE fragment run in the same statement that flips a state-based step (seq N, CTE "flipped") to
 * 'revert_failed' after a late side effect. Every earlier state-based step of the run that was
 * already 'reverted' restored its Before State underneath a value that has since changed again:
 * reopen them ('revert_failed'), so the next revert() walks N, N-1, ... back to the very first
 * Before State instead of stranding an intermediate value (A -> B -> C never ends at B).
 * A step still 'reverting' (claimed by a concurrent revert) is reopened too: its markReverted()
 * compare-and-set on 'reverting' then misses, so that revert halts instead of reporting it done.
 * Stripe / Slack compensations are never reopened.
 */
const reopenEarlier = (errorParam: string) => `
     reopened AS (
       UPDATE rollikey_snapshots s SET status = 'revert_failed', error = ${errorParam}
         FROM flipped f
        WHERE f.status = 'revert_failed' AND ${stateBased('f.action_type')}
          AND s.run_id = f.run_id AND s.seq < f.seq AND s.status IN ('reverted', 'reverting') AND ${stateBased('s.action_type')}
        RETURNING s.id
     )`;

/**
 * Record an error (and any provider receipt) on a row whose outcome is not final.
 *
 * Without a receipt: only the error of a 'pending' / 'revert_failed' row is updated (a
 * late-side-effect marker is kept); the status never changes.
 *
 * With a receipt (the provider applied at least part of the call):
 *   - an unfenced 'pending' row keeps the receipt and stays 'pending' (e.g. a transient ledger
 *     error after the provider call): revert() works from exactly what the provider reported;
 *   - a row whose revert already started ('reverting' / 'reverted' / 'revert_failed', or a
 *     'pending' row of a fenced run) keeps the receipt, becomes 'revert_failed', reopens the
 *     earlier reverted state-based steps (see reopenEarlier) and 'late_side_effect' is thrown, so
 *     no caller ever reports 'pending' inside a fenced or reverted run.
 */
export async function noteActionError(pool: pg.Pool, id: string, message: string, afterState?: unknown): Promise<void> {
  if (afterState === undefined) {
    await pool.query(
      `UPDATE rollikey_snapshots
          SET error = CASE WHEN status = 'revert_failed' AND error = $3 THEN error ELSE $2 END
        WHERE id = $1 AND status IN ('pending', 'revert_failed')`,
      [id, message, LATE_SIDE_EFFECT],
    );
    return;
  }
  const late = `(status <> 'pending' OR EXISTS (SELECT 1 FROM rollikey_runs r WHERE r.run_id = rollikey_snapshots.run_id))`;
  const { rows } = await pool.query<{ status: SnapshotStatus }>(
    `WITH flipped AS (
       UPDATE rollikey_snapshots
          SET after_state = COALESCE($2::jsonb, after_state),
              status = CASE WHEN ${late} THEN 'revert_failed' ELSE status END,
              error = CASE WHEN ${late} THEN $4 ELSE $3 END
        WHERE id = $1 AND status IN ${LATE_STATUSES}
        RETURNING run_id, seq, action_type, status
     ),${reopenEarlier('$5')}
     SELECT status FROM flipped`,
    [id, JSON.stringify(afterState), message, LATE_SIDE_EFFECT, REOPENED_BY_LATE_SIDE_EFFECT],
  );
  if (rows[0]?.status === 'revert_failed') throw new RollikeyError('late_side_effect', `Snapshot ${id}: ${LATE_SIDE_EFFECT}`);
}

/**
 * For a best-effort receipt write (`.catch(rethrowLate)`): a ledger error is swallowed, but a
 * late side effect is not, so the caller never reports 'pending' for a fenced / reverted run.
 */
export function rethrowLate(err: unknown): void {
  if (err instanceof RollikeyError && err.code === 'late_side_effect') throw err;
}

/** pending -> failed: only for definitive rejections where the side effect certainly did not happen. */
export async function failAction(pool: pg.Pool, id: string, message: string): Promise<void> {
  await pool.query(`UPDATE rollikey_snapshots SET status = 'failed', error = $2 WHERE id = $1 AND status = 'pending'`, [id, message]);
}

/** Never let a ledger write failure mask the result of an external call that already happened. */
export async function bestEffort(fn: () => Promise<unknown>): Promise<void> {
  try { await fn(); } catch { /* the row stays 'pending' and revert() reconciles it */ }
}

export function evaluateBulk(count: number, limit: number, noun: string): string | null {
  return count > limit ? `Blast-radius gate: affects ${count} ${noun} (limit ${limit} per call)` : null;
}
