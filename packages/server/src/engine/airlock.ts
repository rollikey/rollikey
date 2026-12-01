import type pg from 'pg';
import type { Redis } from 'ioredis';
import type { Transporter } from 'nodemailer';
import { z } from 'zod';
import { assertRunId, lockRunXact } from './ledger.js';

export const emailRequestSchema = z
  .object({
    runId: z.string(),
    to: z.union([z.email(), z.array(z.email()).min(1).max(50)]),
    subject: z.string().min(1).max(998),
    text: z.string().optional(),
    html: z.string().optional(),
    from: z.email().optional(),
  })
  .refine((r) => r.text !== undefined || r.html !== undefined, { message: 'Provide text and/or html' });
export type EmailRequest = z.infer<typeof emailRequestSchema>;

export interface AirlockRow {
  id: string;
  run_id: string;
  status: 'held' | 'releasing' | 'released' | 'cancelled' | 'failed';
  from_address: string;
  to_addresses: string[];
  subject: string;
  text_body: string | null;
  html_body: string | null;
  release_at: Date;
  attempts: number;
  smtp_message_id: string | null;
  error: string | null;
  created_at: Date;
  released_at: Date | null;
  cancelled_at: Date | null;
  releasing_at?: Date | null;
}

export interface AirlockDeps {
  pool: pg.Pool;
  redis: Redis;
  mailer: Transporter;
  holdSeconds: number;
  defaultFrom: string;
  log?: (msg: string) => void;
}

const MAX_ATTEMPTS = 5;
export const holdKey = (id: string) => `rollikey:airlock:hold:${id}`;
/** Redis rejects EX 0: a 0-second hold still gets a 1-second key (release_at stays exact). */
export const redisHoldSeconds = (holdSeconds: number) => Math.max(1, Math.ceil(holdSeconds));
/** A row stuck in 'releasing' longer than this is reported as an unknown delivery outcome. */
export const STALE_RELEASING_SECONDS = 300;

/** Fenced runs never release: shared by the email and Slack worker claims. */
export const notFencedSql = (table: string) => `NOT EXISTS (SELECT 1 FROM rollikey_runs r WHERE r.run_id = ${table}.run_id)`;

/** SMTP answered, but accepted none of the recipients (every one was rejected): nothing was sent. */
export class SmtpRejectedError extends Error {
  constructor(readonly rejected: string[]) {
    super(`SMTP rejected every recipient (${rejected.join(', ')})`);
    this.name = 'SmtpRejectedError';
  }
}

/** Nodemailer reports recipients as strings or { address } objects. */
const addressList = (v: unknown): string[] =>
  Array.isArray(v) ? v.map((a) => (typeof a === 'string' ? a : String((a as { address?: unknown })?.address ?? a))) : [];

/**
 * Did SMTP definitively reject the message (so it was certainly not accepted)? A server
 * response code, or a failure before any connection was made. Everything else (timeouts,
 * resets mid-DATA) is ambiguous: the message may have been accepted.
 */
export function isDefinitiveSmtpFailure(err: unknown): boolean {
  if (err instanceof SmtpRejectedError) return true;
  const e = err as { responseCode?: unknown; code?: unknown };
  if (typeof e.responseCode === 'number') return true;
  return typeof e.code === 'string' && ['ECONNREFUSED', 'EDNS', 'ENOTFOUND', 'EAUTH', 'EENVELOPE', 'EMESSAGE'].includes(e.code);
}

/** Best-effort Redis cleanup: a Redis outage must never abort a Postgres / Stripe rollback. */
export async function delHolds(redis: Redis, keys: string[], log?: (m: string) => void): Promise<void> {
  if (keys.length === 0) return;
  try { await redis.del(...keys); } catch (err) { log?.(`airlock: could not delete Redis hold keys (${(err as Error).message}); rows are already cancelled in Postgres`); }
}

/**
 * 60-second staging airlock. Every outbound email is written to
 * rollikey_airlock_queue and pinned by a Redis key with a TTL. The worker only
 * releases a message to SMTP once BOTH the Redis hold has expired and the
 * durable release_at has passed, so a Redis flush can't release mail early.
 */
export class Airlock {
  constructor(private readonly deps: AirlockDeps) {}

  async enqueue(req: EmailRequest): Promise<{ status: 'held'; id: string; runId: string; releaseAt: Date }> {
    assertRunId(req.runId);
    const { pool, redis, holdSeconds } = this.deps;
    const to = Array.isArray(req.to) ? req.to : [req.to];
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await lockRunXact(client, req.runId); // a fenced (reverted) run cannot queue new mail
      const { rows } = await client.query<AirlockRow>(
        `INSERT INTO rollikey_airlock_queue
           (run_id, status, from_address, to_addresses, subject, text_body, html_body, release_at)
         VALUES ($1, 'held', $2, $3, $4, $5, $6, now() + make_interval(secs => $7))
         RETURNING *`,
        [req.runId, req.from ?? this.deps.defaultFrom, to, req.subject, req.text ?? null, req.html ?? null, holdSeconds],
      );
      const row = rows[0]!;
      await redis.set(holdKey(row.id), req.runId, 'EX', redisHoldSeconds(holdSeconds));
      await client.query('COMMIT');
      return { status: 'held', id: row.id, runId: row.run_id, releaseAt: row.release_at };
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  /** Cancel every still-held email of a run. Already-released mail cannot be recalled and is reported. */
  async cancelRun(runId: string, db: pg.Pool | pg.PoolClient = this.deps.pool): Promise<{ cancelled: string[]; alreadySent: string[]; inFlight: string[] }> {
    const { redis } = this.deps;
    const { rows } = await db.query<{ id: string }>(
      `UPDATE rollikey_airlock_queue SET status = 'cancelled', cancelled_at = now()
        WHERE run_id = $1 AND status = 'held' RETURNING id`,
      [runId],
    );
    const cancelled = rows.map((r) => r.id);
    await delHolds(redis, cancelled.map(holdKey), this.deps.log);
    const { rows: sent } = await db.query<{ id: string; status: string }>(
      `SELECT id, status FROM rollikey_airlock_queue WHERE run_id = $1 AND status IN ('releasing', 'released') ORDER BY created_at`,
      [runId],
    );
    return { cancelled, alreadySent: sent.map((r) => r.id), inFlight: sent.filter((r) => r.status === 'releasing').map((r) => r.id) };
  }

  /** One worker pass: release every due message whose Redis hold has expired. */
  async releaseDue(limit = 25): Promise<number> {
    const { pool, redis } = this.deps;
    // Fenced rows are filtered inside the LIMIT, so they can never starve unrelated runs.
    const { rows: due } = await pool.query<{ id: string }>(
      `SELECT id FROM rollikey_airlock_queue
        WHERE status = 'held' AND release_at <= now() AND ${notFencedSql('rollikey_airlock_queue')}
        ORDER BY release_at LIMIT $1`,
      [limit],
    );
    let released = 0;
    for (const { id } of due) {
      if (await redis.exists(holdKey(id))) continue; // hold still active (e.g. clock skew)
      if (await this.deliver(id)) released++;
    }
    return released;
  }

  /** Operator override: skip the remaining hold and send one held message now. */
  async releaseNow(id: string): Promise<'released' | 'not_held' | 'send_failed' | 'in_flight'> {
    const { rows } = await this.deps.pool.query<{ id: string }>(
      `SELECT id FROM rollikey_airlock_queue WHERE id = $1 AND status = 'held'`,
      [id],
    );
    if (rows.length === 0) return 'not_held';
    await delHolds(this.deps.redis, [holdKey(id)], this.deps.log);
    const sent = await this.deliver(id);
    if (sent) return 'released';
    const { rows: after } = await this.deps.pool.query<{ status: string }>(
      `SELECT status FROM rollikey_airlock_queue WHERE id = $1`,
      [id],
    );
    const st = after[0]?.status;
    return st === 'released' ? 'released' : st === 'cancelled' ? 'not_held' : st === 'releasing' ? 'in_flight' : 'send_failed';
  }

  /**
   * Atomically claim one held message and hand it to SMTP. Returns true when it was sent.
   * At-most-once: once sendMail() has been invoked, the row never goes back to 'held'
   * unless SMTP definitively rejected it; an ambiguous outcome stays 'releasing' for review.
   */
  private async deliver(id: string): Promise<boolean> {
    const { pool, mailer } = this.deps;
    // Atomic claim: a concurrent cancelRun() and this UPDATE cannot both win; fenced runs never release.
    const { rows } = await pool.query<AirlockRow>(
      `UPDATE rollikey_airlock_queue SET status = 'releasing', releasing_at = now(), attempts = attempts + 1
        WHERE id = $1 AND status = 'held' AND ${notFencedSql('rollikey_airlock_queue')} RETURNING *`,
      [id],
    );
    const msg = rows[0];
    if (!msg) return false;
    let info: { messageId?: string; accepted?: unknown; rejected?: unknown };
    let partiallyRejected: string[] = [];
    try {
      info = await mailer.sendMail({
        from: msg.from_address,
        to: msg.to_addresses,
        subject: msg.subject,
        ...(msg.text_body !== null ? { text: msg.text_body } : {}),
        ...(msg.html_body !== null ? { html: msg.html_body } : {}),
        headers: { 'X-Rollikey-Run-Id': msg.run_id, 'X-Rollikey-Airlock-Id': msg.id },
      });
      // The server answered per recipient: none accepted means nothing was sent (definitive);
      // some accepted means it WAS sent, and the rejected addresses are recorded on the row.
      const accepted = addressList(info.accepted);
      const rejected = addressList(info.rejected);
      if (accepted.length === 0 && rejected.length > 0) throw new SmtpRejectedError(rejected);
      partiallyRejected = rejected;
    } catch (err) {
      const message = (err as Error).message;
      if (isDefinitiveSmtpFailure(err)) {
        const giveUp = msg.attempts >= MAX_ATTEMPTS;
        // A run fenced while we were sending never goes back to 'held': the message is cancelled.
        await pool.query(
          `UPDATE rollikey_airlock_queue
              SET status = CASE WHEN ${notFencedSql('rollikey_airlock_queue')} THEN $2 ELSE 'cancelled' END,
                  cancelled_at = CASE WHEN ${notFencedSql('rollikey_airlock_queue')} THEN cancelled_at ELSE now() END,
                  error = $3, release_at = now() + make_interval(secs => $4), releasing_at = NULL
            WHERE id = $1 AND status = 'releasing'`,
          [msg.id, giveUp ? 'failed' : 'held', message, 10 * msg.attempts],
        ).catch((e) => this.deps.log?.(`airlock: could not record send failure for ${msg.id}: ${(e as Error).message}`));
      } else {
        await pool.query(`UPDATE rollikey_airlock_queue SET error = $2 WHERE id = $1 AND status = 'releasing'`, [msg.id, `delivery outcome unknown: ${message}`])
          .catch(() => {});
      }
      this.deps.log?.(`airlock: send failed for ${msg.id}: ${message}`);
      return false;
    }
    // Sent. A DB error from here on leaves the row 'releasing'; it is never re-queued.
    try {
      await pool.query(
        `UPDATE rollikey_airlock_queue SET status = 'released', released_at = now(), smtp_message_id = $2, error = $3
          WHERE id = $1 AND status = 'releasing'`,
        [msg.id, info.messageId ?? null, partiallyRejected.length ? `SMTP rejected recipient(s): ${partiallyRejected.join(', ')}` : null],
      );
    } catch (err) {
      this.deps.log?.(`airlock: ${msg.id} was SENT but could not be marked released (${(err as Error).message}); it stays 'releasing'`);
    }
    this.deps.log?.(`airlock: released ${msg.id} (run ${msg.run_id}) to ${msg.to_addresses.join(', ')}`);
    return true;
  }

  startWorker(intervalMs = 1000): { stop(): Promise<void> } {
    let stopped = false;
    let running: Promise<unknown> = Promise.resolve();
    const timer = setInterval(() => {
      if (stopped) return;
      running = running
        .then(() => this.releaseDue())
        .catch((err) => this.deps.log?.(`airlock worker error: ${(err as Error).message}`));
    }, intervalMs);
    return {
      async stop() {
        stopped = true;
        clearInterval(timer);
        await running;
      },
    };
  }

  async listRun(runId: string): Promise<AirlockRow[]> {
    const { rows } = await this.deps.pool.query<AirlockRow>(
      'SELECT * FROM rollikey_airlock_queue WHERE run_id = $1 ORDER BY created_at',
      [runId],
    );
    return rows;
  }
}
