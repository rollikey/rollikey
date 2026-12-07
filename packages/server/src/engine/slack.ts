import type pg from 'pg';
import type { Redis } from 'ioredis';
import { z } from 'zod';
import { STALE_RELEASING_SECONDS, delHolds, notFencedSql, redisHoldSeconds } from './airlock.js';
import { RollikeyError, assertRunId, completeAction, evaluateBulk, failAction, lockRunXact, noteActionError, recordAction, rethrowLate, type RestoreOptions, type SnapshotRow } from './ledger.js';

/** Slack (or the local sink) definitively refused the post: it certainly was not delivered. */
export class SlackRejectedError extends Error {
  constructor(message: string, readonly slackError?: string) { super(message); this.name = 'SlackRejectedError'; }
}
/** Slack answered ok:false with an error that does not prove non-delivery (e.g. internal_error). */
export class SlackApiError extends Error {
  constructor(message: string, readonly slackError?: string) { super(message); this.name = 'SlackApiError'; }
}

/**
 * Slack Web API error codes that prove the message was NOT delivered. Anything else
 * (internal_error, fatal_error, request_timeout, unknown codes) is ambiguous: the post may exist.
 */
export const DEFINITIVE_SLACK_ERRORS: ReadonlySet<string> = new Set([
  'channel_not_found', 'not_in_channel', 'is_archived', 'msg_too_long', 'no_text', 'invalid_auth', 'not_authed',
  'account_inactive', 'token_revoked', 'missing_scope', 'ratelimited', 'invalid_arguments',
  'message_not_found', 'cant_update_message', 'edit_window_closed',
]);
interface Delivered { ts: string; channelId: string; backend: SlackBackendName }

export const slackPostSchema = z.object({
  runId: z.string(),
  channel: z.string().regex(/^#?[A-Za-z0-9._-]{1,80}$/, 'invalid channel'),
  text: z.string().min(1).max(4000),
  threadTs: z.string().optional(),
});
export const slackArchiveSchema = z.object({ runId: z.string(), channel: z.string().regex(/^#?[A-Za-z0-9._-]{1,80}$/) });
export const slackEditSchema = z.object({
  runId: z.string(),
  channel: z.string().regex(/^#?[A-Za-z0-9._-]{1,80}$/, 'invalid channel'),
  ts: z.string().regex(/^\d{1,12}\.\d{1,24}$/, 'invalid message ts'),
  text: z.string().min(1).max(4000),
});
export type SlackEditRequest = z.input<typeof slackEditSchema>;
export type SlackPostRequest = z.input<typeof slackPostSchema>;
export type SlackArchiveRequest = z.input<typeof slackArchiveSchema>;

export type SlackResult =
  | { status: 'held'; runId: string; seq: number; snapshotId: string; id: string; channel: string; releaseAt: Date; reasons: string[]; amountCents: 0 }
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; channel: string; ts: string; backend: SlackBackendName; amountCents: 0 }
  | { status: 'blocked'; runId: string; seq: number; snapshotId: string; reason: string; amountCents: 0 };

export type SlackEditResult =
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; channel: string; ts: string; backend: SlackBackendName; previousText: string; amountCents: 0 }
  | { status: 'blocked'; runId: string; seq: number; snapshotId: string; reason: string; amountCents: 0 };

export type SlackBackendName = 'sink' | 'bot' | 'webhook';

/** Before / After State of a slack.edit_message snapshot. */
interface EditState { channel: string; ts: string; text: string; channelId?: string; backend?: SlackBackendName }

export interface SlackQueueRow {
  id: string; run_id: string; status: 'held' | 'releasing' | 'released' | 'cancelled' | 'failed'; channel: string; text: string;
  thread_ts: string | null; reason: string; release_at: Date; attempts: number; message_ts: string | null; error: string | null;
  created_at: Date; released_at: Date | null; cancelled_at: Date | null; releasing_at?: Date | null; message_channel?: string | null;
  /** Backend that actually delivered the post (null before v0.1.3 or while not yet released). */
  delivery_backend?: SlackBackendName | null;
}

type Db = pg.Pool | pg.PoolClient;
const BACKENDS: ReadonlySet<string> = new Set(['bot', 'webhook', 'sink']);
/** Sink dedup keys: one stored message per direct-post snapshot / per airlock queue entry. */
export const sinkKeyOfSnapshot = (snapshotId: string) => `snapshot:${snapshotId}`;
export const sinkKeyOfQueue = (queueId: string) => `queue:${queueId}`;
/** No Slack request may hang a post, a release or a revert holding the run lock indefinitely. */
const SLACK_TIMEOUT_MS = 30_000;

/**
 * Backend of a delivery recorded before v0.1.3 (no backend stored), from the ts alone: webhook
 * receipts are "webhook:<ms>", Slack ts values carry exactly 6 decimals, and sink ts values carry
 * the microsecond timestamp plus a sequence number (more than 6 decimals).
 */
export function legacySlackBackend(ts: string): SlackBackendName {
  if (ts.startsWith('webhook:')) return 'webhook';
  return /^\d+\.\d{6}$/.test(ts) ? 'bot' : 'sink';
}

export interface SlackDeps {
  pool: pg.Pool;
  redis: Redis;
  botToken: string;
  webhookUrl: string;
  externalPrefixes: readonly string[];
  holdSeconds: number;
  maxBulkItems: number;
  log?: (m: string) => void;
}

const PLAIN_BROADCAST = /(?:^|[^\w])@(?:channel|here|everyone)\b/i;

const GT = 62;
const PIPE = 124;

function mentionHeadEnd(text: string, from: number): number {
  let j = from;
  while (j < text.length) {
    const c = text.charCodeAt(j);
    const ok =
      (c >= 48 && c <= 57) ||
      (c >= 65 && c <= 90) ||
      (c >= 97 && c <= 122) ||
      c === 94 ||
      c === 95 ||
      c === 45;
    if (!ok) break;
    j++;
  }
  return j;
}

function isBroadcastHead(head: string): boolean {
  return head === 'here' || head === 'channel' || head === 'everyone' || (head.startsWith('subteam^') && head.length > 8);
}

function hasBroadcastMention(text: string): boolean {
  if (PLAIN_BROADCAST.test(text)) return true;
  let pos = 0;
  while ((pos = text.indexOf('<!', pos)) !== -1) {
    const j = mentionHeadEnd(text, pos + 2);
    const delim = j < text.length ? text.charCodeAt(j) : -1;
    if ((delim === GT || delim === PIPE) && isBroadcastHead(text.slice(pos + 2, j).toLowerCase())) {
      return delim === GT || text.indexOf('>', j + 1) !== -1;
    }
    pos = j;
  }
  return false;
}
/** The distinct broadcast mentions in a text: "here", "channel", "everyone" or "subteam^<id>". */
export function broadcastMentions(text: string): Set<string> {
  const found = new Set<string>();
  for (const m of text.matchAll(/(?:^|[^\w])@(channel|here|everyone)\b/gi)) found.add(m[1]!.toLowerCase());
  let pos = 0;
  while ((pos = text.indexOf('<!', pos)) !== -1) {
    const j = mentionHeadEnd(text, pos + 2);
    const delim = j < text.length ? text.charCodeAt(j) : -1;
    if (j === pos + 2 || (delim !== GT && delim !== PIPE)) {
      pos = j;
      continue;
    }
    const end = delim === GT ? j : text.indexOf('>', j + 1);
    if (end === -1) break;
    const head = text.slice(pos + 2, j).toLowerCase();
    if (isBroadcastHead(head)) found.add(head);
    pos = end + 1;
  }
  return found;
}
export const slackHoldKey = (id: string) => `rollikey:slack:hold:${id}`;
const MAX_ATTEMPTS = 5;

/** Slack connector: high-blast posts go through the 60s airlock; delivery to a local sink unless live creds exist. */
export class SlackProxy {
  constructor(private readonly deps: SlackDeps) {}

  get backend(): SlackBackendName { return this.deps.botToken ? 'bot' : this.deps.webhookUrl ? 'webhook' : 'sink'; }

  private norm(channel: string) { return channel.replace(/^#/, ''); }

  /** Why (if at all) a post needs the staging airlock. */
  classify(channel: string, text: string): string[] {
    const reasons: string[] = [];
    if (hasBroadcastMention(text)) reasons.push('broadcast mention (@channel / @here / @everyone)');
    if (this.deps.externalPrefixes.some((p) => this.norm(channel).startsWith(p))) reasons.push(`external/shared channel "${this.norm(channel)}"`);
    if (this.backend === 'webhook') reasons.push('incoming webhook (message cannot be recalled once posted)');
    return reasons;
  }

  async post(input: SlackPostRequest): Promise<SlackResult> {
    const req = slackPostSchema.parse(input);
    assertRunId(req.runId);
    const channel = this.norm(req.channel);
    const { pool, redis } = this.deps;
    const { rows: cnt } = await pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM rollikey_snapshots WHERE run_id = $1 AND action_type = 'slack.post' AND status <> 'blocked'`, [req.runId]);
    const reason = evaluateBulk(cnt[0]!.n + 1, this.deps.maxBulkItems, 'Slack messages in this run (spam spike)');
    if (reason) {
      const snap = await recordAction(pool, { runId: req.runId, actionType: 'slack.post', target: `#${channel}`, status: 'blocked', request: req, beforeState: { channel }, rowsAffected: 1, amountCents: 0, blockReason: reason });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    }
    const reasons = this.classify(channel, req.text);
    const mode = reasons.length ? 'airlock' : 'direct';
    const snap = await recordAction(pool, { runId: req.runId, actionType: 'slack.post', target: `#${channel}`, status: 'pending', request: req, beforeState: { channel, existed: false, mode }, rowsAffected: 1, amountCents: 0 });
    const base = { runId: req.runId, seq: snap.seq, snapshotId: snap.id, channel, amountCents: 0 as const };
    if (mode === 'airlock') {
      let row: SlackQueueRow;
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        await lockRunXact(client, req.runId); // a fenced (reverted) run cannot queue new posts
        const { rows } = await client.query<SlackQueueRow>(
          `INSERT INTO rollikey_slack_queue (run_id, status, channel, text, thread_ts, reason, release_at)
           VALUES ($1, 'held', $2, $3, $4, $5, now() + make_interval(secs => $6)) RETURNING *`,
          [req.runId, channel, req.text, req.threadTs ?? null, reasons.join('; '), this.deps.holdSeconds]);
        row = rows[0]!;
        // Link the queue row to its snapshot in the same transaction: there is never a held post
        // whose snapshot lacks the queueId revert() needs.
        const linked = await client.query(
          `UPDATE rollikey_snapshots SET status = 'applied', after_state = $2, error = NULL WHERE id = $1 AND status = 'pending'`,
          [snap.id, JSON.stringify({ mode: 'airlock', queueId: row.id, channel, releaseAt: row.release_at, reasons })]);
        if (linked.rowCount !== 1) throw new RollikeyError('state_changed', `Snapshot ${snap.id} is no longer pending; the post was not queued`);
        await redis.set(slackHoldKey(row.id), req.runId, 'EX', redisHoldSeconds(this.deps.holdSeconds));
        await client.query('COMMIT');
      } catch (err) {
        await client.query('ROLLBACK').catch(() => {});
        await failAction(pool, snap.id, (err as Error).message).catch(() => {}); // nothing was queued
        throw err;
      } finally {
        client.release();
      }
      return { status: 'held', ...base, id: row.id, releaseAt: row.release_at, reasons };
    }
    let sent: Delivered;
    try {
      sent = await this.deliver({ channel, text: req.text, threadTs: req.threadTs, runId: req.runId, dedupKey: sinkKeyOfSnapshot(snap.id) });
    } catch (err) {
      if (err instanceof SlackRejectedError) await failAction(pool, snap.id, err.message).catch(() => {});
      else await noteActionError(pool, snap.id, `delivery outcome unknown: ${(err as Error).message}`).catch(() => {});
      throw err;
    }
    // The receipt names the backend that delivered it: revert() retracts through exactly that one.
    const receipt = { mode: 'direct', channel, channelId: sent.channelId, ts: sent.ts, backend: sent.backend };
    try {
      await completeAction(pool, snap.id, receipt);
    } catch (err) {
      // Posted. Keep the receipt on the still-'pending' row so revert() can retract it.
      await noteActionError(pool, snap.id, (err as Error).message, receipt).catch(rethrowLate);
      throw err;
    }
    return { status: 'applied', ...base, ts: sent.ts, backend: sent.backend };
  }

  /**
   * Where a message lives and how to reach it: the bot (Slack Web API, addressed by the channel ID
   * recorded when Rollikey posted it, else the channel as given) or the local sink. Incoming-webhook
   * posts have no ts Slack accepts for an edit.
   */
  private async locate(channel: string, ts: string, db: Db, recorded?: SlackBackendName): Promise<{ backend: 'bot' | 'sink'; channelId: string }> {
    const backend = recorded ?? this.backend;
    if (backend === 'webhook') throw new RollikeyError('slack_not_editable', 'Messages posted through an incoming webhook cannot be read or edited; configure SLACK_BOT_TOKEN');
    if (backend === 'sink') return { backend, channelId: channel };
    if (!this.deps.botToken) {
      throw new RollikeyError('slack_not_configured', `Slack message ${ts} in ${channel} belongs to the bot, but SLACK_BOT_TOKEN is not set; set it and retry (nothing was changed)`);
    }
    const { rows } = await db.query<{ channel_id: string | null }>(
      `SELECT after_state->>'channelId' AS channel_id FROM rollikey_snapshots
        WHERE action_type = 'slack.post' AND after_state->>'ts' = $1 AND after_state->>'channelId' IS NOT NULL
       UNION ALL
       SELECT message_channel FROM rollikey_slack_queue WHERE message_ts = $1 AND message_channel IS NOT NULL
       LIMIT 1`,
      [ts],
    );
    return { backend, channelId: rows[0]?.channel_id ?? channel };
  }

  /** The live text of one message, or null when it does not exist (or was deleted). */
  private async readText(at: { backend: 'bot' | 'sink'; channelId: string }, ts: string, db: Db): Promise<string | null> {
    if (at.backend === 'bot') {
      const r = await this.slackApi('conversations.history', { channel: at.channelId, latest: ts, oldest: ts, inclusive: true, limit: 1 }, true);
      const hit = (Array.isArray(r.messages) ? r.messages : []).find((m) => (m as { ts?: unknown } | null)?.ts === ts) as { text?: unknown } | undefined;
      return hit && typeof hit.text === 'string' ? hit.text : null;
    }
    const { rows } = await db.query<{ text: string }>(
      'SELECT text FROM rollikey_slack_sink WHERE ts = $1 AND channel = $2 AND NOT deleted', [ts, at.channelId]);
    return rows[0]?.text ?? null;
  }

  /** Replace the text of one message, only while it still reads `expected`; returns the text as stored. */
  private async writeText(at: { backend: 'bot' | 'sink'; channelId: string }, ts: string, text: string, expected: string, db: Db): Promise<string> {
    if (at.backend === 'bot') {
      const r = await this.slackApi('chat.update', { channel: at.channelId, ts, text });
      return typeof r.text === 'string' ? r.text : text;
    }
    const res = await db.query(
      'UPDATE rollikey_slack_sink SET text = $3, edited = true WHERE ts = $1 AND channel = $2 AND NOT deleted AND text = $4', [ts, at.channelId, text, expected]);
    if (res.rowCount !== 1) throw new SlackRejectedError(`Slack sink message ${ts} changed or disappeared before the edit; nothing was written`, 'message_not_found');
    return text;
  }

  /**
   * Edit the text of one existing bot (or sink) message. The current text is read and snapshotted
   * first; an edit that adds a broadcast mention the message did not carry is blocked, because an
   * edit bypasses the airlock a new broadcast post would go through.
   */
  async editMessage(input: SlackEditRequest): Promise<SlackEditResult> {
    const req = slackEditSchema.parse(input);
    assertRunId(req.runId);
    const channel = this.norm(req.channel);
    const { pool } = this.deps;
    const blockedWith = async (reason: string): Promise<SlackEditResult> => {
      const snap = await recordAction(pool, { runId: req.runId, actionType: 'slack.edit_message', target: `#${channel}`, status: 'blocked', request: req, beforeState: { channel, ts: req.ts }, rowsAffected: 1, amountCents: 0, blockReason: reason });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    };
    const { rows: cnt } = await pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM rollikey_snapshots WHERE run_id = $1 AND action_type = 'slack.edit_message' AND status <> 'blocked'`, [req.runId]);
    const bulk = evaluateBulk(cnt[0]!.n + 1, this.deps.maxBulkItems, 'Slack message edits in this run');
    if (bulk) return blockedWith(bulk);
    const at = await this.locate(channel, req.ts, pool);
    const previous = await this.readText(at, req.ts, pool);
    if (previous === null) throw new RollikeyError('message_not_found', `No Slack message ${req.ts} in #${channel}`);
    const had = broadcastMentions(previous);
    const added = [...broadcastMentions(req.text)].filter((m) => !had.has(m));
    if (added.length > 0) {
      return blockedWith(`Broadcast gate: the edit would add a broadcast mention (${added.map((m) => `<!${m}>`).join(', ')}) to a message that is already posted, bypassing the airlock`);
    }
    const before: EditState = { channel, ts: req.ts, text: previous, channelId: at.channelId, backend: at.backend };
    const snap = await recordAction(pool, { runId: req.runId, actionType: 'slack.edit_message', target: `#${channel}`, status: 'pending', request: req, beforeState: before, rowsAffected: 1, amountCents: 0 });
    let stored: string;
    try {
      stored = await this.writeText(at, req.ts, req.text, previous, pool);
    } catch (err) {
      if (err instanceof SlackRejectedError) await failAction(pool, snap.id, err.message).catch(() => {});
      else await noteActionError(pool, snap.id, `edit outcome unknown: ${(err as Error).message}`).catch(() => {});
      throw err;
    }
    const receipt: EditState = { ...before, text: stored };
    try {
      await completeAction(pool, snap.id, receipt);
    } catch (err) {
      await noteActionError(pool, snap.id, (err as Error).message, receipt).catch(rethrowLate);
      throw err;
    }
    return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, channel, ts: req.ts, backend: at.backend, previousText: previous, amountCents: 0 };
  }

  /**
   * Inverse of editMessage(): write the saved text back through the backend the edit used. Live text
   * that is neither the saved text (already restored) nor what the agent wrote is drift.
   */
  private async restoreEdit(snap: SnapshotRow, db: Db, opts: RestoreOptions): Promise<Record<string, unknown>> {
    const before = snap.before_state as EditState;
    const after = (snap.after_state ?? null) as EditState | null;
    const expected = after?.text ?? ((snap.request ?? {}) as { text?: string }).text;
    const at = await this.locate(before.channelId ?? before.channel, before.ts, db, before.backend);
    if (before.channelId) at.channelId = before.channelId;
    const base = { type: 'slack_message_restored', channel: before.channel, ts: before.ts, backend: at.backend };
    const live = await this.readText(at, before.ts, db);
    if (live === null) return { ...base, drifted: [], note: 'Message was already gone' };
    if (live === before.text) return { ...base, drifted: [], unchanged: true };
    const drifted = live === expected ? [] : [before.ts];
    if (drifted.length > 0 && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'message_drift',
        `Slack message ${before.ts} in #${before.channel} was edited again after the agent; halted to preserve the newer text. ` +
          `Review, then revert with { onDrift: 'overwrite' } to restore the saved text anyway`,
        { drifted, channel: before.channel },
      );
    }
    try {
      await this.writeText(at, before.ts, before.text, live, db);
    } catch (err) {
      if ((err as { slackError?: string }).slackError === 'message_not_found') return { ...base, drifted, note: 'Message was already gone' };
      throw err;
    }
    return { ...base, drifted, ...(drifted.length ? { overwritten: true } : {}) };
  }

  /** Channel archiving is never allowed through the proxy: always blocked, always recorded. */
  async archiveChannel(input: SlackArchiveRequest): Promise<SlackResult> {
    const req = slackArchiveSchema.parse(input);
    assertRunId(req.runId);
    const channel = this.norm(req.channel);
    const reason = `Destructive-action gate: archiving channel "#${channel}" is not permitted for agents`;
    const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType: 'slack.archive', target: `#${channel}`, status: 'blocked', request: req, beforeState: { channel }, rowsAffected: 1, amountCents: 0, blockReason: reason });
    return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
  }

  // ---- delivery backends -----------------------------------------------------------------------
  private async deliver(m: { channel: string; text: string; threadTs?: string | undefined; runId: string; dedupKey: string }): Promise<Delivered> {
    const { botToken, webhookUrl, pool } = this.deps;
    if (botToken) {
      const r = await this.slackApi('chat.postMessage', { channel: m.channel, text: m.text, ...(m.threadTs ? { thread_ts: m.threadTs } : {}) });
      // chat.delete needs the channel ID Slack resolved the name to.
      return { ts: String(r.ts), channelId: String(r.channel ?? m.channel), backend: 'bot' };
    }
    if (webhookUrl) {
      const res = await fetch(webhookUrl, {
        method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text: m.text, channel: m.channel }),
        signal: AbortSignal.timeout(SLACK_TIMEOUT_MS),
      });
      if (res.status >= 400 && res.status < 500) throw new SlackRejectedError(`Slack webhook HTTP ${res.status}`);
      if (!res.ok) throw new Error(`Slack webhook HTTP ${res.status}`);
      return { ts: `webhook:${Date.now()}`, channelId: m.channel, backend: 'webhook' };
    }
    // Idempotent per snapshot / queue entry: a retry after a lost response (the insert committed,
    // the reply never arrived) returns the very same message instead of posting it twice.
    let rows: { ts: string }[];
    try {
      ({ rows } = await pool.query<{ ts: string }>(
        `INSERT INTO rollikey_slack_sink (ts, channel, text, thread_ts, run_id, dedup_key)
         VALUES (to_char(extract(epoch FROM clock_timestamp()), 'FM9999999999.000000') || nextval('rollikey_slack_sink_id_seq')::text, $1, $2, $3, $4, $5)
         ON CONFLICT (dedup_key) DO UPDATE SET dedup_key = EXCLUDED.dedup_key
         RETURNING ts`,
        [m.channel, m.text, m.threadTs ?? null, m.runId, m.dedupKey]));
    } catch (err) {
      // Only a data / integrity error proves the message was not stored. A connection drop or
      // timeout leaves the outcome unknown: it is never reported as a definitive rejection.
      const code = (err as { code?: unknown }).code;
      if (typeof code === 'string' && /^2[23]/.test(code)) throw new SlackRejectedError(`Slack sink insert failed: ${(err as Error).message}`);
      throw err;
    }
    return { ts: rows[0]!.ts, channelId: m.channel, backend: 'sink' };
  }

  /** Write methods take JSON; read methods such as conversations.history only accept form-encoded arguments. */
  private async slackApi(method: string, body: Record<string, unknown>, form = false): Promise<Record<string, unknown>> {
    const res = await fetch(`https://slack.com/api/${method}`, {
      method: 'POST',
      headers: { 'content-type': form ? 'application/x-www-form-urlencoded' : 'application/json; charset=utf-8', authorization: `Bearer ${this.deps.botToken}` },
      body: form ? new URLSearchParams(Object.entries(body).map(([k, v]) => [k, String(v)])).toString() : JSON.stringify(body),
      signal: AbortSignal.timeout(SLACK_TIMEOUT_MS),
    });
    const j = (await res.json()) as { ok: boolean; error?: string } & Record<string, unknown>;
    if (!j.ok) {
      const message = `Slack ${method} failed: ${j.error ?? res.status}`;
      if (j.error && DEFINITIVE_SLACK_ERRORS.has(j.error)) throw new SlackRejectedError(message, j.error);
      throw new SlackApiError(message, j.error);
    }
    return j;
  }

  /**
   * Retract a delivered post through exactly the backend that delivered it (never whatever is
   * configured now): a bot post with no SLACK_BOT_TOKEN fails closed instead of touching the sink.
   */
  private async retract(channel: string, ts: string, recorded: string | null | undefined, db: Db): Promise<Record<string, unknown>> {
    const backend: SlackBackendName = recorded && BACKENDS.has(recorded) ? (recorded as SlackBackendName) : legacySlackBackend(ts);
    if (backend === 'bot') {
      if (!this.deps.botToken) {
        throw new RollikeyError('slack_not_configured', `Slack message ${ts} in ${channel} was posted by the bot, but SLACK_BOT_TOKEN is not set; set it and re-run revert() (nothing was deleted)`);
      }
      try {
        await this.slackApi('chat.delete', { channel, ts });
      } catch (err) {
        if ((err as { slackError?: string }).slackError === 'message_not_found') {
          return { type: 'slack_message_deleted', channel, ts, note: 'Message was already gone' };
        }
        throw err;
      }
      return { type: 'slack_message_deleted', channel, ts, backend };
    }
    if (backend === 'webhook') {
      // Like an SMTP email that already left: unrecallable. Reported, never a LIFO halt, so the
      // earlier Postgres / Stripe / S3 steps of the run still get reverted.
      return {
        type: 'webhook_already_sent', unrecallable: true, channel, ts,
        note: `Posted via incoming webhook; it cannot be deleted. Remove it from #${channel} manually if needed`,
      };
    }
    const res = await db.query(`UPDATE rollikey_slack_sink SET deleted = true WHERE ts = $1`, [ts]);
    if (res.rowCount !== 1) {
      throw new RollikeyError('sink_message_missing', `Local Slack sink has ${res.rowCount ?? 0} message(s) with ts ${ts}, expected exactly 1; manual review required`);
    }
    return { type: 'slack_message_deleted', channel, ts, backend: 'sink' };
  }

  // ---- airlock -----------------------------------------------------------------------------------
  async cancelRun(runId: string, db: pg.Pool | pg.PoolClient = this.deps.pool): Promise<{ cancelled: string[]; alreadySent: string[]; inFlight: string[] }> {
    const { redis } = this.deps;
    const { rows } = await db.query<{ id: string }>(
      `UPDATE rollikey_slack_queue SET status = 'cancelled', cancelled_at = now() WHERE run_id = $1 AND status = 'held' RETURNING id`, [runId]);
    const cancelled = rows.map((r) => r.id);
    await delHolds(redis, cancelled.map(slackHoldKey), this.deps.log);
    const { rows: sent } = await db.query<{ id: string; status: string }>(
      `SELECT id, status FROM rollikey_slack_queue WHERE run_id = $1 AND status IN ('releasing', 'released') ORDER BY created_at`, [runId]);
    return { cancelled, alreadySent: sent.map((r) => r.id), inFlight: sent.filter((r) => r.status === 'releasing').map((r) => r.id) };
  }

  /** At-most-once: after delivery was attempted, the row only goes back to 'held' on a definitive rejection. */
  private async deliverQueued(id: string): Promise<boolean> {
    const { pool } = this.deps;
    const { rows } = await pool.query<SlackQueueRow>(
      `UPDATE rollikey_slack_queue SET status = 'releasing', releasing_at = now(), attempts = attempts + 1
        WHERE id = $1 AND status = 'held' AND ${notFencedSql('rollikey_slack_queue')} RETURNING *`, [id]);
    const msg = rows[0];
    if (!msg) return false;
    let sent: Delivered;
    try {
      sent = await this.deliver({ channel: msg.channel, text: msg.text, threadTs: msg.thread_ts ?? undefined, runId: msg.run_id, dedupKey: sinkKeyOfQueue(msg.id) });
    } catch (err) {
      const message = (err as Error).message;
      if (err instanceof SlackRejectedError) {
        const giveUp = msg.attempts >= MAX_ATTEMPTS;
        // A run fenced while we were sending never goes back to 'held': the post is cancelled.
        await pool.query(
          `UPDATE rollikey_slack_queue
              SET status = CASE WHEN ${notFencedSql('rollikey_slack_queue')} THEN $2 ELSE 'cancelled' END,
                  cancelled_at = CASE WHEN ${notFencedSql('rollikey_slack_queue')} THEN cancelled_at ELSE now() END,
                  error = $3, release_at = now() + make_interval(secs => $4), releasing_at = NULL
            WHERE id = $1 AND status = 'releasing'`,
          [id, giveUp ? 'failed' : 'held', message, 10 * msg.attempts]).catch(() => {});
      } else {
        await pool.query(`UPDATE rollikey_slack_queue SET error = $2 WHERE id = $1 AND status = 'releasing'`, [id, `delivery outcome unknown: ${message}`]).catch(() => {});
      }
      this.deps.log?.(`slack airlock: delivery failed for ${id}: ${message}`);
      return false;
    }
    try {
      await pool.query(
        `UPDATE rollikey_slack_queue
            SET status = 'released', released_at = now(), message_ts = $2, message_channel = $3, delivery_backend = $4, error = NULL
          WHERE id = $1 AND status = 'releasing'`,
        [id, sent.ts, sent.channelId, sent.backend]);
    } catch (err) {
      this.deps.log?.(`slack airlock: ${id} was POSTED (ts ${sent.ts}) but could not be marked released (${(err as Error).message}); it stays 'releasing'`);
    }
    this.deps.log?.(`slack airlock: released ${id} (run ${msg.run_id}) to #${msg.channel}`);
    return true;
  }

  async releaseDue(limit = 25): Promise<number> {
    const { pool, redis } = this.deps;
    // Fenced rows are filtered inside the LIMIT, so they can never starve unrelated runs.
    const { rows } = await pool.query<{ id: string }>(
      `SELECT id FROM rollikey_slack_queue
        WHERE status = 'held' AND release_at <= now() AND ${notFencedSql('rollikey_slack_queue')}
        ORDER BY release_at LIMIT $1`, [limit]);
    let n = 0;
    for (const { id } of rows) {
      if (await redis.exists(slackHoldKey(id))) continue;
      if (await this.deliverQueued(id)) n++;
    }
    return n;
  }

  async releaseNow(id: string): Promise<'released' | 'not_held' | 'send_failed' | 'in_flight'> {
    const { rows } = await this.deps.pool.query(`SELECT 1 FROM rollikey_slack_queue WHERE id = $1 AND status = 'held'`, [id]);
    if (!rows.length) return 'not_held';
    await delHolds(this.deps.redis, [slackHoldKey(id)], this.deps.log);
    if (await this.deliverQueued(id)) return 'released';
    const { rows: after } = await this.deps.pool.query<{ status: string }>(`SELECT status FROM rollikey_slack_queue WHERE id = $1`, [id]);
    const st = after[0]?.status;
    return st === 'released' ? 'released' : st === 'cancelled' ? 'not_held' : st === 'releasing' ? 'in_flight' : 'send_failed';
  }

  async listRun(runId: string): Promise<SlackQueueRow[]> {
    return (await this.deps.pool.query<SlackQueueRow>('SELECT * FROM rollikey_slack_queue WHERE run_id = $1 ORDER BY created_at', [runId])).rows;
  }

  async listSink(limit = 30) {
    return (await this.deps.pool.query(
      `SELECT ts, channel, text, run_id, deleted, created_at FROM rollikey_slack_sink ORDER BY id DESC LIMIT $1`, [limit])).rows;
  }

  // ---- inverse used by revert() ----------------------------------------------------------------
  async compensate(snap: SnapshotRow, db: Db = this.deps.pool, opts: RestoreOptions = { onDrift: 'halt' }): Promise<Record<string, unknown>> {
    if (snap.action_type === 'slack.edit_message') return this.restoreEdit(snap, db, opts);
    if (snap.action_type === 'slack.archive') return { type: 'noop', note: 'Channel archiving is always blocked; nothing was archived' };
    const before = (snap.before_state ?? {}) as { mode?: 'airlock' | 'direct' };
    const after = (snap.after_state ?? null) as { mode?: string; queueId?: string; channel?: string; channelId?: string; ts?: string; backend?: string } | null;
    if (!after?.mode) {
      // Pending without a receipt. A queued post is cancelled by run in cancelRun(); a direct post
      // may or may not have reached Slack and has no ts to retract: never claim it was undone.
      if (before.mode === 'airlock') return { type: 'noop', note: 'Airlock entry was never confirmed; held posts of the run were cancelled' };
      // A sink delivery whose reply was lost is still found by its dedup key.
      const { rows: sunk } = await db.query<{ ts: string; channel: string }>(
        'SELECT ts, channel FROM rollikey_slack_sink WHERE dedup_key = $1', [sinkKeyOfSnapshot(snap.id)]);
      if (sunk[0]) return { ...(await this.retract(sunk[0].channel, sunk[0].ts, 'sink', db)), note: 'Reconciled through the sink dedup key' };
      throw new RollikeyError('unresolved_intent', `Slack post (snapshot ${snap.id}) may have been delivered but has no receipt; check #${(snap.before_state as { channel?: string }).channel} manually`);
    }
    if (after.mode === 'direct') return this.retract(after.channelId ?? after.channel!, after.ts!, after.backend, db);

    const { redis } = this.deps;
    const cancel = await db.query<{ id: string }>(
      `UPDATE rollikey_slack_queue SET status = 'cancelled', cancelled_at = now() WHERE id = $1 AND status = 'held' RETURNING id`, [after.queueId]);
    if (cancel.rowCount) {
      await delHolds(redis, [slackHoldKey(after.queueId!)], this.deps.log);
      return { type: 'slack_airlock_cancelled', queueId: after.queueId };
    }
    const { rows } = await db.query<SlackQueueRow & { stale: boolean }>(
      `SELECT *, COALESCE(releasing_at, created_at) < now() - make_interval(secs => $2) AS stale FROM rollikey_slack_queue WHERE id = $1`,
      [after.queueId, STALE_RELEASING_SECONDS]);
    const q = rows[0];
    if (!q) return { type: 'noop', note: 'Queue entry missing' };
    if (q.status === 'cancelled' || q.status === 'failed') return { type: 'slack_airlock_cancelled', queueId: q.id, note: `Message never left the airlock (${q.status})` };
    if (q.status === 'releasing') {
      if (q.stale) throw new RollikeyError('delivery_unknown', `Slack message ${q.id} has been 'releasing' for over ${STALE_RELEASING_SECONDS}s; delivery outcome unknown, check #${q.channel} manually`);
      throw new RollikeyError('in_flight', 'Slack message is being released right now; retry the revert in a moment');
    }
    if (!q.message_ts) throw new RollikeyError('unresolved_intent', `Slack message ${q.id} is released but has no ts to retract`);
    const retracted = await this.retract(q.message_channel ?? q.channel, q.message_ts, q.delivery_backend, db);
    return { ...retracted, queueId: q.id, note: retracted.unrecallable ? retracted.note : 'Already posted; deleted after release' };
  }
}
