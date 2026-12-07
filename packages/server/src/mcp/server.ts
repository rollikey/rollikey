import { McpServer, ResourceTemplate } from '@modelcontextprotocol/server';
import { z } from 'zod';
import { emailRequestSchema } from '../engine/airlock.js';
import type { Rollikey } from '../engine/index.js';
import { RUN_ID_PATTERN, recordAction, type ActionType } from '../engine/ledger.js';
import { deleteRequestSchema, filterSchema, scalarSchema, updateRequestSchema } from '../engine/postgres.js';
import { authorizeHoldSchema, captureHoldsSchema, refundRequestSchema } from '../engine/stripe.js';
import { s3AclRequestSchema, s3DeleteRequestSchema, s3PutRequestSchema } from '../engine/s3.js';
import { githubDeleteBranchesSchema, githubUpdateRequestSchema } from '../engine/github.js';
import { slackArchiveSchema, slackPostSchema } from '../engine/slack.js';

const runIdDoc = 'Agent run / session id (letters, digits, . _ : -; max 128 chars). Every call recorded under it is inspected and reverted together. Replaced by the pinned run when the server pins one.';
const runId = z.string().regex(RUN_ID_PATTERN).describe(runIdDoc);

function documented<T extends z.ZodObject>(schema: T, docs: Record<string, string | z.ZodType>): T {
  const shape = schema.shape as Record<string, z.ZodType>;
  const patch = Object.fromEntries(Object.entries(docs).map(([k, d]) => [k, typeof d === 'string' ? shape[k]!.describe(d) : d]));
  return (schema as unknown as { safeExtend(s: Record<string, z.ZodType>): T }).safeExtend(patch);
}

const whereDoc = z
  .record(z.string(), z.union([
    scalarSchema.describe('Shorthand for {op: "eq", value}.'),
    documented(filterSchema, {
      op: 'Comparison operator. in / not_in take an array; is_null / not_null take no value; all others take one scalar.',
      value: 'Operand for op: a scalar, or an array for in / not_in. Omit for is_null / not_null.',
    }).describe('Explicit filter {op, value}.'),
  ]))
  .describe('Row filter: column name -> value (equality) or {op, value}. Conditions are AND-ed; {} matches every row.');

const githubTarget = {
  owner: 'Repository owner. Pass together with repo, or omit both to use the server default repository.',
  repo: 'Repository name. Pass together with owner, or omit both to use the server default repository.',
};

const ledgerFields = {
  runId: z.string().describe('Run the call was recorded under (the pinned run when the server pins one).'),
  seq: z.number().int().describe('Sequence number of this call in the run ledger; rollikey_revert undoes calls in descending seq.'),
  snapshotId: z.string().describe('Ledger snapshot id of this call, as listed by rollikey_get_run.'),
};
const zeroCents = z.number().int().describe('Money moved by this call in cents; always 0 for this connector.');
const ts = (what: string) => z.string().describe(`${what} (ISO-8601 timestamp).`);
const tsOrNull = (what: string) => z.string().nullable().describe(`${what} (ISO-8601 timestamp), or null if it has not happened.`);

const dbOutput = (rowsDoc: string, centsDoc: string) => z.object({
  status: z.literal('applied').describe('The rows were changed and the snapshot committed in one transaction.'),
  ...ledgerFields,
  rowsAffected: z.number().int().describe('Number of rows the call changed.'),
  amountCents: z.number().int().describe(centsDoc),
  rows: z.array(z.record(z.string(), z.unknown()).describe('One row: column name -> value.')).describe(rowsDoc),
});

const refundOutput = z.object({
  status: z.enum(['applied', 'pending']).describe('"applied": Stripe accepted the refund. "pending": the Stripe outcome is unknown and rollikey_revert reconciles it.'),
  ...ledgerFields,
  amountCents: z.number().int().describe('Amount refunded in the smallest currency unit (the resolved remaining balance when amountCents was omitted).'),
  refundId: z.string().optional().describe('Stripe refund id (re_...); may be absent when status is "pending".'),
  refundStatus: z.string().nullable().optional().describe('Refund status reported by Stripe; present when status is "applied".'),
  error: z.string().optional().describe('Why the outcome is unknown; present only when status is "pending".'),
});

const holdOutput = z.object({
  status: z.enum(['applied', 'pending']).describe('"applied": the payment intent was created. "pending": the Stripe outcome is unknown and rollikey_revert reconciles it.'),
  ...ledgerFields,
  amountCents: z.number().int().describe('Amount held in the smallest currency unit.'),
  paymentIntentId: z.string().optional().describe('Manual-capture payment intent id (pi_...); may be absent when status is "pending".'),
  holdStatus: z.string().optional().describe('Payment intent status from Stripe; "requires_capture" means the funds are held. Present when status is "applied".'),
  feeCents: z.number().int().optional().describe('Application fee that capture would take in hosted Connect mode (0 otherwise). Present when status is "applied".'),
  error: z.string().optional().describe('Why the outcome is unknown; present only when status is "pending".'),
});

const captureOutput = z.object({
  runId: z.string().describe('Run whose holds were processed.'),
  captured: z.array(z.object({
    paymentIntentId: z.string().describe('Captured payment intent id (pi_...).'),
    amountCents: z.number().int().describe('Amount charged in the smallest currency unit.'),
    feeCents: z.number().int().describe('Application fee taken on this capture (0 outside hosted Connect mode).'),
  }).describe('One hold charged by this call.')).describe('Holds charged by this call.'),
  skipped: z.array(z.string().describe('Payment intent id.')).describe('Payment intents already captured or no longer capturable; left untouched.'),
  failed: z.array(z.object({
    snapshotId: z.string().describe('Ledger snapshot id of the hold.'),
    paymentIntentId: z.string().optional().describe('Payment intent id, when known.'),
    error: z.string().describe('Why this hold was not captured or not recorded.'),
  }).describe('One hold that failed.')).describe('Holds that failed; the others were still processed.'),
  totalFeeCents: z.number().int().describe('Sum of feeCents over captured.'),
});

const emailOutput = z.object({
  status: z.literal('held').describe('The email is queued in the staging airlock and not yet delivered.'),
  id: z.string().describe('Airlock queue id of the email.'),
  runId: z.string().describe('Run the email was queued under (the pinned run when the server pins one).'),
  releaseAt: ts('Earliest delivery time; rollikey_revert before then cancels the email'),
});

const s3Output = (extra: Record<string, z.ZodType> = {}) => z.object({
  status: z.literal('applied').describe('The S3 change was made after its prior state was snapshotted.'),
  ...ledgerFields,
  bucket: z.string().describe('Bucket the call acted on (the server default when bucket was omitted).'),
  objects: z.number().int().describe('Number of objects written or deleted (0 for an ACL change).'),
  keys: z.array(z.string().describe('Object key.')).describe('Keys written or deleted (empty for an ACL change).'),
  amountCents: zeroCents,
  ...extra,
});

const githubOutput = (listKey: 'numbers' | 'branches', listDoc: z.ZodType) => z.object({
  status: z.literal('applied').describe('Every listed item was changed after its prior state was snapshotted.'),
  ...ledgerFields,
  repo: z.string().describe('Repository acted on, as owner/name.'),
  items: z.number().int().describe('Number of items changed.'),
  [listKey]: listDoc,
  amountCents: zeroCents,
});

const slackOutput = z.object({
  status: z.enum(['held', 'applied']).describe('"held": queued in the staging airlock. "applied": posted immediately.'),
  ...ledgerFields,
  channel: z.string().describe('Channel name without the leading "#".'),
  amountCents: zeroCents,
  id: z.string().optional().describe('Airlock queue id; present when status is "held".'),
  releaseAt: ts('Earliest delivery time; rollikey_revert before then cancels the post').optional(),
  reasons: z.array(z.string().describe('One routing reason.')).optional().describe('Why the post was held; present when status is "held".'),
  ts: z.string().optional().describe('Slack message ts; present when status is "applied".'),
  backend: z.enum(['sink', 'bot', 'webhook']).optional().describe('Delivery backend that posted the message; present when status is "applied".'),
});

const archiveOutput = z.object({
  status: z.literal('blocked').describe('Always "blocked": the archive was refused and only recorded.'),
  ...ledgerFields,
  reason: z.string().describe('Why the archive was refused.'),
  amountCents: zeroCents,
});

const cancelReport = (what: string) => z.object({
  cancelled: z.array(z.string().describe('Queue id.')).describe(`Held ${what} cancelled before delivery.`),
  alreadySent: z.array(z.string().describe('Queue id.')).describe(`${what} already released or being released (includes inFlight); not recalled.`),
  inFlight: z.array(z.string().describe('Queue id.')).describe(`${what} claimed by the worker and possibly mid-delivery; outcome not yet known.`),
}).describe(`Airlock cancel report for ${what}.`);

const revertOutput = z.object({
  status: z.enum(['reverted', 'partial']).describe('"reverted": every step was undone or explicitly skipped. "partial": LIFO halted; see steps and remaining.'),
  runId: z.string().describe('Run that was reverted.'),
  complete: z.boolean().describe('True when LIFO ran to the end.'),
  fenced: z.literal(true).describe('The run is fenced: any later call in it fails with "run_fenced".'),
  onDrift: z.enum(['halt', 'overwrite']).describe('Drift policy this revert used.'),
  emails: cancelReport('emails'),
  slack: cancelReport('Slack posts'),
  steps: z.array(z.object({
    seq: z.number().int().describe('Ledger seq of the step.'),
    snapshotId: z.string().describe('Ledger snapshot id; pass it in skipStepIds to skip a revert_failed step.'),
    actionType: z.string().describe('Recorded action, e.g. pg.update or s3.put.'),
    target: z.string().describe('Table, object, repository, channel or Stripe id the step acted on.'),
    status: z.enum(['reverted', 'revert_failed', 'skipped']).describe('Outcome of this step in this revert.'),
    compensation: z.record(z.string(), z.unknown()).optional().describe('What the inverse did (or the operator skip note).'),
    error: z.string().optional().describe('Why the step could not be reverted.'),
    code: z.string().optional().describe('Error code, e.g. row_drift, object_drift, item_drift, in_flight or run_busy.'),
    drifted: z.array(z.unknown().describe('Row id, object key, item number or branch name.')).optional().describe('Targets whose live state changed after the agent.'),
  }).describe('One step processed by this revert.')).describe('Steps processed by this revert, newest first.'),
  remaining: z.array(z.number().int().describe('Ledger seq.')).describe('Seqs still not reverted, newest first; empty when complete.'),
  skipped: z.array(z.string().describe('Snapshot id.')).describe('revert_failed steps skipped via skipStepIds; their side effect was not undone.'),
  unrecallable: z.array(z.object({
    seq: z.number().int().describe('Ledger seq of the step.'),
    snapshotId: z.string().describe('Ledger snapshot id.'),
    actionType: z.string().describe('Recorded action.'),
    target: z.string().describe('Target of the step.'),
    compensation: z.record(z.string(), z.unknown()).describe('What the inverse could and could not do.'),
  }).describe('One side effect that cannot be recalled.')).describe('Side effects that cannot be recalled, e.g. a Slack post already sent via incoming webhook.'),
});

const queueStatus = z.enum(['held', 'releasing', 'released', 'cancelled', 'failed']).describe('Airlock state of the message.');
const runOutput = z.object({
  runId: z.string().describe('Run that was read (the pinned run when the server pins one).'),
  snapshots: z.array(z.looseObject({
    id: z.string().describe('Snapshot id.'),
    run_id: z.string().describe('Run id.'),
    seq: z.number().int().describe('Sequence number within the run.'),
    action_type: z.string().describe('Recorded action, e.g. pg.update, stripe.refund or slack.archive.'),
    target: z.string().describe('Table, object, repository, channel or Stripe id acted on.'),
    status: z.enum(['pending', 'applied', 'blocked', 'failed', 'reverting', 'reverted', 'revert_failed']).describe('Ledger state of the call.'),
    request: z.unknown().describe('Arguments of the call as recorded.'),
    before_state: z.unknown().describe('State captured before the call; what revert restores.'),
    after_state: z.unknown().describe('State after the call (receipt), or null.'),
    rows_affected: z.number().int().nullable().describe('Rows / objects / items the call affected, or null.'),
    amount_cents: z.string().nullable().describe('Money moved in cents (decimal string), or null.'),
    block_reason: z.string().nullable().describe('Why a gate refused the call, or null.'),
    error: z.string().nullable().describe('Last error recorded for the call, or null.'),
    compensation: z.unknown().describe('What revert did (or why it halted, with drifted targets), or null.'),
    column_types: z.record(z.string(), z.string().describe('Postgres type.')).nullable().optional().describe('Postgres column types at snapshot time (pg.* only), or null.'),
    created_at: ts('When the call was recorded'),
    reverted_at: tsOrNull('When the call was reverted'),
  }).describe('One recorded call.')).describe('Every recorded call, blocked ones included, in ascending seq.'),
  emails: z.array(z.looseObject({
    id: z.string().describe('Airlock queue id.'),
    run_id: z.string().describe('Run id.'),
    status: queueStatus,
    from_address: z.string().describe('Sender address.'),
    to_addresses: z.array(z.string().describe('Recipient address.')).describe('Recipients.'),
    subject: z.string().describe('Subject line.'),
    text_body: z.string().nullable().describe('Plain-text body, or null.'),
    html_body: z.string().nullable().describe('HTML body, or null.'),
    release_at: ts('Earliest delivery time'),
    attempts: z.number().int().describe('Delivery attempts so far.'),
    smtp_message_id: z.string().nullable().describe('SMTP message id once delivered, or null.'),
    error: z.string().nullable().describe('Last delivery error, or null.'),
    created_at: ts('When the email was queued'),
    released_at: tsOrNull('When the email was delivered'),
    cancelled_at: tsOrNull('When the email was cancelled'),
    releasing_at: tsOrNull('When the worker claimed the email').optional(),
  }).describe('One queued email.')).describe('Airlock emails of the run, oldest first.'),
  slack: z.array(z.looseObject({
    id: z.string().describe('Airlock queue id.'),
    run_id: z.string().describe('Run id.'),
    status: queueStatus,
    channel: z.string().describe('Channel name without "#".'),
    text: z.string().describe('Message text.'),
    thread_ts: z.string().nullable().describe('Parent thread ts, or null.'),
    reason: z.string().describe('Why the post was held.'),
    release_at: ts('Earliest delivery time'),
    attempts: z.number().int().describe('Delivery attempts so far.'),
    message_ts: z.string().nullable().describe('Slack ts once posted, or null.'),
    message_channel: z.string().nullable().optional().describe('Channel id Slack posted to, or null.'),
    delivery_backend: z.enum(['sink', 'bot', 'webhook']).nullable().optional().describe('Backend that delivered the post, or null.'),
    error: z.string().nullable().describe('Last delivery error, or null.'),
    created_at: ts('When the post was queued'),
    released_at: tsOrNull('When the post was delivered'),
    cancelled_at: tsOrNull('When the post was cancelled'),
    releasing_at: tsOrNull('When the worker claimed the post').optional(),
  }).describe('One held Slack post.')).describe('Airlock Slack posts of the run, oldest first; direct posts appear only as slack.post snapshots.'),
});

type ToolResult = {
  content: { type: 'text'; text: string }[];
  structuredContent: Record<string, unknown>;
  isError?: boolean;
};

function ok(value: unknown, isError = false): ToolResult {
  const structured = JSON.parse(JSON.stringify(value)) as Record<string, unknown>;
  return { content: [{ type: 'text', text: JSON.stringify(structured) }], structuredContent: structured, ...(isError ? { isError } : {}) };
}

async function guard(fn: () => Promise<unknown>): Promise<ToolResult> {
  try {
    const value = (await fn()) as { status?: string };
    // A blocked call is a tool-level failure the agent must see and react to.
    return ok(value, value?.status === 'blocked');
  } catch (err) {
    const e = err as Error & { code?: string };
    return ok({ status: 'error', code: e.code ?? 'internal_error', message: e.message }, true);
  }
}

/**
 * Optional deployment guards (all off by default, so every tool stays registered and existing runs behave as before):
 *   ROLLIKEY_PINNED_RUN_ID        every call is forced into this run (the caller's runId is overwritten)
 *   ROLLIKEY_HIDE_OPERATOR_TOOLS  "true" hides rollikey_revert and rollikey_stripe_capture_holds from the agent
 *   ROLLIKEY_MAX_RUN_DOLLARS      cumulative $ an agent may move per run (0/unset = no cap)
 *   ROLLIKEY_MAX_RUN_ITEMS        cumulative rows/objects/items an agent may touch per run (0/unset = no cap)
 */
export interface McpGuards {
  pinnedRunId?: string;
  hideOperatorTools: boolean;
  maxRunCents: number;
  maxRunItems: number;
}

export function mcpGuardsFromEnv(env: NodeJS.ProcessEnv = process.env): McpGuards {
  const num = (name: string): number => {
    const raw = (env[name] ?? '').trim();
    if (raw === '') return 0;
    const n = Number(raw);
    if (!Number.isFinite(n) || n < 0) throw new Error(`${name} must be a non-negative number, got "${raw}"`);
    return n;
  };
  const pinned = (env.ROLLIKEY_PINNED_RUN_ID ?? '').trim();
  if (pinned && !RUN_ID_PATTERN.test(pinned)) throw new Error(`ROLLIKEY_PINNED_RUN_ID must match ${RUN_ID_PATTERN}`);
  return {
    ...(pinned ? { pinnedRunId: pinned } : {}),
    hideOperatorTools: (env.ROLLIKEY_HIDE_OPERATOR_TOOLS ?? '').trim().toLowerCase() === 'true',
    maxRunCents: Math.round(num('ROLLIKEY_MAX_RUN_DOLLARS') * 100),
    maxRunItems: Math.floor(num('ROLLIKEY_MAX_RUN_ITEMS')),
  };
}

/** Ledger statuses whose size still counts against a run cap (reverted / failed / blocked do not). */
const LIVE_STATUSES = `('applied', 'pending', 'reverting', 'revert_failed')`;

/** Size of one call that is known before it runs: requested cents and number of items named. */
function estimate(args: Record<string, unknown>): { cents: number; items: number } {
  const cents = typeof args.amountCents === 'number' ? args.amountCents : 0;
  const list = [args.numbers, args.keys, args.branches].find(Array.isArray) as unknown[] | undefined;
  return { cents, items: list ? list.length : 1 };
}

function serverInstructions(hold: number, operatorTools: boolean): string {
  const settle = operatorTools
    ? `If the run is correct, settle its Stripe holds with rollikey_stripe_capture_holds; if not, call rollikey_revert, which fences the run, cancels emails and Slack posts still held in the ${hold}s airlock, and unwinds applied steps in strict LIFO order.`
    : `Settling holds (capture) and reverting (fence the run, cancel messages still held in the ${hold}s airlock, unwind applied steps in strict LIFO order) are operator actions not exposed to this client.`;
  return [
    'Rollikey gates, snapshots and can revert every side effect an agent makes through its rollikey_* tools.',
    'Use one runId per task and pass it to every mutating call, so the calls are inspected and reverted together.',
    'Inspect a run read-only with rollikey_get_run (or the resource rollikey://runs/{runId}) before settling it.',
    settle,
    'A result with isError: true and status "blocked" means a gate refused the call and nothing executed; code "run_fenced" means the run was reverted (start a new runId); "run_busy" means retry shortly.',
  ].join(' ');
}

export function createMcpServer(sp: Rollikey, guards: McpGuards = mcpGuardsFromEnv()): McpServer {
  const hold = sp.config.airlock.holdSeconds;
  const operatorTools = !guards.hideOperatorTools;
  const server = new McpServer(
    { name: 'rollikey', version: '0.1.3' },
    { capabilities: { tools: {}, prompts: {}, resources: {} }, instructions: serverInstructions(hold, operatorTools) },
  );
  const { maxRows, maxAmountCents } = sp.config.gate;

  /** Pin the run when configured: the caller's runId is overwritten. */
  const withRun = <A extends { runId: string }>(args: A): A => (guards.pinnedRunId ? { ...args, runId: guards.pinnedRunId } : args);
  /** Remaining refundable cents of the refund target, the amount a refund without amountCents will move. */
  const refundableCents = async (args: Record<string, unknown>): Promise<number> => {
    const stripe = sp.infra.stripe;
    if (!stripe) return 0;
    const account = sp.config.stripeConnect.account;
    const opts = account ? { stripeAccount: account } : {};
    let charge: { amount_captured: number; amount_refunded: number } | null;
    if (typeof args.paymentIntentId === 'string') {
      const latest = (await stripe.paymentIntents.retrieve(args.paymentIntentId, { expand: ['latest_charge'] }, opts)).latest_charge;
      charge = !latest ? null : typeof latest === 'string' ? await stripe.charges.retrieve(latest, {}, opts) : latest;
    } else {
      charge = await stripe.charges.retrieve(String(args.chargeId), {}, opts);
    }
    return charge ? Math.max(0, charge.amount_captured - charge.amount_refunded) : 0;
  };
  type CapBlock = { status: 'blocked'; runId: string; seq: number; snapshotId: string; rowsMatched: number; amountCents: number; reason: string };
  /**
   * Cumulative per-run caps, checked against the ledger before a mutating call. Totals count every
   * live ledger row (applied / pending / reverting / revert_failed) plus the run's queued or sent
   * airlock emails. A refusal is recorded as a 'blocked' snapshot, like any gate block.
   */
  const capped = async (actionType: ActionType, args: { runId: string } & Record<string, unknown>): Promise<CapBlock | null> => {
    if (!guards.maxRunCents && !guards.maxRunItems) return null;
    const { rows } = await sp.infra.pool.query<{ cents: string; items: string; emails: string }>(
      `SELECT (SELECT COALESCE(sum(amount_cents), 0) FROM rollikey_snapshots WHERE run_id = $1 AND status IN ${LIVE_STATUSES}) AS cents,
              (SELECT COALESCE(sum(rows_affected), 0) FROM rollikey_snapshots WHERE run_id = $1 AND status IN ${LIVE_STATUSES}) AS items,
              (SELECT count(*) FROM rollikey_airlock_queue WHERE run_id = $1 AND status IN ('held', 'releasing', 'released')) AS emails`,
      [args.runId],
    );
    const next = estimate(args);
    if (guards.maxRunCents && actionType === 'stripe.refund' && typeof args.amountCents !== 'number') next.cents = await refundableCents(args);
    const cents = Number(rows[0]!.cents) + next.cents;
    const items = Number(rows[0]!.items) + Number(rows[0]!.emails) + next.items;
    const reasons: string[] = [];
    if (guards.maxRunCents && cents > guards.maxRunCents) reasons.push(`run would move $${(cents / 100).toFixed(2)} (cap $${(guards.maxRunCents / 100).toFixed(2)} per run)`);
    if (guards.maxRunItems && items > guards.maxRunItems) reasons.push(`run would touch ${items} items (cap ${guards.maxRunItems} per run)`);
    if (!reasons.length) return null;
    const reason = `Run cap: ${reasons.join('; ')}`;
    const snap = await recordAction(sp.infra.pool, {
      runId: args.runId, actionType, target: 'run-cap', status: 'blocked', request: args, beforeState: {},
      rowsAffected: next.items, amountCents: next.cents, blockReason: reason,
    });
    return { status: 'blocked', runId: args.runId, seq: snap.seq, snapshotId: snap.id, rowsMatched: next.items, amountCents: next.cents, reason };
  };
  /** Mutating tool body: pinned run + run caps, then the engine call. */
  const mutate = <A extends { runId: string }>(actionType: ActionType, fn: (a: A) => Promise<unknown>) => (args: A) =>
    guard(async () => {
      const a = withRun(args);
      return (await capped(actionType, a as A & Record<string, unknown>)) ?? fn(a);
    });
  const bulk = sp.config.gate.maxBulkItems;
  const maxDollars = `$${(maxAmountCents / 100).toLocaleString('en-US')}`;
  const blocked = 'nothing executes and the result is isError: true with status "blocked" and a reason (the refusal is still recorded in the run ledger)';
  const gateNote = `Pre-flight blast-radius gate: if one call would affect more than ${maxRows} rows or move more than ${maxDollars}, ${blocked}. Configured per-run dollar / item caps block the same way.`;
  const bulkNote = (what: string) => `Pre-flight bulk gate: if one call names more than ${bulk} ${what}, ${blocked}. Configured per-run item caps block the same way.`;
  const errNote = 'Failures return isError: true with status "error" and a code; "run_fenced" means rollikey_revert already fenced this run (start a new runId), "run_busy" means another call holds the run lock (retry shortly).';
  const whereNote = `Multi-key where conditions combine with AND, and where: {} matches the whole table, so it trips the gate on any table with more than ${maxRows} rows.`;
  const failCodes = 'Other failures return isError: true with status "error" and a code: "run_fenced" means the run was reverted (start a new runId), "run_busy" means the run lock is held (retry shortly).';

  server.registerTool(
    'rollikey_db_update',
    {
      title: 'Update rows (gated + snapshotted)',
      description: `Change column values on existing rows of one Postgres table, snapshotting every matched row first so rollikey_revert can restore it exactly. Use rollikey_db_update when the rows should keep existing with new values; use rollikey_db_delete instead when they should be removed. ${whereNote} set rejects "id" and generated columns, and the change it makes across the configured money columns is computed as amountCents before the dollar gate runs. Protected tables and tables without a single-column "id" primary key are refused. ${gateNote} ${errNote}`,
      inputSchema: documented(updateRequestSchema, {
        runId,
        table: 'Unquoted table name in the configured schema.',
        where: whereDoc,
        set: 'Columns to write: column name -> new scalar value. At least one column; "id" and generated columns are rejected.',
      }),
      outputSchema: dbOutput('Updated rows as they are after the call.', 'Absolute change across the configured money columns, in cents.'),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('pg.update', (args) => sp.updateRows(args)),
  );

  server.registerTool(
    'rollikey_db_delete',
    {
      title: 'Delete rows (gated + snapshotted)',
      description: `Remove rows from one Postgres table, snapshotting every deleted row in full so rollikey_revert can re-insert it. Use rollikey_db_delete when the rows should disappear; use rollikey_db_update instead to change values or soft-delete via a status column. ${whereNote} The value held in configured money columns of the deleted rows counts as amountCents for the dollar gate. Protected tables and tables without a single-column "id" primary key are refused. ${gateNote} ${errNote}`,
      inputSchema: documented(deleteRequestSchema, {
        runId,
        table: 'Unquoted table name in the configured schema.',
        where: whereDoc,
      }),
      outputSchema: dbOutput('Deleted rows in full, as they were before the call.', 'Value held in the configured money columns of the deleted rows, in cents.'),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('pg.delete', (args) => sp.deleteRows(args)),
  );

  server.registerTool(
    'rollikey_stripe_refund',
    {
      title: 'Refund a Stripe payment (gated + snapshotted)',
      description: `Return already-captured money on one Stripe payment intent or charge (test mode only). Use rollikey_stripe_refund for funds that were actually charged; use rollikey_stripe_authorize_hold instead to reserve new funds without charging, and rollikey_stripe_capture_holds to charge holds this run authorized. paymentIntentId and chargeId are mutually exclusive; omitting amountCents resolves the remaining unrefunded balance first, and that resolved amount is what the ${maxDollars} per-call gate and the per-run dollar cap test. Stripe refunds cannot be undone, so rollikey_revert cancels the refund if still possible, otherwise re-charges the same amount (net-zero). ${gateNote} Status "pending" means the Stripe outcome is unknown and rollikey_revert will reconcile it. ${errNote}`,
      inputSchema: documented(refundRequestSchema, {
        runId: runIdDoc,
        paymentIntentId: 'Payment intent to refund (pi_...). Provide exactly one of paymentIntentId or chargeId.',
        chargeId: 'Charge to refund (ch_...). Provide exactly one of paymentIntentId or chargeId.',
        amountCents: 'Amount to refund in the smallest currency unit. Omit for the full remaining refundable amount.',
        reason: 'Stripe refund reason recorded on the refund.',
      }),
      outputSchema: refundOutput,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('stripe.refund', (args) => sp.refund(args)),
  );

  server.registerTool(
    'rollikey_stripe_authorize_hold',
    {
      title: 'Authorize a Stripe payment hold (manual capture, revertable)',
      description: `Reserve funds on a card with a manual-capture Stripe payment intent, without charging it; Rollikey never custodies the funds. Use it at the start of a run; use rollikey_stripe_capture_holds to charge the run's holds once the run is verified, and rollikey_stripe_refund for money already captured.\n\n` +
        `With paymentMethodId the intent is confirmed at once: the issuer authorizes amountCents and holdStatus is "requires_capture". Without it the intent stays unconfirmed, no funds are reserved, and capture later skips it, as it skips an authorization the issuer let expire. rollikey_revert cancels any uncaptured hold, confirmed or not, and refunds one already captured. The Stripe idempotency key and the intent's metadata come from the ledger row, so no key is passed and every call creates a new hold; description is free text stored on the intent.\n\n` +
        `More than ${maxDollars} in one call, or a configured per-run dollar / item cap, returns isError: true with status "blocked" before Stripe is called; the refusal is still recorded in the run ledger. A declined card returns status "error" and holds nothing. Status "pending" means the Stripe outcome is unknown; rollikey_revert finds the intent by its metadata and cancels it. ${failCodes}`,
      inputSchema: documented(authorizeHoldSchema, {
        runId: runIdDoc,
        amountCents: 'Amount to hold in the smallest currency unit.',
        currency: 'Three-letter ISO currency code. Defaults to "usd".',
        customerId: 'Stripe customer to charge (cus_...).',
        paymentMethodId: 'Saved payment method to authorize (pm_...).',
        description: 'Free-text description stored on the payment intent (max 500 chars).',
      }),
      outputSchema: holdOutput,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('stripe.authorize_hold', (args) => sp.authorizeHold(args)),
  );

  if (operatorTools) server.registerTool(
    'rollikey_stripe_capture_holds',
    {
      title: 'Capture the run\'s verified Stripe holds',
      description: `Charge every hold the run still has authorized; operator tool. Call it only after the whole run was verified with rollikey_get_run; call rollikey_revert instead to release the holds of a run that went wrong (revert also refunds holds already captured). It takes only runId: there is no per-hold selection.\n\n` +
        `Each applied hold is re-read at Stripe and captured on its own, best effort. Holds already captured, never confirmed, cancelled or expired land in skipped; a hold whose capture fails lands in failed while the others still settle, and that partial result is not flagged isError, so check failed. A hold captured at Stripe whose ledger update failed appears in both captured and failed. Holds still "pending" (unknown outcome) are not captured. In hosted Connect mode an application fee is taken on each capture (feeCents). Calling again is safe: captured holds are skipped and each capture reuses its own idempotency key.\n\n` +
        `Not subject to the blast-radius gate or per-run caps. A reverted run fails at once with code "run_fenced"; "run_busy" means a revert or another call holds the run lock (retry shortly). Other failures return isError: true with status "error".`,
      inputSchema: documented(captureHoldsSchema, { runId }),
      outputSchema: captureOutput,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true },
    },
    (args) => guard(() => sp.captureHolds(withRun(args).runId)),
  );

  server.registerTool(
    'rollikey_send_email',
    {
      title: 'Send email via the staging airlock',
      description: `Queue one outbound email in the staging airlock, delivered no earlier than ${hold}s later. Use rollikey_slack_post instead for Slack, where only high-blast posts are held. rollikey_revert inside the hold cancels the email; once delivered it cannot be recalled.\n\n` +
        `The call itself sends nothing, which is why it is not marked destructive: it stores a queue row plus a Redis hold key and returns status "held" with releaseAt. A separate airlock worker sends it once both have expired, as one message to every address in to, and never for a reverted run. Delivery outcomes are not reported back to this call: a definitive SMTP rejection is retried with backoff and marked "failed" after 5 attempts, while an ambiguous one stays "releasing" and is never resent. rollikey_get_run shows status, attempts and error.\n\n` +
        `Not subject to the per-call row / dollar gate. Each call counts as one item toward configured per-run item caps whatever the recipient count; a cap refusal returns isError: true with status "blocked". from defaults to the server sender. ${failCodes}`,
      inputSchema: documented(emailRequestSchema, {
        runId: runIdDoc,
        to: 'Recipient address, or an array of 1-50 addresses.',
        subject: 'Subject line (1-998 chars).',
        text: 'Plain-text body. Provide text, html or both.',
        html: 'HTML body. Provide text, html or both.',
        from: 'Sender address. Omit to use the server default sender.',
      }),
      outputSchema: emailOutput,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('email.send', (args) => sp.sendEmail(args)),
  );

  const bucketDoc = 'Bucket name. Omit to use the server default bucket.';
  const bucketNote = 'Omitting bucket targets the server default bucket; the recovery vault bucket is always refused.';

  server.registerTool(
    'rollikey_s3_put_object',
    {
      title: 'Put an S3 object (vault-snapshotted)',
      description: `Create or overwrite one S3 object. Use rollikey_s3_delete_objects instead to remove objects. ${bucketNote}\n\n` +
        `If the key exists, its bytes, headers and user metadata are copied server-side into the recovery vault before the write; rollikey_revert copies that version back and verifies it, or deletes the object if the key was new. Each call vaults on its own, so writing one key twice adds two ledger steps that LIFO unwinds to the original. Revert halts with code object_drift if the object changed after the agent's write, unless onDrift is "overwrite"; per-object ACLs are not restored. encoding says how body becomes bytes (base64 for binary), and contentType, the other headers and metadata are stored with them.\n\n` +
        `If the object changes while it is being vaulted, the call fails with code object_changed and nothing is written. A definitive S3 rejection marks the step failed; a timeout leaves it pending, and rollikey_revert waits on it (code in_flight). Not subject to the per-call row / dollar gate; a configured per-run item cap returns isError: true with status "blocked". ${failCodes}`,
      inputSchema: documented(s3PutRequestSchema, {
        runId,
        bucket: bucketDoc,
        key: 'Object key (1-1024 chars).',
        body: 'Object content, encoded as given by encoding (max 5,000,000 chars).',
        encoding: 'How body is encoded; use base64 for binary content. Defaults to utf8.',
        contentType: 'Content-Type header, e.g. "application/json".',
        cacheControl: 'Cache-Control header.',
        contentDisposition: 'Content-Disposition header.',
        contentEncoding: 'Content-Encoding header.',
        contentLanguage: 'Content-Language header.',
        metadata: 'User metadata: name -> value (stored as x-amz-meta-*).',
      }),
      outputSchema: s3Output({ etag: z.string().optional().describe('ETag S3 returned for the written object.') }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.put', (args) => sp.putObject(args)),
  );
  server.registerTool(
    'rollikey_s3_delete_objects',
    {
      title: 'Delete S3 objects (vault-snapshotted, bulk-gated)',
      description: `Delete S3 objects by explicit keys or by prefix; every object is copied to the recovery vault first so rollikey_revert can restore it. Use rollikey_s3_delete_objects to remove objects; use rollikey_s3_put_object instead to overwrite one. keys and prefix are mutually exclusive; prefix is first resolved to the live matching keys, and more than ${bulk} matches blocks the call before any object is deleted. ${bucketNote} ${bulkNote('objects')} ${errNote}`,
      inputSchema: documented(s3DeleteRequestSchema, {
        runId,
        bucket: bucketDoc,
        keys: 'Exact object keys to delete. Provide exactly one of keys or prefix.',
        prefix: 'Delete every object whose key starts with this. Provide exactly one of keys or prefix.',
      }),
      outputSchema: s3Output(),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.delete', (args) => sp.deleteObjects(args)),
  );
  server.registerTool(
    'rollikey_s3_set_bucket_acl',
    {
      title: 'Set an S3 bucket ACL (public-exposure gated)',
      description: `Lock a bucket's canned ACL to "private". Use rollikey_s3_put_object or rollikey_s3_delete_objects instead for object-level changes.\n\n` +
        `acl decides the path. A public value ("public-read", "public-read-write" or "authenticated-read") never reaches an S3 write: the call returns isError: true with status "blocked" and records a blocked entry under runId (bucket is still resolved and its current ACL read for that record). "private" resolves bucket (the server default when omitted; the recovery vault bucket is refused) to an existing bucket, snapshots its full owner and grant list rather than just a canned name, then applies "private"; rollikey_revert writes those exact grants back and verifies them.\n\n` +
        `If the prior ACL could not be read, the change still applies but revert halts on it with code acl_not_restorable. Revert also halts with code acl_drift if the ACL changed after the agent, unless onDrift is "overwrite". A missing bucket returns isError: true with status "error"; a configured per-run item cap blocks like a public acl. ${failCodes}`,
      inputSchema: documented(s3AclRequestSchema, {
        runId,
        bucket: 'Bucket name; it must already exist. Omit to use the server default bucket.',
        acl: 'Canned ACL. Only "private" is applied; "public-read", "public-read-write" and "authenticated-read" are always blocked and only recorded.',
      }),
      outputSchema: s3Output(),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.acl', (args) => sp.setBucketAcl(args)),
  );

  const patchOf = (kind: string) => documented(githubUpdateRequestSchema.shape.patch, {
    title: 'New title (1-256 chars).',
    body: 'New body; null clears it.',
    state: `Set to reopen or close the ${kind}.`,
    labels: 'Full replacement label set (max 100).',
    base: kind === 'pull request' ? 'New base branch of the pull request.' : 'Pull requests only; rejected for issues.',
  }).describe(`Fields to change on every listed ${kind}; at least one. Omitted fields are left as they are.`);
  const repoNote = 'owner and repo must be passed together, or both omitted to use the server default repository.';
  const patchNote = 'Patch fields you omit stay untouched and are excluded from revert drift checks.';
  const sandboxNote = 'Uses the offline sandbox unless a GitHub token is configured.';
  const numbersOut = (kind: string) => z.array(z.number().int().describe(`${kind} number.`)).describe(`${kind} numbers that were changed.`);

  server.registerTool(
    'rollikey_github_update_issues',
    {
      title: 'Edit or close GitHub issues (snapshotted, bulk-gated)',
      description: `Edit or close GitHub issues; each issue's prior title, body, state and labels are snapshotted so rollikey_revert restores them. Use rollikey_github_update_issues for issues; use rollikey_github_update_pulls instead for pull requests (the only tool that can change a base branch). ${repoNote} The length of numbers is checked against the bulk gate before any API write. ${patchNote} ${bulkNote('issues')} ${sandboxNote} ${errNote}`,
      inputSchema: documented(githubUpdateRequestSchema, {
        runId,
        ...githubTarget,
        numbers: 'Issue numbers to update (1-500).',
        patch: patchOf('issue'),
      }),
      outputSchema: githubOutput('numbers', numbersOut('Issue')),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.issue_update', (args) => sp.updateIssues(args)),
  );
  server.registerTool(
    'rollikey_github_update_pulls',
    {
      title: 'Edit or close GitHub pull requests (snapshotted, bulk-gated)',
      description: `Edit, close or reopen GitHub pull requests, or move them to another base branch; it never merges. Use rollikey_github_update_issues instead for issues, which have no base. Each PR's title, body, state, labels and base are snapshotted before the first write so rollikey_revert can restore them.\n\n` +
        `patch applies the same fields to every PR in numbers: state "closed" closes without merging, "open" reopens, and base retargets the PR. ${patchNote} Revert restores only the patched fields and halts with code item_drift if someone changed one of them after the agent, unless onDrift is "overwrite".\n\n` +
        `Every PR is read before any write, so a gate refusal or an unknown number changes nothing. More than ${bulk} PRs in numbers, or a configured per-run item cap, returns isError: true with status "blocked", still recorded in the run ledger. PRs are then patched one at a time: a GitHub failure mid-batch returns status "error" with the earlier PRs already changed and recorded, and rollikey_revert undoes exactly those. ${sandboxNote} ${failCodes}`,
      inputSchema: documented(githubUpdateRequestSchema, {
        runId,
        ...githubTarget,
        numbers: 'Pull request numbers to update (1-500).',
        patch: patchOf('pull request'),
      }),
      outputSchema: githubOutput('numbers', numbersOut('Pull request')),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.pr_update', (args) => sp.updatePulls(args)),
  );
  server.registerTool(
    'rollikey_github_delete_branches',
    {
      title: 'Delete GitHub branches (head-SHA snapshotted, protected-gated)',
      description: `Delete GitHub branches; each branch's head commit SHA is saved first so rollikey_revert can recreate the ref at that commit. Use rollikey_github_update_pulls instead to close a pull request but keep its branch.\n\n` +
        `Every name is validated and read before any delete. A missing branch fails with code branch_not_found, and a single protected branch (main, master or API-protected) blocks the whole call with isError: true and status "blocked", so nothing is deleted. Refs are then deleted one at a time; this removes the ref, not its commits. A GitHub failure mid-batch returns status "error" with the earlier branches already deleted and recorded, and rollikey_revert recreates exactly those. Revert halts with code branch_drift if a branch was re-created at a different commit.\n\n` +
        `More than ${bulk} branches, or a configured per-run item cap, returns isError: true with status "blocked"; every refusal is still recorded in the run ledger. ${repoNote} ${sandboxNote} ${failCodes}`,
      inputSchema: documented(githubDeleteBranchesSchema, {
        runId,
        ...githubTarget,
        branches: 'Branch names to delete (1-500), without "refs/heads/".',
      }),
      outputSchema: githubOutput('branches', z.array(z.string().describe('Branch name.')).describe('Branches that were deleted.')),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.branch_delete', (args) => sp.deleteBranches(args)),
  );

  const channelDoc = 'Channel name, with or without a leading "#".';

  server.registerTool(
    'rollikey_slack_post',
    {
      title: 'Post to Slack (airlock for high-blast messages)',
      description: `Post one Slack message. Broadcast mentions in text (<!here>, <!channel>, <!everyone> or their @ forms), a channel matching the configured external / shared prefixes, or a server configured with an incoming webhook instead of a bot token send the post into the ${hold}s Redis airlock, where rollikey_revert cancels it; any other post executes immediately and revert deletes it. Webhook posts cannot be deleted once sent. Use rollikey_slack_post for Slack; use rollikey_send_email instead for email, which is always held. More than ${bulk} posts in one run returns isError: true with status "blocked" (spam spike). ${errNote}`,
      inputSchema: documented(slackPostSchema, {
        runId,
        channel: channelDoc,
        text: 'Message text (1-4000 chars). Broadcast mentions route the post through the airlock.',
        threadTs: 'Parent message ts to reply in a thread.',
      }),
      outputSchema: slackOutput,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('slack.post', (args) => sp.slackPost(args)),
  );
  server.registerTool(
    'rollikey_slack_archive_channel',
    {
      title: 'Archive a Slack channel (always blocked)',
      description: `Policy stub: archiving a Slack channel is never permitted for agents. Every call returns isError: true with status "blocked" and a reason, records channel (normalized with or without "#") and runId as a blocked ledger snapshot for operator review, and makes no Slack request. destructiveHint: true reflects the channel-archiving intent gated for human approval, and idempotentHint: false reflects that every call appends a new blocked entry to the runId ledger even though no Slack API request is sent. Use rollikey_slack_post to post messages; use this tool only to surface an archive request for human follow-up.`,
      inputSchema: documented(slackArchiveSchema, { runId, channel: channelDoc }),
      outputSchema: archiveOutput,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('slack.archive', (args) => sp.slackArchive(args)),
  );

  if (operatorTools) server.registerTool(
    'rollikey_revert',
    {
      title: 'Revert a run',
      description:
        'Undo a whole run; operator tool. It calls out to every system the run touched. Use rollikey_get_run instead to only inspect what the run did.\n\n' +
        'It takes the run lock, fences the run (every later call in it fails with "run_fenced"), cancels its still-held emails and Slack posts, then undoes applied steps in strict last-in-first-out order: restore Postgres rows, cancel or compensate Stripe refunds and holds, restore S3 objects and ACLs, restore GitHub issues / PRs and recreate branches, delete posted Slack messages. Blocked and failed calls changed nothing and are skipped. LIFO halts at the first step it cannot undo and leaves every older step untouched: a target changed after the agent (under the default onDrift "halt"), a failed compensation, or an S3 / GitHub call still in flight (code in_flight). skipStepIds skips acknowledged revert_failed steps so older steps still unwind, without forcing onDrift "overwrite" on the whole run.\n\n' +
        'Safe to call again: it resumes after a halt. Status "partial" lists the seqs still remaining; "reverted" means done. Emails already sent are listed in emails.alreadySent, and side effects that cannot be recalled, such as webhook Slack posts, in unrecallable. Failures return isError: true with status "error" and a code; "run_busy" means another revert or call holds the run lock (retry shortly).',
      inputSchema: z.object({
        runId,
        onDrift: z.enum(['halt', 'overwrite']).optional().describe('When live state changed after the agent: "halt" (default) stops for review; "overwrite" restores anyway.'),
        skipStepIds: z.array(z.string().regex(/^\d{1,19}$/)).max(500).optional()
          .describe('Operator only: snapshot ids of acknowledged revert_failed steps to skip so LIFO can continue past them.'),
      }),
      outputSchema: revertOutput,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true },
    },
    (args) =>
      guard(async () => {
        const { runId: id, onDrift, skipStepIds } = withRun(args);
        const report = await sp.revert(id, { ...(onDrift ? { onDrift } : {}), ...(skipStepIds?.length ? { skipStepIds } : {}) });
        return { status: report.complete ? 'reverted' : 'partial', ...report };
      }),
  );

  server.registerTool(
    'rollikey_get_run',
    {
      title: 'Inspect a run',
      description:
        'Read the full audit record of one run without changing anything. Use rollikey_get_run to see what the agent did, why a call was blocked, which emails / Slack posts are still held, or what a revert changed; use rollikey_revert instead to undo the run. ' +
        'When the server pins a run, the pinned runId overrides the runId you pass; an unrecorded runId returns empty arrays with no writes and no error. ' +
        'Bounded to that single run and unpaginated: every snapshot (blocked ones included) and airlock row comes back in one response with full request / before_state payloads. ' +
        'There is no fence flag: a reverted run shows reverted / revert_failed snapshots and cancelled queue rows. Failures return isError: true with status "error".',
      inputSchema: z.object({ runId }),
      outputSchema: runOutput,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
    },
    (args) => guard(() => sp.getRun(withRun(args).runId)),
  );

  const promptRunId = z.object({ runId: z.string().regex(RUN_ID_PATTERN).describe('Run to work on.') });
  const userText = (text: string) => ({ messages: [{ role: 'user' as const, content: { type: 'text' as const, text } }] });

  if (operatorTools) {
    server.registerPrompt(
      'audit_before_capture',
      {
        title: 'Audit a run before capturing its holds',
        description: 'Inspect a run read-only, then either capture its Stripe holds or revert it.',
        argsSchema: promptRunId,
      },
      ({ runId: id }) => userText([
        `Audit Rollikey run "${id}" before settling it.`,
        `1. Call rollikey_get_run with runId "${id}" and read every snapshot and airlock row.`,
        '2. Confirm there are no unexpected snapshots with status "blocked" or "failed", no "pending" step with an unknown outcome, and that every applied step matches what the task intended.',
        `3. If everything checks out, call rollikey_stripe_capture_holds with runId "${id}". Otherwise call rollikey_revert with runId "${id}" to fence the run, cancel held airlock messages and unwind applied steps in LIFO order.`,
        'Report what you found and which path you took.',
      ].join('\n')),
    );
    server.registerPrompt(
      'recover_drifted_run',
      {
        title: 'Recover a run whose revert halted on drift',
        description: 'Review drifted and revert_failed steps of a run with a human, then resume the revert.',
        argsSchema: promptRunId,
      },
      ({ runId: id }) => userText([
        `Recover Rollikey run "${id}" after its revert halted.`,
        `1. Call rollikey_get_run with runId "${id}". Find snapshots with status "revert_failed"; their error and compensation fields name the drifted targets (rows, objects, items or branches changed after the agent).`,
        '2. Summarize each drifted or revert_failed step for a human: what the agent changed, what changed afterwards, and what restoring would overwrite.',
        `3. After explicit human approval, resume rollikey_revert with runId "${id}" and either skipStepIds (snapshot ids of revert_failed steps to leave as they are, so earlier steps still unwind) or onDrift "overwrite" (restore every drifted target anyway).`,
        'Do not call rollikey_revert before the human decides.',
      ].join('\n')),
    );
  }

  server.registerResource(
    'run',
    new ResourceTemplate('rollikey://runs/{runId}', { list: undefined }),
    {
      title: 'Run audit record',
      description: 'Read-only JSON audit record of one run: the same payload rollikey_get_run returns. When the server pins a run, the pinned runId overrides the one in the URI.',
      mimeType: 'application/json',
    },
    async (uri, variables) => {
      const raw = variables.runId;
      const requested = Array.isArray(raw) ? raw[0] : raw;
      if (!requested || !RUN_ID_PATTERN.test(requested)) throw new Error(`Invalid runId in ${uri.href}`);
      const run = await sp.getRun(withRun({ runId: requested }).runId);
      return { contents: [{ uri: uri.href, mimeType: 'application/json', text: JSON.stringify(run) }] };
    },
  );

  return server;
}
