import { McpServer, ResourceTemplate } from '@modelcontextprotocol/server';
import { z } from 'zod';
import { emailRequestSchema } from '../engine/airlock.js';
import type { Rollikey } from '../engine/index.js';
import { RUN_ID_PATTERN, RollikeyError, recordAction, type ActionType } from '../engine/ledger.js';
import { deleteRequestSchema, filterSchema, insertRequestSchema, scalarSchema, setSchema, updateRequestSchema } from '../engine/postgres.js';
import { authorizeHoldSchema, captureHoldsSchema, refundRequestSchema } from '../engine/stripe.js';
import { s3DeleteRequestSchema, s3PutRequestSchema } from '../engine/s3.js';
import { githubCreateItemSchema, githubPatchSchema, githubUpdateRequestSchema } from '../engine/github.js';
import { slackEditSchema, slackPostSchema } from '../engine/slack.js';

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
  status: z.literal('applied').describe('The rows were written and the snapshot committed in one transaction.'),
  ...ledgerFields,
  rowsAffected: z.number().int().describe('Number of rows the call inserted, changed or deleted.'),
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
  skipped: z.array(z.string().describe('Payment intent id.')).describe('Selected payment intents already captured or no longer capturable; left untouched.'),
  failed: z.array(z.object({
    snapshotId: z.string().describe('Ledger snapshot id of the hold.'),
    paymentIntentId: z.string().optional().describe('Payment intent id, when known.'),
    error: z.string().describe('Why this hold was not captured or not recorded.'),
  }).describe('One hold that failed.')).describe('Holds that failed; the others were still processed.'),
  totalFeeCents: z.number().int().describe('Sum of feeCents over captured.'),
});

const createItemOutput = z.object({
  status: z.literal('applied').describe('GitHub created the item and its number was recorded.'),
  ...ledgerFields,
  repo: z.string().describe('Repository the item was created in, as owner/name.'),
  kind: z.enum(['issue', 'pull']).describe('What was created.'),
  number: z.number().int().describe('Number GitHub assigned; pass it in numbers to rollikey_github_update_items.'),
  state: z.string().describe('State GitHub reported on creation, normally "open".'),
  url: z.string().nullable().describe('Web URL of the item, or null if GitHub returned none.'),
  amountCents: zeroCents,
});

const editOutput = z.object({
  status: z.literal('applied').describe('The message text was replaced after the previous text was saved.'),
  ...ledgerFields,
  channel: z.string().describe('Channel name without the leading "#".'),
  ts: z.string().describe('Slack ts of the edited message (unchanged by an edit).'),
  backend: z.enum(['sink', 'bot']).describe('Backend the message lives on: the Slack bot or the local sink.'),
  previousText: z.string().describe('Text the message had before this edit; what rollikey_revert restores.'),
  amountCents: zeroCents,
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
  objects: z.number().int().describe('Number of objects written or deleted.'),
  keys: z.array(z.string().describe('Object key.')).describe('Keys written or deleted.'),
  amountCents: zeroCents,
  ...extra,
});

const updateItemsOutput = z.object({
  status: z.literal('applied').describe('Every listed item was changed after its prior state was snapshotted.'),
  ...ledgerFields,
  repo: z.string().describe('Repository acted on, as owner/name.'),
  items: z.number().int().describe('Number of items changed.'),
  numbers: z.array(z.number().int().describe('Issue or pull request number.')).describe('Numbers of the items that were changed.'),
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
    actionType: z.string().describe('Recorded action, e.g. db.insert, pg.update or s3.put.'),
    target: z.string().describe('Table, object, repository, channel or Stripe id the step acted on.'),
    status: z.enum(['reverted', 'revert_failed', 'skipped']).describe('Outcome of this step in this revert.'),
    compensation: z.record(z.string(), z.unknown()).optional().describe('What the inverse did (or the operator skip note).'),
    error: z.string().optional().describe('Why the step could not be reverted.'),
    code: z.string().optional().describe('Error code, e.g. row_drift, object_drift, item_drift, message_drift, pull_merged, in_flight or run_busy.'),
    drifted: z.array(z.unknown().describe('Row id, object key, item number or message ts.')).optional().describe('Targets whose live state changed after the agent.'),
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

const stepStatuses = ['pending', 'applied', 'blocked', 'failed', 'reverting', 'reverted', 'revert_failed'] as const;
const airlockStatuses = ['held', 'releasing', 'released', 'cancelled', 'failed'] as const;
const queueStatus = z.enum(airlockStatuses).describe('Airlock state of the message.');
const runOutput = z.object({
  runId: z.string().describe('Run that was read (the pinned run when the server pins one).'),
  snapshots: z.array(z.looseObject({
    id: z.string().describe('Snapshot id.'),
    run_id: z.string().describe('Run id.'),
    seq: z.number().int().describe('Sequence number within the run.'),
    action_type: z.string().describe('Recorded action, e.g. db.insert, pg.update, stripe.refund or slack.edit_message.'),
    target: z.string().describe('Table, object, repository, channel or Stripe id acted on.'),
    status: z.enum(stepStatuses).describe('Ledger state of the call.'),
    request: z.unknown().describe('Arguments of the call as recorded.'),
    before_state: z.unknown().describe('State captured before the call; what revert restores.'),
    after_state: z.unknown().describe('State after the call (receipt), or null.'),
    rows_affected: z.number().int().nullable().describe('Rows / objects / items the call affected, or null.'),
    amount_cents: z.string().nullable().describe('Money moved in cents (decimal string), or null.'),
    block_reason: z.string().nullable().describe('Why a gate refused the call, or null.'),
    error: z.string().nullable().describe('Last error recorded for the call, or null.'),
    compensation: z.unknown().describe('What revert did (or why it halted, with drifted targets), or null.'),
    column_types: z.record(z.string(), z.string().describe('Postgres type.')).nullable().optional().describe('Postgres column types at snapshot time (pg.* and db.* only), or null.'),
    created_at: ts('When the call was recorded'),
    reverted_at: tsOrNull('When the call was reverted'),
  }).describe('One recorded call.')).describe('Recorded calls in ascending seq, blocked ones included; only those matching stepStatus when it was passed.'),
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
  }).describe('One queued email.')).describe('Airlock emails of the run, oldest first; only those matching airlockStatus when it was passed.'),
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
  }).describe('One held Slack post.')).describe('Airlock Slack posts of the run, oldest first, filtered by airlockStatus when passed; direct posts appear only as slack.post snapshots.'),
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

function serverInstructions(hold: number, operatorTools: boolean): string {
  const settle = operatorTools
    ? `If the run is correct, settle its Stripe holds with rollikey_stripe_capture_holds (all of them, or a paymentIntentIds subset); if not, call rollikey_revert, which fences the run, cancels emails and Slack posts still held in the ${hold}s airlock, and unwinds applied steps in strict LIFO order.`
    : `Settling holds (capture) and reverting (fence the run, cancel messages still held in the ${hold}s airlock, unwind applied steps in strict LIFO order) are operator actions not exposed to this client.`;
  return [
    'Rollikey gates, snapshots and can revert every write an agent makes through its rollikey_* tools: Postgres rows (insert, update, delete), Stripe holds and refunds, S3 objects (put, delete), GitHub issues and pull requests (create, update), Slack messages (post, edit) and email.',
    'Use one runId per task and pass it to every mutating call, so the calls are inspected and reverted together.',
    'Inspect a run read-only with rollikey_get_run (or the resource rollikey://runs/{runId}) before settling it; its stepStatus and airlockStatus filters narrow the record.',
    settle,
    'A result with isError: true and status "blocked" means a gate refused the call and nothing executed; code "run_fenced" means the run was reverted (start a new runId); "run_busy" means retry shortly.',
  ].join(' ');
}

export function createMcpServer(sp: Rollikey, guards: McpGuards = mcpGuardsFromEnv()): McpServer {
  const hold = sp.config.airlock.holdSeconds;
  const operatorTools = !guards.hideOperatorTools;
  const server = new McpServer(
    { name: 'rollikey', version: '0.2.4' },
    { capabilities: { tools: {}, prompts: {}, resources: {} }, instructions: serverInstructions(hold, operatorTools) },
  );
  const { maxRows, maxAmountCents } = sp.config.gate;

  /** Pin the run when configured: the caller's runId is overwritten. */
  const withRun = <A extends { runId: string }>(args: A): A => (guards.pinnedRunId ? { ...args, runId: guards.pinnedRunId } : args);
  /** Size of one call that is known before it runs: requested cents and number of items named. */
  const estimate = (args: Record<string, unknown>): { cents: number; items: number } => {
    const rows = Array.isArray(args.rows) ? (args.rows as Record<string, unknown>[]) : null;
    const cents = typeof args.amountCents === 'number' ? args.amountCents : rows ? sp.moneyInserted(rows) : 0;
    const list = rows ?? ([args.numbers, args.keys].find(Array.isArray) as unknown[] | undefined);
    return { cents, items: list ? list.length : 1 };
  };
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
  /** Mutating tool body: pinned run, argument checks the schema cannot express, run caps, then the engine call. */
  const mutate = <A extends { runId: string }>(actionType: ActionType | ((a: A) => ActionType), fn: (a: A) => Promise<unknown>, check?: (a: A) => void) => (args: A) =>
    guard(async () => {
      const a = withRun(args);
      check?.(a);
      const type = typeof actionType === 'function' ? actionType(a) : actionType;
      return (await capped(type, a as A & Record<string, unknown>)) ?? fn(a);
    });
  const bulk = sp.config.gate.maxBulkItems;
  const maxDollars = `$${(maxAmountCents / 100).toLocaleString('en-US')}`;
  const codes = 'Error codes: "run_fenced" (the run was reverted; start a new runId), "run_busy" (retry shortly).';
  const blocked = (what: string) => `returns isError: true with status "blocked" before anything is ${what}, and the refusal is logged in the run ledger`;
  const whereNote = `where conditions combine with AND, and {} matches the whole table, which trips the gate on any table with more than ${maxRows} rows.`;
  const tableNote = 'Protected tables and tables without a single-column "id" primary key are refused.';
  const tableDoc = 'Unquoted name of an ordinary table in the public schema.';

  server.registerTool(
    'rollikey_get_run',
    {
      title: 'Read the audit record of one run',
      description:
        'Read the audit ledger of one run without changing anything: every recorded call with its request, before / after state and status, plus the run\'s airlock emails and Slack posts. Use it to verify a run before rollikey_stripe_capture_holds, to see why a call was blocked, or to check what rollikey_revert undid; use rollikey_revert instead to undo the run.\n\n' +
        'stepStatus filters snapshots only, and airlockStatus filters emails and slack only; each leaves the other lists whole, and omitting both returns the entire run: {"runId": "task-42", "stepStatus": "blocked"} returns only the blocked snapshots, plus every airlock row. A server-pinned run overrides runId.\n\n' +
        'The response is unpaginated and bounded to this run: snapshots ordered by seq, emails and slack by created_at. A directly delivered Slack post appears only in snapshots; a held one also appears in slack. No top-level fenced flag is returned: a fenced run shows reverted / revert_failed snapshots and cancelled airlock rows. An unknown runId returns empty arrays and writes nothing.',
      inputSchema: z.object({
        runId,
        stepStatus: z.enum(stepStatuses).optional()
          .describe('Return only snapshots in this ledger state, e.g. "blocked" for gate refusals or "revert_failed" for steps a revert halted on. Omit for every snapshot.'),
        airlockStatus: z.enum(airlockStatuses).optional()
          .describe('Return only airlock emails and Slack posts in this queue state, e.g. "held" for messages rollikey_revert can still cancel. Omit for every message.'),
      }),
      outputSchema: runOutput,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
    },
    (args) => guard(() => {
      const { runId: id, stepStatus, airlockStatus } = withRun(args);
      return sp.getRun(id, { ...(stepStatus ? { stepStatus } : {}), ...(airlockStatus ? { airlockStatus } : {}) });
    }),
  );

  if (operatorTools) server.registerTool(
    'rollikey_revert',
    {
      title: 'Revert every step of a run (LIFO)',
      description:
        'Undo a whole run: fence it, cancel its emails and Slack posts still held in the airlock, then reverse every applied step in strict last-in-first-out order. Operator tool. Use rollikey_get_run instead to inspect a run without changing it, and rollikey_stripe_capture_holds to settle a run that is correct.\n\n' +
        'Rows, refunds, holds, S3 objects, GitHub items and Slack messages return to their saved state; created GitHub items are closed. LIFO halts at the first step it cannot undo (drift after the agent, a merged pull request, a failed compensation, or a call in flight, code in_flight) and leaves older steps untouched. Delivered emails and webhook Slack posts cannot be recalled. Afterwards every call in the run fails with code "run_fenced".\n\n' +
        'Calling again with the same runId resumes. onDrift covers every remaining step: "halt" (default) stops at each drifted target, "overwrite" restores them all. skipStepIds passes over only the listed, operator-acknowledged revert_failed steps, leaving their side effect in place, so earlier steps unwind under "halt" without a run-wide overwrite.',
      inputSchema: z.object({
        runId,
        onDrift: z.enum(['halt', 'overwrite']).optional().describe('When live state changed after the agent: "halt" (default) stops for review; "overwrite" restores anyway.'),
        skipStepIds: z.array(z.string().regex(/^\d{1,19}$/).describe('Snapshot id.')).max(500).optional()
          .describe('Operator only: snapshot ids of acknowledged revert_failed steps to skip so LIFO can continue past them. Their side effect stays in place.'),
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
    'rollikey_db_insert',
    {
      title: 'Insert Postgres rows (gated, revert deletes them)',
      description:
        `Insert new rows into one Postgres table, recording each stored row so rollikey_revert can delete exactly those rows. Use rollikey_db_update instead to change rows that already exist, and rollikey_db_delete to remove them.\n\n` +
        `Entries of rows may name different columns; omitted columns take the table default, and "id" can be left out when the table generates it. All rows are written in one transaction, so a constraint violation inserts none. ${tableNote} More than ${maxRows} rows in one call, more than ${maxDollars} summed over the configured money columns, or a configured per-run dollar / item cap ${blocked('written')}. rollikey_revert halts with code row_drift if an inserted row was edited afterwards, unless onDrift is "overwrite". ${codes}`,
      inputSchema: documented(insertRequestSchema, {
        runId,
        table: tableDoc,
        rows: z.array(setSchema.describe('One row: column name -> scalar value (string, number, boolean or null).')).min(1).max(1000)
          .describe(`Rows to insert, at least one. More than ${maxRows} in one call is blocked by the gate, so split larger loads across calls.`),
      }),
      outputSchema: dbOutput('Inserted rows as Postgres stored them, with defaults and generated values filled in.', 'Value the new rows hold in the configured money columns, in cents.'),
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
    },
    mutate('db.insert', (args) => sp.dbInsert(args)),
  );

  server.registerTool(
    'rollikey_db_update',
    {
      title: 'Update Postgres rows (gated + snapshotted)',
      description:
        `Change column values on existing rows of one Postgres table, snapshotting every matched row first so rollikey_revert can restore it exactly. Use rollikey_db_insert instead to add rows, and rollikey_db_delete to remove them.\n\n` +
        `${whereNote} Matching more than ${maxRows} rows, changing the configured money columns by more than ${maxDollars} in total, writing a column that a cascading foreign key references, or a configured per-run dollar / item cap ${blocked('written')}. ${tableNote} rollikey_revert restores only the columns named in set, and halts with code row_drift if one of them was changed again afterwards, unless onDrift is "overwrite". ${codes}`,
      inputSchema: documented(updateRequestSchema, {
        runId,
        table: tableDoc,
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
      title: 'Delete Postgres rows (gated + snapshotted)',
      description:
        `Remove rows from one Postgres table, snapshotting each deleted row in full so rollikey_revert can re-insert it. Use rollikey_db_update instead to change values or soft-delete through a status column, and rollikey_db_insert to add rows.\n\n` +
        `Keys of where combine with AND: {"status": "expired", "plan": "trial"} deletes only rows matching both, while an empty {} scans the whole table and trips the gate on any table with more than ${maxRows} rows. ${tableNote}\n\n` +
        `Matching more than ${maxRows} rows, removing more than ${maxDollars}, a table referenced by an ON DELETE CASCADE / SET NULL foreign key, or a configured per-run cap returns isError: true with status "blocked" and deletes nothing. rollikey_revert re-inserts the saved rows under their original ids (OVERRIDING SYSTEM VALUE), halting with code row_drift if an id was created again, or cascade_blocked if the restore would cascade through a foreign key. ${codes}`,
      inputSchema: documented(deleteRequestSchema, {
        runId,
        table: tableDoc,
        where: whereDoc,
      }),
      outputSchema: dbOutput('Deleted rows in full, as they were before the call.', 'Value held in the configured money columns of the deleted rows, in cents.'),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('pg.delete', (args) => sp.deleteRows(args)),
  );

  server.registerTool(
    'rollikey_stripe_authorize_hold',
    {
      title: 'Authorize a Stripe payment hold (manual capture, revertable)',
      description:
        `Reserve funds on a card with a manual-capture Stripe payment intent, without charging it. Use it at the start of a run; use rollikey_stripe_capture_holds to charge the run's holds once the run is verified, and rollikey_stripe_refund for money already captured.\n\n` +
        `It needs a Stripe test-mode key (live keys are refused); in hosted Connect mode the hold is created on the connected account. With paymentMethodId the intent is confirmed at once and holdStatus is "requires_capture"; without it the intent stays unconfirmed, reserves nothing, and capture later skips it.\n\n` +
        `More than ${maxDollars} in one call returns isError: true with status "blocked" before Stripe is called. So does a per-run cap, which is off unless the operator sets ROLLIKEY_MAX_RUN_DOLLARS or ROLLIKEY_MAX_RUN_ITEMS: it adds this hold's amount, and one item, to the totals of every step of the run still applied or pending, so reverted, failed and blocked steps do not count. A declined card returns status "error" and holds nothing. Every call creates a new hold, so never retry status "pending" (outcome unknown). rollikey_revert reconciles a pending hold, cancels an uncaptured one and refunds a captured one. Codes "run_fenced" (the run was reverted; start a new runId) and "run_busy" (retry shortly) both mean no hold was created.`,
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
      title: 'Capture a run\'s verified Stripe holds (all or a subset)',
      description:
        `Charge the Stripe holds a run authorized with rollikey_stripe_authorize_hold; operator tool. Call it only after the run was verified with rollikey_get_run; call rollikey_revert instead to release the holds of a run that went wrong, and rollikey_stripe_refund to return money that was already captured.\n\n` +
        `Omitting paymentIntentIds settles every open hold of runId. Passing it captures only those: each listed pi_ id must be an applied authorize_hold step of this run, checked before any capture runs, so one unknown id fails the whole call with code unknown_hold.\n\n` +
        `Settlement runs under the run's advisory lock, best effort and one hold at a time, each on its own account ({ stripeAccount } in hosted Connect mode, where capture also takes the application fee, feeCents). Holds already captured, never confirmed, cancelled or expired land in skipped, so repeating is safe. A failed capture lands in failed, without isError and without rolling back settled holds, so check failed. Exempt from the gate and per-run caps. Error codes: "run_fenced" (the run was reverted), "run_busy" (retry shortly).`,
      inputSchema: documented(captureHoldsSchema, {
        runId,
        paymentIntentIds: z.array(z.string().startsWith('pi_').max(255).describe('Payment intent id (pi_...).')).min(1).max(100).optional()
          .describe('Payment intents to capture, each as returned by rollikey_stripe_authorize_hold in this run. Omit to capture every open hold of the run.'),
      }),
      outputSchema: captureOutput,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true },
    },
    (args) => guard(() => {
      const { runId: id, paymentIntentIds } = withRun(args);
      return sp.captureHolds(id, paymentIntentIds ? { paymentIntentIds } : {});
    }),
  );

  server.registerTool(
    'rollikey_stripe_refund',
    {
      title: 'Refund a captured Stripe payment (gated + snapshotted)',
      description:
        `Return already-captured money on one Stripe payment intent or charge. Use it only for funds that were actually charged; use rollikey_stripe_authorize_hold instead to reserve new funds without charging, and rollikey_stripe_capture_holds to charge holds this run authorized.\n\n` +
        `Pass exactly one of paymentIntentId and chargeId. Omitting amountCents refunds the whole remaining balance, which is resolved first so the gates test the real amount; asking for more than that balance fails with code over_refund. More than ${maxDollars} in one call, or a configured per-run dollar / item cap, ${blocked('sent to Stripe')}. A refund cannot be undone directly: rollikey_revert cancels it while it is still cancellable, and otherwise re-charges the same amount to the same customer and payment method (net zero). Status "pending" means the Stripe outcome is unknown, and rollikey_revert reconciles it. ${codes}`,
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

  const bucketDoc = 'Bucket name. Omit to use the server default bucket.';
  const bucketNote = 'Omitting bucket targets the server default bucket; the recovery vault bucket is always refused.';

  server.registerTool(
    'rollikey_s3_put_object',
    {
      title: 'Put an S3 object (vault-snapshotted)',
      description:
        `Create or overwrite one S3 object. Use it when uploading a new object or overwriting an existing key in S3; use rollikey_s3_delete_objects instead to remove keys or prefixes.\n\n` +
        `Omitting bucket targets the server default bucket; the recovery-vault bucket is always refused. encoding only says how body is carried in this call ("base64" stores the decoded bytes), while contentEncoding is a stored header and compresses nothing. A put replaces the whole object: on an overwritten key, contentType left out falls back to the S3 default, and cacheControl, contentDisposition, contentEncoding, contentLanguage or metadata left out are cleared.\n\n` +
        `An existing key is first copied into the vault with its headers and metadata, and rollikey_revert copies that version back; a brand-new key is deleted instead. rollikey_revert halts with code object_drift if the bytes, metadata or one of these headers changed after this write, unless its onDrift is "overwrite"; per-object ACLs are not restored.\n\n` +
        `Three failures return status "error". Code object_changed: the key changed while it was being vaulted and nothing was written, so retry. An S3 4xx rejection: nothing was written and the step is marked failed. A timeout or 5xx: the write may still land, so the step stays pending and rollikey_revert waits on it (code in_flight); check rollikey_get_run before writing the key again. Only a configured per-run item cap can block it (status "blocked"); the ${maxRows}-row / ${maxDollars} per-call gate does not apply. ${codes}`,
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
      description:
        `Delete S3 objects by explicit keys or by prefix, copying each one to the recovery vault first so rollikey_revert can restore it. Use rollikey_s3_put_object instead to create or overwrite an object. ${bucketNote}\n\n` +
        `Pass exactly one of keys and prefix; prefix is resolved to the keys matching at call time, and those count against the gate. More than ${bulk} objects in one call, or a configured per-run item cap, ${blocked('deleted')}. rollikey_revert copies each saved version back with its headers and metadata, and halts with code object_drift if a key was written again after the delete, unless onDrift is "overwrite". ${codes}`,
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

  const repoNote = 'Pass owner and repo together, or omit both for the server default repository.';
  const kindDoc = (verb: string) => `What to ${verb}: "issue" or "pull" (a pull request).`;

  server.registerTool(
    'rollikey_github_create_item',
    {
      title: 'Create a GitHub issue or pull request (revert closes it)',
      description:
        `Open one new GitHub issue or pull request, recording its number so rollikey_revert can close it. Use rollikey_github_update_items instead to edit, close or reopen items that already exist.\n\n` +
        `kind picks the path: "issue" rejects head and base, while "pull" requires both (the branch holding the changes, and the branch to merge into) and never merges. ${repoNote} GitHub cannot delete either kind, so rollikey_revert closes the item instead (an issue as "not planned"); it halts with code item_drift if the title, body or state changed after creation, unless onDrift is "overwrite", and with code pull_merged for a merged pull request. More than ${bulk} creations in one run, or a configured per-run item cap, returns isError: true with status "blocked" and creates nothing (logged in the run ledger). A timeout leaves the step pending, and revert waits on it (code in_flight). ${codes}`,
      inputSchema: documented(githubCreateItemSchema, {
        runId,
        ...githubTarget,
        kind: kindDoc('create'),
        title: 'Title of the new item (1-256 chars).',
        body: 'Markdown body. Omit for an empty body.',
        labels: z.array(z.string().min(1).max(50).describe('Label name.')).max(100).optional().describe('Labels to apply; each must already exist in the repository.'),
        assignees: z.array(z.string().regex(/^[A-Za-z0-9-]{1,39}$/).describe('GitHub login.')).max(10).optional().describe('Logins to assign (max 10).'),
        head: 'Pull requests only, required for kind "pull": branch holding the changes, or owner:branch from a fork. Rejected for kind "issue".',
        base: 'Pull requests only, required for kind "pull": branch the changes merge into. Rejected for kind "issue".',
      }),
      outputSchema: createItemOutput,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.create_item', (args) => sp.githubCreateItem(args), (a) => {
      if (a.kind === 'pull' && (!a.head || !a.base)) throw new RollikeyError('invalid_request', 'kind "pull" needs both head and base');
      if (a.kind === 'issue' && (a.head !== undefined || a.base !== undefined)) throw new RollikeyError('invalid_request', 'head and base only apply to kind "pull"');
    }),
  );

  const patchDoc = documented(githubPatchSchema, {
    title: 'New title (1-256 chars).',
    body: 'New body; null clears it.',
    state: '"closed" closes the item, "open" reopens it.',
    labels: z.array(z.string().describe('Label name.')).max(100).optional().describe('Full replacement label set (max 100); [] removes every label.'),
    base: 'New base branch. Only for kind "pull"; rejected for kind "issue".',
  }).optional().describe('Fields to change on every listed item. Needed on every call with at least one field; fields left out stay as they are.');

  server.registerTool(
    'rollikey_github_update_items',
    {
      title: 'Edit, close or reopen GitHub issues or pull requests (snapshotted, bulk-gated)',
      description:
        `Edit, close or reopen existing GitHub issues or pull requests, snapshotting each first so rollikey_revert can restore it; it never merges or deletes. Use rollikey_github_create_item instead to open a new one. The server's GITHUB_TOKEN authenticates requests and needs repository write access; a 401 or 403 from GitHub returns status "error". With no token, an offline sandbox is edited instead.\n\n` +
        `Omitting both owner and repo targets the server's GITHUB_DEFAULT_REPO. patch is partial: only the keys present are sent, so omitting labels or body keeps them, while labels: [] or body: "" clears them on every listed item. rollikey_revert restores and drift-checks only those keys, ignoring later edits to omitted fields. An empty patch, or base with kind "issue", fails with code invalid_patch before any API call.\n\n` +
        `More than ${bulk} numbers, or a per-run item cap (ROLLIKEY_MAX_RUN_ITEMS), returns isError: true with status "blocked" before any item is read. Every item is fetched before the first PATCH, so an unknown number changes nothing. Two codes abort before any PATCH is sent: "run_fenced" for a reverted run (start a new runId), "run_busy" when the run lock stays held for 5s (retry shortly).\n\n` +
        `A PATCH failure stops the batch with status "error". A 30s timeout, network error, 408, 429 or 5xx may still land, so rollikey_revert waits on that step (code in_flight); another 4xx left that item unchanged. rollikey_revert undoes only items already changed, halting with code item_drift if a patched field was edited afterwards, unless its onDrift is "overwrite".`,
      inputSchema: z.object({
        runId,
        owner: githubUpdateRequestSchema.shape.owner.describe(githubTarget.owner),
        repo: githubUpdateRequestSchema.shape.repo.describe(githubTarget.repo),
        kind: z.enum(['issue', 'pull']).describe(kindDoc('update')),
        numbers: z.array(z.number().int().positive().describe('Issue or pull request number.')).min(1).max(500)
          .describe(`Numbers of the items to update, all of the given kind. More than ${bulk} in one call is blocked by the gate.`),
        patch: patchDoc,
      }),
      outputSchema: updateItemsOutput,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate(
      (a) => (a.kind === 'pull' ? 'github.pr_update' : 'github.issue_update'),
      ({ kind, patch, ...rest }) => (kind === 'pull' ? sp.updatePulls({ ...rest, patch: patch! }) : sp.updateIssues({ ...rest, patch: patch! })),
      (a) => {
        if (!a.patch || Object.keys(a.patch).length === 0) throw new RollikeyError('invalid_patch', 'patch needs at least one field');
        if (a.kind === 'issue' && a.patch.base !== undefined) throw new RollikeyError('invalid_patch', 'patch.base only applies to kind "pull"');
      },
    ),
  );

  const channelDoc = 'Channel name, with or without a leading "#".';

  server.registerTool(
    'rollikey_slack_post',
    {
      title: 'Post a new Slack message (airlock for high-blast posts)',
      description:
        `Post one new Slack message to a channel or into a thread. Use rollikey_slack_edit_message instead to change a message that is already posted, and rollikey_send_email for email, which is always held.\n\n` +
        `channel is a channel name, with or without "#", or a channel ID. threadTs is the ts of a parent message and makes the post a reply in its thread; it never changes routing. Three checks send a post to the airlock. A broadcast mention in text: <!here>, <!channel>, <!everyone>, <!subteam^ID>, or @here / @channel / @everyone. A channel name starting with a configured external / shared prefix; a channel ID is not matched. A server posting through an incoming webhook instead of a bot token, which also drops threadTs.\n\n` +
        `A held post waits at least ${hold}s and returns status "held" with releaseAt and no ts; once released, rollikey_get_run shows its ts. Any other post is delivered at once and returns status "applied" with ts, the value rollikey_slack_edit_message and threadTs take. rollikey_revert cancels a held post before delivery, and deletes a delivered one by its resolved channel ID and ts; a post delivered over a webhook cannot be recalled.\n\n` +
        `Each call posts a new message, so repeating a call posts a duplicate. More than ${bulk} posts in one run, or a configured per-run item cap, returns isError: true with status "blocked" and posts nothing. Codes "run_fenced" (the run was reverted; start a new runId) and "run_busy" both come before anything is queued or sent, so run_busy is safe to retry. After a Slack timeout the outcome is unknown: check rollikey_get_run before posting again.`,
      inputSchema: documented(slackPostSchema, {
        runId,
        channel: channelDoc,
        text: 'Message text (1-4000 chars). Broadcast mentions route the post through the airlock.',
        threadTs: 'ts of the parent message to reply to in a thread. Omit for a top-level post.',
      }),
      outputSchema: slackOutput,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('slack.post', (args) => sp.slackPost(args)),
  );

  server.registerTool(
    'rollikey_slack_edit_message',
    {
      title: 'Edit the text of a posted Slack message (revert restores it)',
      description:
        `Replace the text of one Slack message the bot has already posted, saving the previous text so rollikey_revert can put it back. Use rollikey_slack_post instead to send a new message; this tool cannot delete a message, only rollikey_revert of the run that posted it does.\n\n` +
        `channel and ts together identify the message: pass both exactly as a rollikey_slack_post result with status "applied" returned them (a post still held in the airlock has no ts yet, and webhook messages cannot be edited). ts does not change when a message is edited, so later edits reuse it. text is the complete new message, not an addition: to append a line, send the old text plus the new line. For example, {"runId": "task-42", "channel": "eng", "ts": "1712345678.000200", "text": "Deploy moved to 6pm"}.\n\n` +
        `The edit overwrites the visible text in place and takes effect at once, bypassing the airlock, and Slack marks the message as edited. The previous text survives only in the run ledger, so rollikey_revert is the one way back; it halts with code message_drift if the message was edited again afterwards, unless onDrift is "overwrite". Because nothing is held, text that adds a broadcast mention the message did not already carry (<!here>, <!channel>, <!everyone> or their @ forms) returns isError: true with status "blocked" and changes nothing, as do more than ${bulk} edits in one run or a configured per-run item cap; refusals are logged in the run ledger. An unknown ts fails with code message_not_found. ${codes}`,
      inputSchema: documented(slackEditSchema, {
        runId,
        channel: 'Channel name, with or without a leading "#".',
        ts: 'Slack message ts, e.g. "1712345678.000200".',
        text: 'New message text (1-4000 chars).',
      }),
      outputSchema: editOutput,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('slack.edit_message', (args) => sp.slackEditMessage(args)),
  );

  server.registerTool(
    'rollikey_send_email',
    {
      title: 'Send an email through the staging airlock',
      description:
        `Queue one outbound email in the staging airlock, delivered no earlier than ${hold}s later. Use rollikey_slack_post instead for Slack, where only high-blast posts are held. rollikey_revert inside the hold cancels the email; once delivered it cannot be recalled.\n\n` +
        `The call itself sends nothing, which is why it is not marked destructive: it returns status "held" with releaseAt, and a separate airlock worker later sends one message to every address in to, never for a reverted run. Delivery outcomes are not reported back to this call: a definitive SMTP rejection is retried with backoff and marked "failed" after 5 attempts, while an ambiguous one stays "releasing" and is never resent; rollikey_get_run shows status, attempts and error. At least one of text and html is required. Each call counts as one item toward a configured per-run item cap, whose refusal returns isError: true with status "blocked". ${codes}`,
      inputSchema: documented(emailRequestSchema, {
        runId: runIdDoc,
        to: z.preprocess((v) => (typeof v === 'string' ? [v] : v), z.array(z.email().describe('Recipient address.')).min(1).max(50))
          .describe('Recipient addresses (1-50); all receive the same single message.'),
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

  const promptRunId = z.object({ runId: z.string().regex(RUN_ID_PATTERN).describe('Run to work on.') });
  const userText = (text: string) => ({ messages: [{ role: 'user' as const, content: { type: 'text' as const, text } }] });

  if (operatorTools) {
    server.registerPrompt(
      'audit_before_capture',
      {
        title: 'Audit a run before capturing its holds',
        description: 'Inspect a run read-only with rollikey_get_run, then either capture its Stripe holds (all or a subset) or revert it.',
        argsSchema: promptRunId,
      },
      ({ runId: id }) => userText([
        `Audit Rollikey run "${id}" before settling it.`,
        `1. Call rollikey_get_run with runId "${id}" and read every snapshot and airlock row. To focus, repeat it with stepStatus "blocked", "failed" or "pending", or with airlockStatus "held".`,
        '2. Confirm there are no unexpected snapshots with status "blocked" or "failed", no "pending" step with an unknown outcome, and that every applied step (db.insert, pg.update, pg.delete, stripe.*, s3.*, github.*, slack.*) matches what the task intended.',
        `3. If everything checks out, call rollikey_stripe_capture_holds with runId "${id}"; pass paymentIntentIds to settle only the holds you verified. Otherwise call rollikey_revert with runId "${id}" to fence the run, cancel held airlock messages and unwind applied steps in LIFO order.`,
        'Report what you found and which path you took.',
      ].join('\n')),
    );
    server.registerPrompt(
      'recover_drifted_run',
      {
        title: 'Recover a run whose revert halted on drift',
        description: 'Review the revert_failed steps of a run with a human, then resume rollikey_revert with skipStepIds or onDrift "overwrite".',
        argsSchema: promptRunId,
      },
      ({ runId: id }) => userText([
        `Recover Rollikey run "${id}" after its revert halted.`,
        `1. Call rollikey_get_run with runId "${id}" and stepStatus "revert_failed". The error and compensation fields of each snapshot name the drifted targets (rows, objects, GitHub items or Slack messages changed after the agent) or the reason the step cannot be undone, such as a merged pull request.`,
        '2. Summarize each revert_failed step for a human: what the agent changed, what changed afterwards, and what restoring would overwrite.',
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
      description: 'Read-only JSON audit record of one run: the unfiltered payload of rollikey_get_run (every snapshot, airlock email and Slack post). When the server pins a run, the pinned runId overrides the one in the URI.',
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
