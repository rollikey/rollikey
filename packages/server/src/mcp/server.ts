import { McpServer } from '@modelcontextprotocol/server';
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
  owner: 'Repository owner. Omit both owner and repo to use the server default repository.',
  repo: 'Repository name. Omit both owner and repo to use the server default repository.',
};

type ToolResult = {
  content: { type: 'text'; text: string }[];
  structuredContent: Record<string, unknown>;
  isError?: boolean;
};

function ok(value: unknown, isError = false): ToolResult {
  const structured = JSON.parse(JSON.stringify(value)) as Record<string, unknown>;
  return { content: [{ type: 'text', text: JSON.stringify(structured, null, 2) }], structuredContent: structured, ...(isError ? { isError } : {}) };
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

export function createMcpServer(sp: Rollikey, guards: McpGuards = mcpGuardsFromEnv()): McpServer {
  const server = new McpServer({ name: 'rollikey', version: '0.1.3' }, { capabilities: { tools: {} } });
  const { maxRows, maxAmountCents } = sp.config.gate;

  /** Pin the run when configured: the caller's runId is overwritten. */
  const withRun = <A extends { runId: string }>(args: A): A => (guards.pinnedRunId ? { ...args, runId: guards.pinnedRunId } : args);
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
  const hold = sp.config.airlock.holdSeconds;
  const bulk = sp.config.gate.maxBulkItems;
  const blocked = 'nothing executes and the result is isError: true with status "blocked" and a reason (the refusal is still recorded in the run ledger)';
  const gateNote = `Pre-flight blast-radius gate: if one call would affect more than ${maxRows} rows or move more than $${maxAmountCents / 100}, ${blocked}. Configured per-run dollar / item caps block the same way.`;
  const bulkNote = (what: string) => `Pre-flight bulk gate: if one call names more than ${bulk} ${what}, ${blocked}. Configured per-run item caps block the same way.`;
  const errNote = 'Failures return isError: true with status "error" and a code; "run_fenced" means rollikey_revert already fenced this run (start a new runId), "run_busy" means another call holds the run lock (retry shortly).';

  server.registerTool(
    'rollikey_db_update',
    {
      title: 'Update rows (gated + snapshotted)',
      description: `Change column values on existing rows of one Postgres table, snapshotting every matched row first so rollikey_revert can restore it exactly. Use rollikey_db_update when the rows should keep existing with new values; use rollikey_db_delete instead when they should be removed. Protected tables, tables without a single-column "id" primary key, the id column and generated columns are refused. ${gateNote} Success returns status "applied" with seq, snapshotId, rowsAffected, amountCents (change in configured money columns) and the updated rows. ${errNote}`,
      inputSchema: documented(updateRequestSchema, {
        runId,
        table: 'Unquoted table name in the configured schema.',
        where: whereDoc,
        set: 'Columns to write: column name -> new scalar value. At least one column; "id" and generated columns are rejected.',
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('pg.update', (args) => sp.updateRows(args)),
  );

  server.registerTool(
    'rollikey_db_delete',
    {
      title: 'Delete rows (gated + snapshotted)',
      description: `Remove rows from one Postgres table, snapshotting every deleted row in full so rollikey_revert can re-insert it. Use rollikey_db_delete when the rows should disappear; use rollikey_db_update instead to change values or soft-delete via a status column. Protected tables and tables without a single-column "id" primary key are refused. ${gateNote} Success returns status "applied" with seq, snapshotId, rowsAffected, amountCents and the deleted rows. ${errNote}`,
      inputSchema: documented(deleteRequestSchema, {
        runId,
        table: 'Unquoted table name in the configured schema.',
        where: whereDoc,
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('pg.delete', (args) => sp.deleteRows(args)),
  );

  server.registerTool(
    'rollikey_stripe_refund',
    {
      title: 'Refund a Stripe payment (gated + snapshotted)',
      description: `Return already-captured money on one Stripe payment intent or charge (test mode only). Use rollikey_stripe_refund for funds that were actually charged; use rollikey_stripe_authorize_hold instead to reserve new funds without charging, and rollikey_stripe_capture_holds to charge holds this run authorized. Stripe refunds cannot be undone, so rollikey_revert cancels the refund if still possible, otherwise re-charges the same amount (net-zero). ${gateNote} Success returns status "applied" with refundId and refundStatus; status "pending" with an error means the Stripe outcome is unknown and revert will reconcile it. ${errNote}`,
      inputSchema: documented(refundRequestSchema, {
        runId: runIdDoc,
        paymentIntentId: 'Payment intent to refund (pi_...). Provide exactly one of paymentIntentId or chargeId.',
        chargeId: 'Charge to refund (ch_...). Provide exactly one of paymentIntentId or chargeId.',
        amountCents: 'Amount to refund in the smallest currency unit. Omit for the full remaining refundable amount.',
        reason: 'Stripe refund reason recorded on the refund.',
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('stripe.refund', (args) => sp.refund(args)),
  );

  server.registerTool(
    'rollikey_stripe_authorize_hold',
    {
      title: 'Authorize a Stripe payment hold (manual capture, revertable)',
      description: `Reserve funds on a card with a manual-capture payment intent; nothing is charged yet. Use rollikey_stripe_authorize_hold at the start of a multi-step run; use rollikey_stripe_capture_holds instead to charge the run's holds once it succeeded, and rollikey_stripe_refund to return money that was already captured. rollikey_revert cancels a still-held authorization (or refunds it if it was captured). Non-custodial: Rollikey never holds the funds. ${gateNote} Success returns status "applied" with paymentIntentId, holdStatus and feeCents. ${errNote}`,
      inputSchema: documented(authorizeHoldSchema, {
        runId: runIdDoc,
        amountCents: 'Amount to hold in the smallest currency unit.',
        currency: 'Three-letter ISO currency code. Defaults to "usd".',
        customerId: 'Stripe customer to charge (cus_...).',
        paymentMethodId: 'Saved payment method to authorize (pm_...).',
        description: 'Free-text description stored on the payment intent (max 500 chars).',
      }),
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('stripe.authorize_hold', (args) => sp.authorizeHold(args)),
  );

  if (!guards.hideOperatorTools) server.registerTool(
    'rollikey_stripe_capture_holds',
    {
      title: 'Capture the run\'s verified Stripe holds',
      description: `Charge every authorization the run still holds; operator tool. Use rollikey_stripe_capture_holds only after the whole run finished and was verified; use rollikey_revert instead to release the holds when the run went wrong, and rollikey_stripe_authorize_hold to create holds. Holds already captured or no longer capturable are listed in skipped, so calling again is safe. One failing hold does not stop the others. In hosted Connect mode an application fee is taken on capture. Returns runId, captured (paymentIntentId, amountCents, feeCents), skipped, failed (snapshotId, error) and totalFeeCents. ${errNote}`,
      inputSchema: documented(captureHoldsSchema, { runId }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true },
    },
    (args) => guard(() => sp.captureHolds(withRun(args).runId)),
  );

  server.registerTool(
    'rollikey_send_email',
    {
      title: 'Send email via the staging airlock',
      description: `Queue one outbound email in the staging airlock. Every email is held for ${hold}s (a Redis hold key plus a queued row) before delivery; rollikey_revert inside that window cancels it, after delivery it cannot be recalled. Use rollikey_send_email for email; use rollikey_slack_post instead for Slack, where only high-blast posts are held. Not subject to the per-call row / dollar gate; configured per-run item caps return isError: true with status "blocked". Success returns status "held" with id and releaseAt; rollikey_get_run shows delivery progress. ${errNote}`,
      inputSchema: documented(emailRequestSchema, {
        runId: runIdDoc,
        to: 'Recipient address, or an array of 1-50 addresses.',
        subject: 'Subject line (1-998 chars).',
        text: 'Plain-text body. Provide text, html or both.',
        html: 'HTML body. Provide text, html or both.',
        from: 'Sender address. Omit to use the server default sender.',
      }),
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('email.send', (args) => sp.sendEmail(args)),
  );

  const bucketDoc = 'Bucket name. Omit to use the server default bucket.';

  server.registerTool(
    'rollikey_s3_put_object',
    {
      title: 'Put an S3 object (vault-snapshotted)',
      description: `Create or overwrite one S3 object. Existing bytes, headers and metadata are copied to the recovery vault first, so rollikey_revert restores them exactly (or deletes the object if it was new). Use rollikey_s3_put_object to write content; use rollikey_s3_delete_objects instead to remove objects. Success returns status "applied" with bucket, keys and etag. ${errNote}`,
      inputSchema: documented(s3PutRequestSchema, {
        runId,
        bucket: bucketDoc,
        key: 'Object key (1-1024 chars).',
        body: 'Object content, encoded as given by encoding (max 5,000,000 chars).',
        encoding: 'How body is encoded: "utf8" (default) or "base64" for binary.',
        contentType: 'Content-Type header, e.g. "application/json".',
        cacheControl: 'Cache-Control header.',
        contentDisposition: 'Content-Disposition header.',
        contentEncoding: 'Content-Encoding header.',
        contentLanguage: 'Content-Language header.',
        metadata: 'User metadata: name -> value (stored as x-amz-meta-*).',
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.put', (args) => sp.putObject(args)),
  );
  server.registerTool(
    'rollikey_s3_delete_objects',
    {
      title: 'Delete S3 objects (vault-snapshotted, bulk-gated)',
      description: `Delete S3 objects by explicit keys or by prefix; every object is copied to the recovery vault first so rollikey_revert can restore it. Use rollikey_s3_delete_objects to remove objects; use rollikey_s3_put_object instead to overwrite one. ${bulkNote('objects (after prefix expansion)')} Success returns status "applied" with bucket, objects and the deleted keys. ${errNote}`,
      inputSchema: documented(s3DeleteRequestSchema, {
        runId,
        bucket: bucketDoc,
        keys: 'Exact object keys to delete. Provide exactly one of keys or prefix.',
        prefix: 'Delete every object whose key starts with this. Provide exactly one of keys or prefix.',
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.delete', (args) => sp.deleteObjects(args)),
  );
  server.registerTool(
    'rollikey_s3_set_bucket_acl',
    {
      title: 'Set an S3 bucket ACL (public-exposure gated)',
      description: `Set a bucket's canned ACL; the prior grants are snapshotted so rollikey_revert can put them back. Only "private" is ever applied: any public ACL returns isError: true with status "blocked" and is recorded. Success returns status "applied" with bucket. ${errNote}`,
      inputSchema: documented(s3AclRequestSchema, {
        runId,
        bucket: bucketDoc,
        acl: 'Canned ACL. Only "private" is allowed; the public values are always blocked.',
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.acl', (args) => sp.setBucketAcl(args)),
  );

  const patchOf = (kind: string) => documented(githubUpdateRequestSchema.shape.patch, {
    title: 'New title (1-256 chars).',
    body: 'New body; null clears it.',
    state: `"open" or "closed" to reopen or close the ${kind}.`,
    labels: 'Full replacement label set (max 100).',
    base: kind === 'pull request' ? 'New base branch of the pull request.' : 'Pull requests only; rejected for issues.',
  }).describe(`Fields to change on every listed ${kind}; at least one. Omitted fields are left as they are.`);

  server.registerTool(
    'rollikey_github_update_issues',
    {
      title: 'Edit or close GitHub issues (snapshotted, bulk-gated)',
      description: `Edit or close GitHub issues; each issue's prior title, body, state and labels are snapshotted so rollikey_revert restores them. Use rollikey_github_update_issues for issues; use rollikey_github_update_pulls instead for pull requests (the only tool that can change a base branch). ${bulkNote('issues')} Uses the offline sandbox unless a GitHub token is configured. Success returns status "applied" with repo, items and numbers. ${errNote}`,
      inputSchema: documented(githubUpdateRequestSchema, {
        runId,
        ...githubTarget,
        numbers: 'Issue numbers to update (1-500).',
        patch: patchOf('issue'),
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.issue_update', (args) => sp.updateIssues(args)),
  );
  server.registerTool(
    'rollikey_github_update_pulls',
    {
      title: 'Edit or close GitHub pull requests (snapshotted, bulk-gated)',
      description: `Edit or close GitHub pull requests; each PR's prior title, body, state, labels and base are snapshotted so rollikey_revert restores them. Use rollikey_github_update_pulls for pull requests; use rollikey_github_update_issues instead for issues. Does not merge. ${bulkNote('pull requests')} Uses the offline sandbox unless a GitHub token is configured. Success returns status "applied" with repo, items and numbers. ${errNote}`,
      inputSchema: documented(githubUpdateRequestSchema, {
        runId,
        ...githubTarget,
        numbers: 'Pull request numbers to update (1-500).',
        patch: patchOf('pull request'),
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.pr_update', (args) => sp.updatePulls(args)),
  );
  server.registerTool(
    'rollikey_github_delete_branches',
    {
      title: 'Delete GitHub branches (head-SHA snapshotted, protected-gated)',
      description: `Delete GitHub branches; each branch's head commit SHA is saved so rollikey_revert can recreate the ref. Protected branches (main, master or API-protected) return isError: true with status "blocked". ${bulkNote('branches')} Uses the offline sandbox unless a GitHub token is configured. Success returns status "applied" with repo, items and the deleted branches. ${errNote}`,
      inputSchema: documented(githubDeleteBranchesSchema, {
        runId,
        ...githubTarget,
        branches: 'Branch names to delete (1-500), without "refs/heads/".',
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.branch_delete', (args) => sp.deleteBranches(args)),
  );

  const channelDoc = 'Channel name, with or without a leading "#".';

  server.registerTool(
    'rollikey_slack_post',
    {
      title: 'Post to Slack (airlock for high-blast messages)',
      description: `Post one Slack message. High-blast posts (@channel / @here / @everyone, external or shared channels, or any post when the server uses an incoming webhook) are held ${hold}s in the staging airlock and cancelled by rollikey_revert inside that window; other posts go out immediately and are deleted on revert. Use rollikey_slack_post for Slack; use rollikey_send_email instead for email, which is always held. More than ${bulk} posts in one run returns isError: true with status "blocked" (spam spike). Returns status "held" (id, releaseAt, reasons) or "applied" (ts, backend). ${errNote}`,
      inputSchema: documented(slackPostSchema, {
        runId,
        channel: channelDoc,
        text: 'Message text (1-4000 chars). Broadcast mentions route the post through the airlock.',
        threadTs: 'Parent message ts to reply in a thread.',
      }),
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('slack.post', (args) => sp.slackPost(args)),
  );
  server.registerTool(
    'rollikey_slack_archive_channel',
    {
      title: 'Archive a Slack channel (always blocked)',
      description: `Policy stub: archiving a Slack channel is never permitted for agents. Every call returns isError: true with status "blocked" and a reason, records the attempt in the run ledger and makes no Slack request. Use it only to surface an archive request for human follow-up.`,
      inputSchema: documented(slackArchiveSchema, { runId, channel: channelDoc }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('slack.archive', (args) => sp.slackArchive(args)),
  );

  if (!guards.hideOperatorTools) server.registerTool(
    'rollikey_revert',
    {
      title: 'Revert a run',
      description:
        'Undo a whole run; operator tool. It first fences the run (every later call in it fails with "run_fenced"), cancels its still-held emails and Slack posts, then undoes every applied action in strict last-in-first-out order (restore Postgres rows, compensate Stripe refunds and holds, restore S3 objects from the vault, restore GitHub issues / PRs and recreate branches, delete posted Slack messages). Use rollikey_revert to change state back; use rollikey_get_run instead to only inspect what the run did. With the default onDrift "halt" it stops at the first target changed after the agent touched it and reports the rest as remaining. Safe to call again: it resumes after a halt or failure. Returns status "reverted" when complete or "partial", plus fenced: true, steps, remaining, skipped, unrecallable and the emails / slack cancel reports (cancelled, alreadySent, inFlight). ' + errNote,
      inputSchema: z.object({
        runId,
        onDrift: z.enum(['halt', 'overwrite']).optional().describe('When live state changed after the agent: "halt" (default) stops for review; "overwrite" restores anyway.'),
        skipStepIds: z.array(z.string().regex(/^\d{1,19}$/)).max(500).optional()
          .describe('Operator only: snapshot ids of acknowledged revert_failed steps to skip so LIFO can continue past them.'),
      }),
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
        'Returns { runId, snapshots, emails, slack }. ' +
        'snapshots: one row per recorded call, blocked ones included, in chronological seq order (ascending), with keys id, run_id, seq, action_type, target, status (pending | applied | blocked | failed | reverting | reverted | revert_failed), request, before_state, after_state, rows_affected, amount_cents, block_reason, error, compensation, column_types, created_at, reverted_at. ' +
        'emails and slack: airlock queue rows oldest first, status held | releasing | released | cancelled | failed. Email keys: id, run_id, status, from_address, to_addresses, subject, text_body, html_body, release_at, attempts, smtp_message_id, error, created_at, released_at, cancelled_at, releasing_at. Slack keys: id, run_id, status, channel, text, thread_ts, reason, release_at, attempts, message_ts, message_channel, delivery_backend, error, created_at, released_at, cancelled_at, releasing_at; direct (non-airlock) posts appear only as slack.post snapshots. ' +
        'The result has no fence flag: a reverted run shows reverted / revert_failed snapshots and cancelled queue rows, and rollikey_revert itself reports fenced: true. ' +
        'Bounded to the single runId and unpaginated: every row comes back in one response with full request / before_state payloads. An unknown or unused runId returns empty snapshots, emails and slack arrays with no error and no writes.',
      inputSchema: z.object({ runId }),
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
    },
    (args) => guard(() => sp.getRun(withRun(args).runId)),
  );

  return server;
}
