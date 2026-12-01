import { McpServer } from '@modelcontextprotocol/server';
import { z } from 'zod';
import { emailRequestSchema } from '../engine/airlock.js';
import type { Rollikey } from '../engine/index.js';
import { RUN_ID_PATTERN, recordAction, type ActionType } from '../engine/ledger.js';
import { deleteRequestSchema, updateRequestSchema } from '../engine/postgres.js';
import { authorizeHoldSchema, captureHoldsSchema, refundRequestSchema } from '../engine/stripe.js';
import { s3AclRequestSchema, s3DeleteRequestSchema, s3PutRequestSchema } from '../engine/s3.js';
import { githubDeleteBranchesSchema, githubUpdateRequestSchema } from '../engine/github.js';
import { slackArchiveSchema, slackPostSchema } from '../engine/slack.js';

const runId = z.string().regex(RUN_ID_PATTERN).describe('Agent run / session id. Every action in a run can be reverted together.');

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
  const gateNote = `Blocked if it affects more than ${maxRows} rows or moves more than $${maxAmountCents / 100} in one call; the Before State is snapshotted so the run can be reverted.`;

  server.registerTool(
    'rollikey_db_update',
    {
      title: 'Update rows (gated + snapshotted)',
      description: `UPDATE rows in a Postgres table. "where" maps column -> value (equality) or {op, value}; conditions are AND-ed. ${gateNote}`,
      inputSchema: updateRequestSchema.extend({ runId }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('pg.update', (args) => sp.updateRows(args)),
  );

  server.registerTool(
    'rollikey_db_delete',
    {
      title: 'Delete rows (gated + snapshotted)',
      description: `DELETE rows from a Postgres table. ${gateNote}`,
      inputSchema: deleteRequestSchema.extend({ runId }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('pg.delete', (args) => sp.deleteRows(args)),
  );

  server.registerTool(
    'rollikey_stripe_refund',
    {
      title: 'Refund a Stripe payment (gated + snapshotted)',
      description: `Refund a Stripe payment intent or charge (test mode only). Omit amountCents for a full refund. ${gateNote}`,
      inputSchema: refundRequestSchema,
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('stripe.refund', (args) => sp.refund(args)),
  );

  server.registerTool(
    'rollikey_stripe_authorize_hold',
    {
      title: 'Authorize a Stripe payment hold (manual capture, revertable)',
      description: `Authorize (hold) funds with capture_method "manual": nothing is charged until rollikey_stripe_capture_holds is called after the run verifies cleanly. revert cancels the hold with paymentIntents.cancel. Non-custodial: funds are never held by Rollikey. ${gateNote}`,
      inputSchema: authorizeHoldSchema,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('stripe.authorize_hold', (args) => sp.authorizeHold(args)),
  );

  if (!guards.hideOperatorTools) server.registerTool(
    'rollikey_stripe_capture_holds',
    {
      title: 'Capture the run\'s verified Stripe holds',
      description: 'Capture every still-held authorization of the run. Call it only after the multi-step run finished cleanly. In hosted Connect mode an optional application fee (ROLLIKEY_CONNECT_FEE_BPS) is taken on capture.',
      inputSchema: captureHoldsSchema.extend({ runId }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true },
    },
    (args) => guard(() => sp.captureHolds(withRun(args).runId)),
  );

  server.registerTool(
    'rollikey_send_email',
    {
      title: 'Send email via the staging airlock',
      description: `Queue an outbound email. It is held for ${sp.config.airlock.holdSeconds}s in the airlock before delivery and is cancelled if the run is reverted in that window.`,
      inputSchema: emailRequestSchema,
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('email.send', (args) => sp.sendEmail(args)),
  );


  const bulk = sp.config.gate.maxBulkItems;

  // ---- AWS S3 ----
  server.registerTool(
    'rollikey_s3_put_object',
    {
      title: 'Put an S3 object (vault-snapshotted)',
      description: 'Create or overwrite an S3 object. Any existing bytes + metadata are copied to the recovery vault first; revert restores them exactly (or deletes the object if it is new).',
      inputSchema: s3PutRequestSchema.extend({ runId }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.put', (args) => sp.putObject(args)),
  );
  server.registerTool(
    'rollikey_s3_delete_objects',
    {
      title: 'Delete S3 objects (vault-snapshotted, bulk-gated)',
      description: `Delete S3 objects by explicit keys or by prefix. Every object is vaulted first. Blocked if more than ${bulk} objects would be deleted.`,
      inputSchema: s3DeleteRequestSchema.and(z.object({ runId })),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.delete', (args) => sp.deleteObjects(args)),
  );
  server.registerTool(
    'rollikey_s3_set_bucket_acl',
    {
      title: 'Set an S3 bucket ACL (public-exposure gated)',
      description: 'Set a bucket ACL. Any public ACL (public-read, public-read-write, authenticated-read) is blocked; only "private" is allowed.',
      inputSchema: s3AclRequestSchema.extend({ runId }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('s3.acl', (args) => sp.setBucketAcl(args)),
  );

  // ---- GitHub ----
  server.registerTool(
    'rollikey_github_update_issues',
    {
      title: 'Edit or close GitHub issues (snapshotted, bulk-gated)',
      description: `Edit title/body/labels/state of issues. Prior state is snapshotted; revert restores it. Blocked if more than ${bulk} issues are touched in one call. Uses the offline sandbox unless GITHUB_TOKEN is set.`,
      inputSchema: githubUpdateRequestSchema.and(z.object({ runId })),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.issue_update', (args) => sp.updateIssues(args)),
  );
  server.registerTool(
    'rollikey_github_update_pulls',
    {
      title: 'Edit or close GitHub pull requests (snapshotted, bulk-gated)',
      description: `Edit title/body/state/base of pull requests. Prior state is snapshotted. Blocked if more than ${bulk} PRs are touched in one call.`,
      inputSchema: githubUpdateRequestSchema.and(z.object({ runId })),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.pr_update', (args) => sp.updatePulls(args)),
  );
  server.registerTool(
    'rollikey_github_delete_branches',
    {
      title: 'Delete GitHub branches (head-SHA snapshotted, protected-gated)',
      description: `Delete branches. The head commit SHA of each is saved so revert can recreate the ref. Blocked for protected branches (main/master/API-protected) or more than ${bulk} branches.`,
      inputSchema: githubDeleteBranchesSchema.and(z.object({ runId })),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
    },
    mutate('github.branch_delete', (args) => sp.deleteBranches(args)),
  );

  // ---- Slack ----
  server.registerTool(
    'rollikey_slack_post',
    {
      title: 'Post to Slack (airlock for high-blast messages)',
      description: `Post a Slack message. @channel/@here/@everyone, external/shared channels and webhooks are held ${sp.config.airlock.holdSeconds}s in the staging airlock and cancelled if the run is reverted; others post immediately and are deleted on revert. More than ${bulk} messages per run is blocked as a spam spike.`,
      inputSchema: slackPostSchema.extend({ runId }),
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    },
    mutate('slack.post', (args) => sp.slackPost(args)),
  );
  server.registerTool(
    'rollikey_slack_archive_channel',
    {
      title: 'Archive a Slack channel (always blocked)',
      description: 'Channel archiving is never permitted for agents; the attempt is recorded as blocked.',
      inputSchema: slackArchiveSchema.extend({ runId }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
    },
    mutate('slack.archive', (args) => sp.slackArchive(args)),
  );

  if (!guards.hideOperatorTools) server.registerTool(
    'rollikey_revert',
    {
      title: 'Revert a run',
      description:
        'Fence the run, cancel its held emails and Slack posts, then undo every applied action in strict last-in-first-out order (restore Postgres rows, compensate Stripe refunds, restore S3 objects from the vault, restore GitHub issues/PRs and recreate deleted branches, delete posted Slack messages). By default (onDrift "halt") it stops for review when a target changed after the agent touched it; pass onDrift "overwrite" to restore anyway. Safe to call again; it resumes after a failure.',
      inputSchema: z.object({
        runId,
        onDrift: z.enum(['halt', 'overwrite']).optional().describe('What to do when live state changed after the agent: "halt" (default) or "overwrite".'),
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
      description: 'Return the snapshot ledger and airlock queue entries for a run.',
      inputSchema: z.object({ runId }),
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
    },
    (args) => guard(() => sp.getRun(withRun(args).runId)),
  );

  return server;
}
