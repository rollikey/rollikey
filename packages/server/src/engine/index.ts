import { config as defaultConfig, type Config } from '../config.js';
import { createInfra, type Infra } from '../infra.js';
import { Airlock, type EmailRequest } from './airlock.js';
import { GitHubProxy, type GitHubCreateItemRequest, type GitHubDeleteBranchesRequest, type GitHubUpdateRequest } from './github.js';
import { ensureGitHubSandbox } from './github-sandbox.js';
import { S3Proxy, type S3AclRequest, type S3DeleteRequest, type S3PutRequest } from './s3.js';
import { SlackProxy, type SlackArchiveRequest, type SlackEditRequest, type SlackPostRequest } from './slack.js';
import { type SnapshotRow, type SnapshotStatus } from './ledger.js';
import { PostgresProxy, TableCatalog, type DeleteRequest, type InsertRequest, type UpdateRequest } from './postgres.js';
import { revertRun, type RevertOptions } from './revert.js';
import { StripeProxy, type AuthorizeHoldRequest, type RefundRequest } from './stripe.js';

export type AirlockStatus = 'held' | 'releasing' | 'released' | 'cancelled' | 'failed';
/** Optional narrowing of getRun(): stepStatus filters snapshots, airlockStatus filters emails and Slack posts. */
export interface RunFilters { stepStatus?: SnapshotStatus; airlockStatus?: AirlockStatus }

export interface RollikeyOptions {
  infra?: Infra;
  config?: Config;
  log?: (msg: string) => void;
}

export function createRollikey(opts: RollikeyOptions = {}) {
  const cfg = opts.config ?? defaultConfig;
  const infra = opts.infra ?? createInfra();
  const log = opts.log ?? ((m: string) => console.error(`[rollikey] ${m}`));

  const catalog = new TableCatalog(infra.pool, cfg.protectedTablePrefixes);
  const postgres = new PostgresProxy({
    pool: infra.pool,
    catalog,
    limits: cfg.gate,
    monetaryColumns: cfg.monetaryColumns,
  });
  const stripe = new StripeProxy({ pool: infra.pool, stripe: infra.stripe, limits: cfg.gate, connect: { feeBps: cfg.stripeConnect.feeBps, account: cfg.stripeConnect.account } });
  const airlock = new Airlock({
    pool: infra.pool,
    redis: infra.redis,
    mailer: infra.mailer,
    holdSeconds: cfg.airlock.holdSeconds,
    defaultFrom: cfg.smtp.from,
    log,
  });

  const s3 = new S3Proxy({
    pool: infra.pool, s3: infra.s3, defaultBucket: cfg.s3.defaultBucket, vaultBucket: cfg.s3.vaultBucket, maxBulkItems: cfg.gate.maxBulkItems,
  });
  const live = Boolean(cfg.github.token);
  const github = new GitHubProxy({
    pool: infra.pool,
    apiUrl: live ? 'https://api.github.com' : `http://127.0.0.1:${cfg.github.sandboxPort}`,
    token: cfg.github.token,
    defaultRepo: cfg.github.defaultRepo,
    maxBulkItems: cfg.gate.maxBulkItems,
    protectedBranches: cfg.github.protectedBranches,
  });
  const slack = new SlackProxy({
    pool: infra.pool, redis: infra.redis, botToken: cfg.slack.botToken, webhookUrl: cfg.slack.webhookUrl,
    externalPrefixes: cfg.slack.externalChannelPrefixes, holdSeconds: cfg.airlock.holdSeconds, maxBulkItems: cfg.gate.maxBulkItems, log,
  });
  /**
   * Memoised async setup that is retried after a failure (a rejected promise is never cached),
   * so a transient outage at startup cannot wedge every later call.
   */
  const once = (fn: () => Promise<void>) => {
    let p: Promise<void> | null = null;
    return () => (p ??= fn().catch((err) => { p = null; throw err; }));
  };
  /** S3 buckets are only created when an S3 action (or an s3.* restore) actually runs. */
  const ensureS3 = once(() => s3.ensureBuckets());
  /** The offline GitHub sandbox is only started when no GITHUB_TOKEN is set. */
  const ensureGitHub = once(async () => { if (!live) await ensureGitHubSandbox(infra.pool, cfg.github.sandboxPort); });
  let ready: Promise<void> | null = null;
  /** Idempotent eager setup (buckets + GitHub sandbox). Retried after a failure. */
  const init = () => (ready ??= Promise.all([ensureS3(), ensureGitHub()]).then(() => {}, (err) => { ready = null; throw err; }));
  /** Lazy per-connector setup used by revert(): a Postgres-only deployment never touches S3. */
  const prepare = async (actionType: string) => {
    if (actionType.startsWith('s3.')) await ensureS3();
    else if (actionType.startsWith('github.')) await ensureGitHub();
  };

  return {
    config: cfg,
    init,
    s3,
    github,
    slack,
    putObject: async (req: S3PutRequest) => (await ensureS3(), s3.putObject(req)),
    deleteObjects: async (req: S3DeleteRequest) => (await ensureS3(), s3.deleteObjects(req)),
    setBucketAcl: async (req: S3AclRequest) => (await ensureS3(), s3.setBucketAcl(req)),
    updateIssues: async (req: GitHubUpdateRequest) => (await ensureGitHub(), github.updateItems('issue', req)),
    updatePulls: async (req: GitHubUpdateRequest) => (await ensureGitHub(), github.updateItems('pull', req)),
    deleteBranches: async (req: GitHubDeleteBranchesRequest) => (await ensureGitHub(), github.deleteBranches(req)),
    githubCreateItem: async (req: GitHubCreateItemRequest) => (await ensureGitHub(), github.createItem(req)),
    slackPost: (req: SlackPostRequest) => slack.post(req),
    slackEditMessage: (req: SlackEditRequest) => slack.editMessage(req),
    slackArchive: (req: SlackArchiveRequest) => slack.archiveChannel(req),
    infra,
    updateRows: (req: UpdateRequest) => postgres.update(req),
    deleteRows: (req: DeleteRequest) => postgres.delete(req),
    dbInsert: (req: InsertRequest) => postgres.insert(req),
    moneyInserted: (rows: readonly Record<string, unknown>[]) => postgres.moneyInserted(rows),
    refund: (req: RefundRequest) => stripe.refund(req),
    authorizeHold: (req: AuthorizeHoldRequest) => stripe.authorizeHold(req),
    captureHolds: (runId: string, opts: { paymentIntentIds?: string[] } = {}) =>
      stripe.captureHolds({ runId, ...(opts.paymentIntentIds ? { paymentIntentIds: opts.paymentIntentIds } : {}) }),
    sendEmail: (req: EmailRequest) => airlock.enqueue(req),
    revert: (runId: string, opts: RevertOptions = {}) => revertRun({ pool: infra.pool, airlock, postgres, stripe, s3, github, slack, prepare }, runId, opts),
    async getRun(runId: string, filters: RunFilters = {}) {
      const { rows } = await infra.pool.query<SnapshotRow>(
        'SELECT * FROM rollikey_snapshots WHERE run_id = $1 ORDER BY seq',
        [runId],
      );
      const { stepStatus, airlockStatus } = filters;
      const queued = <T extends { status: string }>(list: T[]) => (airlockStatus ? list.filter((m) => m.status === airlockStatus) : list);
      return {
        runId,
        snapshots: stepStatus ? rows.filter((s) => s.status === stepStatus) : rows,
        emails: queued(await airlock.listRun(runId)),
        slack: queued(await slack.listRun(runId)),
      };
    },
    airlock,
    /** One worker drives both airlocks (email + Slack). */
    startAirlockWorker: (intervalMs = 1000) => {
      const emailWorker = airlock.startWorker(intervalMs);
      let stopped = false;
      let running: Promise<unknown> = Promise.resolve();
      const timer = setInterval(() => {
        if (stopped) return;
        running = running.then(() => slack.releaseDue()).catch((err) => log(`slack airlock worker error: ${(err as Error).message}`));
      }, intervalMs);
      return { async stop() { stopped = true; clearInterval(timer); await running; await emailWorker.stop(); } };
    },
    close: () => infra.close(),
  };
}

export type Rollikey = ReturnType<typeof createRollikey>;
