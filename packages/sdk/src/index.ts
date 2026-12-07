import { randomUUID } from 'node:crypto';
import { Client, type Transport } from '@modelcontextprotocol/client';
import { StdioClientTransport, type StdioServerParameters } from '@modelcontextprotocol/client/stdio';

// ---------------------------------------------------------------------------
// Wire types (mirrors @rollikey/mcp; kept dependency-free on purpose)
// ---------------------------------------------------------------------------

export type ActionType =
  | 'db.insert' | 'pg.update' | 'pg.delete' | 'stripe.refund' | 'stripe.authorize_hold'
  | 's3.put' | 's3.delete' | 's3.acl'
  | 'github.create_item' | 'github.issue_update' | 'github.pr_update' | 'github.branch_delete'
  | 'slack.post' | 'slack.edit_message' | 'slack.archive'
  /** Only ever 'blocked': an email refused by a per-run cap. */
  | 'email.send';

/** The five core connectors Rollikey wraps. */
export const CONNECTORS = ['postgres', 'stripe', 's3', 'github', 'slack'] as const;
export type Connector = (typeof CONNECTORS)[number];

export type Scalar = string | number | boolean | null;
export type FilterOp = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte' | 'in' | 'not_in' | 'like' | 'ilike' | 'is_null' | 'not_null';
export type Where = Record<string, Scalar | { op: FilterOp; value?: Scalar | Scalar[] }>;

export interface AppliedMutation {
  status: 'applied';
  runId: string;
  seq: number;
  snapshotId: string;
  rowsAffected: number;
  amountCents: number;
  rows: Record<string, unknown>[];
}
export interface BlockedAction {
  status: 'blocked';
  runId: string;
  seq: number;
  snapshotId: string;
  amountCents: number;
  rowsMatched?: number;
  reason: string;
}
export interface AppliedRefund {
  status: 'applied' | 'pending';
  runId: string;
  seq: number;
  snapshotId: string;
  amountCents: number;
  refundId?: string;
  refundStatus?: string | null;
  error?: string;
}
export interface HeldEmail {
  status: 'held';
  id: string;
  runId: string;
  releaseAt: string;
}
/** What revert does when a target changed after the agent touched it. Default 'halt'. */
export type OnDrift = 'halt' | 'overwrite';
export interface RevertOptions {
  onDrift?: OnDrift;
  /** Operator only: snapshot ids of acknowledged revert_failed steps to skip so LIFO can continue. */
  skipStepIds?: string[];
}

export interface RevertReport {
  status: 'reverted' | 'partial';
  runId: string;
  complete: boolean;
  /** The run is fenced after a revert: new actions in it are refused (code run_fenced). */
  fenced?: boolean;
  onDrift?: OnDrift;
  emails: RevertSlackReport;
  slack: RevertSlackReport;
  steps: {
    seq: number;
    snapshotId: string;
    actionType: ActionType;
    target: string;
    status: 'reverted' | 'revert_failed' | 'skipped';
    compensation?: Record<string, unknown>;
    error?: string;
    code?: string;
    drifted?: unknown[];
  }[];
  remaining: number[];
  /** Snapshot ids skipped via skipStepIds (still revert_failed: their side effect was not undone). */
  skipped?: string[];
  /** Side effects that cannot be recalled, e.g. a Slack post already sent via incoming webhook. */
  unrecallable?: { seq: number; snapshotId: string; actionType: ActionType; target: string; compensation: Record<string, unknown> }[];
}
export interface RevertSlackReport {
  cancelled: string[];
  /** Released or being released (includes inFlight). */
  alreadySent: string[];
  /** Delivery attempted, outcome not yet known. */
  inFlight?: string[];
}

export interface RunInfo {
  runId: string;
  snapshots: Record<string, unknown>[];
  emails: Record<string, unknown>[];
  slack: Record<string, unknown>[];
}
export type StepStatus = 'pending' | 'applied' | 'blocked' | 'failed' | 'reverting' | 'reverted' | 'revert_failed';
export type AirlockStatus = 'held' | 'releasing' | 'released' | 'cancelled' | 'failed';
/** Narrow inspect(): stepStatus filters snapshots, airlockStatus filters emails and Slack posts. */
export interface RunFilters {
  stepStatus?: StepStatus;
  airlockStatus?: AirlockStatus;
}

export interface RefundInput {
  paymentIntentId?: string;
  chargeId?: string;
  amountCents?: number;
  reason?: 'duplicate' | 'fraudulent' | 'requested_by_customer';
}
export interface HoldInput {
  amountCents: number;
  currency?: string;
  customerId?: string;
  paymentMethodId?: string;
  description?: string;
}
export interface AppliedHold {
  status: 'applied' | 'pending';
  runId: string;
  seq: number;
  snapshotId: string;
  amountCents: number;
  paymentIntentId?: string;
  holdStatus?: string;
  /** Connect application fee that will be taken on capture (0 in self-hosted mode). */
  feeCents?: number;
  error?: string;
}
export interface CaptureResult {
  runId: string;
  captured: { paymentIntentId: string; amountCents: number; feeCents: number }[];
  skipped: string[];
  /** Per-hold failures; the other holds of the run are still captured. */
  failed: { snapshotId: string; paymentIntentId?: string; error: string }[];
  totalFeeCents: number;
}
export interface EmailInput {
  to: string | string[];
  subject: string;
  text?: string;
  html?: string;
  from?: string;
}

export interface S3PutInput {
  key: string;
  body: string;
  encoding?: 'utf8' | 'base64';
  bucket?: string;
  contentType?: string;
  cacheControl?: string;
  contentDisposition?: string;
  contentEncoding?: string;
  contentLanguage?: string;
  metadata?: Record<string, string>;
}
export type S3DeleteInput = { bucket?: string } & ({ keys: string[]; prefix?: never } | { prefix: string; keys?: never });
export interface S3Result {
  status: 'applied';
  runId: string; seq: number; snapshotId: string;
  bucket: string; objects: number; keys: string[]; etag?: string; amountCents: 0;
}
export interface GitHubTarget { owner?: string; repo?: string }
export interface GitHubPatch { title?: string; body?: string | null; state?: 'open' | 'closed'; labels?: string[]; base?: string }
export interface GitHubResult {
  status: 'applied';
  runId: string; seq: number; snapshotId: string; repo: string; items: number; numbers?: number[]; branches?: string[]; amountCents: 0;
}
export type GitHubItemKind = 'issue' | 'pull';
export type GitHubCreateInput = GitHubTarget & { title: string; body?: string; labels?: string[]; assignees?: string[] } & (
  | { kind: 'issue'; head?: never; base?: never }
  | { kind: 'pull'; head: string; base: string }
);
export interface GitHubCreateResult {
  status: 'applied';
  runId: string; seq: number; snapshotId: string; repo: string; kind: GitHubItemKind; number: number; state: 'open' | 'closed'; url?: string; amountCents: 0;
}
export interface SlackPostInput { channel: string; text: string; threadTs?: string }
export interface SlackEditInput { channel: string; ts: string; text: string }
export interface SlackEditResult {
  status: 'applied';
  runId: string; seq: number; snapshotId: string; channel: string; ts: string; backend: 'sink' | 'bot'; previousText: string; amountCents: 0;
}
export type SlackResult =
  | { status: 'held'; runId: string; seq: number; snapshotId: string; id: string; channel: string; releaseAt: string; reasons: string[]; amountCents: 0 }
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; channel: string; ts: string; backend: 'sink' | 'bot' | 'webhook'; amountCents: 0 };

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/** Thrown when the blast-radius gate stops a call. The attempt is still recorded in the ledger. */
export class RollikeyBlockedError extends Error {
  constructor(readonly result: BlockedAction) {
    super(result.reason);
    this.name = 'RollikeyBlockedError';
  }
}

export class RollikeyToolError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = 'RollikeyToolError';
  }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

export interface RollikeyClientOptions {
  /**
   * Low-level RollikeyClient.call() only: when true (default), gated calls throw RollikeyBlockedError.
   * RollikeyRun methods (run.call, run.updateRows, run.refund, ...) always return { status: 'blocked' } instead.
   */
  throwOnBlocked?: boolean;
}

export class RollikeyClient {
  private constructor(
    private readonly client: Client,
    private readonly opts: Required<RollikeyClientOptions>,
  ) {}

  static async connect(transport: Transport, opts: RollikeyClientOptions = {}): Promise<RollikeyClient> {
    const client = new Client({ name: 'rollikey-sdk', version: '0.2.0' });
    await client.connect(transport);
    return new RollikeyClient(client, { throwOnBlocked: opts.throwOnBlocked ?? true });
  }

  /** Spawn the Rollikey MCP server as a child process and connect over stdio. */
  static connectStdio(server: StdioServerParameters, opts?: RollikeyClientOptions): Promise<RollikeyClient> {
    return RollikeyClient.connect(new StdioClientTransport(server), opts);
  }

  /** Start (or resume) a run. All actions through the handle share one runId and revert together. */
  run(runId: string = `run_${randomUUID()}`): RollikeyRun {
    return new RollikeyRun(this, runId);
  }

  close(): Promise<void> {
    return this.client.close();
  }

  /** Every Rollikey tool as a plain JSON-Schema description. `runId` is stripped: the run injects it. */
  async tools(): Promise<RollikeyTool[]> {
    const { tools } = await this.client.listTools();
    return tools.map((t) => {
      const schema = JSON.parse(JSON.stringify(t.inputSchema ?? { type: 'object', properties: {} })) as JsonSchema;
      stripRunId(schema);
      return { name: t.name, description: t.description ?? '', inputSchema: schema as Record<string, unknown> };
    });
  }

  /** @internal */
  async call<T>(name: string, args: Record<string, unknown>): Promise<T> {
    const result = await this.client.callTool({ name, arguments: args });
    const sc = result.structuredContent as (Record<string, unknown> & { status?: string }) | undefined;
    if (sc === undefined) {
      const text = result.content.map((c) => (c.type === 'text' ? c.text : '')).join('\n');
      throw new RollikeyToolError('no_structured_content', text || `Tool ${name} returned no data`);
    }
    if (sc.status === 'blocked' && this.opts.throwOnBlocked) throw new RollikeyBlockedError(sc as unknown as BlockedAction);
    if (result.isError && sc.status !== 'blocked') {
      throw new RollikeyToolError(String(sc.code ?? 'tool_error'), String(sc.message ?? 'Rollikey tool failed'));
    }
    return sc as T;
  }
}

type JsonSchema = {
  properties?: Record<string, unknown>;
  required?: string[];
  allOf?: JsonSchema[];
  anyOf?: JsonSchema[];
  oneOf?: JsonSchema[];
  [k: string]: unknown;
};

/**
 * Remove `runId` everywhere it can be declared: top-level properties and every allOf / anyOf /
 * oneOf branch (intersection schemas put it in its own allOf member). A branch left with nothing
 * but runId is dropped, so it can never reject the remaining arguments.
 */
function stripRunId(schema: JsonSchema): void {
  if (schema.properties && 'runId' in schema.properties) delete schema.properties.runId;
  if (schema.required) schema.required = schema.required.filter((r) => r !== 'runId');
  for (const key of ['allOf', 'anyOf', 'oneOf'] as const) {
    const branches = schema[key];
    if (!Array.isArray(branches)) continue;
    for (const b of branches) stripRunId(b);
    const kept = branches.filter((b) => !(b.properties && Object.keys(b.properties).length === 0 && !b.allOf && !b.anyOf && !b.oneOf));
    if (key === 'allOf') {
      if (kept.length === 0) delete schema.allOf;
      else schema.allOf = kept;
    }
  }
}

/** A Rollikey tool in provider-neutral form (JSON Schema). */
export interface RollikeyTool {
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
}

/** Anthropic Messages API: `tools: anthropicTools(await sp.tools())`. */
export const anthropicTools = (tools: RollikeyTool[]) =>
  tools.map((t) => ({ name: t.name, description: t.description, input_schema: t.inputSchema }));

/** OpenAI Chat Completions / Responses function tools: `tools: openAITools(await sp.tools())`. */
export const openAITools = (tools: RollikeyTool[]) =>
  tools.map((t) => ({ type: 'function' as const, function: { name: t.name, description: t.description, parameters: t.inputSchema } }));

/** Gemini (@google/genai): `config: { tools: geminiTools(await sp.tools()) }`. */
export const geminiTools = (tools: RollikeyTool[]) => [
  { functionDeclarations: tools.map((t) => ({ name: t.name, description: t.description, parametersJsonSchema: t.inputSchema })) },
];

export class RollikeyRun {
  constructor(
    private readonly sp: RollikeyClient,
    readonly runId: string,
  ) {}

  /**
   * Route any model tool call (Anthropic / OpenAI / Gemini / LangGraph) through Rollikey.
   * Returns the structured result as-is, including `status: 'blocked'`, so the model can adapt.
   * Gate blocks do NOT throw here: the agent should see them as a normal tool result.
   */
  async call<T = Record<string, unknown>>(name: string, args: Record<string, unknown> = {}): Promise<T> {
    try {
      // runId goes last so nothing in args can move the call into another run.
      return await this.sp.call<T>(name, { ...args, runId: this.runId });
    } catch (err) {
      if (err instanceof RollikeyBlockedError) return err.result as unknown as T;
      throw err;
    }
  }

  /** Insert rows; revert deletes exactly the rows this call created. */
  insertRows(table: string, rows: Record<string, Scalar>[]) {
    return this.call<AppliedMutation | BlockedAction>('rollikey_db_insert', { table, rows });
  }

  updateRows(table: string, where: Where, set: Record<string, Scalar>) {
    return this.call<AppliedMutation | BlockedAction>('rollikey_db_update', { table, where, set });
  }

  deleteRows(table: string, where: Where) {
    return this.call<AppliedMutation | BlockedAction>('rollikey_db_delete', { table, where });
  }

  refund(input: RefundInput) {
    return this.call<AppliedRefund | BlockedAction>('rollikey_stripe_refund', { ...input });
  }

  /** Authorize (hold) funds with manual capture. Nothing is charged until captureHolds(). */
  authorizeHold(input: HoldInput) {
    return this.call<AppliedHold | BlockedAction>('rollikey_stripe_authorize_hold', { ...input });
  }

  /** Capture the run's holds once the multi-step run verified cleanly: all of them, or only the given payment intents. */
  captureHolds(paymentIntentIds?: string[]) {
    return this.call<CaptureResult>('rollikey_stripe_capture_holds', paymentIntentIds ? { paymentIntentIds } : {});
  }

  sendEmail(input: EmailInput) {
    return this.call<HeldEmail | BlockedAction>('rollikey_send_email', { ...input, to: typeof input.to === 'string' ? [input.to] : input.to });
  }

  // ---- AWS S3 ----
  s3PutObject(input: S3PutInput) {
    return this.call<S3Result | BlockedAction>('rollikey_s3_put_object', { ...input });
  }
  s3DeleteObjects(input: S3DeleteInput) {
    return this.call<S3Result | BlockedAction>('rollikey_s3_delete_objects', { ...input });
  }
  /** @deprecated Served by 0.1.x servers only: the tool is not part of the 0.2.0 MCP surface. */
  s3SetBucketAcl(acl: 'private' | 'public-read' | 'public-read-write' | 'authenticated-read', bucket?: string) {
    return this.call<S3Result | BlockedAction>('rollikey_s3_set_bucket_acl', { acl, ...(bucket ? { bucket } : {}) });
  }

  // ---- GitHub ----
  /** Open one issue or pull request; revert closes it. */
  githubCreateItem(input: GitHubCreateInput) {
    return this.call<GitHubCreateResult | BlockedAction>('rollikey_github_create_item', { ...input });
  }
  githubUpdateItems(kind: GitHubItemKind, numbers: number[], patch: GitHubPatch, target: GitHubTarget = {}) {
    return this.call<GitHubResult | BlockedAction>('rollikey_github_update_items', { ...target, kind, numbers, patch });
  }
  githubUpdateIssues(numbers: number[], patch: GitHubPatch, target: GitHubTarget = {}) {
    return this.githubUpdateItems('issue', numbers, patch, target);
  }
  githubUpdatePulls(numbers: number[], patch: GitHubPatch, target: GitHubTarget = {}) {
    return this.githubUpdateItems('pull', numbers, patch, target);
  }
  /** @deprecated Served by 0.1.x servers only: the tool is not part of the 0.2.0 MCP surface. */
  githubDeleteBranches(branches: string[], target: GitHubTarget = {}) {
    return this.call<GitHubResult | BlockedAction>('rollikey_github_delete_branches', { ...target, branches });
  }

  // ---- Slack ----
  slackPost(input: SlackPostInput) {
    return this.call<SlackResult | BlockedAction>('rollikey_slack_post', { ...input });
  }
  /** Replace the text of a message the bot already posted; revert restores the previous text. */
  slackEditMessage(input: SlackEditInput) {
    return this.call<SlackEditResult | BlockedAction>('rollikey_slack_edit_message', { ...input });
  }
  /** @deprecated Served by 0.1.x servers only: the tool is not part of the 0.2.0 MCP surface. */
  slackArchiveChannel(channel: string) {
    return this.call<BlockedAction>('rollikey_slack_archive_channel', { channel });
  }

  /** The five connectors grouped by system, e.g. `run.s3.put(...)`, `run.github.deleteBranches(...)`. */
  get postgres() {
    return { insert: this.insertRows.bind(this), update: this.updateRows.bind(this), delete: this.deleteRows.bind(this) };
  }
  get stripe() {
    return { refund: this.refund.bind(this), authorizeHold: this.authorizeHold.bind(this), captureHolds: this.captureHolds.bind(this) };
  }
  get s3() {
    return { put: this.s3PutObject.bind(this), delete: this.s3DeleteObjects.bind(this), setBucketAcl: this.s3SetBucketAcl.bind(this) };
  }
  get github() {
    return {
      createItem: this.githubCreateItem.bind(this), updateItems: this.githubUpdateItems.bind(this),
      updateIssues: this.githubUpdateIssues.bind(this), updatePulls: this.githubUpdatePulls.bind(this), deleteBranches: this.githubDeleteBranches.bind(this),
    };
  }
  get slack() {
    return { post: this.slackPost.bind(this), editMessage: this.slackEditMessage.bind(this), archiveChannel: this.slackArchiveChannel.bind(this), email: this.sendEmail.bind(this) };
  }

  /** Undo the run (LIFO). Default onDrift 'halt' stops for review on drift; { onDrift: 'overwrite' } restores anyway. */
  revert(opts: RevertOptions = {}) {
    return this.call<RevertReport>('rollikey_revert', {
      ...(opts.onDrift ? { onDrift: opts.onDrift } : {}),
      ...(opts.skipStepIds?.length ? { skipStepIds: opts.skipStepIds } : {}),
    });
  }

  /** Read the run's audit record; filters narrow snapshots (stepStatus) or airlock messages (airlockStatus). */
  inspect(filters: RunFilters = {}) {
    return this.call<RunInfo>('rollikey_get_run', { ...filters });
  }
}
