import type pg from 'pg';
import { z } from 'zod';
import {
  RollikeyError, assertRunId, completeAction, evaluateBulk, failAction, noteActionError, recordAction, rethrowLate, type RestoreOptions, type SnapshotRow,
} from './ledger.js';

const nameRe = /^[A-Za-z0-9_.-]{1,100}$/;
/** Owner / repo path segment: no "." / ".." dot-segments (path traversal in /repos/{owner}/{repo}). */
const repoPart = z.string().regex(nameRe).refine((v) => v !== '.' && v !== '..', { message: 'invalid repository path segment' });

/**
 * git check-ref-format rules for a branch name (plus a few stricter ones), so a name like
 * "x/../main" can never resolve to another ref through URL dot-segment normalisation.
 */
export function assertValidBranchName(name: string): void {
  const bad = (why: string) => new RollikeyError('invalid_branch', `Invalid branch name "${name.replace(/[\x00-\x1f\x7f]/g, '?')}": ${why}`);
  if (!name || name.length > 255) throw bad('empty or too long');
  if (/[\x00-\x20\x7f~^:?*[\\]/.test(name)) throw bad('control character, space or one of ~ ^ : ? * [ \\');
  if (name.includes('..')) throw bad('contains ".."');
  if (name.includes('@{') || name === '@') throw bad('contains "@{" or is "@"');
  if (name.startsWith('/') || name.endsWith('/') || name.includes('//')) throw bad('leading, trailing or repeated "/"');
  if (name.startsWith('.') || name.endsWith('.')) throw bad('leading or trailing "."');
  if (name.endsWith('.lock')) throw bad('ends with ".lock"');
  for (const part of name.split('/')) {
    if (part.startsWith('.') || part.endsWith('.lock')) throw bad('a path component starts with "." or ends with ".lock"');
  }
}
export const githubPatchSchema = z.object({
  title: z.string().min(1).max(256).optional(),
  body: z.string().max(65_536).nullable().optional(),
  state: z.enum(['open', 'closed']).optional(),
  labels: z.array(z.string()).max(100).optional(),
  base: z.string().optional(),
});
const target = { owner: repoPart.optional(), repo: repoPart.optional() };

export const githubUpdateRequestSchema = z.object({
  runId: z.string(),
  ...target,
  numbers: z.array(z.number().int().positive()).min(1).max(500),
  patch: githubPatchSchema.refine((p) => Object.keys(p).length > 0, { message: 'patch needs at least one field' }),
});
export const githubDeleteBranchesSchema = z.object({
  runId: z.string(),
  ...target,
  branches: z.array(z.string().min(1).max(255)).min(1).max(500),
});
export const githubCreateItemSchema = z.object({
  runId: z.string(),
  ...target,
  kind: z.enum(['issue', 'pull']),
  title: z.string().min(1).max(256),
  body: z.string().max(65_536).optional(),
  labels: z.array(z.string().min(1).max(50)).max(100).optional(),
  assignees: z.array(z.string().regex(/^[A-Za-z0-9-]{1,39}$/)).max(10).optional(),
  head: z.string().min(1).max(255).optional(),
  base: z.string().min(1).max(255).optional(),
});
export type GitHubCreateItemRequest = z.input<typeof githubCreateItemSchema>;
export type GitHubUpdateRequest = z.input<typeof githubUpdateRequestSchema>;
export type GitHubDeleteBranchesRequest = z.input<typeof githubDeleteBranchesSchema>;

export type GitHubResult =
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; repo: string; items: number; numbers?: number[]; branches?: string[]; amountCents: 0 }
  | { status: 'blocked'; runId: string; seq: number; snapshotId: string; reason: string; amountCents: 0 };

export type GitHubCreateResult =
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; repo: string; kind: 'issue' | 'pull'; number: number; state: string; url: string | null; amountCents: 0 }
  | { status: 'blocked'; runId: string; seq: number; snapshotId: string; reason: string; amountCents: 0 };

/** After State of a github.create_item snapshot: the item exactly as GitHub returned it on creation. */
interface CreatedItem { repo: string; kind: 'issue' | 'pull'; number: number; title: string; body: string | null; state: string; labels: string[]; url: string | null; head?: string; base?: string }

export interface GitHubDeps {
  pool: pg.Pool;
  /** https://api.github.com (live, GITHUB_TOKEN set) or the local sandbox URL. */
  apiUrl: string;
  token: string;
  defaultRepo: string;
  maxBulkItems: number;
  protectedBranches: readonly string[];
}

interface ItemState { number: number; title: string; body: string | null; state: string; labels: string[]; base?: string }
type PatchField = 'title' | 'body' | 'state' | 'labels' | 'base';
const fieldValue = (it: Partial<ItemState>, f: PatchField): string => {
  const v = it[f];
  return JSON.stringify(f === 'labels' ? [...((v as string[] | undefined) ?? [])].sort() : (v ?? null));
};
interface BranchState { name: string; sha: string; protected: boolean }

export class GitHubError extends Error {
  constructor(readonly status: number, message: string) { super(message); }
}

/** The items / branches a partially failed call actually sent (null: not a partial receipt). */
function attemptedOf(afterState: unknown): Set<number | string> | null {
  const a = afterState as { partial?: boolean; attempted?: (number | string)[] } | null;
  return a?.partial === true && Array.isArray(a.attempted) ? new Set(a.attempted) : null;
}

/**
 * A definitive client rejection: HTTP 4xx other than 408 (Request Timeout) / 429 (Too Many Requests).
 * GitHub applied nothing. fetch() never retries, so the status answers the only request sent.
 */
export const isDefinitiveGitHubRejection = (err: unknown): boolean =>
  err instanceof GitHubError && err.status >= 400 && err.status < 500 && err.status !== 408 && err.status !== 429;
const isLateSideEffect = (err: unknown) => err instanceof RollikeyError && err.code === 'late_side_effect';

/**
 * The failing request of a batch may still be applied by GitHub after we gave up on it: a timeout or
 * network error, a 408 / 429 or a 5xx. A partial receipt records this (inFlight: true) so revert()
 * holds LIFO on the row for the in-flight window. A definitive 4xx, or a 2xx whose body was
 * unusable (the request already completed), is not in flight.
 */
const mayStillLand = (err: unknown): boolean => !(err instanceof RollikeyError) && !isDefinitiveGitHubRejection(err);

const encPath = (p: string) => p.split('/').map(encodeURIComponent).join('/');
/** No GitHub request may hang a run (or a revert holding its lock) indefinitely. */
const GITHUB_TIMEOUT_MS = 30_000;

/** GitHub connector. Same REST code path for live GitHub and the offline sandbox. */
export class GitHubProxy {
  constructor(private readonly deps: GitHubDeps) {}

  get live(): boolean { return Boolean(this.deps.token); }

  private repoOf(owner?: string, repo?: string): string {
    for (const part of [owner, repo]) {
      if (part !== undefined && (part === '.' || part === '..' || !nameRe.test(part))) throw new RollikeyError('invalid_repo', `Invalid repository path segment "${part}"`);
    }
    if (owner && repo) return `${owner}/${repo}`;
    if (owner || repo) throw new RollikeyError('invalid_repo', 'Provide both owner and repo, or neither');
    return this.deps.defaultRepo;
  }

  private async api<T>(method: string, repo: string, path: string, body?: unknown): Promise<T> {
    const res = await fetch(`${this.deps.apiUrl}/repos/${repo}/${path}`, {
      method,
      headers: {
        accept: 'application/vnd.github+json',
        'content-type': 'application/json',
        'user-agent': 'rollikey',
        ...(this.deps.token ? { authorization: `Bearer ${this.deps.token}` } : {}),
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      signal: AbortSignal.timeout(GITHUB_TIMEOUT_MS),
    });
    if (res.status === 204) return undefined as T;
    const text = await res.text();
    let json: unknown;
    try {
      json = text === '' ? undefined : JSON.parse(text);
    } catch {
      json = undefined;
    }
    if (!res.ok) throw new GitHubError(res.status, `GitHub ${method} ${path}: ${res.status} ${(json as { message?: string } | undefined)?.message ?? ''}`.trim());
    // A 2xx whose body is not JSON (a proxy page, a truncated response) is never treated as an
    // empty success: the caller cannot tell what GitHub did.
    if (json === undefined || json === null || typeof json !== 'object') {
      throw new RollikeyError('invalid_github_response', `GitHub ${method} ${path} returned HTTP ${res.status} without a parseable JSON body`);
    }
    return json as T;
  }

  /** Public so drills / tests can read live state straight from the (sandbox) API. */
  async readItem(repo: string, number: number, kind: 'issue' | 'pull'): Promise<ItemState> {
    const j = await this.api<unknown>('GET', repo, `${kind === 'pull' ? 'pulls' : 'issues'}/${number}`);
    return this.toItem(j, kind, number, 'invalid_github_response', `GET of ${kind} #${number} in ${repo}`);
  }

  /**
   * An Issue / PR payload, validated field by field: the Before State, every receipt and every
   * drift check are built from it, so a missing or mistyped field is an error, never a default
   * (an absent "labels" read as [] would make a revert strip every label).
   */
  private toItem(j: unknown, kind: 'issue' | 'pull', number: number, code: 'invalid_github_response' | 'receipt_missing', what: string): ItemState {
    const raw = (j !== null && typeof j === 'object' ? j : {}) as Record<string, unknown>;
    const bad = (why: string) => new RollikeyError(code, `GitHub returned an invalid item for the ${what}: ${why}`);
    // Keyed by number: it must be the item asked for.
    if (!Number.isSafeInteger(raw.number) || raw.number !== number) throw bad('no valid "number"');
    if (typeof raw.title !== 'string') throw bad('"title" is not a string');
    if (typeof raw.state !== 'string') throw bad('"state" is not a string');
    if (!('body' in raw) || (raw.body !== null && typeof raw.body !== 'string')) throw bad('"body" is missing or not a string / null');
    if (!Array.isArray(raw.labels)) throw bad('"labels" is not an array');
    const labels = raw.labels.map((l) => (typeof l === 'string' ? l : (l as { name?: unknown } | null)?.name));
    if (labels.some((l) => typeof l !== 'string')) throw bad('a label has no name');
    const base = (raw.base as { ref?: unknown } | null | undefined)?.ref;
    return {
      number, title: raw.title, body: raw.body as string | null, state: raw.state, labels: labels as string[],
      ...(kind === 'pull' ? { base: typeof base === 'string' ? base : undefined } : {}),
    };
  }
  async readBranch(repo: string, name: string): Promise<BranchState | null> {
    try {
      const j = await this.api<any>('GET', repo, `branches/${encPath(name)}`);
      return { name, sha: j.commit.sha, protected: Boolean(j.protected) };
    } catch (e) { if (e instanceof GitHubError && e.status === 404) return null; throw e; }
  }
  /** Fixture cleanup only (tests/drills): deletes a branch WITHOUT ledger or gate. Never exposed to agents. */
  async rawDeleteBranch(repo: string, name: string): Promise<void> {
    await this.api('DELETE', repo, `git/refs/heads/${encPath(name)}`).catch(() => {});
  }
  async createBranch(repo: string, name: string, sha: string): Promise<void> {
    await this.api('POST', repo, 'git/refs', { ref: `refs/heads/${name}`, sha });
  }

  async updateItems(kind: 'issue' | 'pull', input: GitHubUpdateRequest): Promise<GitHubResult> {
    const req = githubUpdateRequestSchema.parse(input);
    assertRunId(req.runId);
    const repo = this.repoOf(req.owner, req.repo);
    const numbers = [...new Set(req.numbers)];
    const actionType = kind === 'pull' ? 'github.pr_update' : 'github.issue_update';
    const reason = evaluateBulk(numbers.length, this.deps.maxBulkItems, kind === 'pull' ? 'pull requests' : 'issues');
    if (reason) {
      const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType, target: repo, status: 'blocked', request: req, beforeState: { repo, kind, items: [] }, rowsAffected: numbers.length, amountCents: 0, blockReason: reason });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    }
    if (kind === 'issue' && req.patch.base) throw new RollikeyError('invalid_patch', '"base" only applies to pull requests');
    // Pre-flight snapshot of every item that will be edited.
    const items: ItemState[] = [];
    for (const n of numbers) items.push(await this.readItem(repo, n, kind));
    const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType, target: repo, status: 'pending', request: req, beforeState: { repo, kind, items }, rowsAffected: items.length, amountCents: 0 });
    // Exact receipts: every item we PATCHed, exactly as GitHub returned it in the PATCH response.
    // Never a follow-up GET (it could observe someone else's edit made in between): a 2xx without a
    // parseable item is an error, and the row stays 'pending' so revert() works from before_state.
    const done: ItemState[] = [];
    const attempted: number[] = []; // items whose PATCH was actually sent
    const fields = Object.keys(req.patch);
    try {
      for (const n of numbers) {
        attempted.push(n);
        const res = await this.api<unknown>('PATCH', repo, `${kind === 'pull' ? 'pulls' : 'issues'}/${n}`, req.patch);
        done.push(this.toItem(res, kind, n, 'receipt_missing', `PATCH of #${n} in ${repo} (accepted; outcome unconfirmed)`));
      }
    } catch (err) {
      await this.callFailed(snap.id, err, done.length ? { repo, kind, fields, items: done, attempted, inFlight: mayStillLand(err), partial: true } : undefined);
      throw err;
    }
    await this.complete(snap.id, { repo, kind, fields, items: done });
    return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, repo, items: done.length, numbers, amountCents: 0 };
  }

  /**
   * Create one issue or pull request. The ledger row is committed before the POST, the receipt is the
   * item exactly as GitHub returned it, and revert() closes it (GitHub's REST API cannot delete one).
   */
  async createItem(input: GitHubCreateItemRequest): Promise<GitHubCreateResult> {
    const req = githubCreateItemSchema.parse(input);
    assertRunId(req.runId);
    const repo = this.repoOf(req.owner, req.repo);
    const { pool } = this.deps;
    if (req.kind === 'pull') {
      if (!req.head || !req.base) throw new RollikeyError('invalid_request', 'A pull request needs both "head" and "base"');
      const headBranch = req.head.includes(':') ? req.head.slice(req.head.indexOf(':') + 1) : req.head;
      if (req.head.includes(':') && !nameRe.test(req.head.slice(0, req.head.indexOf(':')))) throw new RollikeyError('invalid_branch', `Invalid head owner in "${req.head}"`);
      assertValidBranchName(headBranch);
      assertValidBranchName(req.base);
    } else if (req.head !== undefined || req.base !== undefined) {
      throw new RollikeyError('invalid_request', '"head" and "base" only apply to pull requests');
    }
    const { rows: cnt } = await pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM rollikey_snapshots WHERE run_id = $1 AND action_type = 'github.create_item' AND status <> 'blocked'`, [req.runId]);
    const reason = evaluateBulk(cnt[0]!.n + 1, this.deps.maxBulkItems, 'GitHub items created in this run');
    if (reason) {
      const snap = await recordAction(pool, { runId: req.runId, actionType: 'github.create_item', target: repo, status: 'blocked', request: req, beforeState: { repo, kind: req.kind, existed: false }, rowsAffected: 1, amountCents: 0, blockReason: reason });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    }
    const snap = await recordAction(pool, { runId: req.runId, actionType: 'github.create_item', target: repo, status: 'pending', request: req, beforeState: { repo, kind: req.kind, existed: false }, rowsAffected: 1, amountCents: 0 });
    const extras = { ...(req.labels?.length ? { labels: req.labels } : {}), ...(req.assignees?.length ? { assignees: req.assignees } : {}) };
    let created: CreatedItem;
    try {
      const res = req.kind === 'pull'
        ? await this.api<unknown>('POST', repo, 'pulls', { title: req.title, ...(req.body !== undefined ? { body: req.body } : {}), head: req.head, base: req.base })
        : await this.api<unknown>('POST', repo, 'issues', { title: req.title, ...(req.body !== undefined ? { body: req.body } : {}), ...extras });
      created = this.toCreated(res, repo, req.kind);
    } catch (err) {
      await this.callFailed(snap.id, err);
      throw err;
    }
    if (req.kind === 'pull' && Object.keys(extras).length > 0) {
      try {
        const res = await this.api<unknown>('PATCH', repo, `issues/${created.number}`, extras);
        created = { ...created, labels: this.toItem(res, 'issue', created.number, 'receipt_missing', `PATCH of #${created.number} in ${repo} (accepted; outcome unconfirmed)`).labels };
      } catch (err) {
        await noteActionError(pool, snap.id, `created #${created.number} but labels / assignees were not applied: ${(err as Error).message}`, created);
        throw err;
      }
    }
    await this.complete(snap.id, created as unknown as Record<string, unknown>);
    return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, repo, kind: req.kind, number: created.number, state: created.state, url: created.url, amountCents: 0 };
  }

  private toCreated(j: unknown, repo: string, kind: 'issue' | 'pull'): CreatedItem {
    const raw = (j !== null && typeof j === 'object' ? j : {}) as Record<string, unknown>;
    if (!Number.isSafeInteger(raw.number) || (raw.number as number) <= 0) {
      throw new RollikeyError('receipt_missing', `GitHub accepted the new ${kind} in ${repo} but returned no valid "number" (outcome unconfirmed)`);
    }
    const it = this.toItem(j, kind, raw.number as number, 'receipt_missing', `POST of a new ${kind} in ${repo} (accepted; outcome unconfirmed)`);
    const head = (raw.head as { ref?: unknown } | null | undefined)?.ref;
    return {
      repo, kind, number: it.number, title: it.title, body: it.body, state: it.state, labels: it.labels,
      url: typeof raw.html_url === 'string' ? raw.html_url : null,
      ...(kind === 'pull' ? { ...(typeof head === 'string' ? { head } : {}), ...(it.base ? { base: it.base } : {}) } : {}),
    };
  }

  /**
   * Inverse of createItem(): close the created issue (as not planned) or the unmerged pull request.
   * A merged pull request cannot be undone by closing and fails the step; a title, body or state that
   * no longer reads as created is drift. A close this revert already started is recognised through
   * the intent recorded on the snapshot before the PATCH, so a retry is idempotent.
   */
  private async closeCreated(snap: SnapshotRow, opts: RestoreOptions): Promise<Record<string, unknown>> {
    const after = (snap.after_state ?? null) as CreatedItem | null;
    if (!after || !Number.isSafeInteger(after.number)) {
      const before = (snap.before_state ?? {}) as { repo?: string; kind?: string };
      throw new RollikeyError('unresolved_intent', `GitHub ${before.kind ?? 'item'} creation (snapshot ${snap.id}) may have succeeded but has no receipt; check ${before.repo ?? snap.target} manually`);
    }
    const { repo, kind, number } = after;
    const what = kind === 'pull' ? 'Pull request' : 'Issue';
    const path = `${kind === 'pull' ? 'pulls' : 'issues'}/${number}`;
    const merged = (j: unknown) => (j as { merged?: unknown } | null)?.merged === true;
    const mergedError = () => new RollikeyError('pull_merged', `Pull request #${number} in ${repo} was merged after the agent created it; a merge cannot be undone by closing it. Manual action required`, { repo, number });
    const raw = await this.api<unknown>('GET', repo, path);
    const live = this.toItem(raw, kind, number, 'invalid_github_response', `GET of ${kind} #${number} in ${repo}`);
    if (kind === 'pull' && merged(raw)) throw mergedError();
    const closing = (snap.compensation as { closing?: unknown } | null)?.closing === true;
    const edited = live.title !== after.title || live.body !== after.body;
    const closedElsewhere = live.state !== after.state && !closing;
    const drifted = edited || closedElsewhere ? [number] : [];
    if (drifted.length > 0 && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'item_drift',
        `${what} #${number} in ${repo} changed after the agent created it (${[...(edited ? ['title / body'] : []), ...(closedElsewhere ? ['state'] : [])].join(', ')}); ` +
          `halted before any PATCH. Review, then revert with { onDrift: 'overwrite' } to close it anyway`,
        { drifted, repo, fields: ['title', 'body', 'state'] },
      );
    }
    const type = kind === 'pull' ? 'pull_closed' : 'issue_closed';
    if (live.state === 'closed') {
      return { type, repo, number, drifted, alreadyClosed: true, ...(drifted.length ? { overwritten: true } : {}) };
    }
    const marked = await this.deps.pool.query(
      `UPDATE rollikey_snapshots SET compensation = COALESCE(compensation, '{}'::jsonb) || '{"closing": true}'::jsonb WHERE id = $1 AND status = 'reverting'`,
      [snap.id],
    );
    if (marked.rowCount !== 1) throw new RollikeyError('state_changed', `Snapshot ${snap.id} is no longer claimed by this revert; nothing was closed`);
    const res = await this.api<unknown>('PATCH', repo, path, kind === 'pull' ? { state: 'closed' } : { state: 'closed', state_reason: 'not_planned' });
    if (kind === 'pull' && merged(res)) throw mergedError();
    return { type, repo, number, drifted, ...(drifted.length ? { overwritten: true } : {}) };
  }

  /**
   * A GitHub call threw. Nothing completed + a definitive 4xx: GitHub applied nothing, the row becomes
   * 'failed' (revert() skips it). Nothing completed + timeout / network / 408 / 429 / 5xx / unparseable
   * 2xx: the row stays 'pending' with no receipt, so revert() holds LIFO on it while it may be in
   * flight. Partial progress: the completed items and the attempted ones are stored as the receipt.
   */
  private async callFailed(snapshotId: string, err: unknown, receipt?: Record<string, unknown>): Promise<void> {
    const message = (err as Error).message;
    if (receipt === undefined && isDefinitiveGitHubRejection(err)) await failAction(this.deps.pool, snapshotId, message);
    else await noteActionError(this.deps.pool, snapshotId, message, receipt);
  }

  /** Every call succeeded: a late side effect is rethrown as is; any other ledger error keeps the receipt. */
  private async complete(snapshotId: string, receipt: Record<string, unknown>): Promise<void> {
    try {
      await completeAction(this.deps.pool, snapshotId, receipt);
    } catch (err) {
      if (isLateSideEffect(err)) throw err;
      await noteActionError(this.deps.pool, snapshotId, (err as Error).message, receipt).catch(rethrowLate);
      throw err;
    }
  }

  async deleteBranches(input: GitHubDeleteBranchesRequest): Promise<GitHubResult> {
    const req = githubDeleteBranchesSchema.parse(input);
    assertRunId(req.runId);
    const repo = this.repoOf(req.owner, req.repo);
    const names = [...new Set(req.branches)];
    for (const name of names) assertValidBranchName(name);
    const blockedWith = async (reason: string): Promise<GitHubResult> => {
      const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType: 'github.branch_delete', target: repo, status: 'blocked', request: req, beforeState: { repo, branches: [] }, rowsAffected: names.length, amountCents: 0, blockReason: reason });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    };
    const bulk = evaluateBulk(names.length, this.deps.maxBulkItems, 'branches');
    if (bulk) return blockedWith(bulk);
    const states: BranchState[] = [];
    for (const name of names) {
      const b = await this.readBranch(repo, name);
      if (!b) throw new RollikeyError('branch_not_found', `Branch "${name}" does not exist in ${repo}`);
      states.push(b);
    }
    const prot = states.filter((b) => b.protected || this.deps.protectedBranches.includes(b.name));
    if (prot.length) return blockedWith(`Protected-branch gate: refusing to delete protected branch${prot.length > 1 ? 'es' : ''} ${prot.map((b) => `"${b.name}"`).join(', ')}`);
    const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType: 'github.branch_delete', target: repo, status: 'pending', request: req, beforeState: { repo, branches: states }, rowsAffected: states.length, amountCents: 0 });
    const deleted: string[] = [];
    const attempted: string[] = []; // branches whose DELETE was actually sent
    try {
      for (const b of states) {
        attempted.push(b.name);
        await this.api('DELETE', repo, `git/refs/heads/${encPath(b.name)}`);
        deleted.push(b.name);
      }
    } catch (err) {
      await this.callFailed(snap.id, err, deleted.length ? { repo, deleted, attempted, inFlight: mayStillLand(err), partial: true } : undefined);
      throw err;
    }
    await this.complete(snap.id, { repo, deleted });
    return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, repo, items: deleted.length, branches: deleted, amountCents: 0 };
  }

  // ---- inverse used by revert() ----------------------------------------------------------------
  async restore(snap: SnapshotRow, opts: RestoreOptions = { onDrift: 'halt' }): Promise<Record<string, unknown>> {
    if (snap.action_type === 'github.create_item') return this.closeCreated(snap, opts);
    if (snap.action_type === 'github.branch_delete') {
      const before = snap.before_state as { repo: string; branches: BranchState[] };
      const attempted = attemptedOf(snap.after_state);
      const todo: BranchState[] = [];
      const alreadyPresent: string[] = [];
      const notAttempted: string[] = [];
      // Check every branch before creating any.
      for (const b of [...before.branches].reverse()) {
        assertValidBranchName(b.name);
        // Partial call: a DELETE that was never sent did not remove this branch; not the agent's to recreate.
        if (attempted && !attempted.has(b.name)) { notAttempted.push(b.name); continue; }
        const cur = await this.readBranch(before.repo, b.name);
        if (!cur) { todo.push(b); continue; }
        if (cur.sha !== b.sha) {
          throw new RollikeyError('branch_drift', `Branch "${b.name}" exists again at ${cur.sha}, not the saved ${b.sha}; manual action required`, { drifted: [b.name], repo: before.repo });
        }
        alreadyPresent.push(b.name); // exact saved SHA: idempotent success
      }
      const recreated: string[] = [];
      for (const b of todo) {
        try {
          await this.createBranch(before.repo, b.name, b.sha);
        } catch (err) {
          // Lost a race with someone else creating it: fine only if it is at the saved SHA.
          const cur = await this.readBranch(before.repo, b.name);
          if (cur?.sha !== b.sha) throw err;
          alreadyPresent.push(b.name);
          continue;
        }
        recreated.push(`${b.name}@${b.sha.slice(0, 7)}`);
      }
      return { type: 'branches_recreated', repo: before.repo, recreated, alreadyPresent, ...(notAttempted.length ? { notAttempted } : {}) };
    }

    const before = snap.before_state as { repo: string; kind: 'issue' | 'pull'; items: ItemState[] };
    const after = (snap.after_state ?? null) as { items?: ItemState[] } | null;
    const patch = ((snap.request ?? {}) as { patch?: Partial<ItemState> }).patch ?? {};
    const fields = (Object.keys(patch) as PatchField[]).filter((f) => f !== 'base' || before.kind === 'pull');
    const receipts = new Map((after?.items ?? []).map((it) => [it.number, it]));
    const attempted = attemptedOf(snap.after_state);
    const notAttempted: number[] = [];
    const path = (n: number) => `${before.kind === 'pull' ? 'pulls' : 'issues'}/${n}`;

    // Pass 1: compare ONLY the patched fields of each live item, before any PATCH.
    const plan: { it: ItemState; action: 'restore' | 'skip'; drift: boolean }[] = [];
    for (const it of [...before.items].reverse()) {
      // Partial call: a PATCH that was never sent did not touch this item; leave it exactly as it is.
      if (attempted && !attempted.has(it.number)) { notAttempted.push(it.number); continue; }
      const live = await this.readItem(before.repo, it.number, before.kind);
      // Expected post-agent value: the exact receipt, or (unconfirmed partial call) the patch itself.
      const expected: Partial<ItemState> = receipts.get(it.number) ?? { ...it, ...patch };
      const eq = (a: Partial<ItemState>, b: Partial<ItemState>) => fields.every((f) => fieldValue(a, f) === fieldValue(b, f));
      if (eq(live, it)) plan.push({ it, action: 'skip', drift: false }); // untouched or already restored
      else plan.push({ it, action: 'restore', drift: !eq(live, expected) });
    }
    const drifted = plan.filter((p) => p.drift).map((p) => p.it.number);
    if (drifted.length > 0 && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'item_drift',
        `${drifted.length} ${before.kind === 'pull' ? 'pull request(s)' : 'issue(s)'} in ${before.repo} changed after the agent (#${drifted.join(', #')}); ` +
          `halted before any PATCH. Review, then revert with { onDrift: 'overwrite' } to restore anyway`,
        { drifted, repo: before.repo, fields },
      );
    }

    const restored: number[] = [];
    const unchanged: number[] = [];
    for (const { it, action } of plan) {
      if (action === 'skip') { unchanged.push(it.number); continue; }
      const body: Record<string, unknown> = {};
      for (const f of fields) if (f !== 'base' || it.base) body[f] = it[f] ?? null;
      await this.api('PATCH', before.repo, path(it.number), body);
      restored.push(it.number);
    }
    return {
      type: before.kind === 'pull' ? 'pulls_restored' : 'issues_restored', repo: before.repo, fields, restored, unchanged, drifted,
      ...(notAttempted.length ? { notAttempted } : {}),
      ...(drifted.length ? { overwritten: true } : {}),
    };
  }
}
