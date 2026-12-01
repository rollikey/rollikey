import { randomUUID } from 'node:crypto';
import {
  CopyObjectCommand, CreateBucketCommand, DeleteObjectCommand, DeleteObjectsCommand, GetBucketAclCommand,
  HeadBucketCommand, HeadObjectCommand, ListObjectsV2Command, PutBucketAclCommand, PutObjectCommand,
  type HeadObjectCommandOutput, type S3Client,
} from '@aws-sdk/client-s3';
import type pg from 'pg';
import { z } from 'zod';
import {
  RollikeyError, assertRunId, completeAction, evaluateBulk, failAction, noteActionError, recordAction, rethrowLate, type RestoreOptions, type SnapshotRow,
} from './ledger.js';

const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/;
const bucketSchema = z.string().regex(BUCKET, 'invalid bucket name');
const keySchema = z.string().min(1).max(1024);

export const s3PutRequestSchema = z.object({
  runId: z.string(),
  bucket: bucketSchema.optional(),
  key: keySchema,
  body: z.string().max(5_000_000),
  encoding: z.enum(['utf8', 'base64']).default('utf8'),
  contentType: z.string().optional(),
  cacheControl: z.string().max(1024).optional(),
  contentDisposition: z.string().max(1024).optional(),
  contentEncoding: z.string().max(256).optional(),
  contentLanguage: z.string().max(256).optional(),
  metadata: z.record(z.string(), z.string()).optional(),
});
export const s3DeleteRequestSchema = z
  .object({
    runId: z.string(),
    bucket: bucketSchema.optional(),
    keys: z.array(keySchema).min(1).max(5000).optional(),
    prefix: z.string().min(1).max(1024).optional(),
  })
  .refine((r) => Boolean(r.keys) !== Boolean(r.prefix), { message: 'Provide exactly one of keys or prefix' });
export const s3AclRequestSchema = z.object({
  runId: z.string(),
  bucket: bucketSchema.optional(),
  acl: z.enum(['private', 'public-read', 'public-read-write', 'authenticated-read']),
});
export type S3PutRequest = z.input<typeof s3PutRequestSchema>;
export type S3DeleteRequest = z.input<typeof s3DeleteRequestSchema>;
export type S3AclRequest = z.input<typeof s3AclRequestSchema>;

export interface ObjectHead {
  contentType?: string;
  contentLength: number;
  etag: string;
  metadata: Record<string, string>;
  cacheControl?: string;
  contentDisposition?: string;
  contentEncoding?: string;
  contentLanguage?: string;
  /** The Expires header exactly as S3 returns it (HTTP date). */
  expires?: string;
  /** e.g. 'AES256' or 'aws:kms'. With SSE-KMS the ETag is not an MD5 of the bytes. */
  sse?: string;
}
export interface VaultedObject { key: string; existed: boolean; head?: ObjectHead; vaultKey?: string }

export type S3Result =
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; bucket: string; objects: number; keys: string[]; etag?: string; amountCents: 0 }
  | { status: 'blocked'; runId: string; seq: number; snapshotId: string; reason: string; amountCents: 0 };

export interface S3ProxyDeps {
  pool: pg.Pool;
  s3: S3Client;
  defaultBucket: string;
  vaultBucket: string;
  maxBulkItems: number;
}

const expiresOf = (o: HeadObjectCommandOutput): string | undefined =>
  o.ExpiresString || (o.Expires instanceof Date && !Number.isNaN(o.Expires.getTime()) ? o.Expires.toUTCString() : undefined);

/** Every call to S3 is bounded: a hung request fails (and its row stays 'pending') instead of blocking forever. */
export const S3_TIMEOUT_MS = 30_000;
const bounded = () => ({ abortSignal: AbortSignal.timeout(S3_TIMEOUT_MS) });

/** Standard headers a rewrite can change while keeping the ETag: captured, compared, restored and verified. */
const HEADER_FIELDS = ['contentType', 'cacheControl', 'contentDisposition', 'contentEncoding', 'contentLanguage', 'expires'] as const;
type HeaderField = (typeof HEADER_FIELDS)[number];
const HEADER_NAMES: Record<HeaderField, string> = {
  contentType: 'Content-Type', cacheControl: 'Cache-Control', contentDisposition: 'Content-Disposition',
  contentEncoding: 'Content-Encoding', contentLanguage: 'Content-Language', expires: 'Expires',
};
type Headers = Partial<Record<HeaderField, string | null>>;
/** Fields whose value differs (absent = absent); a field missing from `expected` (undefined) is not compared. */
const headerDiff = (live: Headers, expected: Headers, onlyRecorded = false): HeaderField[] =>
  HEADER_FIELDS.filter((f) => !(onlyRecorded && expected[f] === undefined) && !typeEq(live[f], expected[f]));

/**
 * The grants S3 reports for a bucket whose canned ACL is 'private': the owner alone, FULL_CONTROL.
 * Built in the shape GetBucketAcl returns (the grantee carries the owner's ID / DisplayName only
 * when the server reports them: MinIO reports neither).
 */
function privateGrants(owner: { ID?: string; DisplayName?: string }): unknown[] {
  return [{
    Grantee: { ...(owner.DisplayName ? { DisplayName: owner.DisplayName } : {}), ...(owner.ID ? { ID: owner.ID } : {}), Type: 'CanonicalUser' },
    Permission: 'FULL_CONTROL',
  }];
}

const toHead = (o: HeadObjectCommandOutput): ObjectHead => ({
  ...(o.ContentType ? { contentType: o.ContentType } : {}),
  contentLength: Number(o.ContentLength ?? 0),
  etag: String(o.ETag ?? '').replace(/"/g, ''),
  metadata: o.Metadata ?? {},
  ...(o.CacheControl ? { cacheControl: o.CacheControl } : {}),
  ...(o.ContentDisposition ? { contentDisposition: o.ContentDisposition } : {}),
  ...(o.ContentEncoding ? { contentEncoding: o.ContentEncoding } : {}),
  ...(o.ContentLanguage ? { contentLanguage: o.ContentLanguage } : {}),
  ...(expiresOf(o) ? { expires: expiresOf(o) } : {}),
  ...(o.ServerSideEncryption ? { sse: String(o.ServerSideEncryption) } : {}),
});
const isMissing = (e: unknown) => {
  const x = e as { name?: string; $metadata?: { httpStatusCode?: number } };
  return x.name === 'NotFound' || x.name === 'NoSuchKey' || x.$metadata?.httpStatusCode === 404;
};
/** S3 returns user-metadata keys lower-cased: compare case-insensitively on keys, exactly on values. */
const normMeta = (m: Record<string, string> | undefined) =>
  JSON.stringify(Object.entries(m ?? {}).map(([k, v]) => [k.toLowerCase(), v] as const).sort(([a], [b]) => a.localeCompare(b)));
const metaEq = (a: Record<string, string> | undefined, b: Record<string, string> | undefined) => normMeta(a) === normMeta(b);
/** Standard headers survive a metadata-only rewrite that keeps the ETag: compare them too (absent = absent). */
const typeEq = (a: string | undefined | null, b: string | undefined | null) => (a ?? null) === (b ?? null);
/** Order-insensitive comparison of bucket ACL grants. */
const normGrants = (g: unknown[] | undefined) => JSON.stringify((g ?? []).map((x) => stableJson(x)).sort());
const stableJson = (v: unknown): string => JSON.stringify(v, (_, x) => (x && typeof x === 'object' && !Array.isArray(x) ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => a.localeCompare(b))) : x));
const encodeCopySource = (bucket: string, key: string) => `${bucket}/${key.split('/').map(encodeURIComponent).join('/')}`;
const isLateSideEffect = (err: unknown) => err instanceof RollikeyError && err.code === 'late_side_effect';

/**
 * A definitive client rejection: HTTP 4xx other than 408 (Request Timeout) / 429 (Too Many Requests),
 * on the first and only attempt, so S3 applied nothing. A 4xx after an SDK retry cannot prove that an
 * earlier attempt (whose response was lost) did not land, so it is not definitive.
 */
export function isDefinitiveS3Rejection(err: unknown): boolean {
  const m = (err as { $metadata?: { httpStatusCode?: number; attempts?: number } } | null)?.$metadata;
  const status = m?.httpStatusCode;
  return typeof status === 'number' && status >= 400 && status < 500 && status !== 408 && status !== 429 && (m?.attempts ?? 1) <= 1;
}

/** AWS S3 connector: vault-backed snapshots, bulk-delete / public-ACL gate, LIFO restore. */
export class S3Proxy {
  constructor(private readonly deps: S3ProxyDeps) {}

  private bucketOf(b?: string): string {
    const bucket = b ?? this.deps.defaultBucket;
    if (bucket === this.deps.vaultBucket) throw new RollikeyError('protected_bucket', `Bucket "${bucket}" is the Rollikey recovery vault and cannot be mutated by agents`);
    return bucket;
  }

  async ensureBuckets(): Promise<void> {
    for (const b of [this.deps.defaultBucket, this.deps.vaultBucket]) {
      try { await this.deps.s3.send(new HeadBucketCommand({ Bucket: b }), bounded()); }
      catch { await this.deps.s3.send(new CreateBucketCommand({ Bucket: b }), bounded()).catch((e) => { if (!/BucketAlready/.test(String(e?.name))) throw e; }); }
    }
  }

  private async head(bucket: string, key: string): Promise<ObjectHead | null> {
    try { return toHead(await this.deps.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }), bounded())); }
    catch (e) { if (isMissing(e)) return null; throw e; }
  }

  /** Copy the live object (bytes + metadata, server-side) into the vault. */
  private async vault(runId: string, bucket: string, key: string): Promise<VaultedObject> {
    const head = await this.head(bucket, key);
    if (!head) return { key, existed: false };
    const vaultKey = `${runId}/${randomUUID()}/${key}`;
    try {
      await this.deps.s3.send(new CopyObjectCommand({
        Bucket: this.deps.vaultBucket, Key: vaultKey, CopySource: encodeCopySource(bucket, key), MetadataDirective: 'COPY',
        // Vault exactly the version we just inspected, not one written in between.
        ...(head.etag ? { CopySourceIfMatch: `"${head.etag}"` } : {}),
      }), bounded());
    } catch (e) {
      const status = (e as { $metadata?: { httpStatusCode?: number } }).$metadata?.httpStatusCode;
      if (status === 412) throw new RollikeyError('object_changed', `s3://${bucket}/${key} changed while it was being vaulted; retry the call`);
      throw e;
    }
    return { key, existed: true, head, vaultKey };
  }

  async putObject(input: S3PutRequest): Promise<S3Result> {
    const req = s3PutRequestSchema.parse(input);
    assertRunId(req.runId);
    const bucket = this.bucketOf(req.bucket);
    const v = await this.vault(req.runId, bucket, req.key);
    const snap = await recordAction(this.deps.pool, {
      runId: req.runId, actionType: 's3.put', target: `s3://${bucket}/${req.key}`, status: 'pending',
      request: { ...req, body: req.body.length > 2000 ? `${req.body.slice(0, 2000)}…[${req.body.length} chars]` : req.body },
      beforeState: { bucket, objects: [v] }, rowsAffected: 1, amountCents: 0,
    });
    const base = { runId: req.runId, seq: snap.seq, snapshotId: snap.id, amountCents: 0 as const };
    let out: { ETag?: string | undefined };
    try {
      out = await this.deps.s3.send(new PutObjectCommand({
        Bucket: bucket, Key: req.key, Body: Buffer.from(req.body, req.encoding === 'base64' ? 'base64' : 'utf8'),
        ...(req.contentType ? { ContentType: req.contentType } : {}), ...(req.cacheControl ? { CacheControl: req.cacheControl } : {}),
        ...(req.contentDisposition ? { ContentDisposition: req.contentDisposition } : {}),
        ...(req.contentEncoding ? { ContentEncoding: req.contentEncoding } : {}),
        ...(req.contentLanguage ? { ContentLanguage: req.contentLanguage } : {}),
        ...(req.metadata ? { Metadata: req.metadata } : {}),
      }), bounded());
    } catch (err) {
      await this.s3CallFailed(snap.id, err);
      throw err;
    }
    // Receipt, built only from the PUT itself: its ETag plus exactly the headers the agent sent.
    // Never a follow-up HEAD, which could observe someone else's write made in between. revert()
    // compares all of it for drift. S3 picks a default Content-Type when none is sent, so an
    // unspecified one is left out of the receipt; it sets no default for the other standard headers,
    // so an unspecified one is recorded as null (none).
    const etag = String(out.ETag ?? '').replace(/"/g, '');
    const metadata = Object.fromEntries(Object.entries(req.metadata ?? {}).map(([k, v]) => [k.toLowerCase(), v]));
    await this.complete(snap.id, {
      bucket, key: req.key, etag, metadata, ...(req.contentType ? { contentType: req.contentType } : {}),
      cacheControl: req.cacheControl ?? null, contentDisposition: req.contentDisposition ?? null,
      contentEncoding: req.contentEncoding ?? null, contentLanguage: req.contentLanguage ?? null, expires: null,
    });
    return { status: 'applied', ...base, bucket, objects: 1, keys: [req.key], etag };
  }

  /**
   * The S3 call itself threw. A definitive 4xx rejection means S3 applied nothing: the row becomes
   * 'failed' (revert() skips it). Anything else (timeout, network, 408 / 429 / 5xx) leaves the row
   * 'pending' with no receipt, so revert() holds LIFO on it while it may still be in flight.
   */
  private async s3CallFailed(snapshotId: string, err: unknown, receipt?: unknown): Promise<void> {
    const message = (err as Error).message;
    if (receipt === undefined && isDefinitiveS3Rejection(err)) await failAction(this.deps.pool, snapshotId, message);
    else await noteActionError(this.deps.pool, snapshotId, message, receipt);
  }

  /**
   * S3 applied the call and returned its receipt. A late side effect is rethrown as is (the ledger
   * already stored the receipt and flagged the row); on any other ledger error the receipt is kept
   * on the still-'pending' row so revert() works from exactly what the agent wrote.
   */
  private async complete(snapshotId: string, receipt: Record<string, unknown>): Promise<void> {
    try {
      await completeAction(this.deps.pool, snapshotId, receipt);
    } catch (err) {
      if (isLateSideEffect(err)) throw err;
      await noteActionError(this.deps.pool, snapshotId, (err as Error).message, receipt).catch(rethrowLate);
      throw err;
    }
  }

  async deleteObjects(input: S3DeleteRequest): Promise<S3Result> {
    const req = s3DeleteRequestSchema.parse(input);
    assertRunId(req.runId);
    const bucket = this.bucketOf(req.bucket);
    const limit = this.deps.maxBulkItems;
    let keys: string[];
    if (req.keys) keys = [...new Set(req.keys)];
    else {
      keys = [];
      let token: string | undefined;
      do {
        const page = await this.deps.s3.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: req.prefix, ContinuationToken: token }), bounded());
        keys.push(...(page.Contents ?? []).map((o) => o.Key!));
        token = page.NextContinuationToken;
      } while (token && keys.length <= limit);
    }
    const reason = evaluateBulk(keys.length, limit, 'objects');
    const target = `s3://${bucket}/${req.keys ? `[${keys.length} keys]` : `${req.prefix}*`}`;
    if (reason) {
      const snap = await recordAction(this.deps.pool, {
        runId: req.runId, actionType: 's3.delete', target, status: 'blocked', request: req, beforeState: { bucket, objects: [] },
        rowsAffected: keys.length, amountCents: 0, blockReason: reason,
      });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    }
    const objects: VaultedObject[] = [];
    for (const key of keys) objects.push(await this.vault(req.runId, bucket, key));
    const existing = objects.filter((o) => o.existed);
    const snap = await recordAction(this.deps.pool, {
      runId: req.runId, actionType: 's3.delete', target, status: 'pending', request: req, beforeState: { bucket, objects },
      rowsAffected: existing.length, amountCents: 0,
    });
    if (existing.length) {
      let out: { Errors?: { Key?: string; Message?: string }[]; Deleted?: { Key?: string }[] };
      try {
        out = await this.deps.s3.send(new DeleteObjectsCommand({ Bucket: bucket, Delete: { Objects: existing.map((o) => ({ Key: o.key })), Quiet: true } }), bounded());
      } catch (err) {
        await this.s3CallFailed(snap.id, err); // the whole call was rejected or its outcome is unknown
        throw err;
      }
      if (out.Errors?.length) {
        // Receipt of a partially failed DeleteObjects: which keys are gone and which are not.
        const failed = out.Errors.map((e) => String(e.Key));
        const failedSet = new Set(failed);
        // Quiet mode reports only errors: every other requested key was deleted.
        const deleted = out.Deleted?.length ? out.Deleted.map((d) => String(d.Key)) : existing.map((o) => o.key).filter((k) => !failedSet.has(k));
        const err = new Error(`S3 delete errors: ${out.Errors.map((e) => `${e.Key}: ${e.Message}`).join('; ')}`);
        await this.s3CallFailed(snap.id, err, { bucket, deleted, failed });
        throw err;
      }
    }
    await this.complete(snap.id, { bucket, deleted: existing.map((o) => o.key) });
    return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, bucket, objects: existing.length, keys: existing.map((o) => o.key), amountCents: 0 };
  }

  async setBucketAcl(input: S3AclRequest): Promise<S3Result> {
    const req = s3AclRequestSchema.parse(input);
    assertRunId(req.runId);
    const bucket = this.bucketOf(req.bucket);
    const isPublic = req.acl !== 'private';
    const grants = await this.deps.s3.send(new GetBucketAclCommand({ Bucket: bucket }), bounded()).catch(() => null);
    const before = { bucket, owner: grants?.Owner ?? null, grants: grants?.Grants ?? [], objects: [] };
    if (isPublic) {
      const reason = `Public-exposure gate: setting bucket ACL "${req.acl}" would make "${bucket}" publicly accessible`;
      const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType: 's3.acl', target: `s3://${bucket}`, status: 'blocked', request: req, beforeState: before, rowsAffected: 1, amountCents: 0, blockReason: reason });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    }
    const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType: 's3.acl', target: `s3://${bucket}`, status: 'pending', request: req, beforeState: before, rowsAffected: 1, amountCents: 0 });
    try {
      await this.deps.s3.send(new PutBucketAclCommand({ Bucket: bucket, ACL: 'private' }), bounded());
    } catch (err) {
      await this.s3CallFailed(snap.id, err);
      throw err;
    }
    // Receipt: the grants the canned 'private' ACL defines for the bucket owner read before the call,
    // never a follow-up GET that could attribute an operator's edit made in between to the agent.
    // Unknown owner (the prior ACL was unreadable): no grants are recorded, so revert() halts on it.
    const owner = before.owner as { ID?: string; DisplayName?: string } | null;
    await this.complete(snap.id, { bucket, acl: 'private', ...(owner ? { owner, grants: privateGrants(owner) } : {}) });
    return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, bucket, objects: 0, keys: [], amountCents: 0 };
  }

  // ---- inverse used by revert() ----------------------------------------------------------------
  async restore(snap: SnapshotRow, opts: RestoreOptions = { onDrift: 'halt' }): Promise<Record<string, unknown>> {
    const { s3, vaultBucket } = this.deps;
    if (snap.action_type === 's3.acl') return this.restoreAcl(snap, opts);
    const before = snap.before_state as { bucket: string; objects: VaultedObject[] };
    const bucket = before.bucket;
    const after = (snap.after_state ?? {}) as Headers & { etag?: string; metadata?: Record<string, string>; deleted?: string[]; failed?: string[] };
    const isPut = snap.action_type === 's3.put';
    // Partial DeleteObjects receipt: keys S3 reported as failed (and not deleted) were never removed
    // by the agent, so they are not the agent's to restore, whatever happened to them since.
    const deletedKeys = new Set(after.deleted ?? []);
    const notDeleted = new Set(isPut ? [] : (after.failed ?? []).filter((k) => !deletedKeys.has(k)));

    // Pass 1: HEAD every live key and decide, before mutating anything.
    type Plan = { obj: VaultedObject; action: 'copy' | 'delete' | 'skip'; drift: boolean; note?: string };
    const plan: Plan[] = [];
    for (const obj of [...before.objects].reverse()) { // LIFO inside the snapshot too
      if (!isPut && !obj.existed) continue; // never touch a key that was absent before the delete
      if (notDeleted.has(obj.key)) { plan.push({ obj, action: 'skip', drift: false, note: 'S3 reported it was not deleted' }); continue; }
      const live = await this.head(bucket, obj.key);
      const matchesBefore = obj.existed
        ? Boolean(live && live.etag === obj.head!.etag && metaEq(live.metadata, obj.head!.metadata) && headerDiff(live, obj.head!).length === 0)
        : !live;
      if (matchesBefore) { plan.push({ obj, action: 'skip', drift: false, note: 'already in its Before State' }); continue; }
      const restoreAction = obj.existed ? 'copy' : 'delete';
      if (isPut) {
        // Expected live state: exactly what the agent wrote (known only once the put completed).
        // Same bytes AND the same user metadata and standard headers (a metadata-only rewrite keeps
        // the etag). A header the receipt does not record (older receipts) is not compared.
        const isAgentWrite = Boolean(
          live && after.etag && live.etag === after.etag
            && (after.metadata === undefined || metaEq(live.metadata, after.metadata))
            && headerDiff(live, after, true).length === 0,
        );
        plan.push({ obj, action: restoreAction, drift: !isAgentWrite });
      } else {
        // Deleted by the agent: still absent is expected; a re-created key is someone else's newer write.
        plan.push({ obj, action: 'copy', drift: Boolean(live) });
      }
    }
    const drifted = plan.filter((p) => p.drift).map((p) => p.obj.key);
    if (drifted.length > 0 && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'object_drift',
        `${drifted.length} object(s) in s3://${bucket} changed after the agent's ${snap.action_type} (${drifted.slice(0, 10).join(', ')}); ` +
          `halted without touching S3. Review, then revert with { onDrift: 'overwrite' } to restore the vaulted version anyway`,
        { drifted, bucket },
      );
    }

    // Pass 2: mutate.
    const restored: string[] = [];
    const removed: string[] = [];
    const unchanged: string[] = [];
    for (const { obj, action } of plan) {
      if (action === 'skip') { unchanged.push(obj.key); continue; }
      if (action === 'delete') {
        await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: obj.key }), bounded());
        removed.push(obj.key);
        continue;
      }
      const orig = obj.head!;
      // REPLACE with every saved header written explicitly: the restored object carries exactly the
      // vaulted metadata and standard headers. (A copy never carries a per-object ACL: S3 resets it.)
      const expires = orig.expires ? new Date(orig.expires) : undefined;
      await s3.send(new CopyObjectCommand({
        Bucket: bucket, Key: obj.key, CopySource: encodeCopySource(vaultBucket, obj.vaultKey!), MetadataDirective: 'REPLACE',
        Metadata: orig.metadata,
        ...(orig.contentType ? { ContentType: orig.contentType } : {}),
        ...(orig.cacheControl ? { CacheControl: orig.cacheControl } : {}),
        ...(orig.contentDisposition ? { ContentDisposition: orig.contentDisposition } : {}),
        ...(orig.contentEncoding ? { ContentEncoding: orig.contentEncoding } : {}),
        ...(orig.contentLanguage ? { ContentLanguage: orig.contentLanguage } : {}),
        ...(expires && !Number.isNaN(expires.getTime()) ? { Expires: expires } : {}),
      }), bounded());
      const now = await this.head(bucket, obj.key);
      // Multipart ("-" in the ETag) and SSE-KMS ETags are not content hashes: a correct copy may get a new one.
      const etagComparable = !orig.etag.includes('-') && orig.sse !== 'aws:kms' && now?.sse !== 'aws:kms';
      if (!now || now.contentLength !== orig.contentLength || (etagComparable && now.etag !== orig.etag)) {
        throw new RollikeyError('restore_mismatch', `Restored ${obj.key} does not match the vaulted original (etag ${now?.etag} vs ${orig.etag}, ${now?.contentLength} vs ${orig.contentLength} bytes)`);
      }
      if (!metaEq(now.metadata, orig.metadata)) {
        throw new RollikeyError('restore_mismatch', `Restored ${obj.key} does not carry the vaulted user metadata`);
      }
      const off = headerDiff(now, orig);
      if (off.length > 0) {
        const f = off[0]!;
        throw new RollikeyError('restore_mismatch', `Restored ${obj.key} has ${HEADER_NAMES[f]} ${now[f] ?? '(none)'}, not the vaulted ${orig[f] ?? '(none)'}`);
      }
      restored.push(obj.key);
    }
    return {
      type: isPut ? 's3_put_reverted' : 's3_objects_restored', bucket, restored, removed, unchanged, drifted,
      ...(notDeleted.size ? { notDeleted: [...notDeleted] } : {}),
      ...(drifted.length ? { overwritten: true } : {}),
    };
  }

  /**
   * Put the bucket's saved ACL (owner + grants) back. Fails closed when the prior ACL was never
   * read (nothing trustworthy to restore). Under onDrift 'halt' the live ACL must still be the one
   * the agent left (after_state); without that receipt drift cannot be ruled out, so it halts too.
   * The restored ACL is read back and verified.
   */
  private async restoreAcl(snap: SnapshotRow, opts: RestoreOptions): Promise<Record<string, unknown>> {
    const before = snap.before_state as { bucket: string; owner: { ID?: string; DisplayName?: string } | null; grants: unknown[] };
    const after = (snap.after_state ?? null) as { grants?: unknown[] } | null;
    if (!before.owner || !before.grants?.length) {
      throw new RollikeyError('acl_not_restorable', `The prior ACL of s3://${before.bucket} could not be read when the action ran; restore it manually (or skip this step)`);
    }
    const live = await this.deps.s3.send(new GetBucketAclCommand({ Bucket: before.bucket }), bounded());
    if (normGrants(live.Grants) === normGrants(before.grants)) {
      return { type: 'acl_restored', bucket: before.bucket, grants: before.grants.length, note: 'already in its Before State' };
    }
    const receipt = Array.isArray(after?.grants) ? after!.grants : null;
    if (!receipt && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'acl_drift',
        `The ACL the agent left on s3://${before.bucket} was never recorded, so a later change cannot be ruled out; halted without touching S3. ` +
          `Review, then revert with { onDrift: 'overwrite' } to restore the saved ACL anyway`,
        { drifted: [before.bucket], bucket: before.bucket, reason: 'missing_after_state' },
      );
    }
    const drifted = !receipt || normGrants(live.Grants) !== normGrants(receipt);
    if (drifted && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'acl_drift',
        `The ACL of s3://${before.bucket} changed after the agent's s3.acl; halted without touching S3. Review, then revert with { onDrift: 'overwrite' } to restore the saved ACL anyway`,
        { drifted: [before.bucket], bucket: before.bucket },
      );
    }
    await this.deps.s3.send(new PutBucketAclCommand({
      Bucket: before.bucket,
      AccessControlPolicy: { Owner: before.owner, Grants: before.grants as never },
    }), bounded());
    const now = await this.deps.s3.send(new GetBucketAclCommand({ Bucket: before.bucket }), bounded());
    if (normGrants(now.Grants) !== normGrants(before.grants)) {
      throw new RollikeyError('restore_mismatch', `The restored ACL of s3://${before.bucket} does not match the saved grants`);
    }
    return { type: 'acl_restored', bucket: before.bucket, grants: before.grants.length, ...(drifted ? { overwritten: true } : {}) };
  }
}
