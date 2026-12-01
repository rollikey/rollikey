import { randomUUID } from 'node:crypto';
import {
  CopyObjectCommand, CreateBucketCommand, DeleteObjectCommand, DeleteObjectsCommand, GetBucketAclCommand,
  HeadBucketCommand, HeadObjectCommand, ListObjectsV2Command, PutBucketAclCommand, PutObjectCommand,
  type HeadObjectCommandOutput, type S3Client,
} from '@aws-sdk/client-s3';
import type pg from 'pg';
import { z } from 'zod';
import {
  RollikeyError, assertRunId, completeAction, evaluateBulk, noteActionError, recordAction, type RestoreOptions, type SnapshotRow,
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

const toHead = (o: HeadObjectCommandOutput): ObjectHead => ({
  ...(o.ContentType ? { contentType: o.ContentType } : {}),
  contentLength: Number(o.ContentLength ?? 0),
  etag: String(o.ETag ?? '').replace(/"/g, ''),
  metadata: o.Metadata ?? {},
  ...(o.CacheControl ? { cacheControl: o.CacheControl } : {}),
  ...(o.ContentDisposition ? { contentDisposition: o.ContentDisposition } : {}),
  ...(o.ContentEncoding ? { contentEncoding: o.ContentEncoding } : {}),
  ...(o.ContentLanguage ? { contentLanguage: o.ContentLanguage } : {}),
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
/** Order-insensitive comparison of bucket ACL grants. */
const normGrants = (g: unknown[] | undefined) => JSON.stringify((g ?? []).map((x) => stableJson(x)).sort());
const stableJson = (v: unknown): string => JSON.stringify(v, (_, x) => (x && typeof x === 'object' && !Array.isArray(x) ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => a.localeCompare(b))) : x));
const encodeCopySource = (bucket: string, key: string) => `${bucket}/${key.split('/').map(encodeURIComponent).join('/')}`;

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
      try { await this.deps.s3.send(new HeadBucketCommand({ Bucket: b })); }
      catch { await this.deps.s3.send(new CreateBucketCommand({ Bucket: b })).catch((e) => { if (!/BucketAlready/.test(String(e?.name))) throw e; }); }
    }
  }

  private async head(bucket: string, key: string): Promise<ObjectHead | null> {
    try { return toHead(await this.deps.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))); }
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
      }));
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
    try {
      const out = await this.deps.s3.send(new PutObjectCommand({
        Bucket: bucket, Key: req.key, Body: Buffer.from(req.body, req.encoding === 'base64' ? 'base64' : 'utf8'),
        ...(req.contentType ? { ContentType: req.contentType } : {}), ...(req.metadata ? { Metadata: req.metadata } : {}),
      }));
      const etag = String(out.ETag ?? '').replace(/"/g, '');
      // The user metadata the agent wrote is part of the receipt: revert compares it for drift.
      const metadata = Object.fromEntries(Object.entries(req.metadata ?? {}).map(([k, v]) => [k.toLowerCase(), v]));
      await completeAction(this.deps.pool, snap.id, { bucket, key: req.key, etag, metadata });
      return { status: 'applied', ...base, bucket, objects: 1, keys: [req.key], etag };
    } catch (err) {
      await noteActionError(this.deps.pool, snap.id, (err as Error).message);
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
        const page = await this.deps.s3.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: req.prefix, ContinuationToken: token }));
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
    try {
      if (existing.length) {
        const out = await this.deps.s3.send(new DeleteObjectsCommand({ Bucket: bucket, Delete: { Objects: existing.map((o) => ({ Key: o.key })), Quiet: true } }));
        if (out.Errors?.length) throw new Error(`S3 delete errors: ${out.Errors.map((e) => `${e.Key}: ${e.Message}`).join('; ')}`);
      }
      await completeAction(this.deps.pool, snap.id, { bucket, deleted: existing.map((o) => o.key) });
      return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, bucket, objects: existing.length, keys: existing.map((o) => o.key), amountCents: 0 };
    } catch (err) {
      await noteActionError(this.deps.pool, snap.id, (err as Error).message);
      throw err;
    }
  }

  async setBucketAcl(input: S3AclRequest): Promise<S3Result> {
    const req = s3AclRequestSchema.parse(input);
    assertRunId(req.runId);
    const bucket = this.bucketOf(req.bucket);
    const isPublic = req.acl !== 'private';
    const grants = await this.deps.s3.send(new GetBucketAclCommand({ Bucket: bucket })).catch(() => null);
    const before = { bucket, owner: grants?.Owner ?? null, grants: grants?.Grants ?? [], objects: [] };
    if (isPublic) {
      const reason = `Public-exposure gate: setting bucket ACL "${req.acl}" would make "${bucket}" publicly accessible`;
      const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType: 's3.acl', target: `s3://${bucket}`, status: 'blocked', request: req, beforeState: before, rowsAffected: 1, amountCents: 0, blockReason: reason });
      return { status: 'blocked', runId: req.runId, seq: snap.seq, snapshotId: snap.id, reason, amountCents: 0 };
    }
    const snap = await recordAction(this.deps.pool, { runId: req.runId, actionType: 's3.acl', target: `s3://${bucket}`, status: 'pending', request: req, beforeState: before, rowsAffected: 1, amountCents: 0 });
    try {
      await this.deps.s3.send(new PutBucketAclCommand({ Bucket: bucket, ACL: 'private' }));
      // Receipt: the ACL exactly as S3 reports it after our change (used for drift on revert).
      const now = await this.deps.s3.send(new GetBucketAclCommand({ Bucket: bucket })).catch(() => null);
      await completeAction(this.deps.pool, snap.id, { bucket, acl: 'private', ...(now ? { owner: now.Owner ?? null, grants: now.Grants ?? [] } : {}) });
      return { status: 'applied', runId: req.runId, seq: snap.seq, snapshotId: snap.id, bucket, objects: 0, keys: [], amountCents: 0 };
    } catch (err) {
      await noteActionError(this.deps.pool, snap.id, (err as Error).message);
      throw err;
    }
  }

  // ---- inverse used by revert() ----------------------------------------------------------------
  async restore(snap: SnapshotRow, opts: RestoreOptions = { onDrift: 'halt' }): Promise<Record<string, unknown>> {
    const { s3, vaultBucket } = this.deps;
    if (snap.action_type === 's3.acl') return this.restoreAcl(snap, opts);
    const before = snap.before_state as { bucket: string; objects: VaultedObject[] };
    const bucket = before.bucket;
    const after = (snap.after_state ?? {}) as { etag?: string; metadata?: Record<string, string> };
    const isPut = snap.action_type === 's3.put';

    // Pass 1: HEAD every live key and decide, before mutating anything.
    type Plan = { obj: VaultedObject; action: 'copy' | 'delete' | 'skip'; drift: boolean; note?: string };
    const plan: Plan[] = [];
    for (const obj of [...before.objects].reverse()) { // LIFO inside the snapshot too
      if (!isPut && !obj.existed) continue; // never touch a key that was absent before the delete
      const live = await this.head(bucket, obj.key);
      const matchesBefore = obj.existed ? Boolean(live && live.etag === obj.head!.etag && metaEq(live.metadata, obj.head!.metadata)) : !live;
      if (matchesBefore) { plan.push({ obj, action: 'skip', drift: false, note: 'already in its Before State' }); continue; }
      const restoreAction = obj.existed ? 'copy' : 'delete';
      if (isPut) {
        // Expected live state: exactly what the agent wrote (known only once the put completed).
        // Same bytes AND the same user metadata (a metadata-only rewrite keeps the etag).
        const isAgentWrite = Boolean(live && after.etag && live.etag === after.etag && (after.metadata === undefined || metaEq(live.metadata, after.metadata)));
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
        await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: obj.key }));
        removed.push(obj.key);
        continue;
      }
      await s3.send(new CopyObjectCommand({ Bucket: bucket, Key: obj.key, CopySource: encodeCopySource(vaultBucket, obj.vaultKey!), MetadataDirective: 'COPY' }));
      const now = await this.head(bucket, obj.key);
      const orig = obj.head!;
      // Multipart ("-" in the ETag) and SSE-KMS ETags are not content hashes: a correct copy may get a new one.
      const etagComparable = !orig.etag.includes('-') && orig.sse !== 'aws:kms' && now?.sse !== 'aws:kms';
      if (!now || now.contentLength !== orig.contentLength || (etagComparable && now.etag !== orig.etag)) {
        throw new RollikeyError('restore_mismatch', `Restored ${obj.key} does not match the vaulted original (etag ${now?.etag} vs ${orig.etag}, ${now?.contentLength} vs ${orig.contentLength} bytes)`);
      }
      if (!metaEq(now.metadata, orig.metadata)) {
        throw new RollikeyError('restore_mismatch', `Restored ${obj.key} does not carry the vaulted user metadata`);
      }
      restored.push(obj.key);
    }
    return {
      type: isPut ? 's3_put_reverted' : 's3_objects_restored', bucket, restored, removed, unchanged, drifted,
      ...(drifted.length ? { overwritten: true } : {}),
    };
  }

  /**
   * Put the bucket's saved ACL (owner + grants) back. Fails closed when the prior ACL was never
   * read (nothing trustworthy to restore). Under onDrift 'halt' the live ACL must still be the one
   * the agent left (after_state); the restored ACL is read back and verified.
   */
  private async restoreAcl(snap: SnapshotRow, opts: RestoreOptions): Promise<Record<string, unknown>> {
    const before = snap.before_state as { bucket: string; owner: { ID?: string; DisplayName?: string } | null; grants: unknown[] };
    const after = (snap.after_state ?? null) as { grants?: unknown[] } | null;
    if (!before.owner || !before.grants?.length) {
      throw new RollikeyError('acl_not_restorable', `The prior ACL of s3://${before.bucket} could not be read when the action ran; restore it manually (or skip this step)`);
    }
    const live = await this.deps.s3.send(new GetBucketAclCommand({ Bucket: before.bucket }));
    if (normGrants(live.Grants) === normGrants(before.grants)) {
      return { type: 'acl_restored', bucket: before.bucket, grants: before.grants.length, note: 'already in its Before State' };
    }
    const drifted = Boolean(after?.grants) && normGrants(live.Grants) !== normGrants(after!.grants);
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
    }));
    const now = await this.deps.s3.send(new GetBucketAclCommand({ Bucket: before.bucket }));
    if (normGrants(now.Grants) !== normGrants(before.grants)) {
      throw new RollikeyError('restore_mismatch', `The restored ACL of s3://${before.bucket} does not match the saved grants`);
    }
    return { type: 'acl_restored', bucket: before.bucket, grants: before.grants.length, ...(drifted ? { overwritten: true } : {}) };
  }
}
