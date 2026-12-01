/**
 * v0.1.3 final hardening: net-zero revert of a captured hold that was partially refunded in the same
 * run, late S3 / GitHub writes landing after an "unchanged" revert, live schema changes on a warm
 * TableCatalog, multi-row self-referencing restores, S3 Content-Type drift, missing ACL receipts,
 * Slack retraction through the backend that actually delivered a post, Stripe Connect account scope,
 * the in-flight LIFO hold for S3 / GitHub, partial S3 DeleteObjects receipts, definitive 4xx
 * rejections vs unresolved S3 / GitHub calls, Connect full refunds that return the platform fee,
 * A -> B -> C late writes that reopen earlier steps, Postgres lock-first table / key / array guards,
 * column-type drift, trigger read-back verification, ordered overwrites, S3 Cache-Control drift, the
 * idempotent Slack sink, reopening a step that is still reverting, the authoritative completion check,
 * scalar-key / trigger / JSON fidelity guards, Connect fee symmetry on standalone refunds, every S3
 * standard header, the deterministic bucket ACL receipt and in-flight GitHub batches.
 * Runs against the local Docker stack (Postgres, Redis, MinIO), the offline GitHub sandbox, the Slack
 * sink and an in-memory FakeStripe.
 *   docker compose up -d && npm run db:migrate && npm run db:seed && npm test
 */
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { after, before, describe, it } from 'node:test';
import {
  DeleteObjectCommand, DeleteObjectsCommand, GetBucketAclCommand, GetObjectCommand, HeadObjectCommand, PutBucketAclCommand, PutObjectCommand,
} from '@aws-sdk/client-s3';
import { config as baseConfig } from '../src/config.js';
import { FakeStripe } from '../src/demo/fake-stripe.js';
import { createRollikey, type Rollikey } from '../src/engine/index.js';
import { LATE_SIDE_EFFECT, REOPENED_BY_LATE_SIDE_EFFECT, noteActionError, recordAction, runLockKey, type SnapshotRow } from '../src/engine/ledger.js';
import { sinkKeyOfSnapshot } from '../src/engine/slack.js';
import { createInfra } from '../src/infra.js';
import { migrate } from '../src/scripts/migrate.js';

const rid = (p: string) => `${p}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
const infra = createInfra();
const fake = new FakeStripe();
let sp: Rollikey;
const tables: string[] = [];

const code = (c: string) => (e: unknown) => (e as { code?: string }).code === c;
const snapshot = async (id: string) => (await infra.pool.query<SnapshotRow>('SELECT * FROM rollikey_snapshots WHERE id = $1', [id])).rows[0]!;
const snapshotsOf = async (runId: string) =>
  (await infra.pool.query<SnapshotRow>('SELECT * FROM rollikey_snapshots WHERE run_id = $1 ORDER BY seq', [runId])).rows;
/**
 * Run with ROLLIKEY_INFLIGHT_WINDOW_MS overridden: only for tests that deliberately treat a fresh
 * 'pending' S3 / GitHub row as stale (a crashed process, or a write landing after the window).
 */
async function withInflightWindow<T>(ms: number, fn: () => Promise<T>): Promise<T> {
  const prev = process.env.ROLLIKEY_INFLIGHT_WINDOW_MS;
  process.env.ROLLIKEY_INFLIGHT_WINDOW_MS = String(ms);
  try {
    return await fn();
  } finally {
    if (prev === undefined) delete process.env.ROLLIKEY_INFLIGHT_WINDOW_MS;
    else process.env.ROLLIKEY_INFLIGHT_WINDOW_MS = prev;
  }
}
/** A promise plus the function that resolves it. */
const latch = () => {
  let open!: () => void;
  const p = new Promise<void>((r) => { open = r; });
  return { p, open };
};

before(async () => {
  await migrate(infra.pool);
  sp = createRollikey({
    infra: { ...infra, stripe: fake.asStripe(), close: async () => {} },
    config: { ...baseConfig, stripeConnect: { feeBps: 0, account: '' } },
    log: () => {},
  });
  await sp.init();
  assert.equal(sp.github.live, false, 'tests must use the offline GitHub sandbox');
  assert.equal(sp.slack.backend, 'sink', 'tests must use the local Slack sink (no SLACK_BOT_TOKEN)');
});
after(async () => {
  for (const t of tables.reverse()) await infra.pool.query(`DROP TABLE IF EXISTS ${t} CASCADE`);
  await infra.close();
});

async function table(ddl: (name: string) => string): Promise<string> {
  const name = `v013_${Math.random().toString(36).slice(2, 9)}`;
  await infra.pool.query(ddl(name));
  tables.push(name);
  return name;
}

// ---------------------------------------------------------------------------------------------
describe('(a) same-run captured hold + partial refund reverts to a net-zero charge', () => {
  async function holdThenPartialRefund(runId: string, customer: string) {
    const hold = await sp.authorizeHold({ runId, amountCents: 10_000, customerId: customer, paymentMethodId: 'pm_v013' });
    assert.equal(hold.status, 'applied');
    const captured = await sp.captureHolds(runId);
    assert.equal(captured.captured.length, 1);
    const piId = (hold as { paymentIntentId: string }).paymentIntentId;
    assert.equal(fake.customerNetCents(customer), 10_000, 'customer paid $100');
    const refund = await sp.refund({ runId, paymentIntentId: piId, amountCents: 2_000 });
    assert.equal(refund.status, 'applied');
    assert.equal(fake.customerNetCents(customer), 8_000, 'agent refunded $20');
    return { piId, refundId: (refund as { refundId: string }).refundId };
  }

  it('uninterrupted LIFO: re-charge of the refund, then the hold refunds its remainder AND the re-charge ($0.00 net)', async () => {
    const runId = rid('netzero');
    const customer = `cus_${runId}`;
    const { piId, refundId } = await holdThenPartialRefund(runId, customer);

    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    const [refundStep, holdStep] = rep.steps;
    assert.equal(refundStep!.compensation?.type, 'recharged');
    assert.equal(refundStep!.compensation?.originPaymentIntentId, piId);
    const rechargeId = refundStep!.compensation?.rechargePaymentIntentId as string;
    assert.equal(fake.piMap.get(rechargeId)!.metadata.rollikey_origin_pi, piId);
    assert.equal(fake.piMap.get(rechargeId)!.metadata.rollikey_reverses, refundId);

    assert.equal(holdStep!.compensation?.type, 'captured_hold_refunded');
    assert.equal(holdStep!.compensation?.amountCents, 8_000, 'only the unrefunded remainder of the hold');
    assert.equal(holdStep!.compensation?.rechargeRefundedCents, 2_000);
    assert.equal(fake.customerNetCents(customer), 0, 'customer ends at $0.00 net');

    const again = await sp.revert(runId);
    assert.ok(again.complete);
    assert.equal(again.steps.length, 0, 'nothing left to revert');
    assert.equal(fake.customerNetCents(customer), 0);
  });

  it('halted between the two steps: customer is at -$100 until the revert is resumed, then $0.00 (no double re-charge)', async () => {
    const runId = rid('netzero_halt');
    const customer = `cus_${runId}`;
    const { refundId } = await holdThenPartialRefund(runId, customer);

    const origCreate = fake.refunds.create;
    fake.refunds.create = (async (p: Record<string, any>, o?: Record<string, any>) => {
      if (p.metadata?.rollikey_reverses_hold) throw Object.assign(new Error('socket hang up'), { type: 'StripeConnectionError' });
      return origCreate(p, o);
    }) as typeof origCreate;
    try {
      const first = await sp.revert(runId);
      assert.equal(first.complete, false);
      assert.equal(first.steps[0]!.status, 'reverted');
      assert.equal(first.steps[1]!.status, 'revert_failed');
    } finally {
      fake.refunds.create = origCreate;
    }
    assert.equal(fake.customerNetCents(customer), 10_000, 'mid-revert: the customer is out the full $100');

    const resumed = await sp.revert(runId);
    assert.ok(resumed.complete, JSON.stringify(resumed.steps));
    assert.equal(fake.customerNetCents(customer), 0, 'customer ends at $0.00 net');
    const recharges = [...fake.piMap.values()].filter((p) => p.metadata?.rollikey_reverses === refundId);
    assert.equal(recharges.length, 1, 'exactly one compensating re-charge');
  });

  it('the re-charge is still found through Stripe metadata when the refund snapshot lost its compensation receipt', async () => {
    const runId = rid('netzero_meta');
    const customer = `cus_${runId}`;
    await holdThenPartialRefund(runId, customer);
    const [holdSnap, refundSnap] = await snapshotsOf(runId);
    // Revert only the refund (a hold still 'applied' is not reverted when we stop LIFO by force).
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'blocked' WHERE id = $1`, [holdSnap!.id]);
    assert.ok((await sp.revert(runId)).complete);
    await infra.pool.query(`UPDATE rollikey_snapshots SET compensation = '{"type":"recharged"}' WHERE id = $1`, [refundSnap!.id]);
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'revert_failed' WHERE id = $1`, [holdSnap!.id]);
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.equal(rep.steps[0]!.compensation?.rechargeRefundedCents, 2_000);
    assert.equal(fake.customerNetCents(customer), 0);
  });

  it('captureHolds: a fenced run fails fast while its lock is held; a busy run maps 55P03 to run_busy', async () => {
    const fencedRun = rid('cap_fenced');
    const busyRun = rid('cap_busy');
    await infra.pool.query('INSERT INTO rollikey_runs (run_id) VALUES ($1)', [fencedRun]);
    const holder = await infra.pool.connect();
    try {
      await holder.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(fencedRun)]);
      await holder.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(busyRun)]);
      const t0 = Date.now();
      await assert.rejects(sp.captureHolds(fencedRun), code('run_fenced'));
      assert.ok(Date.now() - t0 < 2000, 'no wait on the lock');
      await assert.rejects(sp.captureHolds(busyRun), code('run_busy'));
    } finally {
      await holder.query('SELECT pg_advisory_unlock_all()');
      holder.release();
    }
  });
});

// ---------------------------------------------------------------------------------------------
describe('(b) late S3 / GitHub writes after an "unchanged" revert', () => {
  it('s3.put landing after its revert found the key unchanged: row flips to revert_failed, the next revert removes it', async () => {
    const runId = rid('late_s3');
    const bucket = sp.config.s3.defaultBucket;
    const key = `t/${runId}/late.txt`;
    const s3 = sp.infra.s3 as unknown as { send: (...a: unknown[]) => Promise<unknown> };
    const origSend = s3.send;
    const reached = latch();
    const gate = latch();
    s3.send = async function (this: unknown, cmd: unknown, ...rest: unknown[]) {
      if (cmd instanceof PutObjectCommand && cmd.input.Key === key) { reached.open(); await gate.p; }
      return origSend.call(this, cmd, ...rest);
    };
    let put: Promise<unknown>;
    try {
      put = sp.putObject({ runId, key, body: 'late write' });
      put.catch(() => {});
      await reached.p;
      // Past the in-flight window: the pending put is treated as stale (crashed) and reverted.
      const first = await withInflightWindow(0, () => sp.revert(runId));
      assert.ok(first.complete);
      assert.equal(first.steps[0]!.compensation?.type, 's3_put_reverted');
      assert.deepEqual(first.steps[0]!.compensation?.unchanged, [key]);
      gate.open();
      await assert.rejects(put, code('late_side_effect'));
    } finally {
      gate.open();
      s3.send = origSend;
    }
    const [row] = await snapshotsOf(runId);
    assert.equal(row!.status, 'revert_failed');
    assert.equal(row!.error, LATE_SIDE_EFFECT);
    assert.ok((row!.after_state as { etag?: string }).etag, 'the late receipt is stored');
    assert.ok(await sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key })));

    const second = await sp.revert(runId);
    assert.ok(second.complete, JSON.stringify(second.steps));
    assert.deepEqual(second.steps[0]!.compensation?.removed, [key]);
    await assert.rejects(sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key })));
  });

  it('GitHub issue PATCH landing after its revert found the issue unchanged: row flips to revert_failed, the next revert restores it', async () => {
    const runId = rid('late_gh');
    const repo = sp.config.github.defaultRepo;
    const n = 9;
    const original = await sp.github.readItem(repo, n, 'issue');
    const lateTitle = `late agent title ${runId}`; // never equal to whatever the fixture holds
    const realFetch = globalThis.fetch;
    const reached = latch();
    const gate = latch();
    let gated = false;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if (!gated && init?.method === 'PATCH' && String(input).endsWith(`/issues/${n}`)) { gated = true; reached.open(); await gate.p; }
      return realFetch(input, init);
    }) as typeof fetch;
    try {
      const upd = sp.updateIssues({ runId, numbers: [n], patch: { title: lateTitle } });
      upd.catch(() => {});
      await reached.p;
      // Past the in-flight window: the pending PATCH is treated as stale (crashed) and reverted.
      const first = await withInflightWindow(0, () => sp.revert(runId));
      assert.ok(first.complete);
      assert.equal(first.steps[0]!.compensation?.type, 'issues_restored');
      assert.deepEqual(first.steps[0]!.compensation?.unchanged, [n]);
      gate.open();
      await assert.rejects(upd, code('late_side_effect'));
    } finally {
      gate.open();
      globalThis.fetch = realFetch;
    }
    const [row] = await snapshotsOf(runId);
    assert.equal(row!.status, 'revert_failed');
    assert.equal((row!.after_state as { items: { title: string }[] }).items[0]!.title, lateTitle);
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, lateTitle);

    const second = await sp.revert(runId);
    assert.ok(second.complete, JSON.stringify(second.steps));
    assert.deepEqual(second.steps[0]!.compensation?.restored, [n]);
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, original.title);
  });

  it('noteActionError with partial receipts flips a reverting / reverted row to revert_failed (and throws late_side_effect); without receipts it never does', async () => {
    const runId = rid('late_note');
    const mk = () => recordAction(infra.pool, { runId, actionType: 'github.issue_update', target: 'r/x', status: 'pending', request: {}, beforeState: { items: [] }, rowsAffected: 1, amountCents: 0 });
    const reverted = await mk();
    const reverting = await mk();
    const bare = await mk();
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'reverted', compensation = '{"type":"issues_restored"}' WHERE id = ANY($1)`, [[reverted.id, bare.id]]);
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'reverting' WHERE id = $1`, [reverting.id]);
    await assert.rejects(noteActionError(infra.pool, reverted.id, 'loop failed', { items: [{ number: 1 }] }), code('late_side_effect'));
    await assert.rejects(noteActionError(infra.pool, reverting.id, 'loop failed', { items: [{ number: 2 }] }), code('late_side_effect'));
    await noteActionError(infra.pool, bare.id, 'no receipt');
    for (const id of [reverted.id, reverting.id]) {
      const r = await snapshot(id);
      assert.equal(r.status, 'revert_failed');
      assert.equal(r.error, LATE_SIDE_EFFECT);
    }
    assert.deepEqual((await snapshot(reverted.id)).after_state, { items: [{ number: 1 }] });
    assert.equal((await snapshot(bare.id)).status, 'reverted');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(c) live schema changes, multi-row restore and cascade gate', () => {
  it('ALTER TABLE ADD COLUMN on a warm catalog: delete-revert keeps the new column; a dropped column halts with schema_drift', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'a'), (2, 'b')`);
    const warm = rid('warm');
    assert.equal((await sp.updateRows({ runId: warm, table: t, where: { id: 1 }, set: { name: 'a2' } })).status, 'applied');
    assert.ok((await sp.revert(warm)).complete); // the catalog now caches (id, name)

    await infra.pool.query(`ALTER TABLE ${t} ADD COLUMN note TEXT`);
    await infra.pool.query(`UPDATE ${t} SET note = 'keep-' || id`);
    const runId = rid('addcol');
    assert.equal((await sp.deleteRows({ runId, table: t, where: { id: { op: 'in', value: [1, 2] } } })).status, 'applied');
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    const { rows } = await infra.pool.query(`SELECT id, name, note FROM ${t} ORDER BY id`);
    assert.deepEqual(rows, [{ id: '1', name: 'a', note: 'keep-1' }, { id: '2', name: 'b', note: 'keep-2' }]);

    const drop = rid('dropcol');
    assert.equal((await sp.deleteRows({ runId: drop, table: t, where: { id: 1 } })).status, 'applied');
    await infra.pool.query(`ALTER TABLE ${t} DROP COLUMN note`);
    const halted = await sp.revert(drop);
    assert.equal(halted.complete, false);
    assert.equal(halted.steps[0]!.code, 'schema_drift');
    assert.equal((await infra.pool.query(`SELECT 1 FROM ${t} WHERE id = 1`)).rowCount, 0, 'nothing half-restored');
  });

  it('pg.update revert halts with schema_drift when a set column was dropped', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT, tier TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'a', 'gold')`);
    const runId = rid('dropset');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { tier: 'free' } })).status, 'applied');
    await infra.pool.query(`ALTER TABLE ${t} DROP COLUMN tier`);
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'schema_drift');
  });

  it('a multi-row delete on a self-referencing NO ACTION FK table restores regardless of primary-key order', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES ${n}(id), name TEXT)`);
    // The child (id 1) sorts before its parent (id 3): a row-by-row reinsert in id order would fail.
    await infra.pool.query(`INSERT INTO ${t} VALUES (3, NULL, 'root'), (2, 3, 'mid'), (1, 2, 'leaf')`);
    const runId = rid('selfref');
    const del = await sp.deleteRows({ runId, table: t, where: { id: { op: 'in', value: [1, 2, 3] } } });
    assert.equal(del.status, 'applied');
    assert.equal((await infra.pool.query(`SELECT 1 FROM ${t}`)).rowCount, 0);
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    const { rows } = await infra.pool.query(`SELECT id, parent_id, name FROM ${t} ORDER BY id`);
    assert.deepEqual(rows, [
      { id: '1', parent_id: '2', name: 'leaf' },
      { id: '2', parent_id: '3', name: 'mid' },
      { id: '3', parent_id: null, name: 'root' },
    ]);
  });

  it('cascade gate: updating a base column of a STORED generated column referenced ON UPDATE CASCADE is blocked', async () => {
    const parent = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, base INT NOT NULL, code INT GENERATED ALWAYS AS (base * 10) STORED UNIQUE, label TEXT)`);
    await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, parent_code INT REFERENCES ${parent}(code) ON UPDATE CASCADE)`);
    await infra.pool.query(`INSERT INTO ${parent} (id, base, label) VALUES (1, 1, 'x')`);
    const blocked = await sp.updateRows({ runId: rid('gencascade'), table: parent, where: { id: 1 }, set: { base: 2 } });
    assert.equal(blocked.status, 'blocked');
    assert.match((blocked as { reason: string }).reason, /Cascade gate/);
    const ok = await sp.updateRows({ runId: rid('gencascade_ok'), table: parent, where: { id: 1 }, set: { label: 'y' } });
    assert.equal(ok.status, 'applied', 'columns that feed no referenced column stay allowed');
  });

  it('overwrite restore fails closed when a non-PK GENERATED ALWAYS identity value changed', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, ext BIGINT GENERATED ALWAYS AS IDENTITY, name TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} (id, name) VALUES (1, 'a')`);
    const runId = rid('identity');
    assert.equal((await sp.deleteRows({ runId, table: t, where: { id: 1 } })).status, 'applied');
    await infra.pool.query(`INSERT INTO ${t} (id, name) VALUES (1, 'recreated')`); // gets a new ext value
    const rep = await sp.revert(runId, { onDrift: 'overwrite' });
    assert.equal(rep.complete, false);
    assert.equal(rep.steps[0]!.code, 'identity_drift');
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'recreated', 'nothing overwritten');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(d) S3 Content-Type drift and missing ACL receipt', () => {
  it('s3.put: a Content-Type-only rewrite (same bytes, same metadata) halts with object_drift; overwrite restores it', async () => {
    const runId = rid('s3ctype');
    const bucket = sp.config.s3.defaultBucket;
    const key = `t/${runId}/ctype.txt`;
    const s3 = sp.infra.s3;
    await s3.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'v1', ContentType: 'text/plain' }));
    assert.equal((await sp.putObject({ runId, key, body: 'agent', contentType: 'text/csv' })).status, 'applied');
    const [row] = await snapshotsOf(runId);
    assert.equal((row!.after_state as { contentType?: string }).contentType, 'text/csv');
    await s3.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'agent', ContentType: 'application/json' }));

    const halted = await sp.revert(runId);
    assert.equal(halted.complete, false);
    assert.equal(halted.steps[0]!.code, 'object_drift');
    assert.equal((await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))).ContentType, 'application/json');

    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    const head = await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }));
    assert.equal(head.ContentType, 'text/plain');
    assert.equal(await (await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }))).Body!.transformToString(), 'v1');
    await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }));
  });

  it('s3.acl without an after_state receipt halts with acl_drift under onDrift halt', async () => {
    const runId = rid('aclmissing');
    const bucket = sp.config.s3.defaultBucket;
    const live = await sp.infra.s3.send(new GetBucketAclCommand({ Bucket: bucket }));
    // Prior ACL differs from the live one, and the agent's ACL was never recorded (crash before completeAction).
    const grants = [...(live.Grants ?? []), { Grantee: { Type: 'Group', URI: 'http://acs.amazonaws.com/groups/global/AuthenticatedUsers' }, Permission: 'READ' }];
    const snap = await recordAction(infra.pool, {
      runId, actionType: 's3.acl', target: `s3://${bucket}`, status: 'pending', request: { acl: 'private' },
      beforeState: { bucket, owner: live.Owner ?? { ID: 'owner' }, grants, objects: [] }, rowsAffected: 1, amountCents: 0,
    });
    // A crashed process (stale pending row), not an in-flight one.
    const rep = await withInflightWindow(0, () => sp.revert(runId));
    assert.equal(rep.complete, false);
    assert.equal(rep.steps[0]!.code, 'acl_drift');
    assert.equal((await snapshot(snap.id)).status, 'revert_failed');
    assert.ok((await sp.revert(runId, { skipStepIds: [snap.id] })).complete, 'an operator can acknowledge and skip it');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(e) Slack retraction through the recorded delivery backend', () => {
  const slackTs = () => `${Math.floor(Date.now() / 1000)}.${String(Math.floor(Math.random() * 1e6)).padStart(6, '0')}`;
  const sinkRow = (ts: string, runId: string) =>
    infra.pool.query(`INSERT INTO rollikey_slack_sink (ts, channel, text, run_id) VALUES ($1, 'ops', 'hello', $2)`, [ts, runId]);

  it('a direct post sent by the bot fails closed (slack_not_configured) when SLACK_BOT_TOKEN is unset; the sink is never touched', async () => {
    const runId = rid('botpost');
    const ts = slackTs();
    await sinkRow(ts, runId); // a sink row that must NOT be mistaken for the bot's message
    const snap = await recordAction(infra.pool, { runId, actionType: 'slack.post', target: '#ops', status: 'pending', request: {}, beforeState: { channel: 'ops', mode: 'direct' }, rowsAffected: 1, amountCents: 0 });
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'applied', after_state = $2 WHERE id = $1`,
      [snap.id, JSON.stringify({ mode: 'direct', channel: 'ops', channelId: 'C0123', ts, backend: 'bot' })]);
    const rep = await sp.revert(runId);
    assert.equal(rep.complete, false);
    assert.equal(rep.steps[0]!.code, 'slack_not_configured');
    const { rows } = await infra.pool.query('SELECT deleted FROM rollikey_slack_sink WHERE ts = $1', [ts]);
    assert.equal(rows[0].deleted, false);
  });

  it('a released airlock post records its backend; a bot-delivered one fails closed, a sink one is deleted exactly once', async () => {
    const runId = rid('botqueue');
    const ts = slackTs();
    const { rows: q } = await infra.pool.query<{ id: string }>(
      `INSERT INTO rollikey_slack_queue (run_id, status, channel, text, reason, release_at, released_at, message_ts, message_channel, delivery_backend)
       VALUES ($1, 'released', 'ops', '@here hi', 'broadcast', now(), now(), $2, 'C0123', 'bot') RETURNING id`, [runId, ts]);
    const snap = await recordAction(infra.pool, { runId, actionType: 'slack.post', target: '#ops', status: 'pending', request: {}, beforeState: { channel: 'ops', mode: 'airlock' }, rowsAffected: 1, amountCents: 0 });
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'applied', after_state = $2 WHERE id = $1`,
      [snap.id, JSON.stringify({ mode: 'airlock', queueId: q[0]!.id, channel: 'ops' })]);
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'slack_not_configured');

    // The real airlock path stores the backend it delivered through.
    const sinkRun = rid('sinkqueue');
    const held = await sp.slackPost({ runId: sinkRun, channel: 'ops', text: '@here deploy done' });
    assert.equal(held.status, 'held');
    assert.equal(await sp.slack.releaseNow((held as { id: string }).id), 'released');
    const { rows: rel } = await infra.pool.query('SELECT delivery_backend, message_ts FROM rollikey_slack_queue WHERE id = $1', [(held as { id: string }).id]);
    assert.equal(rel[0].delivery_backend, 'sink');
    const ok = await sp.revert(sinkRun);
    assert.ok(ok.complete, JSON.stringify(ok.steps));
    assert.equal((await infra.pool.query('SELECT deleted FROM rollikey_slack_sink WHERE ts = $1', [rel[0].message_ts])).rows[0].deleted, true);
  });

  it('a sink receipt whose sink row is missing halts (rowCount must be exactly 1)', async () => {
    const runId = rid('sinkgone');
    const snap = await recordAction(infra.pool, { runId, actionType: 'slack.post', target: '#ops', status: 'pending', request: {}, beforeState: { channel: 'ops', mode: 'direct' }, rowsAffected: 1, amountCents: 0 });
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'applied', after_state = $2 WHERE id = $1`,
      [snap.id, JSON.stringify({ mode: 'direct', channel: 'ops', channelId: 'ops', ts: `${slackTs()}999`, backend: 'sink' })]);
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'sink_message_missing');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(f) migration 005', () => {
  it('fences legacy runs whose airlock email or Slack post was cancelled (idempotent)', async () => {
    const emailRun = rid('legacy_mail');
    const slackRun = rid('legacy_slack');
    await infra.pool.query(
      `INSERT INTO rollikey_airlock_queue (run_id, status, from_address, to_addresses, subject, text_body, release_at, cancelled_at)
       VALUES ($1, 'cancelled', 'y@example.test', ARRAY['x@example.test'], 's', 't', now(), now())`, [emailRun]);
    await infra.pool.query(
      `INSERT INTO rollikey_slack_queue (run_id, status, channel, text, reason, release_at) VALUES ($1, 'cancelled', 'ops', 'x', 'r', now())`, [slackRun]);
    const sql = readFileSync(new URL('../migrations/005_v013_final.sql', import.meta.url), 'utf8');
    await infra.pool.query(sql);
    await infra.pool.query(sql);
    const { rows } = await infra.pool.query('SELECT run_id FROM rollikey_runs WHERE run_id = ANY($1) ORDER BY run_id', [[emailRun, slackRun]]);
    assert.deepEqual(rows.map((r) => r.run_id).sort(), [emailRun, slackRun].sort());
  });
});

// ---------------------------------------------------------------------------------------------
describe('(g) Stripe Connect account scope and zero-fee guard', () => {
  const ACCOUNT = 'acct_v013connect';
  for (const feeBps of [0, 50]) {
    it(`Connect at ${feeBps} bps: captured hold + partial refund reverts to $0.00 net, every call on the connected account`, async () => {
      const fk = new FakeStripe();
      const csp = createRollikey({
        infra: { ...infra, stripe: fk.asStripe(), close: async () => {} },
        config: { ...baseConfig, stripeConnect: { feeBps, account: ACCOUNT } },
        log: () => {},
      });
      const runId = rid(`connect${feeBps}`);
      const customer = (await fk.customers.create({}, { stripeAccount: ACCOUNT })).id;
      const hold = await csp.authorizeHold({ runId, amountCents: 10_000, customerId: customer, paymentMethodId: 'pm_connect' });
      assert.equal(hold.status, 'applied');
      const cap = await csp.captureHolds(runId);
      assert.equal(cap.totalFeeCents, feeBps ? 50 : 0);
      const piId = (hold as { paymentIntentId: string }).paymentIntentId;
      const refund = await csp.refund({ runId, paymentIntentId: piId, amountCents: 2_000 });
      assert.equal(refund.status, 'applied');
      assert.equal((await snapshotsOf(runId))[1]!.before_state && ((await snapshotsOf(runId))[1]!.before_state as { stripeAccount?: string }).stripeAccount, ACCOUNT);
      assert.equal(fk.customerNetCents(customer), 8_000);

      const rep = await csp.revert(runId);
      assert.ok(rep.complete, JSON.stringify(rep.steps));
      assert.equal(fk.customerNetCents(customer), 0, 'customer ends at $0.00 net');
      assert.equal(fk.accountNetCents(ACCOUNT), 0, 'connected account ends at $0.00 net');
      assert.equal(fk.platformFeeNetCents(ACCOUNT), 0, 'the platform keeps no fee');

      const unscoped = fk.calls.filter((c) => c.opts?.stripeAccount !== ACCOUNT);
      assert.deepEqual(unscoped.map((c) => c.op), [], 'no call ever reached the platform account');
      const refunds = fk.calls.filter((c) => c.op === 'refunds.create');
      const holdRefund = refunds.find((c) => c.params.metadata?.rollikey_reverses_hold && !c.params.metadata?.rollikey_reverses_recharge)!;
      const rechargeRefund = refunds.find((c) => c.params.metadata?.rollikey_reverses_recharge)!;
      assert.equal(Boolean(holdRefund.params.refund_application_fee), feeBps > 0, 'the fee is refunded only when one was taken');
      // The re-charge took back the fee share the agent's refund returned, so its refund returns it again.
      assert.equal(Boolean(rechargeRefund.params.refund_application_fee), feeBps > 0, 'a re-charge refund returns the fee share it took');
    });
  }

  it('FakeStripe scopes customers per account: a platform customer cannot be charged on a connected account', async () => {
    const fk = new FakeStripe();
    const pay = fk.seedPayment(5_000);
    await assert.rejects(fk.paymentIntents.create({ amount: 100, currency: 'usd', customer: pay.pi.customer }, { stripeAccount: ACCOUNT }), /No such customer/);
    await assert.rejects(fk.paymentIntents.retrieve(pay.pi.id, {}, { stripeAccount: ACCOUNT }), /No such object/);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(h) in-flight LIFO hold for S3 / GitHub and partial S3 delete receipts', () => {
  it('seq 1 applied + seq 2 GitHub PATCH in flight: revert halts on in_flight, then restores all the way back to the original', async () => {
    assert.equal(process.env.ROLLIKEY_INFLIGHT_WINDOW_MS, undefined, 'default 60s window');
    const runId = rid('inflight_gh');
    const repo = sp.config.github.defaultRepo;
    const n = 11;
    const original = await sp.github.readItem(repo, n, 'issue');
    assert.equal((await sp.updateIssues({ runId, numbers: [n], patch: { title: `seq1 ${runId}` } })).status, 'applied');

    const realFetch = globalThis.fetch;
    const reached = latch();
    const gate = latch();
    let gated = false;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if (!gated && init?.method === 'PATCH' && String(input).endsWith(`/issues/${n}`)) { gated = true; reached.open(); await gate.p; }
      return realFetch(input, init);
    }) as typeof fetch;
    try {
      const seq2 = sp.updateIssues({ runId, numbers: [n], patch: { title: `seq2 ${runId}` } });
      seq2.catch(() => {});
      await reached.p;
      const first = await sp.revert(runId);
      assert.equal(first.complete, false);
      assert.equal(first.steps.length, 1, 'LIFO stopped at seq 2');
      assert.equal(first.steps[0]!.seq, 2);
      assert.equal(first.steps[0]!.code, 'in_flight');
      assert.deepEqual(first.remaining, [2, 1]);
      const [s1, s2] = await snapshotsOf(runId);
      assert.equal(s1!.status, 'applied', 'seq 1 was not reverted underneath the in-flight call');
      assert.equal(s2!.status, 'pending', 'the in-flight row is left untouched');
      assert.equal((await sp.github.readItem(repo, n, 'issue')).title, `seq1 ${runId}`);

      gate.open();
      await assert.rejects(seq2, code('late_side_effect'));
    } finally {
      gate.open();
      globalThis.fetch = realFetch;
    }
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, `seq2 ${runId}`);
    const retry = await sp.revert(runId);
    assert.ok(retry.complete, JSON.stringify(retry.steps));
    assert.deepEqual(retry.steps.map((s) => s.seq), [2, 1]);
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, original.title, 'back to the value before seq 1');
  });

  it('a stale pending S3 row (past the window) is restored as before', async () => {
    const runId = rid('stale_s3');
    const snap = await recordAction(infra.pool, {
      runId, actionType: 's3.put', target: 's3://x/y', status: 'pending', request: {},
      beforeState: { bucket: sp.config.s3.defaultBucket, objects: [{ key: `t/${runId}/never.txt`, existed: false }] }, rowsAffected: 1, amountCents: 0,
    });
    const young = await sp.revert(runId);
    assert.equal(young.steps[0]!.code, 'in_flight');
    assert.equal((await snapshot(snap.id)).status, 'pending');
    await infra.pool.query(`UPDATE rollikey_snapshots SET created_at = now() - interval '2 minutes' WHERE id = $1`, [snap.id]);
    const stale = await sp.revert(runId);
    assert.ok(stale.complete, JSON.stringify(stale.steps));
    assert.equal(stale.steps[0]!.compensation?.type, 's3_put_reverted');
  });

  it('a partially failed DeleteObjects stores the deleted keys as a receipt, and revert restores exactly those', async () => {
    const runId = rid('partial_del');
    const bucket = sp.config.s3.defaultBucket;
    const [gone, kept] = [`t/${runId}/gone.txt`, `t/${runId}/kept.txt`];
    const s3 = sp.infra.s3 as unknown as { send: (...a: unknown[]) => Promise<unknown> };
    await sp.infra.s3.send(new PutObjectCommand({ Bucket: bucket, Key: gone, Body: 'gone-bytes', ContentType: 'text/plain' }));
    await sp.infra.s3.send(new PutObjectCommand({ Bucket: bucket, Key: kept, Body: 'kept-bytes', ContentType: 'text/plain' }));
    const origSend = s3.send;
    s3.send = async function (this: unknown, cmd: unknown, ...rest: unknown[]) {
      if (cmd instanceof DeleteObjectsCommand && cmd.input.Delete?.Objects?.some((o) => o.Key === gone)) {
        await origSend.call(this, new DeleteObjectCommand({ Bucket: bucket, Key: gone }));
        return { Errors: [{ Key: kept, Code: 'AccessDenied', Message: 'Access Denied' }] };
      }
      return origSend.call(this, cmd, ...rest);
    };
    try {
      await assert.rejects(sp.deleteObjects({ runId, keys: [gone, kept] }), /S3 delete errors/);
    } finally {
      s3.send = origSend;
    }
    const [row] = await snapshotsOf(runId);
    assert.equal(row!.status, 'pending');
    assert.deepEqual(row!.after_state, { bucket, deleted: [gone], failed: [kept] });
    // S3 confirmed the agent never deleted `kept`: a later edit to it by someone else is not drift to undo.
    await sp.infra.s3.send(new PutObjectCommand({ Bucket: bucket, Key: kept, Body: 'their-bytes', ContentType: 'text/plain' }));

    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.steps[0]!.compensation?.restored, [gone]);
    assert.deepEqual(rep.steps[0]!.compensation?.unchanged, [kept]);
    assert.deepEqual(rep.steps[0]!.compensation?.notDeleted, [kept]);
    assert.equal(await (await sp.infra.s3.send(new GetObjectCommand({ Bucket: bucket, Key: gone }))).Body!.transformToString(), 'gone-bytes');
    assert.equal(await (await sp.infra.s3.send(new GetObjectCommand({ Bucket: bucket, Key: kept }))).Body!.transformToString(), 'their-bytes');
    for (const k of [gone, kept]) await sp.infra.s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: k }));
  });
});

// ---------------------------------------------------------------------------------------------
describe('(i) definitive 4xx rejections vs unresolved S3 / GitHub calls, and Connect full refunds', () => {
  /** An S3 SDK service error as the AWS SDK v3 throws it. */
  const s3Error = (status: number, name: string, attempts = 1) =>
    Object.assign(new Error(`${name} (HTTP ${status})`), { name, $metadata: { httpStatusCode: status, attempts } });
  /** Replace S3Client.send for the duration of fn: `fail` returns the error to throw for a command, or null. */
  async function withS3Failure<T>(fail: (cmd: unknown) => Error | null, fn: () => Promise<T>): Promise<T> {
    const s3 = sp.infra.s3 as unknown as { send: (...a: unknown[]) => Promise<unknown> };
    const orig = s3.send;
    s3.send = async function (this: unknown, cmd: unknown, ...rest: unknown[]) {
      const e = fail(cmd);
      if (e) throw e;
      return orig.call(this, cmd, ...rest);
    };
    try { return await fn(); } finally { s3.send = orig; }
  }
  /** Replace fetch for PATCHes of one sandbox issue for the duration of fn. */
  async function withIssuePatch<T>(n: number, respond: () => Promise<Response>, fn: () => Promise<T>): Promise<T> {
    const realFetch = globalThis.fetch;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if (init?.method === 'PATCH' && String(input).endsWith(`/issues/${n}`)) return respond();
      return realFetch(input, init);
    }) as typeof fetch;
    try { return await fn(); } finally { globalThis.fetch = realFetch; }
  }
  const timeout = async (): Promise<Response> => { throw new DOMException('The operation was aborted due to timeout', 'TimeoutError'); };
  const tierOf = async (t: string) => (await infra.pool.query<{ tier: string }>(`SELECT tier FROM ${t} WHERE id = 1`)).rows[0]!.tier;
  async function updatedTable(runId: string): Promise<string> {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, tier TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'gold')`);
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { tier: 'free' } })).status, 'applied');
    return t;
  }

  it('pg.update, then a 403-rejected s3.put and a 400-rejected s3.acl: both are failed and revert completes at once (no in_flight)', async () => {
    assert.equal(process.env.ROLLIKEY_INFLIGHT_WINDOW_MS, undefined, 'default 60s window');
    const runId = rid('rej_s3');
    const bucket = sp.config.s3.defaultBucket;
    const key = `t/${runId}/denied.txt`;
    const t = await updatedTable(runId);
    await withS3Failure(
      (cmd) => (cmd instanceof PutObjectCommand && cmd.input.Key === key ? s3Error(403, 'AccessDenied')
        : cmd instanceof PutBucketAclCommand && cmd.input.Bucket === bucket ? s3Error(400, 'MalformedACLError') : null),
      async () => {
        await assert.rejects(sp.putObject({ runId, key, body: 'never written' }), /AccessDenied/);
        await assert.rejects(sp.setBucketAcl({ runId, acl: 'private' }), /MalformedACLError/);
      },
    );
    const rows = await snapshotsOf(runId);
    assert.deepEqual(rows.map((r) => [r.action_type, r.status]), [['pg.update', 'applied'], ['s3.put', 'failed'], ['s3.acl', 'failed']]);
    assert.equal(rows[1]!.after_state, null);

    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.steps.map((s) => s.actionType), ['pg.update'], 'the rejected S3 calls are skipped, nothing halts');
    assert.equal(await tierOf(t), 'gold');
    await assert.rejects(sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key })));
  });

  it('a 503, or a 403 that only came after an SDK retry, leaves s3.put pending with no receipt: revert halts on in_flight', async () => {
    for (const err of [s3Error(503, 'SlowDown', 3), s3Error(403, 'AccessDenied', 2)]) {
      const runId = rid('unres_s3');
      const key = `t/${runId}/unknown.txt`;
      const t = await updatedTable(runId);
      await withS3Failure((cmd) => (cmd instanceof PutObjectCommand && cmd.input.Key === key ? err : null), async () => {
        await assert.rejects(sp.putObject({ runId, key, body: 'outcome unknown' }), new RegExp(err.name));
      });
      const [, put] = await snapshotsOf(runId);
      assert.equal(put!.status, 'pending');
      assert.equal(put!.after_state, null);
      const rep = await sp.revert(runId);
      assert.equal(rep.complete, false);
      assert.equal(rep.steps[0]!.code, 'in_flight', err.name);
      assert.equal(await tierOf(t), 'free', 'the earlier pg.update is not reverted underneath it');
      assert.ok((await withInflightWindow(0, () => sp.revert(runId))).complete, 'past the window it reverts as before');
      assert.equal(await tierOf(t), 'gold');
    }
  });

  it('a put whose ledger update fails after S3 wrote the object keeps the ETag / Content-Type receipt on the pending row', async () => {
    const runId = rid('put_receipt');
    const bucket = sp.config.s3.defaultBucket;
    const key = `t/${runId}/written.txt`;
    const pool = infra.pool as unknown as { query: (...a: unknown[]) => Promise<unknown> };
    const origQuery = pool.query;
    let failed = false;
    pool.query = function (this: unknown, ...a: unknown[]) {
      if (!failed && typeof a[0] === 'string' && a[0].includes(`SET status = 'applied'`)) {
        failed = true;
        return Promise.reject(Object.assign(new Error('connection terminated unexpectedly'), { code: '57P01' }));
      }
      return origQuery.apply(this, a);
    };
    try {
      await assert.rejects(sp.putObject({ runId, key, body: 'agent', contentType: 'text/plain' }), /connection terminated/);
    } finally {
      pool.query = origQuery;
    }
    assert.ok(failed);
    const [row] = await snapshotsOf(runId);
    assert.equal(row!.status, 'pending');
    const after = row!.after_state as { etag: string; contentType: string; key: string };
    assert.equal(after.key, key);
    assert.equal(after.contentType, 'text/plain');
    assert.equal(after.etag, String((await sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))).ETag).replace(/"/g, ''));
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.steps[0]!.compensation?.removed, [key]);
  });

  it('GitHub: a timeout on item 1 keeps after_state NULL (in_flight hold); a 404 on item 1 marks the row failed (immediate revert)', async () => {
    const repo = sp.config.github.defaultRepo;
    const n = 10;
    const original = await sp.github.readItem(repo, n, 'issue');

    const slow = rid('gh_timeout');
    const t1 = await updatedTable(slow);
    await withIssuePatch(n, timeout, async () => {
      await assert.rejects(sp.updateIssues({ runId: slow, numbers: [n], patch: { title: `timeout ${slow}` } }), /timeout/);
    });
    const [, pending] = await snapshotsOf(slow);
    assert.equal(pending!.status, 'pending');
    assert.equal(pending!.after_state, null, 'no receipt: the request may still land');
    const held = await sp.revert(slow);
    assert.equal(held.complete, false);
    assert.equal(held.steps[0]!.code, 'in_flight');
    assert.deepEqual(held.remaining, [2, 1]);
    assert.equal(await tierOf(t1), 'free');
    assert.ok((await withInflightWindow(0, () => sp.revert(slow))).complete);
    assert.equal(await tierOf(t1), 'gold');

    const gone = rid('gh_404');
    const t2 = await updatedTable(gone);
    await withIssuePatch(n, async () => new Response(JSON.stringify({ message: 'Not Found' }), { status: 404 }), async () => {
      await assert.rejects(sp.updateIssues({ runId: gone, numbers: [n], patch: { title: `404 ${gone}` } }), /404/);
    });
    const [, failed] = await snapshotsOf(gone);
    assert.equal(failed!.status, 'failed');
    const rep = await sp.revert(gone);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.steps.map((s) => s.actionType), ['pg.update']);
    assert.equal(await tierOf(t2), 'gold');
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, original.title);
  });

  it('GitHub partial failure: the receipt lists completed + attempted items, and revert never touches an item that was never sent', async () => {
    const runId = rid('gh_partial');
    const repo = sp.config.github.defaultRepo;
    const [a, b, c] = [10, 12, 8];
    const originals = await Promise.all([a, b, c].map((n) => sp.github.readItem(repo, n, 'issue')));
    await withIssuePatch(b, async () => new Response(JSON.stringify({ message: 'Server Error' }), { status: 502 }), async () => {
      await assert.rejects(sp.updateIssues({ runId, numbers: [a, b, c], patch: { title: `partial ${runId}` } }), /502/);
    });
    const [row] = await snapshotsOf(runId);
    assert.equal(row!.status, 'pending');
    const after = row!.after_state as { items: { number: number }[]; attempted: number[]; partial: boolean; inFlight: boolean };
    assert.deepEqual(after.items.map((i) => i.number), [a]);
    assert.deepEqual(after.attempted, [a, b]);
    assert.equal(after.partial, true);
    assert.equal(after.inFlight, true, 'a 5xx may still land');
    // Someone else edits the never-sent item afterwards: it is not the agent's change to undo.
    const theirs = `someone else ${runId}`;
    await infra.pool.query(`UPDATE sandbox_gh_items SET title = $1 WHERE repo = $2 AND kind = 'issue' AND number = $3`, [theirs, repo, c]);
    try {
      // Past the in-flight window (the 5xx request can no longer land).
      const rep = await withInflightWindow(0, () => sp.revert(runId));
      assert.ok(rep.complete, JSON.stringify(rep.steps));
      assert.deepEqual(rep.steps[0]!.compensation?.restored, [a]);
      assert.deepEqual(rep.steps[0]!.compensation?.unchanged, [b]);
      assert.deepEqual(rep.steps[0]!.compensation?.notAttempted, [c]);
      assert.equal((await sp.github.readItem(repo, a, 'issue')).title, originals[0]!.title);
      assert.equal((await sp.github.readItem(repo, c, 'issue')).title, theirs);
    } finally {
      await infra.pool.query(`UPDATE sandbox_gh_items SET title = $1 WHERE repo = $2 AND kind = 'issue' AND number = $3`, [originals[2]!.title, repo, c]);
    }
  });

  it('Connect at 50 bps: captured hold + 100% in-run refund returns the application fee; revert nets customer and connected account to $0.00', async () => {
    const ACCOUNT = 'acct_v013full';
    const fk = new FakeStripe();
    const csp = createRollikey({
      infra: { ...infra, stripe: fk.asStripe(), close: async () => {} },
      config: { ...baseConfig, stripeConnect: { feeBps: 50, account: ACCOUNT } },
      log: () => {},
    });
    const runId = rid('connectfull');
    const customer = (await fk.customers.create({}, { stripeAccount: ACCOUNT })).id;
    const hold = await csp.authorizeHold({ runId, amountCents: 10_000, customerId: customer, paymentMethodId: 'pm_connect' });
    assert.equal(hold.status, 'applied');
    assert.equal((await csp.captureHolds(runId)).totalFeeCents, 50);
    assert.equal(fk.accountNetCents(ACCOUNT), 9_950, 'connected account received $100 less the $0.50 fee');
    const piId = (hold as { paymentIntentId: string }).paymentIntentId;

    const refund = await csp.refund({ runId, paymentIntentId: piId }); // the full $100
    assert.equal(refund.status, 'applied');
    const agentRefund = fk.calls.find((c) => c.op === 'refunds.create')!;
    assert.equal(agentRefund.params.amount, 10_000);
    assert.equal(agentRefund.params.refund_application_fee, true, 'the fee is returned with the refund');
    assert.equal(fk.customerNetCents(customer), 0);
    assert.equal(fk.accountNetCents(ACCOUNT), 0, 'the connected account is not left $0.50 short');
    assert.equal(fk.platformFeeNetCents(ACCOUNT), 0);

    const rep = await csp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.steps.map((s) => s.compensation?.type), ['recharged', 'captured_hold_refunded']);
    assert.equal(rep.steps[1]!.compensation?.rechargeRefundedCents, 10_000);
    assert.equal(fk.customerNetCents(customer), 0, 'customer ends at $0.00 net');
    assert.equal(fk.accountNetCents(ACCOUNT), 0, 'connected account ends at $0.00 net');
    assert.equal(fk.platformFeeNetCents(ACCOUNT), 0, 'the platform keeps no fee');
    assert.deepEqual(fk.calls.filter((c) => c.opts?.stripeAccount !== ACCOUNT).map((c) => c.op), [], 'every call on the connected account');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(j) late writes reopen earlier steps; fenced receipts; idempotent re-restore', () => {
  it('A -> B -> C: C lands after a post-window revert; seq 1 is reopened and the retry walks C -> B -> A', async () => {
    const runId = rid('abc');
    const repo = sp.config.github.defaultRepo;
    const n = 6;
    const A = (await sp.github.readItem(repo, n, 'issue')).title;
    const [B, C] = [`B ${runId}`, `C ${runId}`];
    assert.equal((await sp.updateIssues({ runId, numbers: [n], patch: { title: B } })).status, 'applied');

    const realFetch = globalThis.fetch;
    const reached = latch();
    const gate = latch();
    let gated = false;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if (!gated && init?.method === 'PATCH' && String(input).endsWith(`/issues/${n}`)) { gated = true; reached.open(); await gate.p; }
      return realFetch(input, init);
    }) as typeof fetch;
    try {
      const seq2 = sp.updateIssues({ runId, numbers: [n], patch: { title: C } });
      seq2.catch(() => {});
      await reached.p;
      // Past the in-flight window the receiptless seq 2 is treated as stale: it finds B (its own
      // Before State, "unchanged"), and seq 1 puts A back. Then C lands.
      const first = await withInflightWindow(0, () => sp.revert(runId));
      assert.ok(first.complete, JSON.stringify(first.steps));
      assert.deepEqual(first.steps.map((s) => s.seq), [2, 1]);
      assert.equal((await sp.github.readItem(repo, n, 'issue')).title, A);
      gate.open();
      await assert.rejects(seq2, code('late_side_effect'));
    } finally {
      gate.open();
      globalThis.fetch = realFetch;
    }
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, C);
    const [s1, s2] = await snapshotsOf(runId);
    assert.equal(s2!.status, 'revert_failed');
    assert.equal(s2!.error, LATE_SIDE_EFFECT);
    assert.equal(s1!.status, 'revert_failed', 'the earlier reverted step is reopened');
    assert.equal(s1!.error, REOPENED_BY_LATE_SIDE_EFFECT);

    const retry = await sp.revert(runId);
    assert.ok(retry.complete, JSON.stringify(retry.steps));
    assert.deepEqual(retry.steps.map((s) => s.seq), [2, 1]);
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, A, 'back to A, not stranded at B');
  });

  it('a receipt on a pending row of a fenced run flips it to revert_failed and throws; an unfenced one stays pending', async () => {
    const mk = (runId: string) => recordAction(infra.pool, {
      runId, actionType: 's3.put', target: 's3://x/y', status: 'pending', request: {},
      beforeState: { bucket: 'x', objects: [{ key: 'y', existed: false }] }, rowsAffected: 1, amountCents: 0,
    });
    const open = await mk(rid('unfenced'));
    await noteActionError(infra.pool, open.id, 'ledger blip', { etag: 'e1' });
    assert.equal((await snapshot(open.id)).status, 'pending');
    assert.deepEqual((await snapshot(open.id)).after_state, { etag: 'e1' });

    const fencedRun = rid('fenced');
    const fenced = await mk(fencedRun);
    await infra.pool.query('INSERT INTO rollikey_runs (run_id) VALUES ($1)', [fencedRun]);
    await assert.rejects(noteActionError(infra.pool, fenced.id, 'ledger blip', { etag: 'e2' }), code('late_side_effect'));
    const row = await snapshot(fenced.id);
    assert.equal(row.status, 'revert_failed');
    assert.equal(row.error, LATE_SIDE_EFFECT);
    assert.deepEqual(row.after_state, { etag: 'e2' });
  });

  it('re-running an already restored pg.update / pg.delete under onDrift halt is a no-op, not drift', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, tier TEXT, note TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'gold', 'a'), (2, 'gold', 'b')`);
    const runId = rid('idem');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { tier: 'free' } })).status, 'applied');
    assert.equal((await sp.deleteRows({ runId, table: t, where: { id: 2 } })).status, 'applied');
    // Someone (an earlier interrupted revert) already put both rows back.
    await infra.pool.query(`UPDATE ${t} SET tier = 'gold' WHERE id = 1`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (2, 'gold', 'b')`);
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.steps.map((s) => s.compensation?.alreadyRestored), [[2], [1]]);
  });

  it('prepare() failing before an unclaimed receiptless pending S3 row is reached leaves it pending (no revert_failed)', async () => {
    const runId = rid('prep');
    const snap = await recordAction(infra.pool, {
      runId, actionType: 's3.put', target: 's3://x/y', status: 'pending', request: {},
      beforeState: { bucket: sp.config.s3.defaultBucket, objects: [{ key: `t/${runId}/never.txt`, existed: false }] }, rowsAffected: 1, amountCents: 0,
    });
    await infra.pool.query(`UPDATE rollikey_snapshots SET created_at = now() - interval '2 minutes' WHERE id = $1`, [snap.id]);
    const broken = createRollikey({
      infra: { ...infra, stripe: fake.asStripe(), close: async () => {} },
      config: { ...baseConfig, s3: { ...baseConfig.s3, defaultBucket: 'INVALID_bucket_name' } },
      log: () => {},
    });
    const rep = await broken.revert(runId);
    assert.equal(rep.complete, false);
    assert.notEqual(rep.steps[0]!.code, 'in_flight', 'halted by prepare(), not by the in-flight hold');
    assert.equal((await snapshot(snap.id)).status, 'pending', 'still pending: the next revert evaluates it afresh');
    assert.ok((await sp.revert(runId)).complete);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(k) Postgres lock-first guards, type drift, trigger read-back, ordered overwrite', () => {
  it('a column narrowed after the snapshot (numeric(6,2) -> numeric(6,1)) halts the restore with schema_drift', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, amount NUMERIC(6,2))`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 12.34)`);
    const runId = rid('narrow');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { amount: 99.99 } })).status, 'applied');
    assert.deepEqual((await snapshotsOf(runId))[0]!.column_types, { id: 'bigint', amount: 'numeric(6,2)' });
    await infra.pool.query(`ALTER TABLE ${t} ALTER COLUMN amount TYPE NUMERIC(6,1)`);
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'schema_drift');
    assert.match(rep.steps[0]!.error!, /amount \(numeric\(6,2\) -> numeric\(6,1\)\)/);
    assert.equal((await infra.pool.query(`SELECT amount::text AS a FROM ${t} WHERE id = 1`)).rows[0].a, '100.0', 'nothing was written');
  });

  it('a BEFORE UPDATE trigger that suppresses the restored value fails closed (restore_verification_failed) and rolls back', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, tier TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'gold')`);
    const runId = rid('trig');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { tier: 'free' } })).status, 'applied');
    await infra.pool.query(`CREATE FUNCTION ${t}_keep() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.tier := OLD.tier; RETURN NEW; END $$`);
    await infra.pool.query(`CREATE TRIGGER keep BEFORE UPDATE ON ${t} FOR EACH ROW EXECUTE FUNCTION ${t}_keep()`);
    try {
      const rep = await sp.revert(runId);
      assert.equal(rep.complete, false);
      assert.equal(rep.steps[0]!.code, 'restore_verification_failed');
      assert.equal((await snapshotsOf(runId))[0]!.status, 'revert_failed');
      assert.equal((await infra.pool.query(`SELECT tier FROM ${t} WHERE id = 1`)).rows[0].tier, 'free');
    } finally {
      await infra.pool.query(`DROP TRIGGER keep ON ${t}`);
      await infra.pool.query(`DROP FUNCTION ${t}_keep()`);
    }
    assert.ok((await sp.revert(runId)).complete, 'once the trigger is gone the retry restores it');
    assert.equal((await infra.pool.query(`SELECT tier FROM ${t} WHERE id = 1`)).rows[0].tier, 'gold');
  });

  it('a BEFORE UPDATE trigger that skips the agent\'s row makes the mutation roll back (row_count_mismatch)', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, tier TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'gold')`);
    await infra.pool.query(`CREATE FUNCTION ${t}_skip() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$`);
    await infra.pool.query(`CREATE TRIGGER skip BEFORE UPDATE ON ${t} FOR EACH ROW EXECUTE FUNCTION ${t}_skip()`);
    const runId = rid('skip');
    try {
      await assert.rejects(sp.updateRows({ runId, table: t, where: { id: 1 }, set: { tier: 'free' } }), code('row_count_mismatch'));
      assert.equal((await snapshotsOf(runId)).length, 0, 'no snapshot of a change that did not happen');
    } finally {
      await infra.pool.query(`DROP TRIGGER skip ON ${t}`);
      await infra.pool.query(`DROP FUNCTION ${t}_skip()`);
    }
  });

  it('mixed pg.delete overwrite: the re-created row is UPDATEd back first, freeing the unique email the missing row is re-inserted with', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, email TEXT NOT NULL UNIQUE)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'a@x.test'), (2, 'b@x.test')`);
    const runId = rid('swap');
    assert.equal((await sp.deleteRows({ runId, table: t, where: { id: { op: 'in', value: [1, 2] } } })).status, 'applied');
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'b@x.test')`); // someone re-created id 1 with row 2's email
    const halted = await sp.revert(runId);
    assert.equal(halted.steps[0]!.code, 'row_drift');
    const rep = await sp.revert(runId, { onDrift: 'overwrite' });
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    const { rows } = await infra.pool.query(`SELECT id::int AS id, email FROM ${t} ORDER BY id`);
    assert.deepEqual(rows, [{ id: 1, email: 'a@x.test' }, { id: 2, email: 'b@x.test' }]);
  });

  it('partitioned tables, partitions and INHERITS parents / children are refused (unsupported_table_kind)', async () => {
    const parent = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, v TEXT) PARTITION BY RANGE (id)`);
    const part = await table((n) => `CREATE TABLE ${n} PARTITION OF ${parent} FOR VALUES FROM (0) TO (100)`);
    const base = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, v TEXT)`);
    const child = await table((n) => `CREATE TABLE ${n} (extra INT) INHERITS (${base})`);
    await infra.pool.query(`INSERT INTO ${parent} VALUES (1, 'p')`);
    await infra.pool.query(`INSERT INTO ${child} (id, v) VALUES (1, 'c')`);
    for (const t of [parent, part, base, child]) {
      await assert.rejects(sp.updateRows({ runId: rid('kind'), table: t, where: { id: 1 }, set: { v: 'x' } }), code('unsupported_table_kind'), t);
      await assert.rejects(sp.deleteRows({ runId: rid('kind'), table: t, where: { id: 1 } }), code('unsupported_table_kind'), t);
    }
    assert.equal((await infra.pool.query(`SELECT v FROM ${child} WHERE id = 1`)).rows[0].v, 'c');
  });

  it('an array whose lower bound is not 1 is refused before it is snapshotted (lossy_snapshot)', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, tags TEXT[], tier TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, '[0:1]={a,b}', 'gold'), (2, '{a,b}', 'gold')`);
    await assert.rejects(sp.updateRows({ runId: rid('arr'), table: t, where: { id: 1 }, set: { tier: 'free' } }), code('lossy_snapshot'));
    assert.equal((await sp.updateRows({ runId: rid('arr'), table: t, where: { id: 2 }, set: { tier: 'free' } })).status, 'applied');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(l) S3 Cache-Control drift and Slack sink dedup', () => {
  it('s3.put: a Cache-Control-only rewrite (same bytes, metadata, Content-Type) halts with object_drift; overwrite reverts it', async () => {
    const runId = rid('cc');
    const bucket = sp.config.s3.defaultBucket;
    const key = `t/${runId}/cached.txt`;
    const put = await sp.putObject({ runId, key, body: 'agent', contentType: 'text/plain', cacheControl: 'max-age=60' });
    assert.equal(put.status, 'applied');
    const after = (await snapshotsOf(runId))[0]!.after_state as { cacheControl: string; contentType: string; etag: string };
    assert.equal(after.cacheControl, 'max-age=60');
    assert.equal(after.contentType, 'text/plain');
    await sp.infra.s3.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'agent', ContentType: 'text/plain', CacheControl: 'no-store' }));
    assert.equal(String((await sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))).ETag).replace(/"/g, ''), after.etag, 'same bytes');
    const halted = await sp.revert(runId);
    assert.equal(halted.steps[0]!.code, 'object_drift');
    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    await assert.rejects(sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key })));
  });

  it('the local sink is idempotent per dedup key, and a receiptless direct post is reconciled through it on revert', async () => {
    const runId = rid('dedup');
    const snap = await recordAction(infra.pool, {
      runId, actionType: 'slack.post', target: '#general', status: 'pending', request: { channel: 'general', text: 'hello' },
      beforeState: { channel: 'general', existed: false, mode: 'direct' }, rowsAffected: 1, amountCents: 0,
    });
    const deliver = (sp.slack as unknown as { deliver: (m: Record<string, unknown>) => Promise<{ ts: string; backend: string }> }).deliver.bind(sp.slack);
    const msg = { channel: 'general', text: 'hello', runId, dedupKey: sinkKeyOfSnapshot(snap.id) };
    const first = await deliver(msg);
    const again = await deliver(msg); // a retry after a lost reply
    assert.equal(first.backend, 'sink');
    assert.equal(again.ts, first.ts);
    const { rows } = await infra.pool.query('SELECT ts, deleted FROM rollikey_slack_sink WHERE dedup_key = $1', [sinkKeyOfSnapshot(snap.id)]);
    assert.equal(rows.length, 1, 'stored once');

    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.equal(rep.steps[0]!.compensation?.note, 'Reconciled through the sink dedup key');
    assert.equal((await infra.pool.query('SELECT deleted FROM rollikey_slack_sink WHERE ts = $1', [first.ts])).rows[0].deleted, true);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(m) mid-revert reopen, authoritative completion, Postgres fidelity guards, Connect fee, S3 headers / ACL, GitHub batches', () => {
  /** Hold the first PATCH of one sandbox issue (and the n-th, when given) until released. */
  function gatePatches(n: number, which: number[]) {
    const realFetch = globalThis.fetch;
    const gates = which.map(() => ({ reached: latch(), release: latch() }));
    let seen = 0;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if (init?.method === 'PATCH' && String(input).endsWith(`/issues/${n}`)) {
        const i = which.indexOf(++seen);
        if (i >= 0) { gates[i]!.reached.open(); await gates[i]!.release.p; }
      }
      return realFetch(input, init);
    }) as typeof fetch;
    return { gates, restore: () => { for (const g of gates) g.release.open(); globalThis.fetch = realFetch; } };
  }

  it('(a) a late receipt reopens an earlier step that is still reverting: its markReverted misses and the revert halts', async () => {
    const runId = rid('midrev');
    const repo = sp.config.github.defaultRepo;
    const n = 4;
    const A = (await sp.github.readItem(repo, n, 'issue')).title;
    const [B, C] = [`B ${runId}`, `C ${runId}`];
    assert.equal((await sp.updateIssues({ runId, numbers: [n], patch: { title: B } })).status, 'applied');
    // PATCH #1 after this point: the agent's seq 2 (C). PATCH #2: the revert's restore of seq 1 (A).
    const g = gatePatches(n, [1, 2]);
    try {
      const seq2 = sp.updateIssues({ runId, numbers: [n], patch: { title: C } });
      seq2.catch(() => {});
      await g.gates[0]!.reached.p;
      const revert = withInflightWindow(0, () => sp.revert(runId));
      await g.gates[1]!.reached.p; // seq 2 found "unchanged" and is reverted; seq 1 is claimed ('reverting')
      const [s1] = await snapshotsOf(runId);
      assert.equal(s1!.status, 'reverting');
      g.gates[0]!.release.open(); // C lands: seq 2 flips, and seq 1 (still reverting) is reopened
      await assert.rejects(seq2, code('late_side_effect'));
      assert.equal((await snapshotsOf(runId))[0]!.status, 'revert_failed');
      g.gates[1]!.release.open();
      const rep = await revert;
      assert.equal(rep.complete, false);
      assert.deepEqual(rep.steps.map((s) => [s.seq, s.status]), [[2, 'reverted'], [1, 'revert_failed']]);
      assert.equal(rep.steps[1]!.code, 'state_changed');
      assert.deepEqual(rep.remaining, [2, 1], 'the reopened seq 2 is reported from the ledger, not the stale worklist');
    } finally {
      g.restore();
    }
    const retry = await sp.revert(runId, { onDrift: 'overwrite' });
    assert.ok(retry.complete, JSON.stringify(retry.steps));
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, A);
  });

  it('(a) a late receipt on an already reverted step while LIFO finishes never yields complete: true', async () => {
    const runId = rid('recheck');
    const repo = sp.config.github.defaultRepo;
    const n = 9;
    const A = (await sp.github.readItem(repo, n, 'issue')).title;
    const t = await table((x) => `CREATE TABLE ${x} (id BIGINT PRIMARY KEY, tier TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'gold')`);
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { tier: 'free' } })).status, 'applied');
    const g = gatePatches(n, [1]);
    const blocker = await infra.pool.connect();
    try {
      const seq2 = sp.updateIssues({ runId, numbers: [n], patch: { title: `late ${runId}` } });
      seq2.catch(() => {});
      await g.gates[0]!.reached.p;
      await blocker.query('BEGIN');
      await blocker.query(`SELECT 1 FROM ${t} WHERE id = 1 FOR UPDATE`); // seq 1's restore waits on this row
      const revert = withInflightWindow(0, () => sp.revert(runId));
      for (let i = 0; i < 100 && (await snapshotsOf(runId))[1]!.status !== 'reverted'; i++) await new Promise((r) => setTimeout(r, 20));
      assert.equal((await snapshotsOf(runId))[1]!.status, 'reverted');
      g.gates[0]!.release.open();
      await assert.rejects(seq2, code('late_side_effect'));
      await blocker.query('COMMIT');
      const rep = await revert;
      assert.deepEqual(rep.steps.map((s) => [s.seq, s.status]), [[2, 'reverted'], [1, 'reverted']], 'LIFO itself ran to the end');
      assert.equal(rep.complete, false, 'but seq 2 is revert_failed again');
      assert.deepEqual(rep.remaining, [2]);
    } finally {
      await blocker.query('ROLLBACK').catch(() => {});
      blocker.release();
      g.restore();
    }
    const retry = await sp.revert(runId);
    assert.ok(retry.complete, JSON.stringify(retry.steps));
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, A);
    assert.equal((await infra.pool.query(`SELECT tier FROM ${t} WHERE id = 1`)).rows[0].tier, 'gold');
  });

  it('(b) a jsonb primary key is refused (unsupported_primary_key); an AFTER DELETE trigger is refused (unsupported_trigger)', async () => {
    const j = await table((x) => `CREATE TABLE ${x} (id JSONB PRIMARY KEY, v TEXT)`);
    await infra.pool.query(`INSERT INTO ${j} VALUES ('1', 'a')`);
    await assert.rejects(sp.updateRows({ runId: rid('jpk'), table: j, where: { v: 'a' }, set: { v: 'b' } }), code('unsupported_primary_key'));

    const t = await table((x) => `CREATE TABLE ${x} (id BIGINT PRIMARY KEY, v TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'a'), (2, 'b')`);
    const runId = rid('after');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { v: 'x' } })).status, 'applied');
    await infra.pool.query(`CREATE FUNCTION ${t}_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$`);
    await infra.pool.query(`CREATE TRIGGER audit AFTER DELETE ON ${t} FOR EACH ROW EXECUTE FUNCTION ${t}_audit()`);
    try {
      await assert.rejects(sp.deleteRows({ runId: rid('after'), table: t, where: { id: 2 } }), code('unsupported_trigger'));
      const rep = await sp.revert(runId);
      assert.equal(rep.steps[0]!.code, 'unsupported_trigger');
      assert.equal((await infra.pool.query(`SELECT v FROM ${t} WHERE id = 1`)).rows[0].v, 'x', 'nothing restored under the trigger');
    } finally {
      await infra.pool.query(`DROP TRIGGER audit ON ${t}`);
      await infra.pool.query(`DROP FUNCTION ${t}_audit()`);
    }
    assert.ok((await sp.revert(runId)).complete);
  });

  it('(b) a top-level jsonb null and a duplicate-key json object are refused (lossy_snapshot); a live jsonb null is drift, not SQL NULL', async () => {
    const t = await table((x) => `CREATE TABLE ${x} (id BIGINT PRIMARY KEY, doc JSONB, raw JSON, tier TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'null', NULL, 'gold'), (2, NULL, '{"x": {"b": 1, "b": 2}}', 'gold'), (3, '{"a": 1}', '{"a": 1, "b": [{"a": 1}]}', 'gold')`);
    await assert.rejects(sp.updateRows({ runId: rid('jnull'), table: t, where: { id: 1 }, set: { tier: 'free' } }), code('lossy_snapshot'));
    await assert.rejects(sp.updateRows({ runId: rid('jdup'), table: t, where: { id: 2 }, set: { tier: 'free' } }), code('lossy_snapshot'));
    const runId = rid('jparity');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 3 }, set: { doc: null } })).status, 'applied');
    await infra.pool.query(`UPDATE ${t} SET doc = 'null'::jsonb WHERE id = 3`); // looks like SQL NULL through to_jsonb()
    const halted = await sp.revert(runId);
    assert.equal(halted.steps[0]!.code, 'row_drift');
    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    assert.deepEqual((await infra.pool.query(`SELECT doc FROM ${t} WHERE id = 3`)).rows[0].doc, { a: 1 });
  });

  it('(b) pg.update overwrite that re-inserts a deleted row checks the type of every saved column, not only the touched ones', async () => {
    const t = await table((x) => `CREATE TABLE ${x} (id BIGINT PRIMARY KEY, tier TEXT, amount NUMERIC(6,2))`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'gold', 12.34)`);
    const runId = rid('reins');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { tier: 'free' } })).status, 'applied');
    await infra.pool.query(`DELETE FROM ${t} WHERE id = 1`);
    await infra.pool.query(`ALTER TABLE ${t} ALTER COLUMN amount TYPE NUMERIC(6,1)`); // untouched by the agent
    assert.equal((await sp.revert(runId)).steps[0]!.code, 'row_drift');
    const rep = await sp.revert(runId, { onDrift: 'overwrite' });
    assert.equal(rep.steps[0]!.code, 'schema_drift');
    assert.match(rep.steps[0]!.error!, /amount \(numeric\(6,2\) -> numeric\(6,1\)\)/);
    assert.equal((await infra.pool.query(`SELECT count(*)::int AS n FROM ${t}`)).rows[0].n, 0, 'nothing re-inserted');
  });

  it('(c) Connect standalone refund + revert restores customer, connected account and platform fee balances', async () => {
    const ACCOUNT = 'acct_v013fee';
    const fk = new FakeStripe();
    const csp = createRollikey({
      infra: { ...infra, stripe: fk.asStripe(), close: async () => {} },
      config: { ...baseConfig, stripeConnect: { feeBps: 50, account: ACCOUNT } },
      log: () => {},
    });
    const opts = { stripeAccount: ACCOUNT };
    const customer = (await fk.customers.create({}, opts)).id;
    const pi = await fk.paymentIntents.create({ amount: 100_000, currency: 'usd', customer, payment_method: 'pm_connect', confirm: true, application_fee_amount: 5_000 }, opts);
    const balances = () => [fk.customerNetCents(customer), fk.accountNetCents(ACCOUNT), fk.platformFeeNetCents(ACCOUNT)];
    assert.deepEqual(balances(), [100_000, 95_000, 5_000]);

    const runId = rid('connectfee');
    const refund = await csp.refund({ runId, paymentIntentId: pi.id, amountCents: 40_000 });
    assert.equal(refund.status, 'applied');
    assert.deepEqual(balances(), [60_000, 57_000, 3_000], 'the refund returned $20 of the $50 fee');
    assert.equal(((await snapshotsOf(runId))[0]!.after_state as { feeRefundedCents: number }).feeRefundedCents, 2_000);

    const rep = await csp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.equal(rep.steps[0]!.compensation?.type, 'recharged');
    assert.equal(rep.steps[0]!.compensation?.applicationFeeCents, 2_000);
    const recharge = fk.calls.filter((c) => c.op === 'paymentIntents.create').at(-1)!;
    assert.equal(recharge.params.application_fee_amount, 2_000);
    assert.deepEqual(balances(), [100_000, 95_000, 5_000], 'customer, connected account and platform all back to pre-refund');
    assert.deepEqual(fk.calls.filter((c) => c.opts?.stripeAccount !== ACCOUNT).map((c) => c.op), [], 'every call on the connected account');
  });

  it('(d) s3.put: a Content-Disposition-only rewrite halts with object_drift; overwrite restores every vaulted header', async () => {
    const runId = rid('cd');
    const bucket = sp.config.s3.defaultBucket;
    const key = `t/${runId}/report.pdf`;
    await sp.infra.s3.send(new PutObjectCommand({
      Bucket: bucket, Key: key, Body: 'original', ContentType: 'application/pdf', ContentDisposition: 'attachment; filename="r.pdf"',
      ContentLanguage: 'de', ContentEncoding: 'gzip', Expires: new Date('2031-02-03T04:05:06Z'), Metadata: { rev: '1' },
    }));
    const seeded = await sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }));
    const put = await sp.putObject({ runId, key, body: 'agent', contentType: 'text/plain', contentDisposition: 'inline' });
    assert.equal(put.status, 'applied');
    const after = (await snapshotsOf(runId))[0]!.after_state as Record<string, unknown>;
    assert.equal(after.contentDisposition, 'inline');
    assert.equal(after.contentLanguage, null);
    await sp.infra.s3.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'agent', ContentType: 'text/plain', ContentDisposition: 'attachment' }));
    assert.equal((await sp.revert(runId)).steps[0]!.code, 'object_drift');
    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    const now = await sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }));
    assert.deepEqual(
      [now.ETag, now.ContentType, now.ContentDisposition, now.ContentLanguage, now.ContentEncoding, now.ExpiresString, now.Metadata],
      [seeded.ETag, seeded.ContentType, seeded.ContentDisposition, seeded.ContentLanguage, seeded.ContentEncoding, seeded.ExpiresString, seeded.Metadata],
    );
    await sp.infra.s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }));
  });

  it('(d) setBucketAcl records the grants the private canned ACL defines (no racy read-back), and they match MinIO', async () => {
    const runId = rid('aclrcpt');
    const bucket = sp.config.s3.defaultBucket;
    const s3 = sp.infra.s3 as unknown as { send: (cmd: unknown, ...rest: unknown[]) => Promise<unknown> };
    const orig = s3.send;
    let aclReads = 0;
    s3.send = async function (this: unknown, cmd: unknown, ...rest: unknown[]) {
      if (cmd instanceof GetBucketAclCommand) aclReads++;
      return orig.call(this, cmd, ...rest);
    };
    try {
      assert.equal((await sp.setBucketAcl({ runId, acl: 'private' })).status, 'applied');
    } finally {
      s3.send = orig;
    }
    assert.equal(aclReads, 1, 'only the Before State read; no GetBucketAcl after the PUT');
    const receipt = (await snapshotsOf(runId))[0]!.after_state as { grants: unknown[] };
    const live = await sp.infra.s3.send(new GetBucketAclCommand({ Bucket: bucket }));
    assert.deepEqual(receipt.grants, JSON.parse(JSON.stringify(live.Grants)));
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
  });

  it('(e) GitHub: #1 ok, #2 times out, #3 never sent: revert halts on in_flight inside the window, then restores only #1', async () => {
    const runId = rid('ghflight');
    const repo = sp.config.github.defaultRepo;
    const [a, b, c] = [2, 11, 3];
    const originals = await Promise.all([a, b, c].map((n) => sp.github.readItem(repo, n, 'issue')));
    const realFetch = globalThis.fetch;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if (init?.method === 'PATCH' && String(input).endsWith(`/issues/${b}`)) throw new DOMException('The operation was aborted due to timeout', 'TimeoutError');
      return realFetch(input, init);
    }) as typeof fetch;
    try {
      await assert.rejects(sp.updateIssues({ runId, numbers: [a, b, c], patch: { title: `flight ${runId}` } }), /timeout/i);
    } finally {
      globalThis.fetch = realFetch;
    }
    const [row] = await snapshotsOf(runId);
    assert.equal(row!.status, 'pending');
    assert.deepEqual(row!.after_state, { ...(row!.after_state as object), attempted: [a, b], inFlight: true, partial: true });
    assert.equal(process.env.ROLLIKEY_INFLIGHT_WINDOW_MS, undefined, 'default 60s window');
    const held = await sp.revert(runId);
    assert.equal(held.complete, false);
    assert.equal(held.steps[0]!.code, 'in_flight');
    assert.equal((await snapshotsOf(runId))[0]!.status, 'pending', 'held, not revert_failed');
    assert.equal((await sp.github.readItem(repo, a, 'issue')).title, `flight ${runId}`, 'nothing restored while #2 may land');

    const rep = await withInflightWindow(0, () => sp.revert(runId));
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.steps[0]!.compensation?.restored, [a]);
    assert.deepEqual(rep.steps[0]!.compensation?.notAttempted, [c]);
    for (const [i, n] of [a, b, c].entries()) assert.equal((await sp.github.readItem(repo, n, 'issue')).title, originals[i]!.title);
  });

  it('(e) GitHub: a definitive 404 on #2 after #1 succeeded records inFlight: false, so revert restores #1 at once', async () => {
    const runId = rid('gh404');
    const repo = sp.config.github.defaultRepo;
    const [a, b] = [5, 7];
    const original = await sp.github.readItem(repo, a, 'issue');
    const realFetch = globalThis.fetch;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if (init?.method === 'PATCH' && String(input).endsWith(`/issues/${b}`)) return new Response(JSON.stringify({ message: 'Not Found' }), { status: 404 });
      return realFetch(input, init);
    }) as typeof fetch;
    try {
      await assert.rejects(sp.updateIssues({ runId, numbers: [a, b], patch: { title: `gone ${runId}` } }), /404/);
    } finally {
      globalThis.fetch = realFetch;
    }
    assert.equal(((await snapshotsOf(runId))[0]!.after_state as { inFlight: boolean }).inFlight, false);
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.equal((await sp.github.readItem(repo, a, 'issue')).title, original.title);
  });

  it('(e) an incomplete GitHub GET payload (no labels, no body) is rejected, never defaulted', async () => {
    const repo = sp.config.github.defaultRepo;
    const n = 1;
    const realFetch = globalThis.fetch;
    let payload: Record<string, unknown> = {};
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if ((init?.method ?? 'GET') === 'GET' && String(input).endsWith(`/issues/${n}`)) return new Response(JSON.stringify(payload), { status: 200 });
      return realFetch(input, init);
    }) as typeof fetch;
    try {
      payload = { number: n, title: 't', state: 'open', body: null };
      await assert.rejects(sp.github.readItem(repo, n, 'issue'), code('invalid_github_response'));
      payload = { number: n, title: 't', state: 'open', labels: [] };
      await assert.rejects(sp.github.readItem(repo, n, 'issue'), code('invalid_github_response'));
      const runId = rid('ghschema');
      await assert.rejects(sp.updateIssues({ runId, numbers: [n], patch: { title: 'x' } }), code('invalid_github_response'));
      assert.equal((await snapshotsOf(runId)).length, 0, 'nothing recorded, nothing sent');
    } finally {
      globalThis.fetch = realFetch;
    }
  });
});
