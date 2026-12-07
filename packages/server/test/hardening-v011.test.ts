/**
 * v0.1.1 hardening: run fencing + CAS, connector-wide onDrift ('halt' default vs 'overwrite'),
 * S3 / GitHub safety, Stripe one-shot compensation, at-most-once airlock delivery and SDK result handling.
 * Runs against the local Docker stack (Postgres, Redis, MinIO), the offline GitHub sandbox, the Slack sink
 * and an in-memory FakeStripe.
 *   docker compose up -d && npm run db:migrate && npm run db:seed && npm test
 */
import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { DeleteObjectCommand, GetObjectCommand, HeadObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';
import { InMemoryTransport } from '@modelcontextprotocol/server';
import { Client } from '@modelcontextprotocol/client';
import type pg from 'pg';
import { config as baseConfig } from '../src/config.js';
import { FakeStripe } from '../src/demo/fake-stripe.js';
import { Airlock } from '../src/engine/airlock.js';
import { createRollikey, type Rollikey } from '../src/engine/index.js';
import { LATE_SIDE_EFFECT, completeAction, noteActionError, recordAction, type SnapshotRow } from '../src/engine/ledger.js';
import { SlackProxy } from '../src/engine/slack.js';
import { StripeProxy } from '../src/engine/stripe.js';
import { createInfra } from '../src/infra.js';
import { createMcpServer, mcpGuardsFromEnv } from '../src/mcp/server.js';
import { migrate } from '../src/scripts/migrate.js';
import { RollikeyClient } from '../../sdk/src/index.js';

const rid = (p: string) => `${p}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
const infra = createInfra();
const fake = new FakeStripe();
let sp: Rollikey;
const tables: string[] = [];

/** A pool whose query() fails for statements matching `match` (simulated DB outage after a side effect). */
function failingPool(match: RegExp): pg.Pool {
  const real = infra.pool;
  return new Proxy(real, {
    get(target, key) {
      if (key === 'query') {
        return (sql: string | { text: string }, params?: unknown[]) => {
          const text = typeof sql === 'string' ? sql : sql.text;
          if (match.test(text)) return Promise.reject(new Error('simulated DB outage'));
          return target.query(sql as string, params);
        };
      }
      const v = (target as unknown as Record<string | symbol, unknown>)[key];
      return typeof v === 'function' ? (v as (...a: unknown[]) => unknown).bind(target) : v;
    },
  });
}

const code = (c: string) => (e: unknown) => (e as { code?: string }).code === c;
const snapshot = async (id: string) => (await infra.pool.query<SnapshotRow>('SELECT * FROM rollikey_snapshots WHERE id = $1', [id])).rows[0]!;

before(async () => {
  await migrate(infra.pool);
  sp = createRollikey({
    infra: { ...infra, stripe: fake.asStripe(), close: async () => {} },
    config: { ...baseConfig, stripeConnect: { feeBps: 0, account: '' } },
    log: () => {},
  });
  await sp.init();
  assert.equal(sp.github.live, false, 'tests must use the offline GitHub sandbox');
  assert.equal(sp.slack.backend, 'sink', 'tests must use the local Slack sink');
});
after(async () => {
  for (const t of tables.reverse()) await infra.pool.query(`DROP TABLE IF EXISTS ${t} CASCADE`);
  await infra.close();
});

async function table(ddl: (name: string) => string): Promise<string> {
  const name = `hard_${Math.random().toString(36).slice(2, 9)}`;
  await infra.pool.query(ddl(name));
  tables.push(name);
  return name;
}

// ---------------------------------------------------------------------------------------------
describe('(a) run fencing and CAS state transitions', () => {
  it('a reverted run is fenced: later mutations, emails and Slack posts are refused', async () => {
    const runId = rid('fence');
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'orig')`);
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { name: 'agent' } })).status, 'applied');
    const rep = await sp.revert(runId);
    assert.ok(rep.complete);
    assert.equal(rep.fenced, true);
    assert.equal((await infra.pool.query('SELECT 1 FROM rollikey_runs WHERE run_id = $1', [runId])).rowCount, 1);

    await assert.rejects(sp.updateRows({ runId, table: t, where: { id: 1 }, set: { name: 'late' } }), code('run_fenced'));
    await assert.rejects(sp.sendEmail({ runId, to: 'x@example.test', subject: 'late', text: 'late' }), code('run_fenced'));
    await assert.rejects(sp.slackPost({ runId, channel: 'ext-acme', text: 'late' }), code('run_fenced'));
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'orig');
    assert.equal((await sp.revert(runId)).complete, true, 'revert stays idempotent on a fenced run');
  });

  it('completeAction() is CAS-guarded: a side effect landing after revert becomes revert_failed, never applied', async () => {
    const runId = rid('cas');
    const snap = await recordAction(infra.pool, { runId, actionType: 's3.acl', target: 's3://x', status: 'pending', request: {}, beforeState: {}, rowsAffected: 1, amountCents: 0 });
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'reverted' WHERE id = $1`, [snap.id]);
    await assert.rejects(completeAction(infra.pool, snap.id, { late: true }), code('late_side_effect'));
    const row = await snapshot(snap.id);
    assert.equal(row.status, 'revert_failed');
    assert.equal(row.error, LATE_SIDE_EFFECT);

    await noteActionError(infra.pool, snap.id, 'should not overwrite');
    assert.equal((await snapshot(snap.id)).error, LATE_SIDE_EFFECT, 'noteActionError only touches pending rows');

    // An already-applied row is not flipped by a duplicate completion either.
    const s2 = await recordAction(infra.pool, { runId, actionType: 's3.acl', target: 's3://x', status: 'pending', request: {}, beforeState: {}, rowsAffected: 1, amountCents: 0 });
    await completeAction(infra.pool, s2.id, { n: 1 });
    await completeAction(infra.pool, s2.id, { n: 2 });
    assert.deepEqual((await snapshot(s2.id)).after_state, { n: 1 });
  });

  it('the airlock worker never releases a held message of a fenced run', async () => {
    const runId = rid('fencew');
    const sent: unknown[] = [];
    const airlock = new Airlock({ pool: infra.pool, redis: infra.redis, mailer: { sendMail: async (m: unknown) => (sent.push(m), { messageId: 'x' }) } as never, holdSeconds: 0, defaultFrom: 'a@example.test' });
    const held = await airlock.enqueue({ runId, to: 'x@example.test', subject: 'held', text: 'held' });
    await infra.pool.query('INSERT INTO rollikey_runs (run_id) VALUES ($1)', [runId]); // fenced, not yet cancelled
    assert.equal(await airlock.releaseNow(held.id), 'send_failed');
    assert.equal(sent.length, 0);
    assert.equal((await airlock.listRun(runId))[0]!.status, 'held');
    await airlock.cancelRun(runId);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(b) Postgres onDrift halt vs overwrite, cascade and key safety', () => {
  const acct = () => table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL, balance_cents BIGINT NOT NULL DEFAULT 0, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())`);

  it('pg.update: default halt preserves the newer edit and reports drift; explicit overwrite restores the snapshot', async () => {
    const t = await acct();
    await infra.pool.query(`INSERT INTO ${t} (id, name) VALUES (1, 'orig'), (2, 'orig2')`);
    const runId = rid('pgdrift');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: { op: 'in', value: [1, 2] } }, set: { name: 'agent' } })).status, 'applied');
    await infra.pool.query(`UPDATE ${t} SET name = 'human' WHERE id = 1`); // newer edit by someone else

    const halted = await sp.revert(runId);
    assert.equal(halted.complete, false);
    assert.equal(halted.onDrift, 'halt');
    assert.equal(halted.steps[0]!.status, 'revert_failed');
    assert.equal(halted.steps[0]!.code, 'row_drift');
    assert.deepEqual(halted.steps[0]!.drifted, [1]);
    assert.deepEqual((await infra.pool.query(`SELECT id, name FROM ${t} ORDER BY id`)).rows, [{ id: '1', name: 'human' }, { id: '2', name: 'agent' }], 'halt rolled back the whole step');
    const snap = (await infra.pool.query<SnapshotRow>(`SELECT * FROM rollikey_snapshots WHERE run_id = $1`, [runId])).rows[0]!;
    assert.equal(snap.status, 'revert_failed');
    assert.deepEqual((snap.compensation as { drifted: unknown[] }).drifted, [1]);

    const forced = await sp.revert(runId, { onDrift: 'overwrite' });
    assert.ok(forced.complete);
    assert.deepEqual(forced.steps[0]!.compensation?.drifted, [1]);
    assert.deepEqual((await infra.pool.query(`SELECT id, name FROM ${t} ORDER BY id`)).rows, [{ id: '1', name: 'orig' }, { id: '2', name: 'orig2' }]);
  });

  it('pg.update: changes to untouched columns (e.g. updated_at) neither halt nor get clobbered', async () => {
    const t = await acct();
    await infra.pool.query(`INSERT INTO ${t} (id, name, balance_cents) VALUES (1, 'orig', 100)`);
    const runId = rid('pgcols');
    await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { name: 'agent' } });
    await infra.pool.query(`UPDATE ${t} SET balance_cents = 555, updated_at = now() + interval '1 hour' WHERE id = 1`);
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    const row = (await infra.pool.query(`SELECT name, balance_cents FROM ${t} WHERE id = 1`)).rows[0];
    assert.deepEqual(row, { name: 'orig', balance_cents: '555' });
  });

  it('pg.update: a row deleted after the agent counts as drift', async () => {
    const t = await acct();
    await infra.pool.query(`INSERT INTO ${t} (id, name) VALUES (1, 'orig')`);
    const runId = rid('pggone');
    await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { name: 'agent' } });
    await infra.pool.query(`DELETE FROM ${t} WHERE id = 1`);
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'row_drift');
    assert.equal((await infra.pool.query(`SELECT 1 FROM ${t}`)).rowCount, 0);
    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'orig');
  });

  it('pg.delete: a re-created id halts by default; overwrite restores the deleted row', async () => {
    const t = await acct();
    await infra.pool.query(`INSERT INTO ${t} (id, name) VALUES (1, 'orig')`);
    const runId = rid('pgdel');
    assert.equal((await sp.deleteRows({ runId, table: t, where: { id: 1 } })).status, 'applied');
    await infra.pool.query(`INSERT INTO ${t} (id, name) VALUES (1, 'someone else')`);
    const rep = await sp.revert(runId);
    assert.equal(rep.complete, false);
    assert.equal(rep.steps[0]!.code, 'row_drift');
    assert.deepEqual(rep.steps[0]!.drifted, [1]);
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'someone else');
    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'orig');
  });

  it('blocks pg.delete when child foreign keys would CASCADE / SET NULL', async () => {
    const parent = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT)`);
    await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES ${parent}(id) ON DELETE CASCADE)`);
    await infra.pool.query(`INSERT INTO ${parent} VALUES (1, 'p')`);
    const r = await sp.deleteRows({ runId: rid('cascade'), table: parent, where: { id: 1 } });
    assert.equal(r.status, 'blocked');
    assert.match((r as { reason: string }).reason, /Cascade gate.*ON DELETE CASCADE/);
    assert.equal((await infra.pool.query(`SELECT 1 FROM ${parent} WHERE id = 1`)).rowCount, 1);

    const p2 = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY)`);
    await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, p BIGINT REFERENCES ${p2}(id) ON DELETE SET NULL)`);
    await infra.pool.query(`INSERT INTO ${p2} VALUES (1)`);
    assert.equal((await sp.deleteRows({ runId: rid('setnull'), table: p2, where: { id: 1 } })).status, 'blocked');
  });

  it('requires "id" to be the single-column PRIMARY KEY', async () => {
    const noPk = await table((n) => `CREATE TABLE ${n} (id BIGINT, name TEXT)`);
    await assert.rejects(sp.updateRows({ runId: rid('nopk'), table: noPk, where: { id: 1 }, set: { name: 'x' } }), code('no_primary_key'));
    const composite = await table((n) => `CREATE TABLE ${n} (id BIGINT, k INT, name TEXT, PRIMARY KEY (id, k))`);
    await assert.rejects(sp.updateRows({ runId: rid('cpk'), table: composite, where: { id: 1 }, set: { name: 'x' } }), code('no_primary_key'));
  });

  it('fails closed on BIGINT / NUMERIC values JavaScript cannot represent exactly', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (9007199254740993, 'big')`);
    await assert.rejects(sp.updateRows({ runId: rid('big'), table: t, where: { name: 'big' }, set: { name: 'x' } }), code('unsafe_numeric'));
    assert.equal((await infra.pool.query(`SELECT name FROM ${t}`)).rows[0].name, 'big');

    const n = await table((x) => `CREATE TABLE ${x} (id BIGINT PRIMARY KEY, amount NUMERIC, name TEXT)`);
    await infra.pool.query(`INSERT INTO ${n} VALUES (1, 1.50, 'ok'), (2, 0.1234567890123456789, 'precise')`);
    assert.equal((await sp.updateRows({ runId: rid('num'), table: n, where: { id: 1 }, set: { name: 'y' } })).status, 'applied', 'trailing zeros are lossless');
    await assert.rejects(sp.updateRows({ runId: rid('num2'), table: n, where: { id: 2 }, set: { name: 'y' } }), code('unsafe_numeric'));
  });
});

// ---------------------------------------------------------------------------------------------
describe('(c) S3 delete safety and object_drift', () => {
  const bucket = () => sp.config.s3.defaultBucket;
  const put = (key: string, body: string) => sp.infra.s3.send(new PutObjectCommand({ Bucket: bucket(), Key: key, Body: body }));
  const text = async (key: string) => (await (await sp.infra.s3.send(new GetObjectCommand({ Bucket: bucket(), Key: key }))).Body!.transformToString());
  const exists = (key: string) => sp.infra.s3.send(new HeadObjectCommand({ Bucket: bucket(), Key: key })).then(() => true, () => false);
  const rm = (key: string) => sp.infra.s3.send(new DeleteObjectCommand({ Bucket: bucket(), Key: key }));

  it('s3.delete revert never deletes a key that was absent before the delete', async () => {
    const runId = rid('s3miss');
    const present = `t/${runId}/present.txt`;
    const missing = `t/${runId}/missing.txt`;
    await put(present, 'keep me');
    assert.equal((await sp.deleteObjects({ runId, keys: [present, missing] })).status, 'applied');
    await put(missing, 'written later by a human');
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.equal(await text(present), 'keep me');
    assert.equal(await text(missing), 'written later by a human', 'absent-before key was not touched');
    await rm(present); await rm(missing);
  });

  it('s3.put: a newer write halts with object_drift before touching S3; overwrite restores the vaulted bytes', async () => {
    const runId = rid('s3drift');
    const key = `t/${runId}/cfg.json`;
    await put(key, 'v1');
    assert.equal((await sp.putObject({ runId, key, body: 'agent' })).status, 'applied');
    await put(key, 'human v3');
    const halted = await sp.revert(runId);
    assert.equal(halted.complete, false);
    assert.equal(halted.steps[0]!.code, 'object_drift');
    assert.deepEqual(halted.steps[0]!.drifted, [key]);
    assert.equal(await text(key), 'human v3');
    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    assert.equal(await text(key), 'v1');
    await rm(key);
  });

  it('s3.put of a new key: a later rewrite by someone else halts instead of being deleted', async () => {
    const runId = rid('s3new');
    const key = `t/${runId}/new.txt`;
    await sp.putObject({ runId, key, body: 'agent' });
    await put(key, 'claimed by a human');
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'object_drift');
    assert.ok(await exists(key));
    await rm(key);
  });

  it('s3.delete: a re-created key halts with object_drift', async () => {
    const runId = rid('s3re');
    const key = `t/${runId}/a.txt`;
    await put(key, 'orig');
    await sp.deleteObjects({ runId, keys: [key] });
    await put(key, 'recreated');
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'object_drift');
    assert.equal(await text(key), 'recreated');
    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    assert.equal(await text(key), 'orig');
    await rm(key);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(d) GitHub traversal rejection and item_drift', () => {
  const repo = () => sp.config.github.defaultRepo;
  const patch = (n: number, body: Record<string, unknown>) =>
    fetch(`http://127.0.0.1:${sp.config.github.sandboxPort}/repos/${repo()}/issues/${n}`, {
      method: 'PATCH', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
    }).then((r) => assert.equal(r.status, 200));

  it('rejects dot-segment branch names and repo path segments before any gate or API call', async () => {
    for (const bad of ['x/../main', '../main', 'main/', '/main', '.hidden', 'a//b', 'x.lock', 'a\u0001b', 'feat/.x']) {
      await assert.rejects(sp.deleteBranches({ runId: rid('trav'), branches: [bad] }), code('invalid_branch'), bad);
    }
    await assert.rejects(sp.deleteBranches({ runId: rid('trav'), owner: '..', repo: 'demo', branches: ['develop'] }));
    await assert.rejects(sp.updateIssues({ runId: rid('trav'), owner: 'rollikey-sandbox', repo: '.', numbers: [1], patch: { state: 'closed' } }));
    assert.ok(await sp.github.readBranch(repo(), 'main'));
    assert.ok(await sp.github.readBranch(repo(), 'develop'));
  });

  it('item_drift halts before PATCH; untouched fields are ignored; overwrite restores only patched fields', async () => {
    const n = 12;
    const original = await sp.github.readItem(repo(), n, 'issue');
    try {
      const runId = rid('ghdrift');
      assert.equal((await sp.updateIssues({ runId, numbers: [n], patch: { title: 'agent title' } })).status, 'applied');
      await patch(n, { labels: ['triaged'] }); // untouched field: not drift
      await patch(n, { title: 'human title' }); // touched field: drift
      const halted = await sp.revert(runId);
      assert.equal(halted.steps[0]!.code, 'item_drift');
      assert.deepEqual(halted.steps[0]!.drifted, [n]);
      assert.equal((await sp.github.readItem(repo(), n, 'issue')).title, 'human title');

      assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
      const now = await sp.github.readItem(repo(), n, 'issue');
      assert.equal(now.title, original.title);
      assert.deepEqual(now.labels, ['triaged'], 'labels were not part of the patch and are left alone');
    } finally {
      await patch(n, { title: original.title, body: original.body, state: original.state, labels: original.labels });
    }
  });

  it('recreating a branch that already exists at the saved SHA is idempotent', async () => {
    const runId = rid('ghidem');
    const name = `feature/idem-${Date.now()}`;
    const sha = 'b'.repeat(40);
    await sp.github.createBranch(repo(), name, sha);
    await sp.deleteBranches({ runId, branches: [name] });
    await sp.github.createBranch(repo(), name, sha); // someone restored it at the same commit
    const rep = await sp.revert(runId);
    assert.ok(rep.complete);
    assert.deepEqual(rep.steps[0]!.compensation?.alreadyPresent, [name]);
    await sp.github.rawDeleteBranch(repo(), name);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(e) Stripe: failed cancel never re-charges; compensation is one-shot', () => {
  const recharges = (refundId: string) => [...fake.piMap.values()].filter((p) => p.metadata?.rollikey_reverses === refundId);

  it('an uncancellable refund that is still pending halts for review and charges nothing', async () => {
    const runId = rid('rpend');
    const pay = fake.seedPayment(4_000);
    const r = await sp.refund({ runId, paymentIntentId: pay.pi.id });
    assert.equal(r.status, 'applied');
    const refundId = (r as { refundId: string }).refundId;
    fake.refundMap.get(refundId)!.status = 'pending'; // fake.refunds.cancel always throws
    const rep = await sp.revert(runId);
    assert.equal(rep.complete, false);
    assert.equal(rep.steps[0]!.code, 'refund_unresolved');
    assert.equal(recharges(refundId).length, 0);
  });

  it('a refund that turns out canceled after a failed cancel() is a no-op, not a re-charge', async () => {
    const runId = rid('rcanc');
    const pay = fake.seedPayment(3_000);
    const r = await sp.refund({ runId, paymentIntentId: pay.pi.id });
    const refundId = (r as { refundId: string }).refundId;
    const refund = fake.refundMap.get(refundId)!;
    refund.status = 'pending';
    const origCancel = fake.refunds.cancel;
    fake.refunds.cancel = async () => { refund.status = 'canceled'; throw Object.assign(new Error('timeout'), { type: 'StripeConnectionError' }); };
    try {
      const rep = await sp.revert(runId);
      assert.ok(rep.complete);
      assert.equal(rep.steps[0]!.compensation?.type, 'noop');
      assert.equal(recharges(refundId).length, 0);
    } finally {
      fake.refunds.cancel = origCancel;
    }
  });

  it('a retry after the idempotency window reconciles the earlier re-charge instead of charging twice', async () => {
    const runId = rid('rdedupe');
    const pay = fake.seedPayment(2_500);
    const r = await sp.refund({ runId, paymentIntentId: pay.pi.id });
    const refundId = (r as { refundId: string }).refundId;
    const first = await sp.revert(runId);
    assert.equal(first.steps[0]!.compensation?.type, 'recharged');
    assert.equal(recharges(refundId).length, 1);
    const attempt = (await infra.pool.query('SELECT provider_id FROM rollikey_compensation_attempts WHERE snapshot_id = $1', [first.steps[0]!.snapshotId])).rows[0];
    assert.equal(attempt.provider_id, first.steps[0]!.compensation?.paymentIntentId);

    // Simulate: the ledger write after the charge was lost, and Stripe's 24h idempotency cache expired.
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'revert_failed' WHERE id = $1`, [first.steps[0]!.snapshotId]);
    (fake as unknown as { idem: Map<string, unknown> }).idem.clear();
    const retry = await sp.revert(runId);
    assert.ok(retry.complete);
    assert.equal(retry.steps[0]!.compensation?.type, 'recharged');
    assert.equal(recharges(refundId).length, 1, 'still exactly one compensating charge');
  });

  it('a prior attempt without a receipt halts (revert_failed) and charges nothing', async () => {
    const runId = rid('rnoreceipt');
    const pay = fake.seedPayment(1_500);
    const r = await sp.refund({ runId, paymentIntentId: pay.pi.id });
    const refundId = (r as { refundId: string }).refundId;
    await infra.pool.query('INSERT INTO rollikey_compensation_attempts (snapshot_id) VALUES ($1)', [r.snapshotId]);
    const rep = await sp.revert(runId);
    assert.equal(rep.steps[0]!.code, 'recharge_unreconciled');
    assert.equal(recharges(refundId).length, 0);
    assert.equal((await snapshot(r.snapshotId)).status, 'revert_failed');
  });

  it('a DB failure after Stripe succeeded leaves the snapshot pending (with the refund id), never failed', async () => {
    const proxy = new StripeProxy({ pool: failingPool(/SET status = 'applied'/), stripe: fake.asStripe(), limits: baseConfig.gate });
    const pay = fake.seedPayment(1_000);
    const r = await proxy.refund({ runId: rid('rdb'), paymentIntentId: pay.pi.id });
    assert.equal(r.status, 'pending');
    const row = await snapshot(r.snapshotId);
    assert.equal(row.status, 'pending');
    assert.equal((row.after_state as { id: string }).id, (r as { refundId: string }).refundId);
  });

  it('a definitive Stripe rejection marks the snapshot failed', async () => {
    const pay = fake.seedPayment(1_000);
    fake.chargeMap.get(pay.charge.id)!.amount_refunded = 0;
    const runId = rid('rrej');
    const origCreate = fake.refunds.create;
    fake.refunds.create = async () => { throw Object.assign(new Error('No such charge'), { type: 'StripeInvalidRequestError' }); };
    try {
      await assert.rejects(sp.refund({ runId, paymentIntentId: pay.pi.id }), /No such charge/);
    } finally {
      fake.refunds.create = origCreate;
    }
    const row = (await infra.pool.query<SnapshotRow>('SELECT * FROM rollikey_snapshots WHERE run_id = $1', [runId])).rows[0]!;
    assert.equal(row.status, 'failed');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(f) email / Slack: a post-send DB failure never requeues to held', () => {
  it('email: sent but not marked released stays "releasing" and is reported inFlight', async () => {
    const runId = rid('mailpost');
    let sends = 0;
    const airlock = new Airlock({
      pool: failingPool(/SET status = 'released'/), redis: infra.redis,
      mailer: { sendMail: async () => (sends++, { messageId: '<x@test>' }) } as never, holdSeconds: 60, defaultFrom: 'a@example.test',
    });
    const held = await airlock.enqueue({ runId, to: 'x@example.test', subject: 'once', text: 'once' });
    assert.equal(await airlock.releaseNow(held.id), 'released');
    assert.equal(sends, 1);
    assert.equal((await airlock.listRun(runId))[0]!.status, 'releasing');
    assert.equal(await airlock.releaseNow(held.id), 'not_held', 'never re-sent');
    assert.equal(sends, 1);
    const cancel = await airlock.cancelRun(runId);
    assert.deepEqual(cancel.inFlight, [held.id]);
    assert.deepEqual(cancel.alreadySent, [held.id]);
  });

  it('email: an ambiguous SMTP failure stays "releasing"; a definitive rejection goes back to held', async () => {
    const runId = rid('mailfail');
    let fail: Error = Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' });
    const airlock = new Airlock({ pool: infra.pool, redis: infra.redis, mailer: { sendMail: async () => { throw fail; } } as never, holdSeconds: 60, defaultFrom: 'a@example.test' });
    const a = await airlock.enqueue({ runId, to: 'x@example.test', subject: 'a', text: 'a' });
    assert.equal(await airlock.releaseNow(a.id), 'in_flight');
    fail = Object.assign(new Error('550 mailbox unavailable'), { responseCode: 550 });
    const b = await airlock.enqueue({ runId, to: 'x@example.test', subject: 'b', text: 'b' });
    assert.equal(await airlock.releaseNow(b.id), 'send_failed');
    const byId = new Map((await airlock.listRun(runId)).map((r) => [r.id, r.status]));
    assert.equal(byId.get(a.id), 'releasing');
    assert.equal(byId.get(b.id), 'held');
    await airlock.cancelRun(runId);
  });

  it('email: a Redis outage in cancelRun() does not abort the rollback', async () => {
    const runId = rid('redisdown');
    const redis = new Proxy(infra.redis, {
      get: (t, k) => (k === 'del' ? async () => { throw new Error('Redis down'); } : (typeof (t as never)[k] === 'function' ? ((t as never)[k] as (...a: unknown[]) => unknown).bind(t) : (t as never)[k])),
    });
    const airlock = new Airlock({ pool: infra.pool, redis, mailer: { sendMail: async () => ({}) } as never, holdSeconds: 60, defaultFrom: 'a@example.test' });
    const held = await airlock.enqueue({ runId, to: 'x@example.test', subject: 'x', text: 'x' });
    const out = await airlock.cancelRun(runId);
    assert.deepEqual(out.cancelled, [held.id]);
  });

  it('Slack: posted but not marked released stays "releasing"; revert reports in_flight, then delivery_unknown when stale', async () => {
    const runId = rid('slpost');
    const slack = new SlackProxy({
      pool: failingPool(/SET status = 'released'/), redis: infra.redis, botToken: '', webhookUrl: '',
      externalPrefixes: ['ext-'], holdSeconds: 60, maxBulkItems: 10,
    });
    const r = await slack.post({ runId, channel: 'ext-acme', text: 'partner update' });
    assert.equal(r.status, 'held');
    const id = (r as { id: string }).id;
    assert.equal(await slack.releaseNow(id), 'released');
    assert.equal((await slack.listRun(runId))[0]!.status, 'releasing');
    assert.equal(await slack.releaseNow(id), 'not_held', 'never re-posted');
    assert.equal((await infra.pool.query('SELECT count(*)::int AS n FROM rollikey_slack_sink WHERE run_id = $1', [runId])).rows[0].n, 1);

    const snap = await snapshot(r.snapshotId);
    await assert.rejects(slack.compensate(snap), code('in_flight'));
    await infra.pool.query(`UPDATE rollikey_slack_queue SET releasing_at = now() - interval '10 minutes' WHERE id = $1`, [id]);
    await assert.rejects(slack.compensate(snap), code('delivery_unknown'));
    await infra.pool.query(`UPDATE rollikey_slack_sink SET deleted = true WHERE run_id = $1`, [runId]);
  });

  it('Slack: a held post cancelled by CAS, and a released post is retracted', async () => {
    const runId = rid('slcas');
    const r = await sp.slackPost({ runId, channel: 'general', text: '<!here> ship it' });
    const id = (r as { id: string }).id;
    assert.equal(await sp.slack.releaseNow(id), 'released');
    const rep = await sp.revert(runId);
    assert.ok(rep.complete);
    assert.equal(rep.steps[0]!.compensation?.type, 'slack_message_deleted');
    assert.equal((await infra.pool.query('SELECT bool_and(deleted) AS d FROM rollikey_slack_sink WHERE run_id = $1', [runId])).rows[0].d, true);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(g) SDK typed helpers and MCP run guards', () => {
  async function connect(guards = mcpGuardsFromEnv({})) {
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    await createMcpServer(sp, guards).connect(serverSide);
    return { clientSide };
  }

  it('typed helpers return { status: "blocked" } instead of throwing, and input can never override runId', async () => {
    const { clientSide } = await connect();
    const client = await RollikeyClient.connect(clientSide as never);
    try {
      const run = client.run(rid('sdk'));
      const blocked = await run.updateRows('customers', { plan: 'free' }, { status: 'suspended' });
      assert.equal(blocked.status, 'blocked');
      assert.equal(blocked.runId, run.runId);

      const other = rid('victim');
      const pay = fake.seedPayment(700);
      const res = await run.refund({ paymentIntentId: pay.pi.id, runId: other } as never);
      assert.equal(res.runId, run.runId);
      const info = await run.call<{ runId: string }>('rollikey_get_run', { runId: other });
      assert.equal(info.runId, run.runId);
      assert.equal((await infra.pool.query('SELECT 1 FROM rollikey_snapshots WHERE run_id = $1', [other])).rowCount, 0);

      const rev = await run.revert({ onDrift: 'halt' });
      assert.equal(rev.status, 'reverted');
      assert.equal(rev.onDrift, 'halt');
    } finally {
      await client.close();
    }
  });

  it('MCP guards: pinned run, hidden operator tools and cumulative per-run item cap', async () => {
    const pinned = rid('pinned');
    const { clientSide } = await connect({ pinnedRunId: pinned, hideOperatorTools: true, maxRunCents: 0, maxRunItems: 2 });
    const client = new Client({ name: 'hardening-test', version: '0.1.1' });
    await client.connect(clientSide);
    try {
      const names = (await client.listTools()).tools.map((t) => t.name);
      assert.equal(names.length, 13);
      assert.ok(!names.includes('rollikey_revert') && !names.includes('rollikey_stripe_capture_holds'));
      const post = async () => (await client.callTool({ name: 'rollikey_slack_post', arguments: { runId: 'elsewhere', channel: 'eng', text: 'hi' } })).structuredContent as Record<string, unknown>;
      assert.equal((await post()).runId, pinned);
      assert.equal((await post()).status, 'applied');
      const third = await post();
      assert.equal(third.status, 'blocked');
      assert.match(String(third.reason), /Run cap/);
    } finally {
      await client.close();
      await sp.revert(pinned);
    }
  });

  it('guards default to off: all 16 tools, no caps', () => {
    assert.deepEqual(mcpGuardsFromEnv({}), { hideOperatorTools: false, maxRunCents: 0, maxRunItems: 0 });
    assert.deepEqual(mcpGuardsFromEnv({ ROLLIKEY_MAX_RUN_DOLLARS: '12.5', ROLLIKEY_PINNED_RUN_ID: 'r1' }), { pinnedRunId: 'r1', hideOperatorTools: false, maxRunCents: 1250, maxRunItems: 0 });
    assert.throws(() => mcpGuardsFromEnv({ ROLLIKEY_PINNED_RUN_ID: 'bad id!' }));
  });
});
