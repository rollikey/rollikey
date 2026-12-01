/**
 * v0.1.2 polish: fence-aware completeAction, generated / identity columns, lazy connector init and
 * pool safety, airlock queue starvation, unrecallable webhook posts, paginated Stripe reconciliation,
 * GitHub PATCH receipts and S3 metadata drift.
 * Runs against the local Docker stack (Postgres, Redis, MinIO), the offline GitHub sandbox, the Slack
 * sink and an in-memory FakeStripe.
 *   docker compose up -d && npm run db:migrate && npm run db:seed && npm test
 */
import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, describe, it } from 'node:test';
import { DeleteObjectCommand, GetObjectCommand, HeadObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { InMemoryTransport } from '@modelcontextprotocol/server';
import pg from 'pg';
import { config as baseConfig } from '../src/config.js';
import { FakeStripe } from '../src/demo/fake-stripe.js';
import { Airlock, holdKey } from '../src/engine/airlock.js';
import { createRollikey, type Rollikey } from '../src/engine/index.js';
import { LATE_SIDE_EFFECT, completeAction, noteActionError, recordAction, runLockKey, type SnapshotRow } from '../src/engine/ledger.js';
import { SlackProxy, slackHoldKey } from '../src/engine/slack.js';
import { createInfra } from '../src/infra.js';
import { createMcpServer, mcpGuardsFromEnv } from '../src/mcp/server.js';
import { migrate } from '../src/scripts/migrate.js';
import { RollikeyClient } from '../../sdk/src/index.js';

const rid = (p: string) => `${p}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
const infra = createInfra();
const fake = new FakeStripe();
let sp: Rollikey;
const tables: string[] = [];

const code = (c: string) => (e: unknown) => (e as { code?: string }).code === c;
const snapshot = async (id: string) => (await infra.pool.query<SnapshotRow>('SELECT * FROM rollikey_snapshots WHERE id = $1', [id])).rows[0]!;
const fence = (runId: string) => infra.pool.query('INSERT INTO rollikey_runs (run_id) VALUES ($1) ON CONFLICT DO NOTHING', [runId]);
const pending = (runId: string, actionType: SnapshotRow['action_type'] = 'slack.post') =>
  recordAction(infra.pool, { runId, actionType, target: '#x', status: 'pending', request: {}, beforeState: { channel: 'x', mode: 'direct' }, rowsAffected: 1, amountCents: 0 });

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
  const name = `v012_${Math.random().toString(36).slice(2, 9)}`;
  await infra.pool.query(ddl(name));
  tables.push(name);
  return name;
}

// ---------------------------------------------------------------------------------------------
describe('(a) fence-aware completeAction and pre-lock fence check', () => {
  it('a late receipt on a revert_failed row is persisted and still rejected', async () => {
    const runId = rid('late');
    const snap = await pending(runId);
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'revert_failed', error = 'unresolved_intent' WHERE id = $1`, [snap.id]);
    const receipt = { mode: 'direct', channel: 'x', channelId: 'C1', ts: '171.0001' };
    await assert.rejects(completeAction(infra.pool, snap.id, receipt), code('late_side_effect'));
    const row = await snapshot(snap.id);
    assert.equal(row.status, 'revert_failed');
    assert.equal(row.error, LATE_SIDE_EFFECT);
    assert.deepEqual(row.after_state, receipt, 'the provider receipt is never lost');

    // v0.1.3: a receipt on a row whose revert already started is a late side effect: kept, and thrown.
    await assert.rejects(noteActionError(infra.pool, snap.id, 'ledger blip', { ...receipt, extra: 1 }), code('late_side_effect'));
    const noted = await snapshot(snap.id);
    assert.equal((noted.after_state as { extra?: number }).extra, 1, 'noteActionError records receipts on revert_failed rows');
    assert.equal(noted.error, LATE_SIDE_EFFECT, 'the late-side-effect marker is kept');
  });

  it('a pending row in a fenced run never becomes applied: receipt kept, row revert_failed', async () => {
    const runId = rid('fenced');
    const snap = await pending(runId);
    await fence(runId);
    await assert.rejects(completeAction(infra.pool, snap.id, { ts: '1.2' }), code('late_side_effect'));
    const row = await snapshot(snap.id);
    assert.equal(row.status, 'revert_failed');
    assert.deepEqual(row.after_state, { ts: '1.2' });
  });

  it('a late receipt flips any reverted row (real or noop compensation) to revert_failed (v0.1.3)', async () => {
    const runId = rid('revd');
    const real = await pending(runId);
    const noop = await pending(runId);
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'reverted', compensation = '{"type":"slack_message_deleted"}' WHERE id = $1`, [real.id]);
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'reverted', compensation = '{"type":"noop"}' WHERE id = $1`, [noop.id]);
    await fence(runId);
    await assert.rejects(completeAction(infra.pool, real.id, { ts: 'r' }), code('late_side_effect'));
    await assert.rejects(completeAction(infra.pool, noop.id, { ts: 'n' }), code('late_side_effect'));
    const r = await snapshot(real.id);
    const n = await snapshot(noop.id);
    // v0.1.3: an earlier revert may have run before this write landed, so it is never trusted.
    assert.equal(r.status, 'revert_failed');
    assert.equal(r.error, LATE_SIDE_EFFECT);
    assert.deepEqual(r.after_state, { ts: 'r' });
    assert.equal(n.status, 'revert_failed');
    assert.deepEqual(n.after_state, { ts: 'n' });
  });

  it('a fenced run fails fast with run_fenced even while its lock is held; an unfenced busy run maps 55P03 to run_busy', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'orig')`);
    const holder = await infra.pool.connect();
    const fencedRun = rid('fastfence');
    const busyRun = rid('busy');
    try {
      await fence(fencedRun);
      await holder.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(fencedRun)]);
      await holder.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(busyRun)]);
      const t0 = Date.now();
      await assert.rejects(sp.updateRows({ runId: fencedRun, table: t, where: { id: 1 }, set: { name: 'x' } }), code('run_fenced'));
      assert.ok(Date.now() - t0 < 2000, `fenced run must not wait on the lock (took ${Date.now() - t0}ms)`);
      await assert.rejects(sp.updateRows({ runId: busyRun, table: t, where: { id: 1 }, set: { name: 'x' } }), code('run_busy'));
    } finally {
      await holder.query('SELECT pg_advisory_unlock_all()').catch(() => {});
      holder.release();
    }
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'orig');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(b) identity and generated columns', () => {
  it('GENERATED ALWAYS AS IDENTITY + a generated column: deleted rows restore with their ids, updates restore cleanly', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (
      id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      price INT NOT NULL, qty INT NOT NULL,
      total INT GENERATED ALWAYS AS (price * qty) STORED)`);
    await infra.pool.query(`INSERT INTO ${t} (price, qty) VALUES (10, 2), (5, 3), (7, 1)`);
    const orig = (await infra.pool.query(`SELECT * FROM ${t} ORDER BY id`)).rows;

    const runId = rid('ident');
    assert.equal((await sp.updateRows({ runId, table: t, where: { id: orig[0].id }, set: { qty: 9 } })).status, 'applied');
    assert.equal((await sp.deleteRows({ runId, table: t, where: { price: { op: 'lte', value: 7 } } })).status, 'applied');
    await assert.rejects(sp.updateRows({ runId, table: t, where: { id: orig[0].id }, set: { total: 1 } }), code('generated_column'));

    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual((await infra.pool.query(`SELECT * FROM ${t} ORDER BY id`)).rows, orig);
  });

  it('ON UPDATE CASCADE gate: updating a referenced column is blocked; other columns are not', async () => {
    const parent = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, code TEXT UNIQUE NOT NULL, note TEXT)`);
    const child = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, parent_code TEXT REFERENCES ${parent}(code) ON UPDATE CASCADE)`);
    await infra.pool.query(`INSERT INTO ${parent} VALUES (1, 'A', 'n')`);
    await infra.pool.query(`INSERT INTO ${child} VALUES (1, 'A')`);
    const runId = rid('updcascade');
    const blocked = await sp.updateRows({ runId, table: parent, where: { id: 1 }, set: { code: 'B' } });
    assert.equal(blocked.status, 'blocked');
    assert.match((blocked as { reason: string }).reason, /ON UPDATE CASCADE/);
    assert.equal((await sp.updateRows({ runId, table: parent, where: { id: 1 }, set: { note: 'agent' } })).status, 'applied');
    assert.equal((await infra.pool.query(`SELECT parent_code FROM ${child} WHERE id = 1`)).rows[0].parent_code, 'A');
    assert.ok((await sp.revert(runId)).complete);
  });
});

// ---------------------------------------------------------------------------------------------
describe('(c) lazy S3 init and pool safety', () => {
  it('revert() of a Postgres-only run succeeds while the S3 endpoint is unreachable', async () => {
    const deadS3 = new S3Client({
      endpoint: 'http://127.0.0.1:9', region: 'us-east-1', forcePathStyle: true,
      credentials: { accessKeyId: 'x', secretAccessKey: 'y' }, maxAttempts: 1,
    });
    const noS3 = createRollikey({ infra: { ...infra, s3: deadS3, stripe: fake.asStripe(), close: async () => {} }, config: baseConfig, log: () => {} });
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'orig')`);
    const runId = rid('nos3');
    assert.equal((await noS3.updateRows({ runId, table: t, where: { id: 1 }, set: { name: 'agent' } })).status, 'applied');
    const rep = await noS3.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'orig');
    // init() rejects, and is retried (not cached) on the next call.
    await assert.rejects(noS3.init());
    await assert.rejects(noS3.init());
    deadS3.destroy();
  });

  it('12 concurrent revert() calls on a 12-connection pool never deadlock on pool checkout', async () => {
    const pool = new pg.Pool({ connectionString: baseConfig.databaseUrl, max: 12, connectionTimeoutMillis: 8_000 });
    try {
      const small = createRollikey({ infra: { ...infra, pool, stripe: fake.asStripe(), close: async () => {} }, config: baseConfig, log: () => {} });
      const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`);
      const runs = Array.from({ length: 12 }, (_, i) => ({ id: i + 1, runId: rid(`conc${i}`) }));
      await infra.pool.query(`INSERT INTO ${t} SELECT g, 'orig' FROM generate_series(1, 12) g`);
      for (const r of runs) await small.updateRows({ runId: r.runId, table: t, where: { id: r.id }, set: { name: 'agent' } });
      const reports = await Promise.all(runs.map((r) => small.revert(r.runId)));
      assert.ok(reports.every((r) => r.complete), JSON.stringify(reports.filter((r) => !r.complete)));
      assert.equal((await infra.pool.query(`SELECT count(*)::int AS n FROM ${t} WHERE name = 'orig'`)).rows[0].n, 12);
    } finally {
      await pool.end();
    }
  });

  it('an acknowledged revert_failed step can be skipped by the operator', async () => {
    const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`);
    await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'orig')`);
    const runId = rid('skip');
    await sp.updateRows({ runId, table: t, where: { id: 1 }, set: { name: 'agent' } });
    const stuck = await pending(runId); // a direct Slack post with no receipt: never auto-resolvable
    const halted = await sp.revert(runId);
    assert.equal(halted.complete, false);
    assert.equal(halted.steps[0]!.code, 'unresolved_intent');
    const rep = await sp.revert(runId, { skipStepIds: [stuck.id] });
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.deepEqual(rep.skipped, [stuck.id]);
    assert.equal(rep.steps[0]!.status, 'skipped');
    assert.equal((await snapshot(stuck.id)).status, 'revert_failed', 'a skipped step is never reported as reverted');
    assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'orig');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(d) airlock starvation and unrecallable webhook posts', () => {
  it('fenced email and Slack rows never starve unrelated runs out of the LIMIT', async () => {
    const sent: string[] = [];
    const airlock = new Airlock({
      pool: infra.pool, redis: infra.redis, holdSeconds: 0, defaultFrom: 'a@example.test',
      mailer: { sendMail: async (m: { headers: Record<string, string> }) => (sent.push(m.headers['X-Rollikey-Run-Id']!), { messageId: 'x' }) } as never,
    });
    const slack = new SlackProxy({ pool: infra.pool, redis: infra.redis, botToken: '', webhookUrl: '', externalPrefixes: ['ext-'], holdSeconds: 0, maxBulkItems: 100 });
    const fencedRun = rid('starve');
    const liveRun = rid('live');
    const fencedMail: string[] = [];
    const fencedSlack: string[] = [];
    for (let i = 0; i < 6; i++) {
      fencedMail.push((await airlock.enqueue({ runId: fencedRun, to: 'x@example.test', subject: `f${i}`, text: 'f' })).id);
      fencedSlack.push((await slack.post({ runId: fencedRun, channel: 'ext-acme', text: `f${i}` }) as { id: string }).id);
    }
    const liveMail = (await airlock.enqueue({ runId: liveRun, to: 'x@example.test', subject: 'live', text: 'live' })).id;
    const liveSlack = (await slack.post({ runId: liveRun, channel: 'ext-acme', text: 'live' }) as { id: string }).id;
    // Fenced rows are the oldest due rows; Redis holds are cleared so only release_at matters.
    await infra.pool.query(`UPDATE rollikey_airlock_queue SET release_at = now() - interval '2 hours' WHERE id = ANY($1)`, [fencedMail]);
    await infra.pool.query(`UPDATE rollikey_slack_queue SET release_at = now() - interval '2 hours' WHERE id = ANY($1)`, [fencedSlack]);
    await infra.pool.query(`UPDATE rollikey_airlock_queue SET release_at = now() - interval '1 hour' WHERE id = $1`, [liveMail]);
    await infra.pool.query(`UPDATE rollikey_slack_queue SET release_at = now() - interval '1 hour' WHERE id = $1`, [liveSlack]);
    await infra.redis.del(...fencedMail.map(holdKey), holdKey(liveMail), ...fencedSlack.map(slackHoldKey), slackHoldKey(liveSlack));
    await fence(fencedRun);

    for (let i = 0; i < 5 && !sent.includes(liveRun); i++) await airlock.releaseDue(5);
    for (let i = 0; i < 5; i++) await slack.releaseDue(5);
    assert.ok(sent.includes(liveRun), 'the unrelated run was released');
    assert.ok(!sent.includes(fencedRun), 'no fenced email was sent');
    const mailStatus = new Map((await airlock.listRun(liveRun)).map((r) => [r.id, r.status]));
    assert.equal(mailStatus.get(liveMail), 'released');
    assert.equal((await slack.listRun(liveRun))[0]!.status, 'released');
    assert.ok((await slack.listRun(fencedRun)).every((r) => r.status === 'held'));

    await airlock.cancelRun(fencedRun);
    await slack.cancelRun(fencedRun);
    await sp.revert(liveRun);
  });

  it('a Slack post already sent via webhook is reported unrecallable and never blocks earlier LIFO steps', async () => {
    const hits: unknown[] = [];
    const server: Server = createServer((req, res) => { req.resume(); hits.push(req.url); res.writeHead(200).end('ok'); });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/hook`;
    try {
      const hook = createRollikey({
        infra: { ...infra, stripe: fake.asStripe(), close: async () => {} },
        config: { ...baseConfig, slack: { ...baseConfig.slack, botToken: '', webhookUrl: url } },
        log: () => {},
      });
      const t = await table((n) => `CREATE TABLE ${n} (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`);
      await infra.pool.query(`INSERT INTO ${t} VALUES (1, 'orig')`);
      const runId = rid('webhook');
      await hook.updateRows({ runId, table: t, where: { id: 1 }, set: { name: 'agent' } });
      const post = await hook.slackPost({ runId, channel: 'eng', text: 'deploy done' });
      assert.equal(post.status, 'held', 'webhook posts are airlocked');
      assert.equal(await hook.slack.releaseNow((post as { id: string }).id), 'released');
      assert.equal(hits.length, 1);

      const rep = await hook.revert(runId);
      assert.ok(rep.complete, JSON.stringify(rep.steps));
      assert.equal(rep.unrecallable.length, 1);
      assert.equal(rep.unrecallable[0]!.compensation.type, 'webhook_already_sent');
      assert.equal(rep.unrecallable[0]!.compensation.unrecallable, true);
      assert.equal((await infra.pool.query(`SELECT name FROM ${t} WHERE id = 1`)).rows[0].name, 'orig', 'the earlier Postgres step was still reverted');
    } finally {
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

// ---------------------------------------------------------------------------------------------
describe('(e) Stripe reconciliation across pages', () => {
  it('a pending refund hidden behind more than 100 newer refunds is found and compensated, not treated as never created', async () => {
    const pay = fake.seedPayment(100_000);
    const runId = rid('paged');
    const r = await sp.refund({ runId, paymentIntentId: pay.pi.id, amountCents: 500 });
    const refundId = (r as { refundId: string }).refundId;
    // Simulate a crash after Stripe accepted the refund but before the ledger recorded it.
    await infra.pool.query(`UPDATE rollikey_snapshots SET status = 'pending', after_state = NULL WHERE id = $1`, [r.snapshotId]);
    for (let i = 0; i < 120; i++) await fake.refunds.create({ charge: pay.charge.id, amount: 1 });
    const rep = await sp.revert(runId);
    assert.ok(rep.complete, JSON.stringify(rep.steps));
    assert.equal(rep.steps[0]!.compensation?.type, 'recharged');
    assert.equal(rep.steps[0]!.compensation?.refundId, refundId);
    const pages = fake.calls.filter((c) => c.op === 'refunds.list' && (c.params as { charge?: string }).charge === pay.charge.id);
    assert.ok(pages.length >= 2, 'more than one page was read');
  });

  it('a captured hold is refunded once: a retry reconciles via metadata, and a pending refund halts as in_flight', async () => {
    const runId = rid('holdref');
    const hold = await sp.authorizeHold({ runId, amountCents: 1_200, customerId: 'cus_x', paymentMethodId: 'pm_x' });
    assert.equal(hold.status, 'applied');
    await sp.captureHolds(runId);
    const piId = (hold as { paymentIntentId: string }).paymentIntentId;
    const refundsOf = () => [...fake.refundMap.values()].filter((x) => x.payment_intent === piId);

    const origCreate = fake.refunds.create;
    fake.refunds.create = async (p, o) => ({ ...(await origCreate(p, o)), status: 'pending' }) as never;
    try {
      const first = await sp.revert(runId);
      assert.equal(first.steps[0]!.code, 'in_flight');
    } finally {
      fake.refunds.create = origCreate;
    }
    assert.equal(refundsOf().length, 1);

    (fake as unknown as { idem: Map<string, unknown> }).idem.clear(); // past Stripe's idempotency window
    const retry = await sp.revert(runId);
    assert.ok(retry.complete, JSON.stringify(retry.steps));
    assert.equal(retry.steps[0]!.compensation?.type, 'captured_hold_refunded');
    assert.match(String(retry.steps[0]!.compensation?.note), /Reconciled/);
    assert.equal(refundsOf().length, 1, 'still exactly one refund');
  });
});

// ---------------------------------------------------------------------------------------------
describe('(f) GitHub PATCH receipt, S3 metadata drift and SDK / MCP polish', () => {
  const bucket = () => sp.config.s3.defaultBucket;

  it('github: the PATCH response is the receipt (no follow-up GET)', async () => {
    const repo = sp.config.github.defaultRepo;
    const n = 7;
    const original = await sp.github.readItem(repo, n, 'issue');
    const realFetch = globalThis.fetch;
    const gets: string[] = [];
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      if ((init?.method ?? 'GET') === 'GET' && String(input).includes(`/issues/${n}`)) gets.push(String(input));
      return realFetch(input, init);
    }) as typeof fetch;
    const runId = rid('ghpatch');
    try {
      const r = await sp.updateIssues({ runId, numbers: [n], patch: { title: 'agent receipt' } });
      assert.equal(r.status, 'applied');
    } finally {
      globalThis.fetch = realFetch;
    }
    assert.equal(gets.length, 1, 'only the pre-flight GET');
    const snap = (await infra.pool.query<SnapshotRow>('SELECT * FROM rollikey_snapshots WHERE run_id = $1', [runId])).rows[0]!;
    assert.equal((snap.after_state as { items: { title: string }[] }).items[0]!.title, 'agent receipt');
    assert.ok((await sp.revert(runId)).complete);
    assert.equal((await sp.github.readItem(repo, n, 'issue')).title, original.title);
  });

  it('s3.put: a metadata-only rewrite (same bytes) halts with object_drift; overwrite restores the vaulted metadata', async () => {
    const runId = rid('s3meta');
    const key = `t/${runId}/meta.txt`;
    const s3 = sp.infra.s3;
    await s3.send(new PutObjectCommand({ Bucket: bucket(), Key: key, Body: 'v1', Metadata: { owner: 'alice' } }));
    assert.equal((await sp.putObject({ runId, key, body: 'agent', metadata: { owner: 'agent' } })).status, 'applied');
    await s3.send(new PutObjectCommand({ Bucket: bucket(), Key: key, Body: 'agent', Metadata: { owner: 'human' } }));
    const halted = await sp.revert(runId);
    assert.equal(halted.complete, false);
    assert.equal(halted.steps[0]!.code, 'object_drift');
    assert.equal((await s3.send(new HeadObjectCommand({ Bucket: bucket(), Key: key }))).Metadata?.owner, 'human');

    assert.ok((await sp.revert(runId, { onDrift: 'overwrite' })).complete);
    const head = await s3.send(new HeadObjectCommand({ Bucket: bucket(), Key: key }));
    assert.equal(head.Metadata?.owner, 'alice');
    assert.equal(await (await s3.send(new GetObjectCommand({ Bucket: bucket(), Key: key }))).Body!.transformToString(), 'v1');
    await s3.send(new DeleteObjectCommand({ Bucket: bucket(), Key: key }));
  });

  it('SDK tools() strips runId inside allOf; run caps count airlock emails and return full BlockedAction fields', async () => {
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    await createMcpServer(sp, { ...mcpGuardsFromEnv({}), maxRunItems: 2 }).connect(serverSide);
    const client = await RollikeyClient.connect(clientSide as never);
    try {
      const tools = await client.tools();
      assert.equal(tools.length, 16);
      assert.ok(!JSON.stringify(tools).includes('"runId"'), 'no runId anywhere in any schema');

      const run = client.run(rid('capmail'));
      assert.equal((await run.sendEmail({ to: 'x@example.test', subject: '1', text: '1' })).status, 'held');
      assert.equal((await run.sendEmail({ to: 'x@example.test', subject: '2', text: '2' })).status, 'held');
      const third = await run.sendEmail({ to: 'x@example.test', subject: '3', text: '3' });
      assert.equal(third.status, 'blocked');
      const b = third as { seq: number; snapshotId: string; reason: string; amountCents: number };
      assert.match(b.reason, /Run cap/);
      assert.ok(b.seq >= 1 && /^\d+$/.test(b.snapshotId));
      assert.equal((await snapshot(b.snapshotId)).action_type, 'email.send');
      await run.revert();
    } finally {
      await client.close();
    }
  });
});
