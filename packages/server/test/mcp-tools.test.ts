/**
 * MCP surface tests: a real MCP Client talks to createMcpServer() over an in-memory transport,
 * against the local Docker stack (Postgres, Redis, MinIO), the offline GitHub sandbox, the Slack sink
 * and an in-memory FakeStripe. Every one of the 15 tools is called by its literal name.
 *   docker compose up -d && npm test
 */
import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { Client } from '@modelcontextprotocol/client';
import { InMemoryTransport } from '@modelcontextprotocol/server';
import { config as baseConfig } from '../src/config.js';
import { FakeStripe } from '../src/demo/fake-stripe.js';
import { createRollikey, type Rollikey } from '../src/engine/index.js';
import { createInfra } from '../src/infra.js';
import { createMcpServer, type McpGuards } from '../src/mcp/server.js';
import { migrate } from '../src/scripts/migrate.js';

const rid = (p: string) => `${p}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
const infra = createInfra();
const fake = new FakeStripe();
let sp: Rollikey;
let client: Client;

type Out = Record<string, any> & { status?: string };
type Call = (name: string, args: Record<string, unknown>) => Promise<{ sc: Out; isError: boolean }>;
const caller = (c: Client): Call => async (name, args) => {
  const res = await c.callTool({ name, arguments: args });
  assert.ok(res.structuredContent, `${name} returned structuredContent`);
  return { sc: res.structuredContent as Out, isError: Boolean(res.isError) };
};
let call: Call;

const engine = (config: typeof baseConfig): Rollikey =>
  createRollikey({ infra: { ...infra, stripe: fake.asStripe(), close: async () => {} }, config, log: () => {} });

async function connect(target: Rollikey, guards?: McpGuards): Promise<Client> {
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  await (guards ? createMcpServer(target, guards) : createMcpServer(target)).connect(serverSide);
  const c = new Client({ name: 'mcp-tools-test', version: '0.2.0' });
  await c.connect(clientSide);
  return c;
}

const repo = () => sp.config.github.defaultRepo;
const sandbox = (path: string, method = 'GET') =>
  fetch(`http://127.0.0.1:${sp.config.github.sandboxPort}/repos/${repo()}/${path}`, { method });
const customer = async (id: unknown) => (await infra.pool.query('SELECT * FROM customers WHERE id = $1', [id])).rows[0];
const sinkText = async (ts: string) => (await infra.pool.query('SELECT text FROM rollikey_slack_sink WHERE ts = $1', [ts])).rows[0]?.text;

before(async () => {
  await migrate(infra.pool);
  sp = engine({ ...baseConfig, stripeConnect: { feeBps: 0, account: '' } });
  await sp.init();
  assert.equal(sp.github.live, false, 'tests must use the offline GitHub sandbox');
  assert.equal(sp.slack.backend, 'sink', 'tests must use the local Slack sink');
  client = await connect(sp);
  call = caller(client);
});
after(async () => {
  await client?.close();
  await infra.close();
});

const ANNOTATIONS: Record<string, [readOnly: boolean, destructive: boolean, idempotent: boolean, openWorld: boolean]> = {
  rollikey_get_run: [true, false, true, false],
  rollikey_revert: [false, true, true, true],
  rollikey_db_insert: [false, false, false, false],
  rollikey_db_update: [false, true, false, false],
  rollikey_db_delete: [false, true, false, false],
  rollikey_stripe_authorize_hold: [false, false, false, true],
  rollikey_stripe_capture_holds: [false, true, true, true],
  rollikey_stripe_refund: [false, true, false, true],
  rollikey_s3_put_object: [false, true, false, true],
  rollikey_s3_delete_objects: [false, true, false, true],
  rollikey_github_create_item: [false, false, false, true],
  rollikey_github_update_items: [false, true, false, true],
  rollikey_slack_post: [false, false, false, true],
  rollikey_slack_edit_message: [false, true, false, true],
  rollikey_send_email: [false, false, false, true],
};
const EXPECTED = Object.keys(ANNOTATIONS);

describe('tool annotations', () => {
  it('lists exactly the 15 v0.2.0 tools, in order', async () => {
    const { tools } = await client.listTools();
    assert.equal(EXPECTED.length, 15);
    assert.deepEqual(tools.map((t) => t.name), EXPECTED);
  });

  it('every tool carries its four explicit hints', async () => {
    const { tools } = await client.listTools();
    for (const t of tools) {
      const [readOnlyHint, destructiveHint, idempotentHint, openWorldHint] = ANNOTATIONS[t.name]!;
      assert.deepEqual(t.annotations, { readOnlyHint, destructiveHint, idempotentHint, openWorldHint }, t.name);
    }
    assert.deepEqual(tools.filter((t) => t.annotations?.readOnlyHint).map((t) => t.name), ['rollikey_get_run']);
  });

  it('hides the two operator tools when the guard asks for it', async () => {
    const agent = await connect(sp, { hideOperatorTools: true, maxRunCents: 0, maxRunItems: 0 });
    try {
      const names = (await agent.listTools()).tools.map((t) => t.name);
      assert.deepEqual(names, EXPECTED.filter((n) => n !== 'rollikey_revert' && n !== 'rollikey_stripe_capture_holds'));
      assert.ok(!(agent.getInstructions() ?? '').includes('rollikey_stripe_capture_holds'));
    } finally {
      await agent.close();
    }
  });
});

type JsonSchema = {
  description?: string; properties?: Record<string, JsonSchema>; required?: string[]; items?: JsonSchema; anyOf?: JsonSchema[]; allOf?: unknown;
  type?: unknown; enum?: unknown[];
};
function undocumented(schema: JsonSchema, path: string, out: string[] = []): string[] {
  for (const [k, p] of Object.entries(schema.properties ?? {})) {
    if (!p.description) out.push(`${path}.${k}`);
    undocumented(p, `${path}.${k}`, out);
  }
  if (schema.items) undocumented(schema.items, `${path}[]`, out);
  for (const v of schema.anyOf ?? []) undocumented(v, path, out);
  return out;
}

describe('protocol introspection', () => {
  it('advertises server instructions covering runId, get_run, capture and revert', () => {
    const text = client.getInstructions() ?? '';
    for (const s of ['runId', 'rollikey_get_run', 'rollikey_stripe_capture_holds', 'rollikey_revert', 'LIFO', 'stepStatus', 'paymentIntentIds']) assert.ok(text.includes(s), s);
    assert.equal(client.getServerVersion()?.version, '0.2.0');
  });

  it('every tool has a title and a flat, fully described input and output schema', async () => {
    const { tools } = await client.listTools();
    for (const t of tools) {
      assert.ok(t.title, `${t.name} title`);
      assert.ok((t.description ?? '').length > 200, `${t.name} description`);
      assert.equal(t.outputSchema?.type, 'object', `${t.name} outputSchema`);
      assert.ok(Object.keys(t.outputSchema?.properties ?? {}).length > 0, `${t.name} outputSchema has fields`);
      assert.equal((t.inputSchema as JsonSchema).allOf, undefined, `${t.name} inputSchema has no allOf`);
      assert.deepEqual(undocumented(t.inputSchema as JsonSchema, `${t.name}.input`), []);
      assert.deepEqual(undocumented(t.outputSchema as JsonSchema, `${t.name}.output`), []);
      assert.ok((t.inputSchema as JsonSchema).required?.includes('runId'), `${t.name} requires runId`);
    }
  });

  it('no tool text names a tool that is not on the surface', async () => {
    const { tools } = await client.listTools();
    for (const t of tools) {
      for (const ref of JSON.stringify(t).match(/rollikey_[a-z0-9_]+/g) ?? []) assert.ok(EXPECTED.includes(ref), `${t.name} mentions ${ref}`);
    }
  });

  it('advertises the new parameters with their exact shapes', async () => {
    const { tools } = await client.listTools();
    const input = (name: string) => tools.find((t) => t.name === name)!.inputSchema as JsonSchema;
    const run = input('rollikey_get_run');
    assert.deepEqual(run.required, ['runId']);
    assert.deepEqual(run.properties!.stepStatus!.enum, ['pending', 'applied', 'blocked', 'failed', 'reverting', 'reverted', 'revert_failed']);
    assert.deepEqual(run.properties!.airlockStatus!.enum, ['held', 'releasing', 'released', 'cancelled', 'failed']);
    const capture = input('rollikey_stripe_capture_holds');
    assert.deepEqual(capture.required, ['runId']);
    assert.equal(capture.properties!.paymentIntentIds!.type, 'array');
    assert.deepEqual(input('rollikey_db_insert').required, ['runId', 'table', 'rows']);
    assert.deepEqual(input('rollikey_github_create_item').required, ['runId', 'kind', 'title']);
    assert.deepEqual(input('rollikey_github_create_item').properties!.kind!.enum, ['issue', 'pull']);
    assert.deepEqual(input('rollikey_github_update_items').required, ['runId', 'kind', 'numbers']);
    assert.deepEqual(Object.keys(input('rollikey_github_update_items').properties!.patch!.properties!).sort(), ['base', 'body', 'labels', 'state', 'title']);
    assert.deepEqual(input('rollikey_slack_edit_message').required, ['runId', 'channel', 'ts', 'text']);
    assert.equal(input('rollikey_send_email').properties!.to!.type, 'array');
  });

  it('lists the two run prompts and renders them with the runId', async () => {
    const { prompts } = await client.listPrompts();
    assert.deepEqual(prompts.map((p) => p.name).sort(), ['audit_before_capture', 'recover_drifted_run']);
    for (const p of prompts) assert.deepEqual(p.arguments?.map((a) => [a.name, a.required]), [['runId', true]]);
    const audit = await client.getPrompt({ name: 'audit_before_capture', arguments: { runId: 'run_prompt_1' } });
    const text = (audit.messages[0]!.content as { text: string }).text;
    for (const s of ['rollikey_get_run', 'run_prompt_1', 'rollikey_stripe_capture_holds', 'paymentIntentIds', 'airlockStatus']) assert.ok(text.includes(s), s);
    const recover = await client.getPrompt({ name: 'recover_drifted_run', arguments: { runId: 'run_prompt_1' } });
    const recoverText = (recover.messages[0]!.content as { text: string }).text;
    for (const s of ['skipStepIds', 'stepStatus "revert_failed"', 'run_prompt_1']) assert.ok(recoverText.includes(s), s);
    for (const ref of `${text}\n${recoverText}`.match(/rollikey_[a-z0-9_]+/g) ?? []) assert.ok(EXPECTED.includes(ref), ref);
  });

  it('exposes rollikey://runs/{runId} as a read-only JSON resource template', async () => {
    const { resourceTemplates } = await client.listResourceTemplates();
    assert.deepEqual(resourceTemplates.map((t) => [t.uriTemplate, t.mimeType]), [['rollikey://runs/{runId}', 'application/json']]);
    const runId = rid('mcp_res');
    const rows = Array.from({ length: 11 }, (_, i) => ({ name: `Res ${i}`, email: `${runId}_${i}@example.test`, plan: 'free', status: 'active' }));
    assert.equal((await call('rollikey_db_insert', { runId, table: 'customers', rows })).sc.status, 'blocked');
    const res = await client.readResource({ uri: `rollikey://runs/${runId}` });
    const body = JSON.parse((res.contents[0] as { text: string }).text);
    assert.equal(res.contents[0]!.mimeType, 'application/json');
    assert.equal(body.runId, runId);
    assert.equal(body.snapshots.length, 1);
    assert.equal(body.snapshots[0].status, 'blocked');
  });

  it('returns structuredContent that mirrors the text content', async () => {
    const res = await client.callTool({ name: 'rollikey_get_run', arguments: { runId: rid('mcp_empty') } });
    assert.equal(res.isError, undefined);
    assert.deepEqual(JSON.parse((res.content as { text: string }[])[0]!.text), res.structuredContent);
    assert.deepEqual({ ...(res.structuredContent as object), runId: '' }, { runId: '', snapshots: [], emails: [], slack: [] });
  });
});

describe('tool calls', () => {
  it('rollikey_db_update + rollikey_get_run + rollikey_revert', async () => {
    const runId = rid('mcp_dbu');
    const email = `${runId}@example.test`;
    const ins = await infra.pool.query(`INSERT INTO customers (name, email, plan, status) VALUES ('MCP Test', $1, 'free', 'active') RETURNING id`, [email]);
    const id = Number(ins.rows[0].id);
    try {
      const u = await call('rollikey_db_update', { runId, table: 'customers', where: { id }, set: { status: 'suspended' } });
      assert.equal(u.sc.status, 'applied');
      assert.equal(u.sc.rowsAffected, 1);
      const run = await call('rollikey_get_run', { runId });
      assert.equal(run.isError, false);
      assert.ok(JSON.stringify(run.sc).includes(runId));
      const rev = await call('rollikey_revert', { runId });
      assert.equal(rev.sc.status, 'reverted');
      assert.equal((await customer(id)).status, 'active');
    } finally {
      await infra.pool.query('DELETE FROM customers WHERE id = $1', [id]);
    }
  });

  it('rollikey_db_delete is snapshotted and restored by revert', async () => {
    const runId = rid('mcp_dbd');
    const email = `${runId}@example.test`;
    const ins = await infra.pool.query(`INSERT INTO customers (name, email, plan, status) VALUES ('MCP Del', $1, 'free', 'active') RETURNING id`, [email]);
    const id = Number(ins.rows[0].id);
    try {
      const d = await call('rollikey_db_delete', { runId, table: 'customers', where: { id } });
      assert.equal(d.sc.status, 'applied');
      assert.equal(await customer(id), undefined);
      const rev = await call('rollikey_revert', { runId });
      assert.equal(rev.sc.status, 'reverted');
      assert.ok(await customer(id));
    } finally {
      await infra.pool.query('DELETE FROM customers WHERE id = $1', [id]);
    }
  });

  it('rollikey_stripe_refund refunds and is compensated on revert', async () => {
    const runId = rid('mcp_ref');
    const pay = fake.seedPayment(5_000);
    const r = await call('rollikey_stripe_refund', { runId, paymentIntentId: pay.pi.id });
    assert.equal(r.sc.status, 'applied');
    assert.equal(r.sc.amountCents, 5_000);
    assert.ok(String(r.sc.refundId).startsWith('re_'));
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
  });

  it('a refund without amountCents counts its resolved amount toward the per-run dollar cap', async () => {
    const runId = rid('mcp_refcap');
    const capped = await connect(sp, { hideOperatorTools: false, maxRunCents: 6_000, maxRunItems: 0 });
    try {
      const first = await capped.callTool({ name: 'rollikey_stripe_refund', arguments: { runId, paymentIntentId: fake.seedPayment(5_000).pi.id } });
      assert.equal((first.structuredContent as Out).status, 'applied');
      const second = await capped.callTool({ name: 'rollikey_stripe_refund', arguments: { runId, paymentIntentId: fake.seedPayment(5_000).pi.id } });
      const sc = second.structuredContent as Out;
      assert.equal(second.isError, true);
      assert.equal(sc.status, 'blocked');
      assert.equal(sc.amountCents, 5_000);
      assert.match(sc.reason, /\$100\.00 \(cap \$60\.00 per run\)/);
    } finally {
      await capped.close();
      assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
    }
  });

  it('rollikey_send_email is queued in the airlock and cancelled by revert', async () => {
    const runId = rid('mcp_mail');
    const e = await call('rollikey_send_email', { runId, to: ['x@example.test'], subject: `[${runId}] hi`, text: 'hi' });
    assert.equal(e.sc.status, 'held');
    const single = await call('rollikey_send_email', { runId, to: 'y@example.test', subject: `[${runId}] one address`, text: 'hi' });
    assert.equal(single.sc.status, 'held', 'a bare string recipient is still accepted');
    const rev = await call('rollikey_revert', { runId });
    assert.equal(rev.sc.status, 'reverted');
    assert.equal(rev.sc.emails.cancelled.length, 2);
  });

  it('rollikey_s3_put_object + rollikey_s3_delete_objects are vaulted and restored', async () => {
    const runId = rid('mcp_s3');
    const key = `t/${runId}/a.txt`;
    const put = await call('rollikey_s3_put_object', { runId, key, body: 'hello' });
    assert.equal(put.sc.status, 'applied');
    const del = await call('rollikey_s3_delete_objects', { runId, keys: [key] });
    assert.equal(del.sc.status, 'applied');
    assert.deepEqual(del.sc.keys, [key]);
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
  });

  it('rollikey_slack_post applies a normal message and revert deletes it', async () => {
    const runId = rid('mcp_slack');
    const p = await call('rollikey_slack_post', { runId, channel: 'eng', text: 'normal message' });
    assert.equal(p.sc.status, 'applied');
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
  });
});

describe('rollikey_db_insert', () => {
  const row = (runId: string, i: number, extra: Record<string, unknown> = {}) =>
    ({ name: `Insert ${i}`, email: `${runId}_${i}@example.test`, plan: 'free', status: 'active', ...extra });

  it('inserts rows, records them with a null before state, and revert deletes exactly those rows', async () => {
    const runId = rid('mcp_ins');
    const r = await call('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 1), row(runId, 2, { balance_cents: 1_200 })] });
    assert.equal(r.isError, false);
    assert.equal(r.sc.status, 'applied');
    assert.equal(r.sc.rowsAffected, 2);
    assert.equal(r.sc.amountCents, 1_200);
    const ids = r.sc.rows.map((x: { id: unknown }) => x.id);
    assert.equal(ids.length, 2);
    for (const id of ids) assert.ok(await customer(id), `row ${id} exists`);

    const snap = (await call('rollikey_get_run', { runId })).sc.snapshots[0];
    assert.equal(snap.action_type, 'db.insert');
    assert.equal(snap.before_state, null);
    assert.equal(snap.after_state.table, 'customers');
    assert.equal(snap.after_state.pkColumn, 'id');
    assert.deepEqual(snap.after_state.rows.map((x: { id: unknown }) => String(x.id)), ids.map(String));

    const rev = await call('rollikey_revert', { runId });
    assert.equal(rev.sc.status, 'reverted');
    assert.equal(rev.sc.steps[0].compensation.type, 'rows_removed');
    for (const id of ids) assert.equal(await customer(id), undefined, `row ${id} was deleted`);
    const fenced = await call('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 3)] });
    assert.equal(fenced.isError, true);
    assert.equal(fenced.sc.code, 'run_fenced');
  });

  it('revert halts on a row edited after the insert, then onDrift "overwrite" removes it', async () => {
    const runId = rid('mcp_insdrift');
    const r = await call('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 1), row(runId, 2)] });
    const [kept, edited] = r.sc.rows.map((x: { id: unknown }) => x.id);
    await infra.pool.query(`UPDATE customers SET name = 'edited by someone else' WHERE id = $1`, [edited]);
    const halted = await call('rollikey_revert', { runId });
    assert.equal(halted.sc.status, 'partial');
    assert.equal(halted.sc.steps[0].status, 'revert_failed');
    assert.equal(halted.sc.steps[0].code, 'row_drift');
    assert.deepEqual(halted.sc.steps[0].drifted.map(String), [String(edited)]);
    assert.ok(await customer(kept), 'nothing is deleted while the step is halted');
    assert.equal((await customer(edited)).name, 'edited by someone else');
    const failed = await call('rollikey_get_run', { runId, stepStatus: 'revert_failed' });
    assert.equal(failed.sc.snapshots.length, 1);

    const forced = await call('rollikey_revert', { runId, onDrift: 'overwrite' });
    assert.equal(forced.sc.status, 'reverted');
    assert.equal(await customer(kept), undefined);
    assert.equal(await customer(edited), undefined);
  });

  it('revert treats a row that is already gone as removed, not as drift', async () => {
    const runId = rid('mcp_insgone');
    const r = await call('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 1), row(runId, 2)] });
    const [gone, live] = r.sc.rows.map((x: { id: unknown }) => x.id);
    await infra.pool.query('DELETE FROM customers WHERE id = $1', [gone]);
    const rev = await call('rollikey_revert', { runId });
    assert.equal(rev.sc.status, 'reverted');
    assert.deepEqual(rev.sc.steps[0].compensation.alreadyRemoved.map(String), [String(gone)]);
    assert.equal(await customer(live), undefined);
  });

  it('blocks more than 10 rows and more than $1,000 before writing, and records the refusal', async () => {
    const runId = rid('mcp_insgate');
    const many = await call('rollikey_db_insert', { runId, table: 'customers', rows: Array.from({ length: 11 }, (_, i) => row(runId, i)) });
    assert.equal(many.isError, true);
    assert.equal(many.sc.status, 'blocked');
    assert.equal(many.sc.rowsMatched, 11);
    const rich = await call('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 100, { balance_cents: 100_001 })] });
    assert.equal(rich.isError, true);
    assert.equal(rich.sc.status, 'blocked');
    assert.equal(rich.sc.amountCents, 100_001);
    assert.equal((await infra.pool.query('SELECT 1 FROM customers WHERE email LIKE $1', [`${runId}%`])).rowCount, 0);
    const blocked = await call('rollikey_get_run', { runId, stepStatus: 'blocked' });
    assert.equal(blocked.sc.snapshots.length, 2);
    assert.equal((await call('rollikey_get_run', { runId, stepStatus: 'applied' })).sc.snapshots.length, 0);
  });

  it('rejects unknown columns and protected tables, and a constraint violation inserts nothing', async () => {
    const runId = rid('mcp_insbad');
    const unknown = await call('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 1, { nope: 1 })] });
    assert.equal(unknown.isError, true);
    assert.equal(unknown.sc.code, 'unknown_column');
    const ledger = await call('rollikey_db_insert', { runId, table: 'rollikey_snapshots', rows: [{ run_id: 'x' }] });
    assert.equal(ledger.isError, true);
    assert.equal(ledger.sc.status, 'error');
    const dup = await call('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 2), row(runId, 2)] });
    assert.equal(dup.isError, true);
    assert.equal((await infra.pool.query('SELECT 1 FROM customers WHERE email LIKE $1', [`${runId}%`])).rowCount, 0);
  });

  it('counts inserted rows and dollars toward the per-run caps', async () => {
    const runId = rid('mcp_inscap');
    const capped = await connect(sp, { hideOperatorTools: false, maxRunCents: 5_000, maxRunItems: 3 });
    const cc = caller(capped);
    try {
      assert.equal((await cc('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 1), row(runId, 2)] })).sc.status, 'applied');
      const items = await cc('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 3), row(runId, 4)] });
      assert.equal(items.sc.status, 'blocked');
      assert.match(items.sc.reason, /4 items \(cap 3 per run\)/);
      const dollars = await cc('rollikey_db_insert', { runId, table: 'customers', rows: [row(runId, 5, { balance_cents: 5_001 })] });
      assert.equal(dollars.sc.status, 'blocked');
      assert.match(dollars.sc.reason, /\$50\.01 \(cap \$50\.00 per run\)/);
    } finally {
      await capped.close();
      assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
    }
  });
});

describe('rollikey_github_create_item', () => {
  it('creates an issue, and revert closes it', async () => {
    const runId = rid('mcp_ghc');
    const c = await call('rollikey_github_create_item', { runId, kind: 'issue', title: `MCP issue ${runId}`, body: 'made by a test', labels: ['bug'] });
    assert.equal(c.isError, false);
    assert.equal(c.sc.status, 'applied');
    assert.equal(c.sc.kind, 'issue');
    assert.equal(c.sc.state, 'open');
    assert.equal(c.sc.repo, repo());
    const n = c.sc.number;
    assert.equal((await sp.github.readItem(repo(), n, 'issue')).title, `MCP issue ${runId}`);
    const snap = (await call('rollikey_get_run', { runId })).sc.snapshots[0];
    assert.equal(snap.action_type, 'github.create_item');
    assert.equal(snap.after_state.number, n);
    assert.equal(snap.after_state.state, 'open');

    const rev = await call('rollikey_revert', { runId });
    assert.equal(rev.sc.status, 'reverted');
    assert.equal(rev.sc.steps[0].compensation.type, 'issue_closed');
    assert.equal((await sp.github.readItem(repo(), n, 'issue')).state, 'closed');
  });

  it('creates a pull request from head into base, and revert closes it unmerged', async () => {
    const runId = rid('mcp_ghpr');
    const c = await call('rollikey_github_create_item', { runId, kind: 'pull', title: `MCP pull ${runId}`, head: 'feature/login', base: 'main' });
    assert.equal(c.sc.status, 'applied');
    assert.equal(c.sc.kind, 'pull');
    const n = c.sc.number;
    const rev = await call('rollikey_revert', { runId });
    assert.equal(rev.sc.status, 'reverted');
    assert.equal(rev.sc.steps[0].compensation.type, 'pull_closed');
    const live = (await (await sandbox(`pulls/${n}`)).json()) as { state: string; merged: boolean };
    assert.equal(live.state, 'closed');
    assert.equal(live.merged, false);
  });

  it('revert halts on an item edited after creation, then onDrift "overwrite" closes it', async () => {
    const runId = rid('mcp_ghcd');
    const c = await call('rollikey_github_create_item', { runId, kind: 'issue', title: `MCP drift ${runId}` });
    const n = c.sc.number;
    const other = rid('mcp_ghcd_other');
    assert.equal((await call('rollikey_github_update_items', { runId: other, kind: 'issue', numbers: [n], patch: { title: 'retitled by a human' } })).sc.status, 'applied');
    const halted = await call('rollikey_revert', { runId });
    assert.equal(halted.sc.status, 'partial');
    assert.equal(halted.sc.steps[0].code, 'item_drift');
    assert.deepEqual(halted.sc.steps[0].drifted, [n]);
    assert.equal((await sp.github.readItem(repo(), n, 'issue')).state, 'open');
    const forced = await call('rollikey_revert', { runId, onDrift: 'overwrite' });
    assert.equal(forced.sc.status, 'reverted');
    assert.equal((await sp.github.readItem(repo(), n, 'issue')).state, 'closed');
  });

  it('a merged pull request cannot be reverted: the step is revert_failed with code pull_merged', async () => {
    const runId = rid('mcp_ghmerged');
    const c = await call('rollikey_github_create_item', { runId, kind: 'pull', title: `MCP merged ${runId}`, head: 'feature/billing', base: 'develop' });
    const n = c.sc.number;
    assert.equal((await sandbox(`pulls/${n}/merge`, 'PUT')).status, 200);
    for (const onDrift of ['halt', 'overwrite']) {
      const rev = await call('rollikey_revert', { runId, onDrift });
      assert.equal(rev.sc.status, 'partial', onDrift);
      assert.equal(rev.sc.steps[0].status, 'revert_failed');
      assert.equal(rev.sc.steps[0].code, 'pull_merged');
    }
    const snap = (await call('rollikey_get_run', { runId, stepStatus: 'revert_failed' })).sc.snapshots[0];
    const skipped = await call('rollikey_revert', { runId, skipStepIds: [String(snap.id)] });
    assert.equal(skipped.sc.status, 'reverted');
  });

  it('rejects head / base that do not fit kind, and creates nothing', async () => {
    const runId = rid('mcp_ghbad');
    const noBase = await call('rollikey_github_create_item', { runId, kind: 'pull', title: 'no base', head: 'feature/login' });
    assert.equal(noBase.isError, true);
    assert.equal(noBase.sc.code, 'invalid_request');
    const issueWithHead = await call('rollikey_github_create_item', { runId, kind: 'issue', title: 'has head', head: 'feature/login', base: 'main' });
    assert.equal(issueWithHead.isError, true);
    assert.equal(issueWithHead.sc.code, 'invalid_request');
    const halfTarget = await call('rollikey_github_create_item', { runId, kind: 'issue', title: 'half target', owner: 'rollikey-sandbox' });
    assert.equal(halfTarget.isError, true);
    const missingBranch = await call('rollikey_github_create_item', { runId, kind: 'pull', title: 'ghost', head: `ghost-${runId}`, base: 'main' });
    assert.equal(missingBranch.isError, true);
    assert.equal(missingBranch.sc.status, 'error');
    assert.equal((await call('rollikey_get_run', { runId, stepStatus: 'applied' })).sc.snapshots.length, 0);
  });

  it('blocks creations past the per-run bulk limit', async () => {
    const tight = engine({ ...baseConfig, stripeConnect: { feeBps: 0, account: '' }, gate: { ...baseConfig.gate, maxBulkItems: 1 } });
    await tight.init();
    const tc = await connect(tight);
    const runId = rid('mcp_ghcap');
    try {
      const first = await caller(tc)('rollikey_github_create_item', { runId, kind: 'issue', title: `MCP cap ${runId}` });
      assert.equal(first.sc.status, 'applied');
      const second = await caller(tc)('rollikey_github_create_item', { runId, kind: 'issue', title: `MCP cap 2 ${runId}` });
      assert.equal(second.isError, true);
      assert.equal(second.sc.status, 'blocked');
      assert.match(second.sc.reason, /created in this run/);
      assert.equal((await caller(tc)('rollikey_revert', { runId })).sc.status, 'reverted');
    } finally {
      await tc.close();
    }
  });
});

describe('rollikey_github_update_items', () => {
  it('routes kind "issue" and kind "pull" to their own lifecycles, and revert restores both', async () => {
    const runId = rid('mcp_gh');
    const i = await call('rollikey_github_update_items', { runId, kind: 'issue', numbers: [5], patch: { state: 'closed' } });
    assert.equal(i.sc.status, 'applied');
    assert.deepEqual(i.sc.numbers, [5]);
    assert.equal((await sp.github.readItem(repo(), 5, 'issue')).state, 'closed');
    const title = `MCP ${runId}`;
    const pr = await call('rollikey_github_update_items', { runId, kind: 'pull', numbers: [13], patch: { title } });
    assert.equal(pr.sc.status, 'applied');
    assert.equal((await sp.github.readItem(repo(), 13, 'pull')).title, title);
    const types = (await call('rollikey_get_run', { runId })).sc.snapshots.map((s: Out) => s.action_type);
    assert.deepEqual(types.sort(), ['github.issue_update', 'github.pr_update']);
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
    assert.notEqual((await sp.github.readItem(repo(), 5, 'issue')).state, 'closed');
    assert.notEqual((await sp.github.readItem(repo(), 13, 'pull')).title, title);
  });

  it('rejects patch.base for kind "issue", and a missing or empty patch, before anything is recorded', async () => {
    const runId = rid('mcp_ghpatch');
    const base = await call('rollikey_github_update_items', { runId, kind: 'issue', numbers: [5], patch: { base: 'develop' } });
    assert.equal(base.isError, true);
    assert.equal(base.sc.code, 'invalid_patch');
    for (const args of [{ runId, kind: 'issue', numbers: [5] }, { runId, kind: 'pull', numbers: [13], patch: {} }]) {
      const r = await call('rollikey_github_update_items', args);
      assert.equal(r.isError, true);
      assert.equal(r.sc.code, 'invalid_patch');
    }
    const wrongKind = await call('rollikey_github_update_items', { runId, kind: 'pull', numbers: [5], patch: { title: 'not a pull' } });
    assert.equal(wrongKind.isError, true);
    assert.equal(wrongKind.sc.status, 'error');
    assert.equal((await call('rollikey_get_run', { runId, stepStatus: 'applied' })).sc.snapshots.length, 0);
  });

  it('blocks more than 10 numbers in one call', async () => {
    const runId = rid('mcp_ghbulk');
    const before = (await sp.github.readItem(repo(), 1, 'issue')).state;
    const r = await call('rollikey_github_update_items', { runId, kind: 'issue', numbers: Array.from({ length: 11 }, (_, i) => i + 1), patch: { state: before === 'open' ? 'closed' : 'open' } });
    assert.equal(r.isError, true);
    assert.equal(r.sc.status, 'blocked');
    assert.equal((await sp.github.readItem(repo(), 1, 'issue')).state, before);
  });

  it('revert halts with item_drift when a patched field changed again, then overwrites on request', async () => {
    const runId = rid('mcp_ghud');
    const original = (await sp.github.readItem(repo(), 7, 'issue')).title;
    assert.equal((await call('rollikey_github_update_items', { runId, kind: 'issue', numbers: [7], patch: { title: `agent ${runId}` } })).sc.status, 'applied');
    const other = rid('mcp_ghud_other');
    assert.equal((await call('rollikey_github_update_items', { runId: other, kind: 'issue', numbers: [7], patch: { title: `human ${runId}` } })).sc.status, 'applied');
    const halted = await call('rollikey_revert', { runId });
    assert.equal(halted.sc.status, 'partial');
    assert.equal(halted.sc.steps[0].code, 'item_drift');
    assert.equal((await sp.github.readItem(repo(), 7, 'issue')).title, `human ${runId}`);
    assert.equal((await call('rollikey_revert', { runId, onDrift: 'overwrite' })).sc.status, 'reverted');
    assert.equal((await sp.github.readItem(repo(), 7, 'issue')).title, original);
  });
});

describe('rollikey_slack_edit_message', () => {
  const post = async (runId: string, text: string) => {
    const p = await call('rollikey_slack_post', { runId, channel: 'eng', text });
    assert.equal(p.sc.status, 'applied');
    return p.sc.ts as string;
  };

  it('replaces the text, records before and after, and revert restores the previous text', async () => {
    const setup = rid('mcp_edit_setup');
    const runId = rid('mcp_edit');
    const ts = await post(setup, 'deploy at 5');
    const e = await call('rollikey_slack_edit_message', { runId, channel: '#eng', ts, text: 'deploy at 6' });
    assert.equal(e.isError, false);
    assert.equal(e.sc.status, 'applied');
    assert.equal(e.sc.previousText, 'deploy at 5');
    assert.equal(e.sc.channel, 'eng');
    assert.equal(await sinkText(ts), 'deploy at 6');
    const snap = (await call('rollikey_get_run', { runId })).sc.snapshots[0];
    assert.equal(snap.action_type, 'slack.edit_message');
    assert.equal(snap.before_state.text, 'deploy at 5');
    assert.equal(snap.after_state.text, 'deploy at 6');
    assert.equal(snap.after_state.ts, ts);

    const rev = await call('rollikey_revert', { runId });
    assert.equal(rev.sc.status, 'reverted');
    assert.equal(rev.sc.steps[0].compensation.type, 'slack_message_restored');
    assert.equal(await sinkText(ts), 'deploy at 5');
    assert.equal((await call('rollikey_revert', { runId: setup })).sc.status, 'reverted');
  });

  it('revert halts with message_drift when the message was edited again, then overwrites on request', async () => {
    const setup = rid('mcp_editd_setup');
    const runId = rid('mcp_editd');
    const ts = await post(setup, 'v1');
    assert.equal((await call('rollikey_slack_edit_message', { runId, channel: 'eng', ts, text: 'v2 by agent' })).sc.status, 'applied');
    await infra.pool.query(`UPDATE rollikey_slack_sink SET text = 'v3 by a human' WHERE ts = $1`, [ts]);
    const halted = await call('rollikey_revert', { runId });
    assert.equal(halted.sc.status, 'partial');
    assert.equal(halted.sc.steps[0].code, 'message_drift');
    assert.deepEqual(halted.sc.steps[0].drifted, [ts]);
    assert.equal(await sinkText(ts), 'v3 by a human');
    assert.equal((await call('rollikey_revert', { runId, onDrift: 'overwrite' })).sc.status, 'reverted');
    assert.equal(await sinkText(ts), 'v1');
    assert.equal((await call('rollikey_revert', { runId: setup })).sc.status, 'reverted');
  });

  it('blocks an edit that adds a broadcast mention, but allows one the message already carried', async () => {
    const setup = rid('mcp_editb_setup');
    const runId = rid('mcp_editb');
    const ts = await post(setup, 'quiet note');
    const loud = await call('rollikey_slack_edit_message', { runId, channel: 'eng', ts, text: '<!channel> quiet note' });
    assert.equal(loud.isError, true);
    assert.equal(loud.sc.status, 'blocked');
    assert.match(loud.sc.reason, /broadcast/i);
    assert.equal(await sinkText(ts), 'quiet note');
    const at = await call('rollikey_slack_edit_message', { runId, channel: 'eng', ts, text: 'quiet note @here' });
    assert.equal(at.sc.status, 'blocked');
    assert.equal((await call('rollikey_get_run', { runId, stepStatus: 'blocked' })).sc.snapshots.length, 2);

    await infra.pool.query(`UPDATE rollikey_slack_sink SET text = '<!here> already loud' WHERE ts = $1`, [ts]);
    const same = await call('rollikey_slack_edit_message', { runId, channel: 'eng', ts, text: '<!here> already loud, fixed typo' });
    assert.equal(same.sc.status, 'applied');
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
    assert.equal(await sinkText(ts), '<!here> already loud');
    await call('rollikey_revert', { runId: setup });
  });

  it('fails with message_not_found for an unknown ts and changes nothing', async () => {
    const runId = rid('mcp_edit404');
    const r = await call('rollikey_slack_edit_message', { runId, channel: 'eng', ts: '1.000001', text: 'nobody home' });
    assert.equal(r.isError, true);
    assert.equal(r.sc.code, 'message_not_found');
    assert.equal((await call('rollikey_get_run', { runId })).sc.snapshots.length, 0);
  });

  it('on the bot backend reads through conversations.history and writes through chat.update', async () => {
    const messages = new Map<string, { channel: string; text: string }>();
    const calls: { method: string; args: Record<string, string> }[] = [];
    let seq = 0;
    const realFetch = globalThis.fetch;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = String(input);
      if (!url.startsWith('https://slack.com/api/')) return realFetch(input, init);
      const method = url.slice('https://slack.com/api/'.length);
      const raw = String(init?.body ?? '');
      const form = String((init?.headers as Record<string, string>)['content-type']).startsWith('application/x-www-form-urlencoded');
      const args = (form ? Object.fromEntries(new URLSearchParams(raw)) : JSON.parse(raw)) as Record<string, string>;
      calls.push({ method, args });
      const reply = (body: Record<string, unknown>) => new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json' } });
      if (method === 'chat.postMessage') {
        const ts = `1800000000.${String(++seq).padStart(6, '0')}`;
        messages.set(ts, { channel: 'C0BOT', text: args.text! });
        return reply({ ok: true, ts, channel: 'C0BOT' });
      }
      const hit = messages.get(args.ts ?? args.latest ?? '');
      if (method === 'conversations.history') return reply({ ok: true, messages: hit && args.channel === hit.channel ? [{ ts: args.latest, text: hit.text }] : [] });
      if (!hit || args.channel !== hit.channel) return reply({ ok: false, error: 'message_not_found' });
      if (method === 'chat.update') { hit.text = args.text!; return reply({ ok: true, ts: args.ts, channel: hit.channel, text: hit.text }); }
      if (method === 'chat.delete') { messages.delete(args.ts!); return reply({ ok: true }); }
      return reply({ ok: false, error: 'unknown_method' });
    }) as typeof fetch;
    const bot = engine({ ...baseConfig, stripeConnect: { feeBps: 0, account: '' }, slack: { ...baseConfig.slack, botToken: 'xoxb-test-token', webhookUrl: '' } });
    const bc = await connect(bot);
    const botCall = caller(bc);
    const runId = rid('mcp_editbot');
    try {
      const p = await botCall('rollikey_slack_post', { runId, channel: 'eng', text: 'bot v1' });
      assert.equal(p.sc.status, 'applied');
      assert.equal(p.sc.backend, 'bot');
      const ts = p.sc.ts as string;
      const e = await botCall('rollikey_slack_edit_message', { runId, channel: 'eng', ts, text: 'bot v2' });
      assert.equal(e.sc.status, 'applied');
      assert.equal(e.sc.backend, 'bot');
      assert.equal(e.sc.previousText, 'bot v1');
      assert.equal(messages.get(ts)!.text, 'bot v2');
      const history = calls.find((c) => c.method === 'conversations.history')!;
      assert.deepEqual(history.args, { channel: 'C0BOT', latest: ts, oldest: ts, inclusive: 'true', limit: '1' });
      assert.deepEqual(calls.find((c) => c.method === 'chat.update')!.args, { channel: 'C0BOT', ts, text: 'bot v2' });

      messages.get(ts)!.text = 'bot v3 by a human';
      const halted = await botCall('rollikey_revert', { runId });
      assert.equal(halted.sc.status, 'partial');
      assert.equal(halted.sc.steps[0].code, 'message_drift');
      assert.equal(messages.get(ts)!.text, 'bot v3 by a human');
      messages.get(ts)!.text = 'bot v2';
      const rev = await botCall('rollikey_revert', { runId });
      assert.equal(rev.sc.status, 'reverted');
      assert.deepEqual(calls.filter((c) => c.method === 'chat.update').at(-1)!.args, { channel: 'C0BOT', ts, text: 'bot v1' });
      assert.equal(messages.has(ts), false, 'the post itself was reverted after its edit (LIFO)');
    } finally {
      globalThis.fetch = realFetch;
      await bc.close();
    }
  });
});

describe('rollikey_stripe_capture_holds', () => {
  const hold = async (runId: string, amountCents: number) => {
    const pay = fake.seedPayment(50_000);
    const h = await call('rollikey_stripe_authorize_hold', { runId, amountCents, customerId: pay.pi.customer, paymentMethodId: pay.pi.payment_method });
    assert.equal(h.sc.status, 'applied');
    assert.equal(h.sc.holdStatus, 'requires_capture');
    return h.sc.paymentIntentId as string;
  };
  const stripeStatus = async (pi: string) => (await fake.asStripe().paymentIntents.retrieve(pi)).status;

  it('captures every open hold when paymentIntentIds is omitted, and is idempotent', async () => {
    const runId = rid('mcp_hold');
    const pi = await hold(runId, 2_500);
    const c = await call('rollikey_stripe_capture_holds', { runId });
    assert.equal(c.sc.captured.length, 1);
    assert.equal(c.sc.captured[0].paymentIntentId, pi);
    const again = await call('rollikey_stripe_capture_holds', { runId });
    assert.equal(again.sc.captured.length, 0, 'capture is idempotent');
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
  });

  it('captures only the listed paymentIntentIds and leaves the other holds open', async () => {
    const runId = rid('mcp_holdsub');
    const a = await hold(runId, 1_000);
    const b = await hold(runId, 2_000);
    const c = await hold(runId, 3_000);
    const subset = await call('rollikey_stripe_capture_holds', { runId, paymentIntentIds: [b] });
    assert.equal(subset.isError, false);
    assert.deepEqual(subset.sc.captured.map((x: Out) => [x.paymentIntentId, x.amountCents]), [[b, 2_000]]);
    assert.deepEqual(subset.sc.failed, []);
    assert.equal(await stripeStatus(a), 'requires_capture');
    assert.equal(await stripeStatus(b), 'succeeded');
    assert.equal(await stripeStatus(c), 'requires_capture');

    const repeat = await call('rollikey_stripe_capture_holds', { runId, paymentIntentIds: [b] });
    assert.equal(repeat.sc.captured.length, 0);
    assert.equal(repeat.sc.skipped.length, 1);
    const rest = await call('rollikey_stripe_capture_holds', { runId });
    assert.deepEqual(rest.sc.captured.map((x: Out) => x.paymentIntentId).sort(), [a, c].sort());
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
  });

  it('refuses ids that are not applied holds of the run, and captures nothing', async () => {
    const runId = rid('mcp_holdbad');
    const otherRun = rid('mcp_holdbad_other');
    const mine = await hold(runId, 1_500);
    const foreign = await hold(otherRun, 1_500);
    for (const ids of [[mine, foreign], ['pi_does_not_exist'], [mine, fake.seedPayment(900).pi.id]]) {
      const r = await call('rollikey_stripe_capture_holds', { runId, paymentIntentIds: ids });
      assert.equal(r.isError, true);
      assert.equal(r.sc.code, 'unknown_hold');
    }
    assert.equal(await stripeStatus(mine), 'requires_capture');
    assert.equal(await stripeStatus(foreign), 'requires_capture');
    const malformed = await client.callTool({ name: 'rollikey_stripe_capture_holds', arguments: { runId, paymentIntentIds: ['ch_not_an_intent'] } });
    assert.equal(malformed.isError, true);
    assert.equal((await call('rollikey_revert', { runId })).sc.status, 'reverted');
    assert.equal((await call('rollikey_revert', { runId: otherRun })).sc.status, 'reverted');
    const fenced = await call('rollikey_stripe_capture_holds', { runId, paymentIntentIds: [mine] });
    assert.equal(fenced.sc.code, 'run_fenced');
  });
});

describe('rollikey_get_run filters', () => {
  it('stepStatus narrows snapshots and airlockStatus narrows emails and Slack posts, independently', async () => {
    const runId = rid('mcp_filter');
    const row = { name: 'Filter', email: `${runId}@example.test`, plan: 'free', status: 'active' };
    assert.equal((await call('rollikey_db_insert', { runId, table: 'customers', rows: [row] })).sc.status, 'applied');
    assert.equal((await call('rollikey_db_insert', { runId, table: 'customers', rows: Array.from({ length: 11 }, () => row) })).sc.status, 'blocked');
    assert.equal((await call('rollikey_send_email', { runId, to: ['a@example.test', 'b@example.test'], subject: `[${runId}] held`, html: '<p>hi</p>' })).sc.status, 'held');
    const p = await call('rollikey_slack_post', { runId, channel: '#eng', text: '<!here> deploy at 5' });
    assert.equal(p.sc.status, 'held');
    assert.ok(p.sc.reasons.length >= 1);

    const all = await call('rollikey_get_run', { runId });
    assert.equal(all.sc.emails.length, 1);
    assert.equal(all.sc.slack.length, 1);
    assert.equal(all.sc.slack[0].status, 'held');
    const total = all.sc.snapshots.length;
    const blocked = await call('rollikey_get_run', { runId, stepStatus: 'blocked' });
    assert.deepEqual(blocked.sc.snapshots.map((s: Out) => s.status), ['blocked']);
    assert.equal(blocked.sc.emails.length, 1, 'stepStatus leaves the airlock lists whole');
    assert.equal(blocked.sc.slack.length, 1);
    const applied = await call('rollikey_get_run', { runId, stepStatus: 'applied' });
    assert.ok(applied.sc.snapshots.length >= 1 && applied.sc.snapshots.every((s: Out) => s.status === 'applied'));
    assert.ok(applied.sc.snapshots.length < total);

    const held = await call('rollikey_get_run', { runId, airlockStatus: 'held' });
    assert.equal(held.sc.emails.length, 1);
    assert.equal(held.sc.slack.length, 1);
    assert.equal(held.sc.snapshots.length, total, 'airlockStatus leaves snapshots whole');
    const early = await call('rollikey_get_run', { runId, airlockStatus: 'cancelled', stepStatus: 'reverted' });
    assert.deepEqual([early.sc.snapshots.length, early.sc.emails.length, early.sc.slack.length], [0, 0, 0]);

    const rev = await call('rollikey_revert', { runId });
    assert.equal(rev.sc.status, 'reverted');
    assert.equal(rev.sc.slack.cancelled.length, 1);
    assert.equal(rev.sc.emails.cancelled.length, 1);
    const cancelled = await call('rollikey_get_run', { runId, airlockStatus: 'cancelled', stepStatus: 'reverted' });
    assert.equal(cancelled.sc.emails.length, 1);
    assert.equal(cancelled.sc.slack.length, 1);
    assert.ok(cancelled.sc.snapshots.length >= 1 && cancelled.sc.snapshots.every((s: Out) => s.status === 'reverted'));
    assert.equal((await call('rollikey_get_run', { runId, airlockStatus: 'held' })).sc.emails.length, 0);
  });

  it('rejects a status outside the enum', async () => {
    const res = await client.callTool({ name: 'rollikey_get_run', arguments: { runId: rid('mcp_filterbad'), stepStatus: 'done' } });
    assert.equal(res.isError, true);
  });
});
