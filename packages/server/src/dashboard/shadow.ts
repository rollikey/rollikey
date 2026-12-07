import type pg from 'pg';
import { config } from '../config.js';
import { RollikeyError, assertRunId, type SnapshotRow } from '../engine/ledger.js';
import { TableCatalog, groupBySignature, qualified, quoteIdent } from '../engine/postgres.js';

type Row = Record<string, unknown>;

export interface ShadowStep {
  seq: number;
  actionType: SnapshotRow['action_type'];
  target: string;
  /** What the shadow sandbox did with this recorded step. */
  outcome: 'simulated' | 'skipped_blocked' | 'shadow_error' | 'skipped_no_state';
  note?: string;
  rows?: { id: unknown; before: Row | null; after: Row | null; changed: Record<string, [unknown, unknown]> }[];
  /** For updates: whether the shadow result equals the after_state the live run recorded. */
  matchesLiveAfterState?: boolean;
  /** Human-readable simulated effects for S3 / GitHub / Slack steps. */
  lines?: string[];
  stripe?: { chargeId: string; refundedBeforeCents: number; refundedAfterCents: number; amountCents: number };
  error?: string;
}

export interface ShadowReport {
  runId: string;
  generatedAt: string;
  isolation: {
    mode: 'temp-tables-in-rolled-back-transaction';
    liveRowsTouched: 0;
    stripeApiCalls: 0;
    s3Writes: 0;
    githubApiCalls: 0;
    slackPosts: 0;
    emailsSent: 0;
    liveFingerprintBefore: string;
    liveFingerprintAfter: string;
    liveUnchanged: boolean;
  };
  forward: ShadowStep[];
  revert: ShadowStep[];
  /** True when LIFO revert inside the shadow restored the exact cloned Before State. */
  identicalAfterRevert: boolean;
  /** Set when a deferred constraint failed once every constraint was forced to check (SET CONSTRAINTS ALL IMMEDIATE). */
  constraintError?: string;
}

const FK_ACTION: Record<string, string> = { a: 'NO ACTION', r: 'RESTRICT', c: 'CASCADE', n: 'SET NULL', d: 'SET DEFAULT' };
interface SelfFk { name: string; cols: string[]; refCols: string[]; upd: string; del: string; match: string; deferrable: boolean; deferred: boolean }

/**
 * Give a shadow table the live table's constraint semantics that CREATE TABLE ... LIKE does not
 * copy: the DEFERRABLE / INITIALLY DEFERRED flags of PRIMARY KEY / UNIQUE constraints (they decide
 * whether a multi-row UPDATE may swap unique values), re-created from the live definition.
 */
async function copyDeferrableKeys(client: pg.PoolClient, liveOid: number, shadow: string): Promise<void> {
  const { rows: live } = await client.query<{ contype: string; def: string; cols: string[]; deferrable: boolean; deferred: boolean }>(
    `SELECT c.contype::text AS contype, pg_get_constraintdef(c.oid) AS def, c.condeferrable AS deferrable, c.condeferred AS deferred,
            ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY AS k(n, o) JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n ORDER BY k.o) AS cols
       FROM pg_constraint c WHERE c.conrelid = $1::oid AND c.contype IN ('p', 'u') AND c.condeferrable`,
    [liveOid],
  );
  for (const k of live) {
    const { rows: mine } = await client.query<{ conname: string; deferrable: boolean; deferred: boolean }>(
      `SELECT c.conname, c.condeferrable AS deferrable, c.condeferred AS deferred FROM pg_constraint c
        WHERE c.conrelid = $1::regclass AND c.contype = $2
          AND ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY AS k(n, o) JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n ORDER BY k.o) = $3::text[]`,
      [shadow, k.contype, k.cols],
    );
    const m = mine[0];
    if (m && m.deferrable === k.deferrable && m.deferred === k.deferred) continue;
    if (m) await client.query(`ALTER TABLE ${shadow} DROP CONSTRAINT ${quoteIdent(m.conname)}`);
    await client.query(`ALTER TABLE ${shadow} ADD ${k.def}`); // e.g. UNIQUE (email) DEFERRABLE INITIALLY IMMEDIATE
  }
}

/** Self-referencing foreign keys of the live table (parent_id -> id and the like). */
async function selfForeignKeys(client: pg.PoolClient, liveOid: number): Promise<SelfFk[]> {
  const names = (col: string) => `ARRAY(SELECT a.attname::text FROM unnest(c.${col}) WITH ORDINALITY AS k(n, o) JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n ORDER BY k.o)`;
  const { rows } = await client.query<SelfFk>(
    `SELECT c.conname AS name, ${names('conkey')} AS cols, ${names('confkey')} AS "refCols",
            c.confupdtype::text AS upd, c.confdeltype::text AS del, c.confmatchtype::text AS match,
            c.condeferrable AS deferrable, c.condeferred AS deferred
       FROM pg_constraint c WHERE c.conrelid = $1::oid AND c.confrelid = $1::oid AND c.contype = 'f' ORDER BY c.conname`,
    [liveOid],
  );
  return rows;
}

/** Foreign keys between a run table and another table (in either direction). */
interface CrossFk { name: string; childOid: number; parentOid: number; child: string; parent: string; cols: string[]; refCols: string[]; upd: string; del: string; match: string }

async function crossTableForeignKeys(client: pg.PoolClient, oids: number[]): Promise<CrossFk[]> {
  if (oids.length === 0) return [];
  const names = (col: string, rel: string) => `ARRAY(SELECT a.attname::text FROM unnest(c.${col}) WITH ORDINALITY AS k(n, o) JOIN pg_attribute a ON a.attrelid = c.${rel} AND a.attnum = k.n ORDER BY k.o)`;
  const { rows } = await client.query<CrossFk>(
    `SELECT c.conname AS name, c.conrelid::int8 AS "childOid", c.confrelid::int8 AS "parentOid",
            c.conrelid::regclass::text AS child, c.confrelid::regclass::text AS parent,
            ${names('conkey', 'conrelid')} AS cols, ${names('confkey', 'confrelid')} AS "refCols",
            c.confupdtype::text AS upd, c.confdeltype::text AS del, c.confmatchtype::text AS match
       FROM pg_constraint c
      WHERE c.contype = 'f' AND c.conrelid <> c.confrelid AND (c.conrelid = ANY($1::oid[]) OR c.confrelid = ANY($1::oid[]))
      ORDER BY c.conname`,
    [oids],
  );
  return rows.map((r) => ({ ...r, childOid: Number(r.childOid), parentOid: Number(r.parentOid) }));
}

const MAX_ROWS_SHOWN = 20;

type Anyobj = Record<string, any>;
/** Simulated (never executed) effect of a non-Postgres, non-Stripe step, derived purely from the saved snapshot. */
function simulateConnector(s: SnapshotRow, phase: 'forward' | 'revert'): { lines: string[]; rows?: ShadowStep['rows'] } {
  const before = (s.before_state ?? {}) as Anyobj;
  const req = (s.request ?? {}) as Anyobj;
  const fwd = phase === 'forward';
  if (s.action_type === 's3.put' || s.action_type === 's3.delete') {
    const lines = ((before.objects ?? []) as Anyobj[]).map((o) => {
      const size = o.head?.contentLength;
      if (s.action_type === 's3.delete') return fwd ? `delete s3://${before.bucket}/${o.key} (${size ?? '?'} B vaulted)` : `restore s3://${before.bucket}/${o.key} from vault (${size ?? '?'} B, etag ${String(o.head?.etag ?? '').slice(0, 8)})`;
      return o.existed
        ? (fwd ? `overwrite s3://${before.bucket}/${o.key} (prior ${size} B + metadata vaulted)` : `restore prior ${size} B + metadata of ${o.key} from vault`)
        : (fwd ? `create s3://${before.bucket}/${o.key}` : `remove newly created ${o.key}`);
    });
    return { lines: lines.length ? lines : ['no objects'] };
  }
  if (s.action_type === 's3.acl') return { lines: [fwd ? `set bucket ACL to ${req.acl}` : 'nothing to undo'] };
  if (s.action_type === 'github.branch_delete') {
    return { lines: ((before.branches ?? []) as Anyobj[]).map((b) => fwd ? `delete branch ${b.name} (head ${String(b.sha).slice(0, 7)} saved)` : `recreate branch ${b.name} at ${String(b.sha).slice(0, 7)}`) };
  }
  if (s.action_type === 'github.issue_update' || s.action_type === 'github.pr_update') {
    const patch = (req.patch ?? {}) as Anyobj;
    const items = (before.items ?? []) as Anyobj[];
    const rows = items.slice(0, MAX_ROWS_SHOWN).map((it) => {
      const after = fwd ? { ...it, ...patch } : it;
      const from = fwd ? it : { ...it, ...patch };
      return { id: it.number, before: from, after, changed: diffRow(from, after) };
    });
    return { lines: [`${fwd ? 'apply patch to' : 'restore'} ${items.length} ${before.kind === 'pull' ? 'pull request(s)' : 'issue(s)'} in ${before.repo}`], rows };
  }
  if (s.action_type === 'github.create_item') {
    const after = (s.after_state ?? {}) as Anyobj;
    const what = `${req.kind === 'pull' ? 'pull request' : 'issue'} "${req.title}" in ${before.repo}`;
    return { lines: [fwd ? `create ${what}` : `close ${req.kind === 'pull' ? 'pull request' : 'issue'} #${after.number ?? '?'} (GitHub cannot delete it)`] };
  }
  if (s.action_type === 'slack.edit_message') {
    return { lines: [fwd ? `edit message ${req.ts} in #${before.channel}` : `restore the saved text of message ${before.ts} in #${before.channel}`] };
  }
  if (s.action_type === 'slack.post') {
    const after = (s.after_state ?? {}) as Anyobj;
    return { lines: [fwd
      ? (after.mode === 'airlock' ? `post to #${req.channel} would be HELD in the 60s airlock (${(after.reasons ?? []).join('; ')})` : `post to #${req.channel} would be delivered immediately`)
      : (after.mode === 'airlock' ? 'cancel the held message before delivery' : 'delete the posted message')] };
  }
  return { lines: ['no simulation available'] };
}

const stable = (v: unknown) => JSON.stringify(v, (_, x) => (x && typeof x === 'object' && !Array.isArray(x) ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => a.localeCompare(b))) : x));

function diffRow(before: Row | null, after: Row | null): Record<string, [unknown, unknown]> {
  const out: Record<string, [unknown, unknown]> = {};
  for (const k of new Set([...Object.keys(before ?? {}), ...Object.keys(after ?? {})])) {
    if (stable(before?.[k]) !== stable(after?.[k])) out[k] = [before?.[k] ?? null, after?.[k] ?? null];
  }
  return out;
}

async function fingerprint(pool: pg.Pool, tables: Map<string, unknown[]>): Promise<string> {
  const parts: string[] = [];
  for (const [table, ids] of tables) {
    const { rows } = await pool.query<{ fp: string }>(
      `SELECT COALESCE(md5(string_agg(to_jsonb(t)::text, ',' ORDER BY t.id)), 'empty') AS fp
         FROM ONLY ${qualified(table)} AS t WHERE t.id = ANY($1)`,
      [ids],
    );
    parts.push(`${table}:${rows[0]!.fp}`);
  }
  return parts.join('|') || 'no-postgres-steps';
}

/**
 * Shadow-State Replay. Clones the run's saved Before-State snapshots into TEMP
 * tables inside a transaction that is always rolled back, replays the recorded
 * actions forward and then runs a LIFO revert, all against the clone. Live
 * customer rows are never written (proved by a before/after fingerprint) and
 * Stripe is never called (refunds are simulated from the saved Stripe object).
 */
export async function shadowReplay(pool: pg.Pool, runId: string): Promise<ShadowReport> {
  assertRunId(runId);
  const { rows: snaps } = await pool.query<SnapshotRow>(
    'SELECT * FROM rollikey_snapshots WHERE run_id = $1 ORDER BY seq',
    [runId],
  );
  if (snaps.length === 0) throw new RollikeyError('run_not_found', `No ledger entries for run "${runId}"`);

  const catalog = new TableCatalog(pool, config.protectedTablePrefixes);
  const pgSnaps = snaps.filter((s) => s.action_type.startsWith('pg.') && s.status !== 'blocked' && s.status !== 'failed' && Array.isArray(s.before_state));
  const insertedRows = (s: SnapshotRow): Row[] => ((s.after_state as { rows?: Row[] } | null)?.rows ?? []);
  const insertSnaps = snaps.filter((s) => s.action_type === 'db.insert' && s.status !== 'blocked' && s.status !== 'failed' && insertedRows(s).length > 0);
  const idsByTable = new Map<string, unknown[]>();
  for (const s of pgSnaps) {
    const ids = idsByTable.get(s.target) ?? [];
    for (const r of s.before_state as Row[]) ids.push(r.id);
    idsByTable.set(s.target, ids);
  }
  for (const s of insertSnaps) {
    const ids = idsByTable.get(s.target) ?? [];
    for (const r of insertedRows(s)) ids.push(r.id);
    idsByTable.set(s.target, ids);
  }
  /** Rows the run itself inserted: absent in the pristine state, so never seeded and gone again after the revert. */
  const createdInRun = new Map<string, Set<string>>();
  for (const s of insertSnaps) {
    const set = createdInRun.get(s.target) ?? new Set<string>();
    for (const r of insertedRows(s)) set.add(String(r.id));
    createdInRun.set(s.target, set);
  }
  const fpBefore = await fingerprint(pool, idsByTable);

  const forward: ShadowStep[] = [];
  const revert: ShadowStep[] = [];
  let identical = true;
  let constraintError: string | undefined;

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const temp = new Map<string, string>();
    const initial = new Map<string, Map<string, Row>>(); // table -> id -> original before row
    const colsOf = new Map<string, Set<string>>();
    const insertableOf = new Map<string, Set<string>>();
    const updatableOf = new Map<string, Set<string>>();
    const selfFksOf = new Map<string, { oid: number; fks: SelfFk[] }>();
    const tableByOid = new Map<number, string>();
    let n = 0;
    for (const table of idsByTable.keys()) {
      // Same column rules as the live connector (generated never written, GENERATED ALWAYS
      // identity only via OVERRIDING SYSTEM VALUE), read on this transaction's connection.
      colsOf.set(table, await catalog.columns(table, client));
      insertableOf.set(table, await catalog.insertable(table, client));
      updatableOf.set(table, await catalog.updatable(table, client));
      const name = `shadow_${n++}`;
      temp.set(table, name);
      // INCLUDING IDENTITY / GENERATED: generated columns are recomputed in the shadow exactly as
      // in the live table, so shadow results and the live after_state compare like for like.
      await client.query(
        `CREATE TEMP TABLE ${name} (LIKE ${qualified(table)} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES INCLUDING IDENTITY INCLUDING GENERATED)`,
      );
      const oid = await TableCatalog.oid(client, table);
      await copyDeferrableKeys(client, oid, name);
      selfFksOf.set(table, { oid, fks: await selfForeignKeys(client, oid) });
      tableByOid.set(oid, table);
      initial.set(table, new Map());
    }
    /** Mirrors the live restore: one INSERT ... OVERRIDING SYSTEM VALUE of the insertable columns. */
    const insertRow = async (table: string, row: Row) => {
      const t = temp.get(table)!;
      const rowCols = Object.keys(row).filter((c) => insertableOf.get(table)!.has(c));
      await client.query(
        `INSERT INTO ${t} (${rowCols.map(quoteIdent).join(', ')}) OVERRIDING SYSTEM VALUE
         SELECT ${rowCols.map((c) => `r.${quoteIdent(c)}`).join(', ')} FROM jsonb_populate_record(NULL::${t}, $1::jsonb) AS r`,
        [JSON.stringify(row)],
      );
    };
    // Seed: the earliest recorded before-state of each row is the pristine state.
    for (const s of pgSnaps) {
      for (const row of s.before_state as Row[]) {
        const seen = initial.get(s.target)!;
        if (seen.has(String(row.id)) || createdInRun.get(s.target)?.has(String(row.id))) continue;
        seen.set(String(row.id), row);
        await insertRow(s.target, row);
      }
    }
    // Self-referencing foreign keys behave in the shadow as they do live. The shadow only holds
    // the run's own rows, so the live rows they reference are copied in first (read-only, as
    // context: never compared), then the constraint is added NOT VALID: every write the replay
    // makes is checked, while a seeded reference to a row that no longer exists live is tolerated.
    for (const [table, { fks }] of selfFksOf) {
      if (fks.length === 0) continue;
      const t = temp.get(table)!;
      const ins = [...insertableOf.get(table)!];
      for (let round = 0; round < 25; round++) {
        let added = 0;
        await client.query('SAVEPOINT seed_parents');
        try {
          for (const fk of fks) {
            const res = await client.query(
              `INSERT INTO ${t} (${ins.map(quoteIdent).join(', ')}) OVERRIDING SYSTEM VALUE
               SELECT ${ins.map((c) => `l.${quoteIdent(c)}`).join(', ')} FROM ONLY ${qualified(table)} AS l
                WHERE (${fk.refCols.map((c) => `l.${quoteIdent(c)}`).join(', ')}) IN
                      (SELECT ${fk.cols.map((c) => `x.${quoteIdent(c)}`).join(', ')} FROM ${t} AS x)
                  AND NOT EXISTS (SELECT 1 FROM ${t} AS y WHERE y.id = l.id)`,
            );
            added += res.rowCount ?? 0;
          }
          await client.query('RELEASE SAVEPOINT seed_parents');
        } catch {
          // A live parent clashing with a seeded Before State (e.g. a unique value): stop adding context.
          await client.query('ROLLBACK TO SAVEPOINT seed_parents');
          await client.query('RELEASE SAVEPOINT seed_parents');
          break;
        }
        if (added === 0) break;
      }
      for (const fk of fks) {
        await client.query(
          `ALTER TABLE ${t} ADD FOREIGN KEY (${fk.cols.map(quoteIdent).join(', ')}) REFERENCES ${t} (${fk.refCols.map(quoteIdent).join(', ')})
             ${fk.match === 'f' ? 'MATCH FULL' : ''} ON UPDATE ${FK_ACTION[fk.upd] ?? 'NO ACTION'} ON DELETE ${FK_ACTION[fk.del] ?? 'NO ACTION'}
             ${fk.deferrable ? `DEFERRABLE INITIALLY ${fk.deferred ? 'DEFERRED' : 'IMMEDIATE'}` : 'NOT DEFERRABLE'} NOT VALID`,
        );
      }
    }

    // Step boundaries behave like the live commits between steps: every deferred constraint is
    // checked at the end of each step (SET CONSTRAINTS ALL IMMEDIATE), then the INITIALLY DEFERRED
    // ones go back to deferred for the next step.
    const { rows: deferredRows } = await client.query<{ name: string }>(
      `SELECT quote_ident(n.nspname) || '.' || quote_ident(c.conname) AS name
         FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
        WHERE c.condeferred AND c.conrelid IN (SELECT unnest($1::text[])::regclass)`,
      [[...temp.values()]],
    );
    const stepBoundary = async () => {
      await client.query('SET CONSTRAINTS ALL IMMEDIATE');
      if (deferredRows.length > 0) await client.query(`SET CONSTRAINTS ${deferredRows.map((r) => r.name).join(', ')} DEFERRED`);
    };

    // Foreign keys to and from other tables are not copied onto the shadow tables: they are checked
    // read-only, against the shadow copy of a run table or else the live table, whenever a simulated
    // revert step writes a referencing column or changes a referenced one.
    const crossFks = await crossTableForeignKeys(client, [...tableByOid.keys()]);
    /** Rows of a relation as the shadow sees them: the shadow copy over the live rows of a run table. */
    const relation = (oid: number, ref: string) => {
      const table = tableByOid.get(oid);
      if (!table) return `(SELECT * FROM ONLY ${ref})`;
      const t = temp.get(table)!;
      return `(SELECT * FROM ${t} UNION ALL SELECT l.* FROM ONLY ${qualified(table)} AS l WHERE NOT EXISTS (SELECT 1 FROM ${t} AS s WHERE s.id = l.id))`;
    };
    const fkMatch = (fk: CrossFk, child: string, parent: string) => fk.cols.map((c, i) => `${parent}.${quoteIdent(fk.refCols[i]!)} = ${child}.${quoteIdent(c)}`).join(' AND ');
    const checkForeignKeys = async (table: string, oid: number, written: { cols: string[]; rows: Row[]; inserted: boolean }[], preRows: Row[]) => {
      const t = temp.get(table)!;
      for (const g of written) {
        const ids = g.rows.map((r) => r.id);
        for (const fk of crossFks.filter((f) => f.childOid === oid && (g.inserted || f.cols.some((c) => g.cols.includes(c))))) {
          const notNull = fk.cols.map((c) => `x.${quoteIdent(c)} IS NOT NULL`).join(' AND ');
          const partial = fk.match === 'f' && fk.cols.length > 1
            ? ` OR num_nonnulls(${fk.cols.map((c) => `x.${quoteIdent(c)}`).join(', ')}) BETWEEN 1 AND ${fk.cols.length - 1}`
            : '';
          const { rows } = await client.query<{ id: unknown }>(
            `SELECT x.id FROM ${t} AS x WHERE x.id = ANY($1)
                AND ((${notNull} AND NOT EXISTS (SELECT 1 FROM ${relation(fk.parentOid, fk.parent)} AS p WHERE ${fkMatch(fk, 'x', 'p')}))${partial})
              ORDER BY x.id LIMIT 5`,
            [ids],
          );
          if (rows.length > 0) {
            throw new RollikeyError('foreign_key_violation', `Restoring row(s) ${rows.map((r) => String(r.id)).join(', ')} of "${table}" would violate ${fk.name}: no matching row in ${fk.parent}`);
          }
        }
      }
      const changed = new Set(written.filter((g) => !g.inserted).flatMap((g) => g.cols));
      if (preRows.length === 0) return;
      for (const fk of crossFks.filter((f) => f.parentOid === oid && f.refCols.some((c) => changed.has(c)))) {
        const { rows } = await client.query(
          `SELECT 1 FROM ${relation(fk.childOid, fk.child)} AS c
             JOIN jsonb_populate_recordset(NULL::${t}, $1::jsonb) AS pre ON ${fkMatch(fk, 'c', 'pre')}
            WHERE NOT EXISTS (SELECT 1 FROM ${relation(oid, qualified(table))} AS p WHERE ${fkMatch(fk, 'c', 'p')}) LIMIT 1`,
          [JSON.stringify(preRows)],
        );
        if (rows.length > 0) {
          throw new RollikeyError('foreign_key_violation', `Restoring "${table}" would change key values still referenced from ${fk.child} via ${fk.name}`);
        }
      }
    };

    const readRows = async (table: string, ids: unknown[]): Promise<Map<string, Row>> => {
      const { rows } = await client.query<{ row: Row }>(
        `SELECT to_jsonb(t) AS row FROM ${temp.get(table)} AS t WHERE t.id = ANY($1)`,
        [ids],
      );
      return new Map(rows.map((r) => [String(r.row.id), r.row]));
    };

    // ---- forward replay (seq order) ----
    for (const s of snaps) {
      const base = { seq: s.seq, actionType: s.action_type, target: s.target };
      if (s.status === 'failed') {
        forward.push({ ...base, outcome: 'skipped_no_state', note: `This call was definitively rejected in the live run (${s.error ?? 'failed'}); nothing took effect, nothing to replay.` });
        continue;
      }
      if (s.status === 'blocked') {
        forward.push({ ...base, outcome: 'skipped_blocked', note: `Gate blocked this in the live run: ${s.block_reason ?? 'blast radius exceeded'}. Nothing executed, nothing to replay.` });
        continue;
      }
      if (/^(s3|github|slack)\./.test(s.action_type)) {
        const sim = simulateConnector(s, 'forward');
        forward.push({ ...base, outcome: 'simulated', note: 'Simulated from the saved snapshot. No call was made to S3, GitHub or Slack.', lines: sim.lines, ...(sim.rows ? { rows: sim.rows } : {}) });
        continue;
      }
      if (s.action_type === 'stripe.refund') {
        const charge = (s.before_state as { charge?: { id: string; amount_refunded: number } } | null)?.charge;
        if (!charge) { forward.push({ ...base, outcome: 'skipped_no_state' }); continue; }
        const amount = Number(s.amount_cents ?? 0);
        forward.push({
          ...base,
          outcome: 'simulated',
          note: 'Simulated against the saved Stripe object. No Stripe API call was made.',
          stripe: { chargeId: charge.id, refundedBeforeCents: charge.amount_refunded, refundedAfterCents: charge.amount_refunded + amount, amountCents: amount },
        });
        continue;
      }
      if (s.action_type === 'db.insert') {
        const rows = insertedRows(s);
        if (rows.length === 0) { forward.push({ ...base, outcome: 'skipped_no_state' }); continue; }
        await client.query('SAVEPOINT step');
        try {
          for (const row of rows) await insertRow(s.target, row);
          await stepBoundary();
          const now = await readRows(s.target, rows.map((r) => r.id));
          forward.push({
            ...base,
            outcome: 'simulated',
            rows: rows.slice(0, MAX_ROWS_SHOWN).map((r) => ({ id: r.id, before: null, after: now.get(String(r.id)) ?? null, changed: diffRow(null, now.get(String(r.id)) ?? null) })),
            matchesLiveAfterState: rows.every((r) => stable(now.get(String(r.id))) === stable(r)),
          });
        } catch (err) {
          await client.query('ROLLBACK TO SAVEPOINT step');
          await stepBoundary();
          forward.push({ ...base, outcome: 'shadow_error', error: (err as Error).message, note: 'This step would fail against the cloned state (e.g. a constraint violation).' });
        }
        await client.query('RELEASE SAVEPOINT step');
        continue;
      }
      if (!Array.isArray(s.before_state)) { forward.push({ ...base, outcome: 'skipped_no_state' }); continue; }
      const before = s.before_state as Row[];
      const ids = before.map((r) => r.id);
      const cols = colsOf.get(s.target)!;
      const updatable = updatableOf.get(s.target)!;
      const req = s.request as { set?: Record<string, unknown> };
      await client.query('SAVEPOINT step');
      try {
        const current = await readRows(s.target, ids);
        let afterRows: Row[] = [];
        if (s.action_type === 'pg.update') {
          const params: unknown[] = [ids];
          const assigns = Object.entries(req.set ?? {}).map(([k, v]) => {
            if (!cols.has(k) || k === 'id') throw new RollikeyError('unknown_column', `Column "${k}" is not replayable`);
            if (!updatable.has(k)) throw new RollikeyError('generated_column', `Column "${k}" is generated and cannot be updated`);
            params.push(v);
            return `${quoteIdent(k)} = $${params.length}`;
          });
          if (assigns.length === 0) throw new RollikeyError('empty_set', 'Recorded update has no columns');
          const res = await client.query<{ row: Row }>(
            `UPDATE ${temp.get(s.target)} AS t SET ${assigns.join(', ')} WHERE t.id = ANY($1) RETURNING to_jsonb(t) AS row`,
            params,
          );
          afterRows = res.rows.map((r) => r.row);
        } else {
          await client.query(`DELETE FROM ${temp.get(s.target)} AS t WHERE t.id = ANY($1)`, [ids]);
        }
        await stepBoundary();
        const afterById = new Map(afterRows.map((r) => [String(r.id), r]));
        const rows = ids.slice(0, MAX_ROWS_SHOWN).map((id) => {
          const b = current.get(String(id)) ?? null;
          const a = afterById.get(String(id)) ?? null;
          return { id, before: b, after: a, changed: diffRow(b, a) };
        });
        const recorded = new Map(((s.after_state ?? []) as Row[]).map((r) => [String(r.id), r]));
        forward.push({
          ...base,
          outcome: 'simulated',
          rows,
          ...(s.action_type === 'pg.update'
            ? { matchesLiveAfterState: afterRows.length === recorded.size && afterRows.every((r) => stable(r) === stable(recorded.get(String(r.id)))) }
            : {}),
        });
      } catch (err) {
        await client.query('ROLLBACK TO SAVEPOINT step');
        await stepBoundary();
        forward.push({ ...base, outcome: 'shadow_error', error: (err as Error).message, note: 'This step would fail against the cloned state (e.g. a constraint violation).' });
      }
      await client.query('RELEASE SAVEPOINT step');
    }

    // ---- LIFO revert, still inside the shadow ----
    // Only invert forward steps that actually took effect in the shadow (no shadow_error, not skipped).
    const appliedInShadow = new Set(forward.filter((f) => f.outcome === 'simulated').map((f) => f.seq));
    for (const s of [...snaps].reverse()) {
      const base = { seq: s.seq, actionType: s.action_type, target: s.target };
      if (s.status === 'blocked' || s.status === 'failed') continue;
      if (!appliedInShadow.has(s.seq)) {
        revert.push({ ...base, outcome: 'skipped_no_state', note: 'Forward step did not take effect in the shadow; nothing to invert.' });
        continue;
      }
      if (/^(s3|github|slack)\./.test(s.action_type)) {
        const sim = simulateConnector(s, 'revert');
        revert.push({ ...base, outcome: 'simulated', lines: sim.lines });
        continue;
      }
      if (s.action_type === 'stripe.refund') {
        const amount = Number(s.amount_cents ?? 0);
        const charge = (s.before_state as { charge?: { id: string; amount_refunded: number } } | null)?.charge;
        if (!charge) continue;
        revert.push({
          ...base,
          outcome: 'simulated',
          note: 'Would cancel the refund, or re-charge the customer off-session. Simulated only.',
          stripe: { chargeId: charge.id, refundedBeforeCents: charge.amount_refunded + amount, refundedAfterCents: charge.amount_refunded, amountCents: amount },
        });
        continue;
      }
      if (s.action_type === 'db.insert') {
        const ids = insertedRows(s).map((r) => r.id);
        await client.query('SAVEPOINT rstep');
        try {
          await client.query(`DELETE FROM ${temp.get(s.target)} AS t WHERE t.id = ANY($1)`, [ids]);
          await stepBoundary();
          await client.query('RELEASE SAVEPOINT rstep');
          revert.push({ ...base, outcome: 'simulated', note: `Removed ${ids.length} inserted row(s).` });
        } catch (err) {
          await client.query('ROLLBACK TO SAVEPOINT rstep');
          await client.query('RELEASE SAVEPOINT rstep');
          await stepBoundary();
          revert.push({ ...base, outcome: 'shadow_error', error: (err as Error).message, note: 'The live revert would halt at this step (LIFO stops at the first failure).' });
          identical = false;
          break;
        }
        continue;
      }
      if (!Array.isArray(s.before_state)) continue;
      const t = temp.get(s.target)!;
      const updatable = updatableOf.get(s.target)!;
      const insertable = insertableOf.get(s.target)!;
      const liveOid = selfFksOf.get(s.target)!.oid;
      // Same statements as the live restore (PostgresProxy.restore): an update inverse restores only
      // the columns the agent set; generated / GENERATED ALWAYS identity columns are never UPDATEd;
      // one set-based UPDATE per column signature, then one INSERT, each checked as one statement.
      const touched = s.action_type === 'pg.update' ? Object.keys(((s.request ?? {}) as { set?: Row }).set ?? {}).filter((c) => c !== 'id') : null;
      const rows = s.before_state as Row[];
      await client.query('SAVEPOINT rstep');
      try {
        const { rows: present } = await client.query<{ id: unknown }>(`SELECT id FROM ${t} WHERE id = ANY($1)`, [rows.map((r) => r.id)]);
        const presentIds = new Set(present.map((r) => String(r.id)));
        const updates = groupBySignature(
          rows.filter((r) => presentIds.has(String(r.id))),
          (row) => (touched ?? Object.keys(row).filter((c) => c !== 'id')).filter((c) => updatable.has(c)),
        );
        const inserts = groupBySignature(rows.filter((r) => !presentIds.has(String(r.id))), (row) => Object.keys(row).filter((c) => insertable.has(c)));
        let preRows: Row[] = [];
        if (updates.length > 0) {
          // As live: a restore UPDATE that would cascade into rows outside the snapshot halts.
          const setCols = [...new Set(updates.flatMap((g) => g.cols))];
          const cascades = await TableCatalog.cascadingReferences(client, liveOid, 'pg.update', setCols);
          if (cascades.length > 0) {
            throw new RollikeyError('cascade_blocked', `Restoring "${s.target}" would cascade via ${cascades.map((c) => c.constraint).join(', ')}`);
          }
          preRows = [...(await readRows(s.target, updates.flatMap((g) => g.rows.map((r) => r.id)))).values()];
        }
        for (const g of updates) {
          await client.query(
            `UPDATE ${t} AS x SET ${g.cols.map((c) => `${quoteIdent(c)} = r.${quoteIdent(c)}`).join(', ')}
               FROM jsonb_populate_recordset(NULL::${t}, $1::jsonb) AS r WHERE x.id = r.id`,
            [JSON.stringify(g.rows)],
          );
        }
        for (const g of inserts) {
          await client.query(
            `INSERT INTO ${t} (${g.cols.map(quoteIdent).join(', ')}) OVERRIDING SYSTEM VALUE
             SELECT ${g.cols.map((c) => `r.${quoteIdent(c)}`).join(', ')} FROM jsonb_populate_recordset(NULL::${t}, $1::jsonb) AS r`,
            [JSON.stringify(g.rows)],
          );
        }
        await checkForeignKeys(s.target, liveOid, [
          ...updates.map((g) => ({ ...g, inserted: false })),
          ...inserts.map((g) => ({ ...g, inserted: true })),
        ], preRows);
        await stepBoundary();
        await client.query('RELEASE SAVEPOINT rstep');
        revert.push({ ...base, outcome: 'simulated', note: `Restored ${rows.length} row(s) from the Before-State snapshot.` });
      } catch (err) {
        await client.query('ROLLBACK TO SAVEPOINT rstep');
        await client.query('RELEASE SAVEPOINT rstep');
        await stepBoundary();
        revert.push({ ...base, outcome: 'shadow_error', error: (err as Error).message, note: 'The live revert would halt at this step (LIFO stops at the first failure).' });
        identical = false;
        break;
      }
    }

    // Deferred constraints are checked at commit, which the shadow never reaches: force every
    // constraint to be checked now, so the verdict below includes them.
    await client.query('SAVEPOINT verify');
    try {
      await client.query('SET CONSTRAINTS ALL IMMEDIATE');
      await client.query('RELEASE SAVEPOINT verify');
    } catch (err) {
      await client.query('ROLLBACK TO SAVEPOINT verify');
      constraintError = (err as Error).message;
      identical = false;
    }

    for (const [table, originals] of initial) {
      const finalRows = await readRows(table, [...originals.keys()].map((k) => originals.get(k)!.id));
      for (const [id, orig] of originals) {
        if (stable(finalRows.get(id)) !== stable(orig)) identical = false;
      }
    }
    for (const s of insertSnaps) {
      if (!appliedInShadow.has(s.seq)) continue;
      if ((await readRows(s.target, insertedRows(s).map((r) => r.id))).size > 0) identical = false;
    }
  } finally {
    await client.query('ROLLBACK').catch(() => {});
    client.release();
  }

  const fpAfter = await fingerprint(pool, idsByTable);
  return {
    runId,
    generatedAt: new Date().toISOString(),
    isolation: {
      mode: 'temp-tables-in-rolled-back-transaction',
      liveRowsTouched: 0,
      stripeApiCalls: 0,
      s3Writes: 0,
      githubApiCalls: 0,
      slackPosts: 0,
      emailsSent: 0,
      liveFingerprintBefore: fpBefore,
      liveFingerprintAfter: fpAfter,
      liveUnchanged: fpBefore === fpAfter,
    },
    forward,
    revert,
    identicalAfterRevert: identical,
    ...(constraintError ? { constraintError } : {}),
  };
}
