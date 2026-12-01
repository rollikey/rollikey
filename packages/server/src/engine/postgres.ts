import type pg from 'pg';
import { z } from 'zod';
import { evaluateGate, type GateLimits } from './gate.js';
import {
  asRunBusy,
  assertRunId,
  insertSnapshot,
  lockRunXact,
  nextSeq,
  RollikeyError,
  type RestoreOptions,
  type SnapshotRow,
} from './ledger.js';

// ---------------------------------------------------------------------------
// Request schemas (shared with the MCP layer)
// ---------------------------------------------------------------------------

export const scalarSchema = z.union([z.string(), z.number(), z.boolean(), z.null()]);
export type Scalar = z.infer<typeof scalarSchema>;

export const filterSchema = z.object({
  op: z.enum(['eq', 'neq', 'lt', 'lte', 'gt', 'gte', 'in', 'not_in', 'like', 'ilike', 'is_null', 'not_null']),
  value: z.union([scalarSchema, z.array(scalarSchema)]).optional(),
});

/** Column -> literal (equality) or {op, value}. All conditions are AND-ed. */
export const whereSchema = z.record(z.string(), z.union([scalarSchema, filterSchema]));
export const setSchema = z.record(z.string(), scalarSchema);

export const updateRequestSchema = z.object({
  runId: z.string(),
  table: z.string(),
  where: whereSchema,
  set: setSchema,
});
export const deleteRequestSchema = z.object({
  runId: z.string(),
  table: z.string(),
  where: whereSchema,
});

export type UpdateRequest = z.infer<typeof updateRequestSchema>;
export type DeleteRequest = z.infer<typeof deleteRequestSchema>;
export type Where = z.infer<typeof whereSchema>;

export type MutationResult =
  | {
      status: 'applied';
      runId: string;
      seq: number;
      snapshotId: string;
      rowsAffected: number;
      amountCents: number;
      rows: Record<string, unknown>[];
    }
  | {
      status: 'blocked';
      runId: string;
      seq: number;
      snapshotId: string;
      rowsMatched: number;
      amountCents: number;
      reason: string;
    };

// ---------------------------------------------------------------------------
// Table catalog: identifiers are only ever taken from information_schema.
// ---------------------------------------------------------------------------

const IDENT = /^[a-z_][a-z0-9_]{0,62}$/;

export const quoteIdent = (name: string) => `"${name.replace(/"/g, '""')}"`;

export class TableCatalog {
  private cache = new Map<string, Set<string>>();
  private generatedCache = new Map<string, Set<string>>();
  private readOnlyCache = new Map<string, Set<string>>();

  constructor(
    private readonly pool: pg.Pool,
    private readonly protectedPrefixes: readonly string[],
  ) {}

  async columns(table: string): Promise<Set<string>> {
    if (!IDENT.test(table)) throw new RollikeyError('invalid_table', `Invalid table name "${table}"`);
    if (this.protectedPrefixes.some((p) => table.startsWith(p))) {
      throw new RollikeyError('protected_table', `Table "${table}" is protected and cannot be mutated by agents`);
    }
    const cached = this.cache.get(table);
    if (cached) return cached;
    const { rows } = await this.pool.query<{ column_name: string }>(
      `SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = $1`,
      [table],
    );
    if (rows.length === 0) throw new RollikeyError('unknown_table', `Unknown table "${table}"`);
    const cols = new Set(rows.map((r) => r.column_name));
    // Snapshots are keyed by "id": it must be the table's whole (single-column) PRIMARY KEY.
    const { rows: pk } = await this.pool.query<{ attname: string }>(
      `SELECT a.attname
         FROM pg_index i
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = to_regclass(format('public.%I', $1::text)) AND i.indisprimary`,
      [table],
    );
    if (pk.length !== 1 || pk[0]!.attname !== 'id') {
      throw new RollikeyError('no_primary_key', `Table "${table}" needs a single-column PRIMARY KEY named "id" to be snapshot-restorable`);
    }
    // Generated columns (GENERATED ALWAYS AS ... STORED) can never be written, and
    // GENERATED ALWAYS AS IDENTITY columns can never be UPDATEd.
    const { rows: ro } = await this.pool.query<{ attname: string; generated: boolean }>(
      `SELECT attname, attgenerated <> '' AS generated FROM pg_attribute
        WHERE attrelid = to_regclass(format('public.%I', $1::text)) AND attnum > 0 AND NOT attisdropped
          AND (attgenerated <> '' OR attidentity = 'a')`,
      [table],
    );
    this.generatedCache.set(table, new Set(ro.filter((r) => r.generated).map((r) => r.attname)));
    this.readOnlyCache.set(table, new Set(ro.map((r) => r.attname)));
    this.cache.set(table, cols);
    return cols;
  }

  /** Columns that may appear in an INSERT column list (everything except generated columns). */
  async insertable(table: string): Promise<Set<string>> {
    const cols = await this.columns(table);
    const generated = this.generatedCache.get(table) ?? new Set<string>();
    return new Set([...cols].filter((c) => !generated.has(c)));
  }

  /** Columns that may appear in an UPDATE SET list (no generated, no GENERATED ALWAYS identity). */
  async updatable(table: string): Promise<Set<string>> {
    const cols = await this.columns(table);
    const ro = this.readOnlyCache.get(table) ?? new Set<string>();
    return new Set([...cols].filter((c) => !ro.has(c)));
  }

  /** The table's OID, resolved on the caller's connection (inside its transaction). */
  static async oid(client: pg.PoolClient, table: string): Promise<number> {
    const { rows } = await client.query<{ oid: number | null }>(
      `SELECT to_regclass(format('public.%I', $1::text))::oid::int8 AS oid`,
      [table],
    );
    const oid = rows[0]?.oid;
    if (oid === null || oid === undefined) throw new RollikeyError('unknown_table', `Unknown table "${table}"`);
    return Number(oid);
  }

  /**
   * Foreign keys on other tables, bound to this exact table OID, whose ON DELETE (pg.delete) or
   * ON UPDATE (pg.update of a referenced column) would silently change rows we never snapshot.
   */
  static async cascadingReferences(
    client: pg.PoolClient,
    oid: number,
    kind: 'pg.delete' | 'pg.update',
    setColumns: readonly string[] = [],
  ): Promise<{ constraint: string; child: string; action: string; on: 'DELETE' | 'UPDATE'; columns: string[] }[]> {
    const typeCol = kind === 'pg.delete' ? 'confdeltype' : 'confupdtype';
    const { rows } = await client.query<{ constraint: string; child: string; action: string; columns: string[] }>(
      `SELECT c.conname AS constraint, c.conrelid::regclass::text AS child,
              CASE c.${typeCol} WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL' ELSE 'SET DEFAULT' END AS action,
              ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = c.confrelid AND a.attnum = ANY(c.confkey)) AS columns
         FROM pg_constraint c
        WHERE c.contype = 'f' AND c.confrelid = $1::oid AND c.${typeCol} IN ('c', 'n', 'd')
        ORDER BY c.conname`,
      [oid],
    );
    const on = kind === 'pg.delete' ? 'DELETE' as const : 'UPDATE' as const;
    return rows
      .filter((r) => kind === 'pg.delete' || r.columns.some((c) => setColumns.includes(c)))
      .map((r) => ({ ...r, on }));
  }
}

/**
 * Fail closed on JS Number precision loss (BIGINT > 2^53, high-precision NUMERIC): the
 * decoded JS values, re-encoded, must be jsonb-equal to Postgres' own text representation.
 */
export async function assertLossless(client: pg.PoolClient | pg.Pool, decoded: unknown[], raw: string[], what: string): Promise<void> {
  if (decoded.length === 0) return;
  const { rows } = await client.query<{ ok: boolean }>(
    `SELECT COALESCE(bool_and(a::jsonb = b::jsonb), true) AS ok FROM unnest($1::text[], $2::text[]) AS u(a, b)`,
    [decoded.map((d) => JSON.stringify(d)), raw],
  );
  if (!rows[0]!.ok) {
    throw new RollikeyError('unsafe_numeric', `${what} contains a numeric value that JavaScript cannot represent exactly (e.g. a BIGINT above 2^53); refusing to act on a lossy copy`);
  }
}

function assertColumn(cols: Set<string>, col: string, table: string): void {
  if (!cols.has(col)) throw new RollikeyError('unknown_column', `Unknown column "${col}" on "${table}"`);
}

export function buildWhere(where: Where, cols: Set<string>, table: string, params: unknown[]): string {
  const parts: string[] = [];
  const p = (v: unknown) => {
    params.push(v);
    return `$${params.length}`;
  };
  for (const [col, cond] of Object.entries(where)) {
    assertColumn(cols, col, table);
    const c = `t.${quoteIdent(col)}`;
    const f = cond !== null && typeof cond === 'object' ? cond : { op: 'eq' as const, value: cond };
    const needsScalar = () => {
      if (Array.isArray(f.value) || f.value === undefined) {
        throw new RollikeyError('invalid_filter', `Operator "${f.op}" on "${col}" needs a single value`);
      }
      return f.value;
    };
    const needsArray = () => {
      if (!Array.isArray(f.value)) throw new RollikeyError('invalid_filter', `Operator "${f.op}" on "${col}" needs an array`);
      return f.value;
    };
    switch (f.op) {
      case 'eq': {
        const v = needsScalar();
        parts.push(v === null ? `${c} IS NULL` : `${c} = ${p(v)}`);
        break;
      }
      case 'neq': {
        const v = needsScalar();
        parts.push(v === null ? `${c} IS NOT NULL` : `${c} IS DISTINCT FROM ${p(v)}`);
        break;
      }
      case 'lt': parts.push(`${c} < ${p(needsScalar())}`); break;
      case 'lte': parts.push(`${c} <= ${p(needsScalar())}`); break;
      case 'gt': parts.push(`${c} > ${p(needsScalar())}`); break;
      case 'gte': parts.push(`${c} >= ${p(needsScalar())}`); break;
      case 'like': parts.push(`${c} LIKE ${p(needsScalar())}`); break;
      case 'ilike': parts.push(`${c} ILIKE ${p(needsScalar())}`); break;
      case 'in': parts.push(`${c} = ANY(${p(needsArray())})`); break;
      case 'not_in': parts.push(`NOT (${c} = ANY(${p(needsArray())}))`); break;
      case 'is_null': parts.push(`${c} IS NULL`); break;
      case 'not_null': parts.push(`${c} IS NOT NULL`); break;
    }
  }
  return parts.length ? parts.join(' AND ') : 'TRUE';
}

// ---------------------------------------------------------------------------
// Pre-flight snapshot + gate + mutation, all in one transaction.
// ---------------------------------------------------------------------------

type Row = Record<string, unknown>;

export interface PostgresProxyDeps {
  pool: pg.Pool;
  catalog: TableCatalog;
  limits: GateLimits;
  monetaryColumns: readonly string[];
}

export class PostgresProxy {
  constructor(private readonly deps: PostgresProxyDeps) {}

  update(req: UpdateRequest): Promise<MutationResult> {
    return this.mutate('pg.update', req, req.set);
  }

  delete(req: DeleteRequest): Promise<MutationResult> {
    return this.mutate('pg.delete', req, undefined);
  }

  private async mutate(
    kind: 'pg.update' | 'pg.delete',
    req: { runId: string; table: string; where: Where },
    set: Record<string, Scalar> | undefined,
  ): Promise<MutationResult> {
    assertRunId(req.runId);
    const { pool, catalog, limits } = this.deps;
    const cols = await catalog.columns(req.table);
    const table = quoteIdent(req.table);

    if (set) {
      const keys = Object.keys(set);
      if (keys.length === 0) throw new RollikeyError('empty_set', 'update needs at least one column in "set"');
      const updatable = await catalog.updatable(req.table);
      for (const k of keys) {
        assertColumn(cols, k, req.table);
        if (k === 'id') throw new RollikeyError('immutable_column', 'Updating "id" is not allowed');
        if (!updatable.has(k)) throw new RollikeyError('generated_column', `Column "${k}" of "${req.table}" is generated and cannot be updated`);
      }
    }

    const params: unknown[] = [];
    const whereSql = buildWhere(req.where, cols, req.table, params);

    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await lockRunXact(client, req.runId);
      // Row locks below must not queue forever behind another writer.
      await client.query(`SET LOCAL lock_timeout = '5s'`);
      const seq = await nextSeq(client, req.runId);
      // Resolve the table inside the transaction, so the cascade check is bound to the exact
      // relation we mutate (not one dropped / re-created since the catalog was cached).
      const oid = await TableCatalog.oid(client, req.table);
      const cascades = await TableCatalog.cascadingReferences(client, oid, kind, set ? Object.keys(set) : []);

      // Lock at most maxRows+1 matching rows: enough to decide the gate without
      // loading a whole table, and the locked set is exactly what we mutate.
      const { rows: locked } = await client.query<{ row: Row; raw: string }>(
        `SELECT to_jsonb(t) AS row, to_jsonb(t)::text AS raw FROM ${table} AS t
          WHERE ${whereSql} ORDER BY t.id LIMIT ${limits.maxRows + 1} FOR UPDATE`,
        params,
      );
      const before = locked.map((r) => r.row);
      await assertLossless(client, before, locked.map((r) => r.raw), `Matched rows of "${req.table}"`);

      let rowsMatched = before.length;
      let amountCents = this.moneyMoved(before, set);
      if (rowsMatched > limits.maxRows) {
        // Over the row limit anyway: report the true size of what was attempted.
        const aggParams = [...params];
        const moneyExprs = this.deps.monetaryColumns
          .filter((c) => cols.has(c) && (!set || c in set))
          .map((c) => {
            if (!set) return `COALESCE(sum(abs(t.${quoteIdent(c)})), 0)`;
            aggParams.push(set[c] ?? 0);
            return `COALESCE(sum(abs($${aggParams.length}::numeric - t.${quoteIdent(c)})), 0)`;
          });
        const { rows } = await client.query<{ n: string; money: string }>(
          `SELECT count(*) AS n, ${moneyExprs.length ? moneyExprs.join(' + ') : '0'} AS money
             FROM ${table} AS t WHERE ${whereSql}`,
          aggParams,
        );
        rowsMatched = Number(rows[0]!.n);
        amountCents = Number(rows[0]!.money);
      }
      let decision = evaluateGate({ rowsAffected: rowsMatched, amountCents }, limits);
      if (cascades.length > 0) {
        const verb = kind === 'pg.delete' ? 'deleting from' : 'updating referenced columns of';
        const reason = `Cascade gate: ${verb} "${req.table}" would also change rows that are never snapshotted (${cascades
          .map((c) => `${c.child} ON ${c.on} ${c.action} via ${c.constraint}`).join('; ')})`;
        decision = { allowed: false, reason: decision.allowed ? reason : `${decision.reason}; ${reason}` };
      }

      if (!decision.allowed) {
        const snap = await insertSnapshot(client, {
          runId: req.runId,
          seq,
          actionType: kind,
          target: req.table,
          status: 'blocked',
          request: req,
          beforeState: [],
          rowsAffected: rowsMatched,
          amountCents,
          blockReason: decision.reason,
        });
        await client.query('COMMIT');
        return { status: 'blocked', runId: req.runId, seq, snapshotId: snap.id, rowsMatched, amountCents, reason: decision.reason };
      }

      const ids = before.map((r) => r.id);
      let after: Row[] = [];
      if (ids.length > 0) {
        if (kind === 'pg.update') {
          const setParams: unknown[] = [ids];
          const assignments = Object.entries(set!).map(([k, v]) => {
            setParams.push(v);
            return `${quoteIdent(k)} = $${setParams.length}`;
          });
          const res = await client.query<{ row: Row; raw: string }>(
            `UPDATE ${table} AS t SET ${assignments.join(', ')} WHERE t.id = ANY($1) RETURNING to_jsonb(t) AS row, to_jsonb(t)::text AS raw`,
            setParams,
          );
          after = res.rows.map((r) => r.row);
          await assertLossless(client, after, res.rows.map((r) => r.raw), `Updated rows of "${req.table}"`);
        } else {
          await client.query(`DELETE FROM ${table} AS t WHERE t.id = ANY($1)`, [ids]);
        }
      }

      const snap = await insertSnapshot(client, {
        runId: req.runId,
        seq,
        actionType: kind,
        target: req.table,
        status: 'applied',
        request: req,
        beforeState: before,
        afterState: kind === 'pg.update' ? after : [],
        rowsAffected: before.length,
        amountCents,
      });
      await client.query('COMMIT');
      return {
        status: 'applied',
        runId: req.runId,
        seq,
        snapshotId: snap.id,
        rowsAffected: before.length,
        amountCents,
        rows: kind === 'pg.update' ? after : before,
      };
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw asRunBusy(err, req.runId);
    } finally {
      client.release();
    }
  }

  /** Total absolute change of monetary columns (updates) or monetary value removed (deletes). */
  private moneyMoved(before: Row[], set: Record<string, Scalar> | undefined): number {
    let total = 0;
    for (const col of this.deps.monetaryColumns) {
      for (const row of before) {
        const old = Number(row[col] ?? 0);
        if (set) {
          if (!(col in set)) continue;
          total += Math.abs(Number(set[col] ?? 0) - old);
        } else {
          total += Math.abs(old);
        }
      }
    }
    return total;
  }

  // -------------------------------------------------------------------------
  // Inverse operations used by revert(). Run inside the caller's transaction.
  // -------------------------------------------------------------------------

  async restore(client: pg.PoolClient, snap: SnapshotRow, opts: RestoreOptions = { onDrift: 'halt' }): Promise<Record<string, unknown>> {
    const tableName = snap.target;
    const insertable = await this.deps.catalog.insertable(tableName);
    const updatable = await this.deps.catalog.updatable(tableName);
    const table = quoteIdent(tableName);
    await client.query(`SET LOCAL lock_timeout = '5s'`);
    await TableCatalog.oid(client, tableName); // the table must still exist, resolved in this transaction
    const before = (snap.before_state ?? []) as Row[];
    const afterRows = (snap.after_state ?? []) as Row[];
    const afterById = new Map(afterRows.map((r) => [String(r.id), r]));
    const isUpdate = snap.action_type === 'pg.update';

    // The snapshot we are about to write back must survive the JS round-trip exactly.
    const { rows: exact } = await client.query<{ ok: boolean }>(
      `SELECT before_state = $2::jsonb AND after_state IS NOT DISTINCT FROM $3::jsonb AS ok FROM rollikey_snapshots WHERE id = $1`,
      [snap.id, JSON.stringify(snap.before_state), snap.after_state === null ? null : JSON.stringify(snap.after_state)],
    );
    if (exact[0] && !exact[0].ok) {
      throw new RollikeyError('unsafe_numeric', `Snapshot ${snap.id} contains a numeric value JavaScript cannot represent exactly; restore it manually`);
    }

    // Only the columns the agent actually set are compared and restored on update, so
    // trigger-maintained columns (updated_at, ...) neither false-halt nor get clobbered.
    const touched = isUpdate
      ? Object.keys(((snap.request ?? {}) as { set?: Record<string, unknown> }).set ?? {}).filter((c) => c !== 'id' && updatable.has(c))
      : [];

    // Pass 1: lock every row and detect drift. Nothing is written yet.
    const plan: { row: Row; present: boolean; drifted: boolean }[] = [];
    for (const row of before) {
      const { rows: current } = await client.query<{ matches: boolean | null }>(
        `SELECT (SELECT COALESCE(bool_and((to_jsonb(t) -> k) IS NOT DISTINCT FROM ($2::jsonb -> k)), true)
                   FROM unnest($3::text[]) AS k) AS matches
           FROM ${table} AS t WHERE t.id = $1 FOR UPDATE`,
        [row.id, JSON.stringify(afterById.get(String(row.id)) ?? null), touched],
      );
      const present = current.length > 0;
      const drifted = isUpdate
        ? !present || !afterById.has(String(row.id)) || current[0]!.matches !== true // changed (or deleted) after the agent
        : present; // re-created after the agent deleted it
      plan.push({ row, present, drifted });
    }
    const drifted = plan.filter((p) => p.drifted).map((p) => p.row.id);
    if (drifted.length > 0 && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'row_drift',
        `${drifted.length} row(s) of "${tableName}" changed after the agent's ${snap.action_type} (ids ${drifted.slice(0, 20).join(', ')}); ` +
          `halted to preserve the newer edits. Review, then revert with { onDrift: 'overwrite' } to restore the snapshot anyway`,
        { drifted, table: tableName },
      );
    }

    // Pass 2: write the Before State back.
    const restoredIds: unknown[] = [];
    for (const { row, present } of plan) {
      // Generated columns are recomputed by Postgres; identity keys are written back verbatim.
      const rowCols = Object.keys(row).filter((c) => insertable.has(c));
      const restoreCols = isUpdate ? touched : Object.keys(row).filter((c) => c !== 'id' && updatable.has(c));
      if (!present) {
        await client.query(
          `INSERT INTO ${table} (${rowCols.map(quoteIdent).join(', ')}) OVERRIDING SYSTEM VALUE
           SELECT ${rowCols.map((c) => `r.${quoteIdent(c)}`).join(', ')}
             FROM jsonb_populate_record(NULL::${table}, $1::jsonb) AS r`,
          [JSON.stringify(row)],
        );
      } else if (restoreCols.length > 0) {
        await client.query(
          `UPDATE ${table} AS t SET ${restoreCols.map((c) => `${quoteIdent(c)} = r.${quoteIdent(c)}`).join(', ')}
             FROM jsonb_populate_record(NULL::${table}, $1::jsonb) AS r
            WHERE t.id = r.id`,
          [JSON.stringify(row)],
        );
      }
      restoredIds.push(row.id);
    }

    return {
      type: isUpdate ? 'rows_restored' : 'rows_reinserted',
      table: tableName,
      restoredIds,
      drifted,
      ...(drifted.length ? { overwritten: true } : {}),
      ...(isUpdate ? { columns: touched } : {}),
    };
  }
}
