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

/** Rows to insert: column -> scalar. More rows than the per-call row limit reach the gate, never the table. */
export const insertRequestSchema = z.object({
  runId: z.string(),
  table: z.string(),
  rows: z.array(setSchema).min(1).max(1000),
});

export type UpdateRequest = z.infer<typeof updateRequestSchema>;
export type DeleteRequest = z.infer<typeof deleteRequestSchema>;
export type InsertRequest = z.infer<typeof insertRequestSchema>;

/** After State of a db.insert snapshot: the rows exactly as Postgres stored them. */
export interface InsertedState { table: string; pkColumn: 'id'; rows: Record<string, unknown>[] }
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
/** Schema-qualified table reference: every DML statement names public."<table>" explicitly. */
export const qualified = (table: string) => `public.${quoteIdent(table)}`;

type Db = pg.Pool | pg.PoolClient;

/** Primary-key types whose to_jsonb() form round-trips exactly through a "$1::<type>[]" parameter. */
const SCALAR_KEY_TYPES = new Set(['int2', 'int4', 'int8', 'text', 'varchar', 'bpchar', 'uuid']);

export interface LockedTable {
  oid: number;
  /** pg_type.typname of "id" (one of SCALAR_KEY_TYPES): parameters are bound as $n::<idType>[]. */
  idType: string;
  columnTypes: Record<string, string>;
  arrayColumns: string[];
  /** json and jsonb columns. */
  jsonColumns: string[];
  /** json (not jsonb) columns: their text may hold duplicate keys that to_jsonb() collapses. */
  plainJsonColumns: string[];
}

/**
 * SQL predicate (over alias t) that is true when one of `cols` holds a value its to_jsonb() form
 * cannot restore exactly: an array whose lower bound is not 1, or a json / jsonb column holding
 * the top-level JSON literal null (indistinguishable from SQL NULL once snapshotted).
 */
function unfaithfulExpr(locked: LockedTable, cols?: Iterable<string>): string | null {
  const only = cols ? new Set(cols) : null;
  const pick = (list: string[]) => (only ? list.filter((c) => only.has(c)) : list);
  const parts = [
    ...pick(locked.arrayColumns).map((c) => `(t.${quoteIdent(c)} IS NOT NULL AND pg_catalog.array_dims(t.${quoteIdent(c)}) !~ '^(\\[1:[0-9]+\\])+$')`),
    ...pick(locked.jsonColumns).map((c) => `(t.${quoteIdent(c)} IS NOT NULL AND pg_catalog.jsonb_typeof(t.${quoteIdent(c)}::jsonb) = 'null')`),
  ];
  return parts.length ? `(${parts.join(' OR ')})` : null;
}

/**
 * True when JSON text holds an object with a repeated key (after unescaping), at any depth:
 * json -> jsonb keeps only the last one, so such a value cannot be snapshotted exactly.
 */
export function hasDuplicateJsonKeys(text: string): boolean {
  const stack: { keys: Set<string> | null; expectKey: boolean }[] = [];
  for (let i = 0; i < text.length; i++) {
    const ch = text[i]!;
    if (ch === '"') {
      let j = i + 1;
      while (j < text.length && text[j] !== '"') j += text[j] === '\\' ? 2 : 1;
      const top = stack[stack.length - 1];
      if (top?.keys && top.expectKey) {
        const key = JSON.parse(text.slice(i, j + 1)) as string;
        if (top.keys.has(key)) return true;
        top.keys.add(key);
        top.expectKey = false;
      }
      i = j;
    } else if (ch === '{') stack.push({ keys: new Set(), expectKey: true });
    else if (ch === '[') stack.push({ keys: null, expectKey: false });
    else if (ch === '}' || ch === ']') stack.pop();
    else if (ch === ',') { const top = stack[stack.length - 1]; if (top?.keys) top.expectKey = true; }
  }
  return false;
}

export class TableCatalog {
  private cache = new Map<string, Set<string>>();
  private generatedCache = new Map<string, Set<string>>();
  private readOnlyCache = new Map<string, Set<string>>();

  constructor(
    private readonly pool: pg.Pool,
    private readonly protectedPrefixes: readonly string[],
  ) {}

  /** Drop the cached shape of a table (e.g. after a live migration on a long-running server). */
  invalidate(table: string): void {
    this.cache.delete(table);
    this.generatedCache.delete(table);
    this.readOnlyCache.delete(table);
  }

  /**
   * The table's columns. `db` lets a caller holding a checked-out client (inside its transaction)
   * reuse it instead of taking a second pool connection.
   */
  /** Name rules only (identifier pattern, protected prefixes): checked before any lock is taken. */
  assertName(table: string): void {
    if (!IDENT.test(table)) throw new RollikeyError('invalid_table', `Invalid table name "${table}"`);
    if (this.protectedPrefixes.some((p) => table.startsWith(p))) {
      throw new RollikeyError('protected_table', `Table "${table}" is protected and cannot be mutated by agents`);
    }
  }

  async columns(table: string, db: Db = this.pool): Promise<Set<string>> {
    this.assertName(table);
    const cached = this.cache.get(table);
    if (cached) return cached;
    const { rows } = await db.query<{ column_name: string }>(
      `SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = $1`,
      [table],
    );
    if (rows.length === 0) throw new RollikeyError('unknown_table', `Unknown table "${table}"`);
    const cols = new Set(rows.map((r) => r.column_name));
    // Snapshots are keyed by "id": it must be the table's whole (single-column) PRIMARY KEY.
    const { rows: pk } = await db.query<{ attname: string }>(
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
    const { rows: ro } = await db.query<{ attname: string; generated: boolean }>(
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
  async insertable(table: string, db: Db = this.pool): Promise<Set<string>> {
    const cols = await this.columns(table, db);
    const generated = this.generatedCache.get(table) ?? new Set<string>();
    return new Set([...cols].filter((c) => !generated.has(c)));
  }

  /** Columns that may appear in an UPDATE SET list (no generated, no GENERATED ALWAYS identity). */
  async updatable(table: string, db: Db = this.pool): Promise<Set<string>> {
    const cols = await this.columns(table, db);
    const ro = this.readOnlyCache.get(table) ?? new Set<string>();
    return new Set([...cols].filter((c) => !ro.has(c)));
  }

  /** GENERATED ALWAYS AS IDENTITY columns: insertable (OVERRIDING SYSTEM VALUE) but never updatable. */
  async identityAlways(table: string, db: Db = this.pool): Promise<Set<string>> {
    await this.columns(table, db);
    const ro = this.readOnlyCache.get(table) ?? new Set<string>();
    const generated = this.generatedCache.get(table) ?? new Set<string>();
    return new Set([...ro].filter((c) => !generated.has(c)));
  }

  /**
   * Lock-first validation, at the start of the caller's transaction (after its run lock): take
   * ROW EXCLUSIVE on public."<table>" (the mode UPDATE / DELETE take anyway, so no ALTER / DROP /
   * new FK / new trigger can run until we commit), then, under that lock, require
   *   - a standalone ordinary base table: no partitioned table or partition, no INHERITS parent or
   *     child (rows of another relation would be read or written without being snapshotted);
   *   - a PRIMARY KEY that is exactly one non-generated column named "id" of a scalar type
   *     (integer, text or uuid; identity columns, GENERATED ALWAYS / BY DEFAULT AS IDENTITY, are fine);
   *   - no enabled user AFTER / INSTEAD OF trigger on INSERT / UPDATE / DELETE: such a trigger can
   *     change other rows or tables that are never snapshotted (BEFORE triggers are caught by the
   *     row-count and read-back checks).
   * Returns the OID, the key type, each column's format_type() and the array / json(b) columns.
   */
  static async lockAndValidate(client: pg.PoolClient, table: string): Promise<LockedTable> {
    try {
      await client.query(`LOCK TABLE ONLY ${qualified(table)} IN ROW EXCLUSIVE MODE`);
    } catch (err) {
      if ((err as { code?: string }).code === '42P01') throw new RollikeyError('unknown_table', `Unknown table "${table}"`);
      throw err;
    }
    const { rows } = await client.query<{
      oid: string; relkind: string; is_partition: boolean; inherits: boolean;
      pk: { name: string; generated: string; typname: string; typtype: string; ndims: number }[] | null;
      triggers: string[] | null;
    }>(
      `SELECT c.oid::int8 AS oid, c.relkind::text AS relkind, c.relispartition AS is_partition,
              EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid OR i.inhrelid = c.oid) AS inherits,
              (SELECT jsonb_agg(jsonb_build_object('name', a.attname, 'generated', a.attgenerated::text,
                                                   'typname', t.typname, 'typtype', t.typtype::text, 'ndims', a.attndims))
                 FROM pg_constraint k
                 JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = ANY(k.conkey)
                 JOIN pg_type t ON t.oid = a.atttypid
                WHERE k.conrelid = c.oid AND k.contype = 'p') AS pk,
              (SELECT array_agg(g.tgname::text ORDER BY g.tgname)
                 FROM pg_trigger g
                WHERE g.tgrelid = c.oid AND NOT g.tgisinternal AND g.tgenabled <> 'D'
                  AND ((g.tgtype & 2) = 0 OR (g.tgtype & 64) <> 0)
                  AND (g.tgtype & 28) <> 0) AS triggers
         FROM pg_class c WHERE c.oid = to_regclass(format('public.%I', $1::text))`,
      [table],
    );
    const rel = rows[0];
    if (!rel) throw new RollikeyError('unknown_table', `Unknown table "${table}"`);
    if (rel.relkind !== 'r' || rel.is_partition || rel.inherits) {
      const what = rel.relkind === 'p' ? 'a partitioned table' : rel.is_partition ? 'a partition' : rel.inherits ? 'part of an INHERITS hierarchy' : `not an ordinary table (relkind ${rel.relkind})`;
      throw new RollikeyError('unsupported_table_kind', `Table "${table}" is ${what}; only standalone ordinary tables are snapshot-restorable`);
    }
    const pk = rel.pk ?? [];
    if (pk.length !== 1 || pk[0]!.name !== 'id') {
      throw new RollikeyError('no_primary_key', `Table "${table}" needs a single-column PRIMARY KEY named "id" to be snapshot-restorable`);
    }
    const key = pk[0]!;
    if (key.generated !== '') {
      throw new RollikeyError('unsupported_primary_key', `The primary key "id" of "${table}" is a generated column; it cannot be written back by a restore`);
    }
    if (key.typtype !== 'b' || key.ndims > 0 || !SCALAR_KEY_TYPES.has(key.typname)) {
      throw new RollikeyError(
        'unsupported_primary_key',
        `The primary key "id" of "${table}" has type ${key.typname}; only ${[...SCALAR_KEY_TYPES].join(', ')} keys are snapshot-restorable`,
      );
    }
    if (rel.triggers && rel.triggers.length > 0) {
      throw new RollikeyError(
        'unsupported_trigger',
        `Table "${table}" has AFTER / INSTEAD OF trigger(s) ${rel.triggers.join(', ')} that can change rows a snapshot never records; ` +
          `disable them (or restore manually)`,
        { table, triggers: rel.triggers },
      );
    }
    const { rows: attrs } = await client.query<{ attname: string; type: string; is_array: boolean; typname: string }>(
      `SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS type,
              (a.attndims > 0 OR t.typcategory = 'A') AS is_array, t.typname::text AS typname
         FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
        WHERE a.attrelid = $1::oid AND a.attnum > 0 AND NOT a.attisdropped`,
      [rel.oid],
    );
    return {
      oid: Number(rel.oid),
      idType: key.typname,
      columnTypes: Object.fromEntries(attrs.map((a) => [a.attname, a.type])),
      arrayColumns: attrs.filter((a) => a.is_array).map((a) => a.attname),
      jsonColumns: attrs.filter((a) => !a.is_array && (a.typname === 'json' || a.typname === 'jsonb')).map((a) => a.attname),
      plainJsonColumns: attrs.filter((a) => !a.is_array && a.typname === 'json').map((a) => a.attname),
    };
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
   * An update also reaches a referenced column indirectly when a column it sets feeds a STORED
   * generated column (pg_depend) that a child foreign key references.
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
    if (kind === 'pg.delete') return rows.map((r) => ({ ...r, on }));
    let affected = new Set(setColumns);
    if (rows.length > 0 && setColumns.length > 0) {
      // Stored generated columns recomputed from the updated base columns. Postgres records the
      // column -> column dependency on the generated column itself (or, in some versions, on its
      // pg_attrdef entry): check both.
      const { rows: gen } = await client.query<{ attname: string }>(
        `SELECT DISTINCT g.attname::text AS attname
           FROM pg_attribute g
           JOIN pg_attribute b ON b.attrelid = g.attrelid AND b.attnum > 0 AND NOT b.attisdropped AND b.attname = ANY($2::text[])
          WHERE g.attrelid = $1::oid AND g.attgenerated = 's' AND NOT g.attisdropped
            AND (EXISTS (SELECT 1 FROM pg_depend d
                          WHERE d.classid = 'pg_class'::regclass AND d.objid = g.attrelid AND d.objsubid = g.attnum
                            AND d.refclassid = 'pg_class'::regclass AND d.refobjid = g.attrelid AND d.refobjsubid = b.attnum)
              OR EXISTS (SELECT 1 FROM pg_attrdef ad
                           JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid
                          WHERE ad.adrelid = g.attrelid AND ad.adnum = g.attnum
                            AND d.refclassid = 'pg_class'::regclass AND d.refobjid = g.attrelid AND d.refobjsubid = b.attnum))`,
        [oid, [...setColumns]],
      );
      affected = new Set([...setColumns, ...gen.map((g) => g.attname)]);
    }
    return rows.filter((r) => r.columns.some((c) => affected.has(c))).map((r) => ({ ...r, on }));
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

/**
 * A BEFORE trigger returning NULL silently skips a row: the statement must have touched exactly
 * the rows that were locked and snapshotted, otherwise the snapshot no longer describes the change.
 */
function assertRowCount(actual: number, expected: number, verb: string, table: string): void {
  if (actual !== expected) {
    throw new RollikeyError('row_count_mismatch', `Expected ${expected} row(s) of "${table}" to be ${verb} but ${actual} were (a trigger skipped or added rows); rolled back`);
  }
}

/** Group rows by the column list `pick` selects, for one set-based statement per group. */
export function groupBySignature(rows: Row[], pick: (row: Row) => string[]): { cols: string[]; rows: Row[] }[] {
  const out = new Map<string, { cols: string[]; rows: Row[] }>();
  for (const row of rows) {
    const c = pick(row);
    if (c.length === 0) continue;
    const key = JSON.stringify(c);
    const g = out.get(key) ?? { cols: c, rows: [] };
    g.rows.push(row);
    out.set(key, g);
  }
  return [...out.values()];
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

  /**
   * Insert rows into one validated table. Same transaction discipline as update / delete: run lock,
   * table lock, catalog validation, gate, write, read-back and snapshot commit together.
   */
  async insert(input: InsertRequest): Promise<MutationResult> {
    const req = insertRequestSchema.parse(input);
    assertRunId(req.runId);
    const { pool, catalog, limits } = this.deps;
    const table = qualified(req.table);
    catalog.assertName(req.table);
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await lockRunXact(client, req.runId);
      await client.query(`SET LOCAL lock_timeout = '5s'`);
      const lockedTable = await TableCatalog.lockAndValidate(client, req.table);
      const { columnTypes, idType } = lockedTable;
      catalog.invalidate(req.table);
      const cols = await catalog.columns(req.table, client);
      const insertable = await catalog.insertable(req.table, client);
      const identityAlways = await catalog.identityAlways(req.table, client);
      for (const [i, row] of req.rows.entries()) {
        const keys = Object.keys(row);
        if (keys.length === 0) throw new RollikeyError('empty_row', `rows[${i}] needs at least one column`);
        for (const k of keys) {
          assertColumn(cols, k, req.table);
          if (!insertable.has(k)) throw new RollikeyError('generated_column', `Column "${k}" of "${req.table}" is generated and cannot be inserted`);
          if (identityAlways.has(k)) throw new RollikeyError('identity_column', `Column "${k}" of "${req.table}" is GENERATED ALWAYS AS IDENTITY; omit it and Postgres assigns the value`);
        }
      }
      const seq = await nextSeq(client, req.runId);
      const amountCents = this.moneyInserted(req.rows);
      const decision = evaluateGate({ rowsAffected: req.rows.length, amountCents }, limits);
      if (!decision.allowed) {
        const snap = await insertSnapshot(client, {
          runId: req.runId, seq, actionType: 'db.insert', target: req.table, status: 'blocked', request: req,
          beforeState: null, rowsAffected: req.rows.length, amountCents, blockReason: decision.reason,
        });
        await client.query('COMMIT');
        return { status: 'blocked', runId: req.runId, seq, snapshotId: snap.id, rowsMatched: req.rows.length, amountCents, reason: decision.reason };
      }

      const inserted: Row[] = [];
      const raws: string[] = [];
      for (const g of groupBySignature(req.rows, (row) => Object.keys(row).sort())) {
        const res = await client.query<{ row: Row; raw: string }>(
          `INSERT INTO ${table} AS t (${g.cols.map(quoteIdent).join(', ')})
           SELECT ${g.cols.map((c) => `r.${quoteIdent(c)}`).join(', ')}
             FROM jsonb_populate_recordset(NULL::${table}, $1::jsonb) AS r
           RETURNING to_jsonb(t) AS row, to_jsonb(t)::text AS raw`,
          [JSON.stringify(g.rows)],
        );
        assertRowCount(res.rows.length, g.rows.length, 'inserted', req.table);
        for (const r of res.rows) { inserted.push(r.row); raws.push(r.raw); }
      }
      await client.query('SET CONSTRAINTS ALL IMMEDIATE');
      await assertLossless(client, inserted, raws, `Inserted rows of "${req.table}"`);
      const ids = inserted.map((r) => r.id);
      await this.assertFaithful(client, lockedTable, req.table, ids, 'would hold after the insert');
      const { rows: stored } = await client.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM ONLY ${table} AS t WHERE t.id = ANY($1::pg_catalog.${idType}[])`, [ids]);
      assertRowCount(stored[0]!.n, req.rows.length, 'inserted', req.table);

      const afterState: InsertedState = { table: req.table, pkColumn: 'id', rows: inserted };
      const snap = await insertSnapshot(client, {
        runId: req.runId, seq, actionType: 'db.insert', target: req.table, status: 'applied', request: req,
        beforeState: null, afterState, rowsAffected: inserted.length, amountCents, columnTypes,
      });
      await client.query('COMMIT');
      return { status: 'applied', runId: req.runId, seq, snapshotId: snap.id, rowsAffected: inserted.length, amountCents, rows: inserted };
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw asRunBusy(err, req.runId);
    } finally {
      client.release();
    }
  }

  /** Total absolute value the new rows carry in the configured monetary columns. */
  moneyInserted(rows: readonly Record<string, unknown>[]): number {
    let total = 0;
    for (const col of this.deps.monetaryColumns) {
      for (const row of rows) {
        const n = Number(row[col] ?? 0);
        if (Number.isFinite(n)) total += Math.abs(n);
      }
    }
    return total;
  }

  private async mutate(
    kind: 'pg.update' | 'pg.delete',
    req: { runId: string; table: string; where: Where },
    set: Record<string, Scalar> | undefined,
  ): Promise<MutationResult> {
    assertRunId(req.runId);
    const { pool, catalog, limits } = this.deps;
    const table = qualified(req.table);
    catalog.assertName(req.table);
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await lockRunXact(client, req.runId);
      // Table and row locks below must not queue forever behind another writer.
      await client.query(`SET LOCAL lock_timeout = '5s'`);
      // Lock first, then validate and read the table's shape under that lock: nothing read below
      // (columns, keys, foreign keys) can change before we commit.
      const lockedTable = await TableCatalog.lockAndValidate(client, req.table);
      const { oid, columnTypes, idType } = lockedTable;
      const idArray = `$1::pg_catalog.${idType}[]`;
      catalog.invalidate(req.table);
      // Catalog lookups reuse this checked-out client: one pool connection per mutation.
      const cols = await catalog.columns(req.table, client);
      if (set) {
        const keys = Object.keys(set);
        if (keys.length === 0) throw new RollikeyError('empty_set', 'update needs at least one column in "set"');
        const updatable = await catalog.updatable(req.table, client);
        for (const k of keys) {
          assertColumn(cols, k, req.table);
          if (k === 'id') throw new RollikeyError('immutable_column', 'Updating "id" is not allowed');
          if (!updatable.has(k)) throw new RollikeyError('generated_column', `Column "${k}" of "${req.table}" is generated and cannot be updated`);
        }
      }

      const params: unknown[] = [];
      const whereSql = buildWhere(req.where, cols, req.table, params);
      const seq = await nextSeq(client, req.runId);
      const cascades = await TableCatalog.cascadingReferences(client, oid, kind, set ? Object.keys(set) : []);

      // Lock at most maxRows+1 matching rows: enough to decide the gate without
      // loading a whole table, and the locked set is exactly what we mutate.
      const { rows: locked } = await client.query<{ row: Row; raw: string }>(
        `SELECT to_jsonb(t) AS row, to_jsonb(t)::text AS raw FROM ONLY ${table} AS t
          WHERE ${whereSql} ORDER BY t.id LIMIT ${limits.maxRows + 1} FOR UPDATE`,
        params,
      );
      const before = locked.map((r) => r.row);
      await assertLossless(client, before, locked.map((r) => r.raw), `Matched rows of "${req.table}"`);
      // to_jsonb() drops array lower bounds ('[0:2]={a,b,c}' becomes ["a","b","c"]), turns a json /
      // jsonb literal null into the same null as SQL NULL, and collapses duplicate keys of a json
      // value: a restore would silently alter such a row, so refuse to snapshot one.
      await this.assertFaithful(client, lockedTable, req.table, before.map((r) => r.id), 'hold');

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
             FROM ONLY ${table} AS t WHERE ${whereSql}`,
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
            `UPDATE ONLY ${table} AS t SET ${assignments.join(', ')} WHERE t.id = ANY(${idArray}) RETURNING to_jsonb(t) AS row, to_jsonb(t)::text AS raw`,
            setParams,
          );
          assertRowCount(res.rows.length, ids.length, 'updated', req.table);
          after = res.rows.map((r) => r.row);
          await assertLossless(client, after, res.rows.map((r) => r.raw), `Updated rows of "${req.table}"`);
          // The After State is what a later revert compares live rows against: it must be exact too.
          await this.assertFaithful(client, lockedTable, req.table, ids, 'would hold after the update');
        } else {
          const res = await client.query(`DELETE FROM ONLY ${table} AS t WHERE t.id = ANY(${idArray}) RETURNING t.id`, [ids]);
          assertRowCount(res.rows.length, ids.length, 'deleted', req.table);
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
        columnTypes,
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

  /**
   * Refuse (lossy_snapshot) rows whose to_jsonb() snapshot would not restore exactly: array lower
   * bounds other than 1, a json / jsonb literal null, or a json object with a duplicate key.
   */
  private async assertFaithful(client: pg.PoolClient, locked: LockedTable, tableName: string, ids: unknown[], verb: string): Promise<void> {
    if (ids.length === 0) return;
    const table = qualified(tableName);
    const odd = unfaithfulExpr(locked);
    if (odd) {
      const { rows } = await client.query<{ id: unknown }>(
        `SELECT t.id FROM ONLY ${table} AS t WHERE t.id = ANY($1::pg_catalog.${locked.idType}[]) AND ${odd} ORDER BY t.id LIMIT 20`,
        [ids],
      );
      if (rows.length > 0) {
        throw new RollikeyError(
          'lossy_snapshot',
          `Row(s) ${rows.map((r) => String(r.id)).join(', ')} of "${tableName}" ${verb} an array whose lower bound is not 1 or a json(b) literal null; its snapshot would not restore exactly`,
        );
      }
    }
    if (locked.plainJsonColumns.length > 0) {
      const { rows } = await client.query<{ id: unknown; docs: (string | null)[] }>(
        `SELECT t.id, ARRAY[${locked.plainJsonColumns.map((c) => `t.${quoteIdent(c)}::text`).join(', ')}] AS docs
           FROM ONLY ${table} AS t WHERE t.id = ANY($1::pg_catalog.${locked.idType}[]) ORDER BY t.id`,
        [ids],
      );
      const dup = rows.filter((r) => r.docs.some((d) => d !== null && hasDuplicateJsonKeys(d))).map((r) => String(r.id));
      if (dup.length > 0) {
        throw new RollikeyError(
          'lossy_snapshot',
          `Row(s) ${dup.slice(0, 20).join(', ')} of "${tableName}" ${verb} a json object with a duplicate key; its snapshot would keep only the last value`,
        );
      }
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
    if (snap.action_type === 'db.insert') return this.removeInserted(client, snap, opts);
    const tableName = snap.target;
    const { catalog } = this.deps;
    const table = qualified(tableName);
    catalog.assertName(tableName);
    await client.query(`SET LOCAL lock_timeout = '5s'`);
    // Lock first (inside revert()'s transaction), then validate the table and read its current
    // shape under that lock: a long-running server may have cached it before a live migration.
    let locked: Awaited<ReturnType<typeof TableCatalog.lockAndValidate>>;
    try {
      locked = await TableCatalog.lockAndValidate(client, tableName);
    } catch (err) {
      throw asRunBusy(err, snap.run_id);
    }
    const { oid, columnTypes: liveTypes, idType } = locked;
    catalog.invalidate(tableName);
    const cols = await catalog.columns(tableName, client);
    const insertable = await catalog.insertable(tableName, client);
    const updatable = await catalog.updatable(tableName, client);
    const identityCols = [...(await catalog.identityAlways(tableName, client))].filter((c) => c !== 'id');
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
      ? Object.keys(((snap.request ?? {}) as { set?: Record<string, unknown> }).set ?? {}).filter((c) => c !== 'id')
      : [];
    /** Every saved column a re-INSERT writes back. */
    const fullCols = (row: Row) => Object.keys(row).filter((c) => insertable.has(c));
    /**
     * The columns of a saved row that a restore writes back, and that must read back equal: on
     * update only the columns the agent set, unless the row is gone and is re-inserted whole.
     */
    const restoredCols = (row: Row, present = true) => (isUpdate && present ? touched : fullCols(row));

    // Schema drift: every saved column (and every column the agent set) must still exist, and the
    // set columns must still be writable. Never silently drop a value from the restore.
    const missing = new Set<string>();
    for (const row of before) for (const c of Object.keys(row)) if (!cols.has(c)) missing.add(c);
    for (const c of touched) if (!cols.has(c)) missing.add(c);
    const readOnly = touched.filter((c) => cols.has(c) && !updatable.has(c));
    // ... and keep the exact type it had when the snapshot was taken (e.g. numeric(6,2) narrowed to
    // numeric(6,1) would round every restored value). Older snapshots carry no column types.
    const recordedTypes = (snap.column_types ?? null) as Record<string, string> | null;
    const typed = new Set<string>(isUpdate ? ['id', ...touched] : before.flatMap((row) => restoredCols(row)));
    const changedType = (cs: Iterable<string>) => recordedTypes
      ? [...cs].filter((c) => recordedTypes[c] !== undefined && liveTypes[c] !== undefined && recordedTypes[c] !== liveTypes[c])
      : [];
    const typeChanges = (cs: string[]) => cs.map((c) => `${c} (${recordedTypes![c]} -> ${liveTypes[c]})`).join(', ');
    const altered = changedType(typed);
    if (missing.size > 0 || readOnly.length > 0 || altered.length > 0) {
      const why = [
        ...(missing.size ? [`column(s) ${[...missing].join(', ')} no longer exist`] : []),
        ...(readOnly.length ? [`column(s) ${readOnly.join(', ')} are no longer updatable`] : []),
        ...(altered.length ? [`column(s) ${typeChanges(altered)} changed type`] : []),
      ];
      throw new RollikeyError(
        'schema_drift',
        `The schema of "${tableName}" changed after the agent's ${snap.action_type}: ${why.join('; ')}; ` +
          `restoring would lose or alter saved values. Restore manually (or skip this step)`,
        { table: tableName, missingColumns: [...missing], readOnlyColumns: readOnly, alteredColumns: altered },
      );
    }

    // Pass 1: lock every row and decide, before writing anything. A row whose restored columns
    // already equal the Before State was restored by an earlier (interrupted or reopened) revert:
    // it is left alone, never reported as drift.
    const plan: { row: Row; present: boolean; restored: boolean; drifted: boolean; identityChanged: boolean }[] = [];
    // A live value whose to_jsonb() form hides a difference (array lower bound other than 1, json(b)
    // literal null where the snapshot can only hold SQL NULL) never counts as matching.
    for (const row of before) {
      const ids = identityCols.filter((c) => c in row);
      const odd = unfaithfulExpr(locked, new Set([...touched, ...restoredCols(row)]));
      const { rows: current } = await client.query<{ matches: boolean | null; matches_before: boolean | null; identity_changed: boolean; unfaithful: boolean }>(
        `SELECT (SELECT COALESCE(bool_and((to_jsonb(t) -> k) IS NOT DISTINCT FROM ($2::jsonb -> k)), true)
                   FROM unnest($3::text[]) AS k) AS matches,
                (SELECT COALESCE(bool_and((to_jsonb(t) -> k) IS NOT DISTINCT FROM ($4::jsonb -> k)), true)
                   FROM unnest($6::text[]) AS k) AS matches_before,
                (SELECT COALESCE(bool_or((to_jsonb(t) -> k) IS DISTINCT FROM ($4::jsonb -> k)), false)
                   FROM unnest($5::text[]) AS k) AS identity_changed,
                ${odd ?? 'false'} AS unfaithful
           FROM ONLY ${table} AS t WHERE t.id = $1::pg_catalog.${idType} FOR UPDATE`,
        [row.id, JSON.stringify(afterById.get(String(row.id)) ?? null), touched, JSON.stringify(row), ids, restoredCols(row)],
      );
      const present = current.length > 0;
      const faithful = present && current[0]!.unfaithful !== true;
      const restored = faithful && current[0]!.matches_before === true;
      const drifted = restored
        ? false
        : isUpdate
          ? !faithful || !afterById.has(String(row.id)) || current[0]!.matches !== true // changed (or deleted) after the agent
          : present; // re-created (with other values) after the agent deleted it
      plan.push({ row, present, restored, drifted, identityChanged: present && !restored && current[0]!.identity_changed === true });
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
    // A GENERATED ALWAYS identity value can never be written back by UPDATE: a live row whose
    // identity changed (re-created) cannot be restored faithfully, so fail closed.
    const identityDrift = plan.filter((p) => p.identityChanged).map((p) => p.row.id);
    if (identityDrift.length > 0) {
      throw new RollikeyError(
        'identity_drift',
        `${identityDrift.length} row(s) of "${tableName}" now carry a different GENERATED ALWAYS identity value (${identityCols.join(', ')}; ids ${identityDrift.slice(0, 20).join(', ')}); ` +
          `an UPDATE cannot restore it. Restore manually (or skip this step)`,
        { drifted: identityDrift, table: tableName, columns: identityCols },
      );
    }

    // A row of a pg.update that is gone (overwrite) is re-inserted whole: every saved column it
    // writes back must still have the type it had when the snapshot was taken.
    if (isUpdate) {
      const reinserted = changedType(new Set(plan.filter((p) => !p.present).flatMap((p) => fullCols(p.row))));
      if (reinserted.length > 0) {
        throw new RollikeyError(
          'schema_drift',
          `The schema of "${tableName}" changed after the agent's ${snap.action_type}: column(s) ${typeChanges(reinserted)} changed type; ` +
            `re-inserting the deleted row(s) would alter saved values. Restore manually (or skip this step)`,
          { table: tableName, missingColumns: [], readOnlyColumns: [], alteredColumns: reinserted },
        );
      }
    }

    // Pass 2: write the Before State back, one set-based statement per column signature, so the
    // whole restore is checked as one statement: rows of a self-referencing table (immediate
    // NO ACTION FK) reinsert cleanly whatever their primary-key order.
    // Generated columns are recomputed by Postgres; identity keys are written back verbatim.
    const updates = groupBySignature(
      plan.filter((p) => p.present && !p.restored).map((p) => p.row),
      (row) => (isUpdate ? touched : Object.keys(row).filter((c) => c !== 'id' && updatable.has(c))),
    );
    const inserts = groupBySignature(plan.filter((p) => !p.present).map((p) => p.row), (row) => Object.keys(row).filter((c) => insertable.has(c)));
    if (updates.length > 0) {
      // The table's foreign keys may have changed since the agent's call: a restore UPDATE must
      // never cascade into rows that are not part of this snapshot.
      const setCols = [...new Set(updates.flatMap((g) => g.cols))];
      const cascades = await TableCatalog.cascadingReferences(client, oid, 'pg.update', setCols);
      if (cascades.length > 0) {
        throw new RollikeyError(
          'cascade_blocked',
          `Restoring "${tableName}" would update referenced column(s) and also change rows that are not part of this snapshot (${cascades
            .map((c) => `${c.child} ON UPDATE ${c.action} via ${c.constraint}`).join('; ')}); restore manually (or skip this step)`,
          { table: tableName, cascades },
        );
      }
    }
    // UPDATE before INSERT: putting a re-created row back to its saved values can free a unique
    // value (e.g. an email) that a missing row being re-inserted needs.
    for (const g of updates) {
      const res = await client.query(
        `UPDATE ONLY ${table} AS t SET ${g.cols.map((c) => `${quoteIdent(c)} = r.${quoteIdent(c)}`).join(', ')}
           FROM jsonb_populate_recordset(NULL::${table}, $1::jsonb) AS r
          WHERE t.id = r.id RETURNING t.id`,
        [JSON.stringify(g.rows)],
      );
      if (res.rows.length !== g.rows.length) {
        throw new RollikeyError('restore_verification_failed', `Restoring "${tableName}" updated ${res.rows.length} of ${g.rows.length} row(s) (a trigger skipped some); rolled back`, { table: tableName });
      }
    }
    for (const g of inserts) {
      await client.query(
        `INSERT INTO ${table} (${g.cols.map(quoteIdent).join(', ')}) OVERRIDING SYSTEM VALUE
         SELECT ${g.cols.map((c) => `r.${quoteIdent(c)}`).join(', ')}
           FROM jsonb_populate_recordset(NULL::${table}, $1::jsonb) AS r`,
        [JSON.stringify(g.rows)],
      );
    }

    // Fire every deferred constraint and constraint trigger now, before the read-back: a restore that
    // only fails at COMMIT must never have been reported (and marked) reverted.
    try {
      await client.query('SET CONSTRAINTS ALL IMMEDIATE');
    } catch (err) {
      const e = err as Error & { code?: string; constraint?: string };
      if (typeof e.code === 'string' && e.code.startsWith('23')) {
        throw new RollikeyError(
          'restore_verification_failed',
          `Restoring "${tableName}" violates a deferred constraint${e.constraint ? ` (${e.constraint})` : ''}: ${e.message}; rolled back`,
          { table: tableName, ...(e.constraint ? { constraint: e.constraint } : {}) },
        );
      }
      throw err;
    }

    // Read every row back before revert() commits: a BEFORE trigger or a type coercion that
    // suppressed or altered a restored value rolls the whole step back instead of reporting it done.
    // A row re-inserted for a pg.update is checked across every saved column, like a pg.delete.
    const unverified: unknown[] = [];
    for (const p of plan) {
      const verify = restoredCols(p.row, p.present);
      const odd = unfaithfulExpr(locked, verify);
      const { rows: back } = await client.query<{ ok: boolean | null }>(
        `SELECT (SELECT COALESCE(bool_and((to_jsonb(t) -> k) IS NOT DISTINCT FROM ($2::jsonb -> k)), true)
                   FROM unnest($3::text[]) AS k) AND NOT ${odd ?? 'false'} AS ok
           FROM ONLY ${table} AS t WHERE t.id = $1::pg_catalog.${idType}`,
        [p.row.id, JSON.stringify(p.row), verify],
      );
      if (back[0]?.ok !== true) unverified.push(p.row.id);
    }
    if (unverified.length > 0) {
      throw new RollikeyError(
        'restore_verification_failed',
        `${unverified.length} restored row(s) of "${tableName}" do not read back as their Before State (ids ${unverified.slice(0, 20).join(', ')}): ` +
          `a trigger or type coercion suppressed or altered the restored values; rolled back`,
        { table: tableName, ids: unverified },
      );
    }

    const restoredIds = plan.map((p) => p.row.id);
    const alreadyRestored = plan.filter((p) => p.restored).map((p) => p.row.id);
    return {
      type: isUpdate ? 'rows_restored' : 'rows_reinserted',
      table: tableName,
      restoredIds,
      drifted,
      ...(alreadyRestored.length ? { alreadyRestored } : {}),
      ...(drifted.length ? { overwritten: true } : {}),
      ...(isUpdate ? { columns: touched } : {}),
    };
  }

  /**
   * Inverse of insert(): delete exactly the rows the agent inserted, in revert()'s transaction.
   * A row that is already gone equals its Before State (absent) and is left alone; a row whose saved
   * columns no longer read as inserted was edited afterwards and halts the step under onDrift 'halt'.
   */
  private async removeInserted(client: pg.PoolClient, snap: SnapshotRow, opts: RestoreOptions): Promise<Record<string, unknown>> {
    const tableName = snap.target;
    const { catalog } = this.deps;
    const table = qualified(tableName);
    catalog.assertName(tableName);
    await client.query(`SET LOCAL lock_timeout = '5s'`);
    let locked: LockedTable;
    try {
      locked = await TableCatalog.lockAndValidate(client, tableName);
    } catch (err) {
      throw asRunBusy(err, snap.run_id);
    }
    const { oid, columnTypes: liveTypes, idType } = locked;
    catalog.invalidate(tableName);
    const cols = await catalog.columns(tableName, client);
    const after = (snap.after_state ?? null) as InsertedState | null;
    const rows = after?.rows ?? [];
    if (rows.length === 0) return { type: 'rows_removed', table: tableName, removedIds: [], drifted: [] };

    const { rows: exact } = await client.query<{ ok: boolean }>(
      `SELECT after_state = $2::jsonb AS ok FROM rollikey_snapshots WHERE id = $1`,
      [snap.id, JSON.stringify(snap.after_state)],
    );
    if (exact[0] && !exact[0].ok) {
      throw new RollikeyError('unsafe_numeric', `Snapshot ${snap.id} contains a numeric value JavaScript cannot represent exactly; remove the rows manually`);
    }

    const saved = [...new Set(rows.flatMap((r) => Object.keys(r)))];
    const missing = saved.filter((c) => !cols.has(c));
    const recordedTypes = (snap.column_types ?? null) as Record<string, string> | null;
    const altered = recordedTypes
      ? saved.filter((c) => recordedTypes[c] !== undefined && liveTypes[c] !== undefined && recordedTypes[c] !== liveTypes[c])
      : [];
    if ((missing.length > 0 || altered.length > 0) && opts.onDrift === 'halt') {
      const why = [
        ...(missing.length ? [`column(s) ${missing.join(', ')} no longer exist`] : []),
        ...(altered.length ? [`column(s) ${altered.map((c) => `${c} (${recordedTypes![c]} -> ${liveTypes[c]})`).join(', ')} changed type`] : []),
      ];
      throw new RollikeyError(
        'schema_drift',
        `The schema of "${tableName}" changed after the agent's db.insert: ${why.join('; ')}; the inserted rows can no longer be compared with what was inserted. ` +
          `Review, then revert with { onDrift: 'overwrite' } to delete them anyway (or skip this step)`,
        { table: tableName, missingColumns: missing, readOnlyColumns: [], alteredColumns: altered },
      );
    }

    const comparable = new Set(saved.filter((c) => cols.has(c) && !altered.includes(c)));
    const plan: { id: unknown; present: boolean; drifted: boolean }[] = [];
    for (const row of rows) {
      const keys = Object.keys(row).filter((c) => comparable.has(c));
      const odd = unfaithfulExpr(locked, keys);
      const { rows: current } = await client.query<{ matches: boolean | null; unfaithful: boolean }>(
        `SELECT (SELECT COALESCE(bool_and((to_jsonb(t) -> k) IS NOT DISTINCT FROM ($2::jsonb -> k)), true)
                   FROM unnest($3::text[]) AS k) AS matches,
                ${odd ?? 'false'} AS unfaithful
           FROM ONLY ${table} AS t WHERE t.id = $1::pg_catalog.${idType} FOR UPDATE`,
        [row.id, JSON.stringify(row), keys],
      );
      const present = current.length > 0;
      plan.push({ id: row.id, present, drifted: present && (current[0]!.matches !== true || current[0]!.unfaithful === true) });
    }
    const drifted = plan.filter((p) => p.drifted).map((p) => p.id);
    if (drifted.length > 0 && opts.onDrift === 'halt') {
      throw new RollikeyError(
        'row_drift',
        `${drifted.length} row(s) of "${tableName}" changed after the agent's db.insert (ids ${drifted.slice(0, 20).join(', ')}); ` +
          `halted to preserve the newer edits. Review, then revert with { onDrift: 'overwrite' } to delete them anyway`,
        { drifted, table: tableName },
      );
    }

    const present = plan.filter((p) => p.present).map((p) => p.id);
    const alreadyRemoved = plan.filter((p) => !p.present).map((p) => p.id);
    if (present.length > 0) {
      const { rows: fks } = await client.query<{ constraint: string; child: string; action: string; cols: string[]; ref_cols: string[] }>(
        `SELECT c.conname AS constraint, c.conrelid::regclass::text AS child,
                CASE c.confdeltype WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL' ELSE 'SET DEFAULT' END AS action,
                ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY AS k(n, o) JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n ORDER BY k.o) AS cols,
                ARRAY(SELECT a.attname::text FROM unnest(c.confkey) WITH ORDINALITY AS k(n, o) JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.n ORDER BY k.o) AS ref_cols
           FROM pg_constraint c
          WHERE c.contype = 'f' AND c.confrelid = $1::oid AND c.confdeltype IN ('c', 'n', 'd')
          ORDER BY c.conname`,
        [oid],
      );
      const cascades: typeof fks = [];
      for (const fk of fks) {
        const match = fk.cols.map((c, i) => `x.${quoteIdent(c)} = p.${quoteIdent(fk.ref_cols[i]!)}`).join(' AND ');
        const { rowCount } = await client.query(
          `SELECT 1 FROM ${fk.child} AS x JOIN ONLY ${table} AS p ON ${match} WHERE p.id = ANY($1::pg_catalog.${idType}[]) LIMIT 1`,
          [present],
        );
        if (rowCount) cascades.push(fk);
      }
      if (cascades.length > 0) {
        throw new RollikeyError(
          'cascade_blocked',
          `Deleting the inserted row(s) of "${tableName}" would also change rows that are not part of this snapshot (${cascades
            .map((c) => `${c.child} ON DELETE ${c.action} via ${c.constraint}`).join('; ')}); remove them manually (or skip this step)`,
          { table: tableName, cascades: cascades.map(({ constraint, child, action }) => ({ constraint, child, action, on: 'DELETE' })) },
        );
      }
      const res = await client.query(`DELETE FROM ONLY ${table} AS t WHERE t.id = ANY($1::pg_catalog.${idType}[]) RETURNING t.id`, [present]);
      if (res.rows.length !== present.length) {
        throw new RollikeyError('restore_verification_failed', `Removing inserted rows of "${tableName}" deleted ${res.rows.length} of ${present.length} row(s) (a trigger skipped some); rolled back`, { table: tableName });
      }
      try {
        await client.query('SET CONSTRAINTS ALL IMMEDIATE');
      } catch (err) {
        const e = err as Error & { code?: string; constraint?: string };
        if (typeof e.code === 'string' && e.code.startsWith('23')) {
          throw new RollikeyError(
            'restore_verification_failed',
            `Removing inserted rows of "${tableName}" violates a deferred constraint${e.constraint ? ` (${e.constraint})` : ''}: ${e.message}; rolled back`,
            { table: tableName, ...(e.constraint ? { constraint: e.constraint } : {}) },
          );
        }
        throw err;
      }
      const { rows: left } = await client.query<{ id: unknown }>(
        `SELECT t.id FROM ONLY ${table} AS t WHERE t.id = ANY($1::pg_catalog.${idType}[]) ORDER BY t.id`, [present]);
      if (left.length > 0) {
        throw new RollikeyError(
          'restore_verification_failed',
          `${left.length} inserted row(s) of "${tableName}" still exist after the delete (ids ${left.slice(0, 20).map((r) => String(r.id)).join(', ')}); rolled back`,
          { table: tableName, ids: left.map((r) => r.id) },
        );
      }
    }
    return {
      type: 'rows_removed',
      table: tableName,
      removedIds: present,
      drifted,
      ...(alreadyRemoved.length ? { alreadyRemoved } : {}),
      ...(drifted.length ? { overwritten: true } : {}),
    };
  }
}
