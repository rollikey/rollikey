import type pg from 'pg';
import Stripe from 'stripe';
import { z } from 'zod';
import { evaluateGate, type GateLimits } from './gate.js';
import {
  asRunBusy,
  assertNotFenced,
  assertRunId,
  completeAction,
  failAction,
  insertSnapshot,
  noteActionError,
  recordAction,
  lockRunXact,
  nextSeq,
  runLockKey,
  RollikeyError,
  rethrowLate,
  type SnapshotRow,
} from './ledger.js';

/**
 * A definitive Stripe rejection: the request was refused, so no money moved.
 * Everything else (network errors, 5xx, unknown) leaves the outcome unknown.
 */
export function isDefinitiveStripeRejection(err: unknown): boolean {
  const e = err as { type?: unknown; rawType?: unknown };
  const definitive = new Set([
    'StripeInvalidRequestError', 'StripeCardError', 'StripeAuthenticationError', 'StripePermissionError', 'StripeRateLimitError',
    'invalid_request_error', 'card_error', 'authentication_error', 'permission_error', 'rate_limit_error',
  ]);
  return definitive.has(String(e?.type)) || definitive.has(String(e?.rawType));
}

/** A 'pending' snapshot younger than this may still have its Stripe call in flight. */
const IN_FLIGHT_WINDOW_MS = 15 * 60_000;
/** Refund pages (100 each) searched before failing closed. */
const REFUND_PAGE_LIMIT = 50;
const isYoung = (snap: SnapshotRow) => Date.now() - new Date(snap.created_at).getTime() < IN_FLIGHT_WINDOW_MS;
/** completeAction() stored the receipt but the run was already being reverted: never report this as 'pending'. */
const isLateSideEffect = (err: unknown) => err instanceof RollikeyError && err.code === 'late_side_effect';
type Db = pg.Pool | pg.PoolClient;

export const refundRequestSchema = z
  .object({
    runId: z.string(),
    paymentIntentId: z.string().startsWith('pi_').optional(),
    chargeId: z.string().startsWith('ch_').optional(),
    /** Omit to refund the full remaining refundable amount. */
    amountCents: z.number().int().positive().optional(),
    reason: z.enum(['duplicate', 'fraudulent', 'requested_by_customer']).optional(),
  })
  .refine((r) => Boolean(r.paymentIntentId) !== Boolean(r.chargeId), {
    message: 'Provide exactly one of paymentIntentId or chargeId',
  });
export type RefundRequest = z.infer<typeof refundRequestSchema>;

export type RefundResult =
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; amountCents: number; refundId: string; refundStatus: string | null }
  | { status: 'blocked'; runId: string; seq: number; snapshotId: string; amountCents: number; reason: string }
  | { status: 'pending'; runId: string; seq: number; snapshotId: string; amountCents: number; error: string; refundId?: string };

export const authorizeHoldSchema = z.object({
  runId: z.string(),
  amountCents: z.number().int().positive(),
  currency: z.string().length(3).default('usd'),
  customerId: z.string().startsWith('cus_').optional(),
  paymentMethodId: z.string().startsWith('pm_').optional(),
  description: z.string().max(500).optional(),
});
export type AuthorizeHoldRequest = z.input<typeof authorizeHoldSchema>;

export const captureHoldsSchema = z.object({
  runId: z.string(),
  /** Omit to settle every open hold of the run; pass ids to capture only that subset. */
  paymentIntentIds: z.array(z.string().startsWith('pi_').max(255)).min(1).max(100).optional(),
});
export type CaptureHoldsRequest = z.input<typeof captureHoldsSchema>;

export type AuthorizeHoldResult =
  | { status: 'applied'; runId: string; seq: number; snapshotId: string; amountCents: number; paymentIntentId: string; holdStatus: string; feeCents: number }
  | { status: 'blocked'; runId: string; seq: number; snapshotId: string; amountCents: number; reason: string }
  | { status: 'pending'; runId: string; seq: number; snapshotId: string; amountCents: number; error: string; paymentIntentId?: string };

export interface CaptureHoldsResult {
  runId: string;
  captured: { paymentIntentId: string; amountCents: number; feeCents: number }[];
  skipped: string[];
  /** Per-hold failures; other holds of the run are still processed. */
  failed: { snapshotId: string; paymentIntentId?: string; error: string }[];
  totalFeeCents: number;
}

/** Application fee (Stripe Connect) for one captured hold: floor(amount * bps / 10_000). */
export function connectFeeCents(amountCents: number, feeBps: number): number {
  return feeBps > 0 ? Math.floor((amountCents * feeBps) / 10_000) : 0;
}

interface HoldState {
  paymentIntentId?: string;
  stripeAccount?: string;
  feeBps: number;
  captured?: boolean;
  feeCents?: number;
}

interface RefundBeforeState {
  charge: Stripe.Charge;
  paymentIntent: Stripe.PaymentIntent | null;
  /** Connected account the charge lives on (hosted Connect mode); absent = platform account. */
  stripeAccount?: string;
}

/** Application fee a connected-account charge paid the platform (0 on the platform / without a fee). */
function feeTakenOf(before: { charge: Stripe.Charge; paymentIntent: Stripe.PaymentIntent | null; stripeAccount?: string }): number {
  return before.stripeAccount ? Math.max(before.paymentIntent?.application_fee_amount ?? 0, before.charge.application_fee_amount ?? 0) : 0;
}

/**
 * The share of the application fee that a refund made with refund_application_fee returned to the
 * connected account: as the provider reports it when it does, else Stripe's rule (the whole
 * remaining fee on the refund that empties the charge, otherwise proportional to the amount).
 */
function feeRefundedOf(refund: Stripe.Refund, charge: Stripe.Charge, feeTaken: number): number {
  const reported = (refund as unknown as { application_fee_refunded?: unknown }).application_fee_refunded;
  if (typeof reported === 'number' && Number.isInteger(reported) && reported >= 0) return reported;
  if (feeTaken <= 0 || charge.amount_captured <= 0) return 0;
  const share = (cents: number) => Math.floor((feeTaken * cents) / charge.amount_captured);
  const empties = charge.amount_refunded + refund.amount >= charge.amount_captured;
  return empties ? Math.max(0, feeTaken - share(charge.amount_refunded)) : Math.min(feeTaken, share(refund.amount));
}

const idOf = (v: string | { id: string } | null | undefined) => (v == null ? null : typeof v === 'string' ? v : v.id);
/** Request options scoping every call to a connected account (or the platform when unset). */
const scoped = (stripeAccount: string | undefined | null): Stripe.RequestOptions => (stripeAccount ? { stripeAccount } : {});

export interface StripeProxyDeps {
  pool: pg.Pool;
  stripe: Stripe | null;
  limits: GateLimits;
  /** Optional Connect settings. feeBps 0 / no account = self-hosted, no fee. */
  connect?: { feeBps: number; account: string };
}

export class StripeProxy {
  constructor(private readonly deps: StripeProxyDeps) {}

  private get stripe(): Stripe {
    if (!this.deps.stripe) throw new RollikeyError('stripe_not_configured', 'STRIPE_SECRET_KEY is not set');
    return this.deps.stripe;
  }

  async refund(req: RefundRequest): Promise<RefundResult> {
    assertRunId(req.runId);
    const stripe = this.stripe;
    // Hosted Connect mode: the customer's charges live on the connected account, never the platform.
    const stripeAccount = this.deps.connect?.account || undefined;
    const opts = scoped(stripeAccount);

    // 1. Pre-flight: capture the exact Before State from Stripe.
    let paymentIntent: Stripe.PaymentIntent | null = null;
    let charge: Stripe.Charge;
    if (req.paymentIntentId) {
      paymentIntent = await stripe.paymentIntents.retrieve(req.paymentIntentId, { expand: ['latest_charge'] }, opts);
      const latest = paymentIntent.latest_charge;
      if (!latest) throw new RollikeyError('no_charge', `${req.paymentIntentId} has no charge to refund`);
      charge = typeof latest === 'string' ? await stripe.charges.retrieve(latest, {}, opts) : latest;
    } else {
      charge = await stripe.charges.retrieve(req.chargeId!, {}, opts);
      const piId = idOf(charge.payment_intent);
      if (piId) paymentIntent = await stripe.paymentIntents.retrieve(piId, {}, opts);
    }
    const refundable = charge.amount_captured - charge.amount_refunded;
    const amountCents = req.amountCents ?? refundable;
    if (amountCents <= 0) throw new RollikeyError('nothing_refundable', `Charge ${charge.id} has nothing left to refund`);
    if (amountCents > refundable) {
      throw new RollikeyError('over_refund', `Requested ${amountCents} but only ${refundable} cents are refundable on ${charge.id}`);
    }
    const before: RefundBeforeState = { charge, paymentIntent, ...(stripeAccount ? { stripeAccount } : {}) };

    // 2. Gate + ledger write (committed BEFORE the external call).
    const decision = evaluateGate({ rowsAffected: 1, amountCents }, this.deps.limits);
    const client = await this.deps.pool.connect();
    let snap: SnapshotRow;
    try {
      await client.query('BEGIN');
      await lockRunXact(client, req.runId);
      const seq = await nextSeq(client, req.runId);
      snap = await insertSnapshot(client, {
        runId: req.runId,
        seq,
        actionType: 'stripe.refund',
        target: charge.id,
        status: decision.allowed ? 'pending' : 'blocked',
        request: req,
        beforeState: before,
        rowsAffected: 1,
        amountCents,
        ...(decision.allowed ? {} : { blockReason: decision.reason }),
      });
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }

    const base = { runId: req.runId, seq: snap.seq, snapshotId: snap.id, amountCents };
    if (!decision.allowed) return { status: 'blocked', ...base, reason: decision.reason };

    // 3. Execute. The idempotency key ties the Stripe refund to this ledger row.
    // Connect: a charge that took an application fee returns it with the refund (in full on a full
    // refund, proportionally otherwise), as refundCapturedHold() does, so the connected account is
    // never left short the platform's fee.
    const feeTaken = feeTakenOf(before);
    let refund: Stripe.Refund;
    try {
      refund = await stripe.refunds.create(
        {
          charge: charge.id,
          amount: amountCents,
          ...(feeTaken > 0 ? { refund_application_fee: true } : {}),
          ...(req.reason ? { reason: req.reason } : {}),
          metadata: { rollikey_run_id: req.runId, rollikey_snapshot_id: snap.id },
        },
        { idempotencyKey: `rollikey-refund-${snap.id}`, ...opts },
      );
    } catch (err) {
      return this.stripeCallFailed(snap.id, err, base);
    }
    // Money moved. From here a ledger failure must leave the row 'pending', never 'failed'.
    // The receipt records the fee share the platform returned, so a revert can take it back.
    const feeRefundedCents = feeTaken > 0 ? feeRefundedOf(refund, charge, feeTaken) : 0;
    const receipt = feeRefundedCents > 0 ? { ...refund, feeRefundedCents } : refund;
    try {
      await completeAction(this.deps.pool, snap.id, receipt);
      return { status: 'applied', ...base, refundId: refund.id, refundStatus: refund.status };
    } catch (err) {
      if (isLateSideEffect(err)) throw err; // receipt stored, row is 'revert_failed': re-run revert()
      const message = `refund ${refund.id} succeeded at Stripe but the ledger update failed: ${(err as Error).message}`;
      await noteActionError(this.deps.pool, snap.id, message, receipt).catch(rethrowLate);
      return { status: 'pending', ...base, refundId: refund.id, error: message };
    }
  }

  /** Stripe call threw: 'failed' only on a definitive rejection, otherwise 'pending' (outcome unknown). */
  private async stripeCallFailed<B extends object>(snapshotId: string, err: unknown, base: B): Promise<B & { status: 'pending'; error: string }> {
    const message = (err as Error).message;
    if (isDefinitiveStripeRejection(err)) {
      await failAction(this.deps.pool, snapshotId, message);
      throw err;
    }
    await noteActionError(this.deps.pool, snapshotId, `outcome unknown: ${message}`).catch(() => {});
    return { ...base, status: 'pending', error: message };
  }


  // ---------------------------------------------------------------------------
  // Non-custodial auth-hold: capture_method 'manual'. Funds are only authorised
  // (never moved) until the whole run verifies cleanly and captureHolds() is called.
  // revert(runId) cancels still-held PaymentIntents with paymentIntents.cancel.
  // ---------------------------------------------------------------------------

  private get connectOpts(): { feeBps: number; account: string } {
    const c = this.deps.connect ?? { feeBps: 0, account: '' };
    if (c.feeBps > 0 && !c.account) {
      throw new RollikeyError('connect_account_required', 'ROLLIKEY_CONNECT_FEE_BPS needs ROLLIKEY_CONNECT_ACCOUNT (hosted Connect mode)');
    }
    return c;
  }

  async authorizeHold(input: AuthorizeHoldRequest): Promise<AuthorizeHoldResult> {
    const req = authorizeHoldSchema.parse(input);
    assertRunId(req.runId);
    const stripe = this.stripe;
    const connect = this.connectOpts;
    const requestOpts = connect.account ? { stripeAccount: connect.account } : {};
    const decision = evaluateGate({ rowsAffected: 1, amountCents: req.amountCents }, this.deps.limits);
    const state: HoldState = { feeBps: connect.feeBps, ...(connect.account ? { stripeAccount: connect.account } : {}) };

    const snap = await recordAction(this.deps.pool, {
      runId: req.runId,
      actionType: 'stripe.authorize_hold',
      target: `hold:${req.amountCents}${req.currency}`,
      status: decision.allowed ? 'pending' : 'blocked',
      request: req,
      beforeState: { created: false, ...state },
      rowsAffected: 1,
      amountCents: req.amountCents,
      ...(decision.allowed ? {} : { blockReason: decision.reason }),
    });
    const base = { runId: req.runId, seq: snap.seq, snapshotId: snap.id, amountCents: req.amountCents };
    if (!decision.allowed) return { status: 'blocked', ...base, reason: decision.reason };

    let pi: Stripe.PaymentIntent;
    try {
      pi = await stripe.paymentIntents.create(
        {
          amount: req.amountCents,
          currency: req.currency,
          capture_method: 'manual',
          ...(req.customerId ? { customer: req.customerId } : {}),
          ...(req.paymentMethodId ? { payment_method: req.paymentMethodId, confirm: true, automatic_payment_methods: { enabled: true, allow_redirects: 'never' as const } } : {}),
          ...(req.description ? { description: req.description } : {}),
          metadata: { rollikey_run_id: req.runId, rollikey_snapshot_id: snap.id },
        },
        { idempotencyKey: `rollikey-hold-${snap.id}`, ...requestOpts },
      );
    } catch (err) {
      return this.stripeCallFailed(snap.id, err, base);
    }
    const after: HoldState = { ...state, paymentIntentId: pi.id };
    try {
      await completeAction(this.deps.pool, snap.id, after);
    } catch (err) {
      if (isLateSideEffect(err)) throw err; // receipt stored, row is 'revert_failed': re-run revert()
      const message = `hold ${pi.id} was created at Stripe but the ledger update failed: ${(err as Error).message}`;
      await noteActionError(this.deps.pool, snap.id, message, after).catch(rethrowLate);
      return { status: 'pending', ...base, paymentIntentId: pi.id, error: message } as AuthorizeHoldResult;
    }
    return { status: 'applied', ...base, paymentIntentId: pi.id, holdStatus: pi.status, feeCents: connectFeeCents(req.amountCents, connect.feeBps) };
  }

  /**
   * Capture every still-held authorisation of the run (call only after the run verified cleanly).
   * Serialised under the run lock and refused once the run is fenced (reverted). One hold failing
   * never stops the others. In hosted Connect mode the application fee (feeBps) is taken on capture;
   * a cancelled hold never pays a fee.
   */
  async captureHolds(input: CaptureHoldsRequest): Promise<CaptureHoldsResult> {
    const { runId, paymentIntentIds } = captureHoldsSchema.parse(input);
    assertRunId(runId);
    const stripe = this.stripe;
    const client = await this.deps.pool.connect();
    // Held across Stripe calls: a dropped connection must not crash the process via 'error'.
    const onClientError = () => {};
    client.on('error', onClientError);
    let lockAttempted = false;
    try {
      // A fenced run fails fast instead of queueing behind a long revert for its lock.
      await assertNotFenced(client, runId);
      await client.query(`SET lock_timeout = '5s'`);
      lockAttempted = true;
      try {
        await client.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(runId)]);
      } catch (err) {
        throw asRunBusy(err, runId);
      }
      await client.query('SET lock_timeout = 0');
      await assertNotFenced(client, runId);
      const { rows: applied } = await client.query<SnapshotRow>(
        `SELECT * FROM rollikey_snapshots WHERE run_id = $1 AND action_type = 'stripe.authorize_hold' AND status = 'applied' ORDER BY seq`,
        [runId],
      );
      let rows = applied;
      if (paymentIntentIds) {
        const wanted = new Set(paymentIntentIds);
        const known = new Set(applied.map((snap) => (snap.after_state as HoldState | null)?.paymentIntentId));
        const unknown = [...wanted].filter((id) => !known.has(id));
        if (unknown.length > 0) {
          throw new RollikeyError(
            'unknown_hold',
            `${unknown.join(', ')} ${unknown.length > 1 ? 'are' : 'is'} not an applied stripe.authorize_hold of run "${runId}"; nothing was captured`,
            { paymentIntentIds: unknown },
          );
        }
        rows = applied.filter((snap) => wanted.has((snap.after_state as HoldState).paymentIntentId!));
      }
      const captured: CaptureHoldsResult['captured'] = [];
      const skipped: string[] = [];
      const failed: CaptureHoldsResult['failed'] = [];
      for (const snap of rows) {
        const st = snap.after_state as HoldState;
        if (!st.paymentIntentId || st.captured) { if (st.paymentIntentId) skipped.push(st.paymentIntentId); continue; }
        const opts = st.stripeAccount ? { stripeAccount: st.stripeAccount } : {};
        try {
          const pi = await stripe.paymentIntents.retrieve(st.paymentIntentId, {}, opts);
          if (pi.status !== 'requires_capture') { skipped.push(pi.id); continue; }
          const feeCents = connectFeeCents(pi.amount, st.feeBps);
          const done = await stripe.paymentIntents.capture(
            pi.id,
            feeCents > 0 ? { application_fee_amount: feeCents } : {},
            { idempotencyKey: `rollikey-capture-${snap.id}`, ...opts },
          );
          captured.push({ paymentIntentId: done.id, amountCents: done.amount_received || done.amount, feeCents });
          try {
            await client.query(`UPDATE rollikey_snapshots SET after_state = $2 WHERE id = $1`, [snap.id, JSON.stringify({ ...st, captured: true, feeCents })]);
          } catch (err) {
            failed.push({ snapshotId: snap.id, paymentIntentId: done.id, error: `captured at Stripe, ledger update failed: ${(err as Error).message}` });
          }
        } catch (err) {
          failed.push({ snapshotId: snap.id, paymentIntentId: st.paymentIntentId, error: (err as Error).message });
        }
      }
      return { runId, captured, skipped, failed, totalFeeCents: captured.reduce((n, c) => n + c.feeCents, 0) };
    } finally {
      // Unlock whenever the lock was requested: a lock_timeout can race the grant (Postgres bug
      // #17686), and unlocking a lock that was never granted is a harmless no-op.
      if (lockAttempted) await client.query('SELECT pg_advisory_unlock(hashtext($1))', [runLockKey(runId)]).catch(() => {});
      await client.query('RESET lock_timeout').catch(() => {});
      client.off('error', onClientError);
      client.release();
    }
  }

  /** Every PaymentIntent (all pages, newest first) matching `match`; fails closed past the page limit. */
  private async listPaymentIntents(
    params: Stripe.PaymentIntentListParams,
    match: (pi: Stripe.PaymentIntent) => boolean,
    opts: Stripe.RequestOptions = {},
  ): Promise<Stripe.PaymentIntent[]> {
    const hits: Stripe.PaymentIntent[] = [];
    let startingAfter: string | undefined;
    for (let page = 0; page < 50; page++) {
      const res = await this.stripe.paymentIntents.list({ ...params, limit: 100, ...(startingAfter ? { starting_after: startingAfter } : {}) }, opts);
      hits.push(...res.data.filter(match));
      if (!res.has_more || res.data.length === 0) return hits;
      startingAfter = res.data[res.data.length - 1]!.id;
    }
    throw new RollikeyError('lookup_too_large', 'Too many PaymentIntents to reconcile safely; manual review required');
  }

  /** Strongly consistent lookup (list, never the eventually consistent search) of a PaymentIntent by metadata. */
  private async findPaymentIntent(
    params: Stripe.PaymentIntentListParams,
    match: (pi: Stripe.PaymentIntent) => boolean,
    opts: Stripe.RequestOptions = {},
  ): Promise<Stripe.PaymentIntent | null> {
    let startingAfter: string | undefined;
    for (let page = 0; page < 50; page++) {
      const res = await this.stripe.paymentIntents.list({ ...params, limit: 100, ...(startingAfter ? { starting_after: startingAfter } : {}) }, opts);
      const hit = res.data.find(match);
      if (hit) return hit;
      if (!res.has_more || res.data.length === 0) return null;
      startingAfter = res.data[res.data.length - 1]!.id;
    }
    throw new RollikeyError('lookup_too_large', 'Too many PaymentIntents to reconcile safely; manual review required');
  }

  /**
   * Strongly consistent lookup of a refund by metadata, paginating with starting_after. Fails
   * closed (lookup_too_large) past the safety page limit instead of concluding "not found".
   */
  private async findRefund(
    params: Stripe.RefundListParams,
    match: (r: Stripe.Refund) => boolean,
    opts: Stripe.RequestOptions = {},
  ): Promise<Stripe.Refund | null> {
    let startingAfter: string | undefined;
    for (let page = 0; page < REFUND_PAGE_LIMIT; page++) {
      const res = await this.stripe.refunds.list({ ...params, limit: 100, ...(startingAfter ? { starting_after: startingAfter } : {}) }, opts);
      const hit = res.data.find(match);
      if (hit) return hit;
      if (!res.has_more || res.data.length === 0) return null;
      startingAfter = res.data[res.data.length - 1]!.id;
    }
    throw new RollikeyError('lookup_too_large', `Too many refunds to reconcile safely (more than ${REFUND_PAGE_LIMIT * 100}); manual review required`);
  }

  /** Inverse of authorizeHold: cancel an uncaptured hold; if already captured, refund it (and the app fee). */
  private async compensateHold(snap: SnapshotRow, db: Db): Promise<Record<string, unknown>> {
    const stripe = this.stripe;
    const st = (snap.after_state ?? snap.before_state) as HoldState;
    const opts = st.stripeAccount ? { stripeAccount: st.stripeAccount } : {};
    let piId = st.paymentIntentId;
    if (!piId) {
      // 'pending': outcome unknown. Look the PaymentIntent up by the snapshot id we stamped on it.
      const createdFrom = Math.floor(new Date(snap.created_at).getTime() / 1000) - 300;
      const found = await this.findPaymentIntent({ created: { gte: createdFrom } }, (pi) => pi.metadata?.rollikey_snapshot_id === snap.id, opts);
      piId = found?.id;
      if (!piId) {
        if (isYoung(snap)) throw new RollikeyError('in_flight', `Hold for snapshot ${snap.id} is not visible at Stripe yet; retry the revert shortly`);
        return { type: 'noop', note: 'Hold was never created at Stripe' };
      }
    }
    const pi = await stripe.paymentIntents.retrieve(piId, {}, opts);
    if (pi.status === 'canceled') return { type: 'noop', paymentIntentId: pi.id, note: 'Hold already cancelled' };
    if (pi.status === 'succeeded') return this.refundCapturedHold(snap, pi, st, opts, db);
    try {
      const cancelled = await stripe.paymentIntents.cancel(pi.id, { cancellation_reason: 'abandoned' }, opts);
      return { type: 'hold_cancelled', paymentIntentId: cancelled.id, status: cancelled.status };
    } catch (err) {
      // Captured between our retrieve and cancel: compensate by refund instead of failing.
      const again = await stripe.paymentIntents.retrieve(pi.id, {}, opts);
      if (again.status === 'succeeded') return this.refundCapturedHold(snap, again, st, opts, db);
      if (again.status === 'canceled') return { type: 'noop', paymentIntentId: again.id, note: 'Hold already cancelled' };
      throw err;
    }
  }

  /**
   * Refund a hold that was captured, so the customer ends at a net zero charge for it:
   *   1. whatever is still unrefunded on the hold's own PaymentIntent (the agent may already have
   *      refunded part of it in this run);
   *   2. every succeeded compensating re-charge this run issued to undo such a partial refund
   *      (found through the run's reverted refund snapshots AND a paginated metadata scan at Stripe,
   *      metadata.rollikey_origin_pi), because LIFO reverted that refund by charging the customer
   *      again on a separate PaymentIntent.
   * Each refund is reconciled through metadata (any age, even past Stripe's 24h idempotency window)
   * and keyed per hold snapshot (+ re-charge), never issued twice. Only refunds that have actually
   * succeeded let the snapshot become 'reverted'.
   */
  private async refundCapturedHold(snap: SnapshotRow, pi: Stripe.PaymentIntent, st: HoldState, opts: Stripe.RequestOptions, db: Db): Promise<Record<string, unknown>> {
    const settled = (refund: Stripe.Refund, of: string): Stripe.Refund => {
      if (refund.status === 'pending' || refund.status === 'requires_action') {
        throw new RollikeyError('in_flight', `Refund ${refund.id} of ${of} is still ${refund.status}; retry the revert once it settles`);
      }
      if (refund.status !== 'succeeded') {
        throw new RollikeyError('refund_unresolved', `Refund ${refund.id} of ${of} is ${refund.status}; manual review required`);
      }
      return refund;
    };

    // 1. The hold's own PaymentIntent.
    let holdRefund = await this.findRefund({ payment_intent: pi.id }, (r) => r.metadata?.rollikey_reverses_hold === snap.id && !r.metadata?.rollikey_reverses_recharge, opts);
    const reconciled = Boolean(holdRefund);
    if (!holdRefund && (await this.unrefundedCents(pi, opts)) > 0) {
      // Only a fee that was actually taken can be refunded (Connect at 0 bps takes none).
      const feeTaken = Math.max(st.feeCents ?? 0, pi.application_fee_amount ?? 0);
      holdRefund = await this.stripe.refunds.create(
        {
          payment_intent: pi.id,
          ...(feeTaken > 0 ? { refund_application_fee: true } : {}),
          metadata: { rollikey_run_id: snap.run_id, rollikey_snapshot_id: snap.id, rollikey_reverses_hold: snap.id },
        },
        { idempotencyKey: `rollikey-revert-${snap.id}`, ...opts },
      );
    }
    if (holdRefund) settled(holdRefund, `captured hold ${pi.id}`);

    // 2. Compensating re-charges of this run's partial refunds against the hold.
    const rechargeIds = new Set<string>();
    const { rows } = await db.query<{ recharge: string | null }>(
      `SELECT compensation->>'rechargePaymentIntentId' AS recharge FROM rollikey_snapshots
        WHERE run_id = $1 AND action_type = 'stripe.refund' AND compensation->>'originPaymentIntentId' = $2`,
      [snap.run_id, pi.id],
    );
    for (const r of rows) if (r.recharge) rechargeIds.add(r.recharge);
    const customer = idOf(pi.customer);
    if (customer) {
      const createdFrom = Math.floor(new Date(snap.created_at).getTime() / 1000) - 300;
      const found = await this.listPaymentIntents(
        { customer, created: { gte: createdFrom } },
        (r) => r.metadata?.rollikey_origin_pi === pi.id && r.metadata?.rollikey_run_id === snap.run_id,
        opts,
      );
      for (const r of found) rechargeIds.add(r.id);
    }
    const recharges: { paymentIntentId: string; refundId?: string; amountCents: number; note?: string }[] = [];
    for (const rechargeId of [...rechargeIds].sort()) {
      // Re-charges of a connected-account refund live on that same connected account.
      const recharge = await this.stripe.paymentIntents.retrieve(rechargeId, {}, opts);
      if (recharge.status === 'processing' || recharge.status === 'requires_capture') {
        throw new RollikeyError('in_flight', `Compensating re-charge ${recharge.id} of hold ${pi.id} is still ${recharge.status}; retry the revert once it settles`);
      }
      if (recharge.status !== 'succeeded') {
        recharges.push({ paymentIntentId: recharge.id, amountCents: 0, note: `re-charge ${recharge.status}; no money to refund` });
        continue;
      }
      let refund = await this.findRefund({ payment_intent: recharge.id }, (r) => r.metadata?.rollikey_reverses_hold === snap.id && r.metadata?.rollikey_reverses_recharge === recharge.id, opts);
      const prior = Boolean(refund);
      if (!refund && (await this.unrefundedCents(recharge, opts)) > 0) {
        // A re-charge that took back an application fee returns it too, so the hold + refund pair
        // nets customer, connected account and platform to zero.
        refund = await this.stripe.refunds.create(
          {
            payment_intent: recharge.id,
            ...((recharge.application_fee_amount ?? 0) > 0 ? { refund_application_fee: true } : {}),
            metadata: { rollikey_run_id: snap.run_id, rollikey_snapshot_id: snap.id, rollikey_reverses_hold: snap.id, rollikey_reverses_recharge: recharge.id },
          },
          { idempotencyKey: `rollikey-revert-${snap.id}-${recharge.id}`, ...opts },
        );
      }
      if (!refund) { recharges.push({ paymentIntentId: recharge.id, amountCents: 0, note: 'already fully refunded' }); continue; }
      settled(refund, `compensating re-charge ${recharge.id}`);
      recharges.push({ paymentIntentId: recharge.id, refundId: refund.id, amountCents: refund.amount, ...(prior ? { note: 'Reconciled an earlier refund' } : {}) });
    }

    return {
      type: 'captured_hold_refunded', paymentIntentId: pi.id,
      refundId: holdRefund?.id ?? null, amountCents: holdRefund?.amount ?? 0,
      ...(holdRefund ? {} : { note: 'Nothing left to refund on the hold itself' }),
      ...(reconciled ? { note: 'Reconciled an earlier refund of this hold' } : {}),
      ...(recharges.length ? { recharges, rechargeRefundedCents: recharges.reduce((n, r) => n + r.amountCents, 0) } : {}),
    };
  }

  /** Captured minus already refunded on a PaymentIntent's latest charge. */
  private async unrefundedCents(pi: Stripe.PaymentIntent, opts: Stripe.RequestOptions): Promise<number> {
    const chargeId = idOf(pi.latest_charge as string | { id: string } | null);
    if (!chargeId) return Math.max(0, (pi.amount_received ?? 0));
    const charge = await this.stripe.charges.retrieve(chargeId, {}, opts);
    return Math.max(0, charge.amount_captured - charge.amount_refunded);
  }

  /**
   * Compensating inverse of a refund. Stripe refunds cannot be undone directly,
   * so: cancel it if it is still cancellable; otherwise re-charge the same
   * amount to the same customer + payment method (off-session).
   */
  async compensate(snap: SnapshotRow, db: Db = this.deps.pool): Promise<Record<string, unknown>> {
    return snap.action_type === 'stripe.authorize_hold' ? this.compensateHold(snap, db) : this.compensateRefund(snap, db);
  }

  private async compensateRefund(snap: SnapshotRow, db: Db): Promise<Record<string, unknown>> {
    const stripe = this.stripe;
    const before = snap.before_state as RefundBeforeState;
    // The account recorded when the refund ran (never today's config): a refund made before a
    // switch to (or away from) Connect is still reconciled where it actually happened.
    const opts = scoped(before.stripeAccount);
    let refund = (snap.after_state as Stripe.Refund | null) ?? null;
    const recordedFee = (snap.after_state as { feeRefundedCents?: unknown } | null)?.feeRefundedCents;

    if (!refund?.id) {
      // 'pending' snapshot: find out whether the refund actually happened (list is strongly
      // consistent). Every page is searched: a charge with >100 refunds never yields a false noop.
      refund = await this.findRefund({ charge: before.charge.id }, (r) => r.metadata?.rollikey_snapshot_id === snap.id, opts);
      if (!refund) {
        if (isYoung(snap)) throw new RollikeyError('in_flight', `Refund for snapshot ${snap.id} is not visible at Stripe yet; retry the revert shortly`);
        return { type: 'noop', note: 'Refund was never created at Stripe' };
      }
    }

    refund = await stripe.refunds.retrieve(refund.id, {}, opts);
    if (refund.status === 'failed' || refund.status === 'canceled') {
      return { type: 'noop', refundId: refund.id, note: `Refund already ${refund.status}` };
    }
    if (refund.status === 'pending' || refund.status === 'requires_action') {
      try {
        const cancelled = await stripe.refunds.cancel(refund.id, {}, opts);
        return { type: 'refund_cancelled', refundId: cancelled.id, refundStatus: cancelled.status };
      } catch (err) {
        // Never assume: re-read the refund and only re-charge money that definitely left.
        refund = await stripe.refunds.retrieve(refund.id, {}, opts);
        if (refund.status === 'failed' || refund.status === 'canceled') {
          return { type: 'noop', refundId: refund.id, note: `Refund ${refund.status}; nothing to re-charge` };
        }
        if (refund.status !== 'succeeded') {
          throw new RollikeyError('refund_unresolved', `Refund ${refund.id} could not be cancelled (${(err as Error).message}) and is still ${refund.status}; halted for review, nothing was charged`);
        }
      }
    }
    if (refund.status !== 'succeeded') {
      throw new RollikeyError('refund_unresolved', `Refund ${refund.id} is ${refund.status}; halted for review, nothing was charged`);
    }

    const pi = before.paymentIntent;
    const customer = idOf(pi?.customer);
    const paymentMethod = idOf(pi?.payment_method);
    if (!pi || !customer || !paymentMethod) {
      throw new RollikeyError(
        'not_compensable',
        `Refund ${refund.id} succeeded and the original payment has no reusable customer + payment method; manual action required`,
      );
    }
    const refundId = refund.id;
    const originPiId = pi.id;
    // Connect: the refund returned part of the platform's application fee to the connected account;
    // the re-charge takes that same share again, so customer, connected account and platform all end
    // where they were before the refund.
    const feeTaken = feeTakenOf(before);
    const applicationFeeCents = feeTaken <= 0
      ? 0
      : typeof recordedFee === 'number' && Number.isInteger(recordedFee) && recordedFee >= 0
        ? recordedFee
        : feeRefundedOf(refund, before.charge, feeTaken);
    const reconciled = (r: Stripe.PaymentIntent) => {
      if (r.status !== 'succeeded') throw new RollikeyError('recharge_failed', `Compensating charge ${r.id} is ${r.status}; manual review required`);
      // originPaymentIntentId lets a later revert of the same run's captured hold refund this re-charge too.
      return {
        type: 'recharged', refundId, paymentIntentId: r.id, amountCents: r.amount, originPaymentIntentId: originPiId, rechargePaymentIntentId: r.id,
        ...((r.application_fee_amount ?? 0) > 0 ? { applicationFeeCents: r.application_fee_amount } : {}),
      };
    };

    // 1. A prior attempt (any age) left a receipt at Stripe: reconcile, never charge again.
    const createdFrom = Math.floor(new Date(snap.created_at).getTime() / 1000) - 300;
    const prior = await this.findPaymentIntent({ customer, created: { gte: createdFrom } }, (r) => r.metadata?.rollikey_reverses === refundId, opts);
    if (prior) {
      await db.query(
        `INSERT INTO rollikey_compensation_attempts (snapshot_id, provider_id) VALUES ($1, $2)
         ON CONFLICT (snapshot_id) DO UPDATE SET provider_id = EXCLUDED.provider_id`,
        [snap.id, prior.id],
      );
      return { ...reconciled(prior), note: 'Reconciled an earlier compensating charge' };
    }

    // 2. Durable one-shot claim: only the first attempt ever may issue the re-charge.
    const claim = await db.query(
      `INSERT INTO rollikey_compensation_attempts (snapshot_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING snapshot_id`,
      [snap.id],
    );
    if (!claim.rowCount) {
      const { rows } = await db.query<{ provider_id: string | null }>(
        'SELECT provider_id FROM rollikey_compensation_attempts WHERE snapshot_id = $1', [snap.id]);
      const providerId = rows[0]?.provider_id;
      if (providerId) return { ...reconciled(await stripe.paymentIntents.retrieve(providerId, {}, opts)), note: 'Reconciled an earlier compensating charge' };
      throw new RollikeyError('recharge_unreconciled', `A compensating charge for refund ${refundId} was already attempted and has no receipt at Stripe; manual review required (nothing charged now)`);
    }

    // 3. Issue it.
    const recharge = await stripe.paymentIntents.create(
      {
        amount: refund.amount,
        currency: refund.currency,
        customer,
        payment_method: paymentMethod,
        confirm: true,
        off_session: true,
        ...(before.stripeAccount && applicationFeeCents > 0 ? { application_fee_amount: applicationFeeCents } : {}),
        description: `Rollikey revert of ${refundId} (run ${snap.run_id})`,
        metadata: { rollikey_run_id: snap.run_id, rollikey_snapshot_id: snap.id, rollikey_reverses: refundId, rollikey_origin_pi: originPiId },
      },
      { idempotencyKey: `rollikey-revert-${snap.id}`, ...opts },
    );
    await db.query('UPDATE rollikey_compensation_attempts SET provider_id = $2 WHERE snapshot_id = $1', [snap.id, recharge.id])
      .catch(() => {}); // the metadata receipt at Stripe still reconciles a retry
    return reconciled(recharge);
  }
}
