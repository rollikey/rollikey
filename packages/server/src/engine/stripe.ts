import type pg from 'pg';
import Stripe from 'stripe';
import { z } from 'zod';
import { evaluateGate, type GateLimits } from './gate.js';
import {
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

export const captureHoldsSchema = z.object({ runId: z.string() });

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
}

const idOf = (v: string | { id: string } | null | undefined) => (v == null ? null : typeof v === 'string' ? v : v.id);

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

    // 1. Pre-flight: capture the exact Before State from Stripe.
    let paymentIntent: Stripe.PaymentIntent | null = null;
    let charge: Stripe.Charge;
    if (req.paymentIntentId) {
      paymentIntent = await stripe.paymentIntents.retrieve(req.paymentIntentId, { expand: ['latest_charge'] });
      const latest = paymentIntent.latest_charge;
      if (!latest) throw new RollikeyError('no_charge', `${req.paymentIntentId} has no charge to refund`);
      charge = typeof latest === 'string' ? await stripe.charges.retrieve(latest) : latest;
    } else {
      charge = await stripe.charges.retrieve(req.chargeId!);
      const piId = idOf(charge.payment_intent);
      if (piId) paymentIntent = await stripe.paymentIntents.retrieve(piId);
    }
    const refundable = charge.amount_captured - charge.amount_refunded;
    const amountCents = req.amountCents ?? refundable;
    if (amountCents <= 0) throw new RollikeyError('nothing_refundable', `Charge ${charge.id} has nothing left to refund`);
    if (amountCents > refundable) {
      throw new RollikeyError('over_refund', `Requested ${amountCents} but only ${refundable} cents are refundable on ${charge.id}`);
    }
    const before: RefundBeforeState = { charge, paymentIntent };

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
    let refund: Stripe.Refund;
    try {
      refund = await stripe.refunds.create(
        {
          charge: charge.id,
          amount: amountCents,
          ...(req.reason ? { reason: req.reason } : {}),
          metadata: { rollikey_run_id: req.runId, rollikey_snapshot_id: snap.id },
        },
        { idempotencyKey: `rollikey-refund-${snap.id}` },
      );
    } catch (err) {
      return this.stripeCallFailed(snap.id, err, base);
    }
    // Money moved. From here a ledger failure must leave the row 'pending', never 'failed'.
    try {
      await completeAction(this.deps.pool, snap.id, refund);
      return { status: 'applied', ...base, refundId: refund.id, refundStatus: refund.status };
    } catch (err) {
      const message = `refund ${refund.id} succeeded at Stripe but the ledger update failed: ${(err as Error).message}`;
      await noteActionError(this.deps.pool, snap.id, message, refund).catch(() => {});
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
      const message = `hold ${pi.id} was created at Stripe but the ledger update failed: ${(err as Error).message}`;
      await noteActionError(this.deps.pool, snap.id, message, after).catch(() => {});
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
  async captureHolds(input: { runId: string }): Promise<CaptureHoldsResult> {
    const { runId } = captureHoldsSchema.parse(input);
    assertRunId(runId);
    const stripe = this.stripe;
    const client = await this.deps.pool.connect();
    let locked = false;
    try {
      await client.query(`SET lock_timeout = '5s'`);
      await client.query('SELECT pg_advisory_lock(hashtext($1))', [runLockKey(runId)]);
      locked = true;
      await client.query('SET lock_timeout = 0');
      await assertNotFenced(client, runId);
      const { rows } = await client.query<SnapshotRow>(
        `SELECT * FROM rollikey_snapshots WHERE run_id = $1 AND action_type = 'stripe.authorize_hold' AND status = 'applied' ORDER BY seq`,
        [runId],
      );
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
      if (locked) await client.query('SELECT pg_advisory_unlock(hashtext($1))', [runLockKey(runId)]).catch(() => {});
      await client.query('RESET lock_timeout').catch(() => {});
      client.release();
    }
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
  private async compensateHold(snap: SnapshotRow): Promise<Record<string, unknown>> {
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
    if (pi.status === 'succeeded') return this.refundCapturedHold(snap, pi, st, opts);
    try {
      const cancelled = await stripe.paymentIntents.cancel(pi.id, { cancellation_reason: 'abandoned' }, opts);
      return { type: 'hold_cancelled', paymentIntentId: cancelled.id, status: cancelled.status };
    } catch (err) {
      // Captured between our retrieve and cancel: compensate by refund instead of failing.
      const again = await stripe.paymentIntents.retrieve(pi.id, {}, opts);
      if (again.status === 'succeeded') return this.refundCapturedHold(snap, again, st, opts);
      if (again.status === 'canceled') return { type: 'noop', paymentIntentId: again.id, note: 'Hold already cancelled' };
      throw err;
    }
  }

  /**
   * Refund a hold that was captured. An earlier attempt (any age, even past Stripe's 24h
   * idempotency window) is reconciled via metadata.rollikey_reverses_hold, never refunded twice.
   * Only a refund that has actually succeeded lets the snapshot become 'reverted'.
   */
  private async refundCapturedHold(snap: SnapshotRow, pi: Stripe.PaymentIntent, st: HoldState, opts: Stripe.RequestOptions): Promise<Record<string, unknown>> {
    let refund = await this.findRefund({ payment_intent: pi.id }, (r) => r.metadata?.rollikey_reverses_hold === snap.id, opts);
    const reconciled = Boolean(refund);
    refund ??= await this.stripe.refunds.create(
      {
        payment_intent: pi.id,
        ...(st.stripeAccount ? { refund_application_fee: true } : {}),
        metadata: { rollikey_run_id: snap.run_id, rollikey_snapshot_id: snap.id, rollikey_reverses_hold: snap.id },
      },
      { idempotencyKey: `rollikey-revert-${snap.id}`, ...opts },
    );
    if (refund.status === 'pending' || refund.status === 'requires_action') {
      throw new RollikeyError('in_flight', `Refund ${refund.id} of captured hold ${pi.id} is still ${refund.status}; retry the revert once it settles`);
    }
    if (refund.status !== 'succeeded') {
      throw new RollikeyError('refund_unresolved', `Refund ${refund.id} of captured hold ${pi.id} is ${refund.status}; manual review required`);
    }
    return {
      type: 'captured_hold_refunded', paymentIntentId: pi.id, refundId: refund.id, amountCents: refund.amount,
      ...(reconciled ? { note: 'Reconciled an earlier refund of this hold' } : {}),
    };
  }

  /**
   * Compensating inverse of a refund. Stripe refunds cannot be undone directly,
   * so: cancel it if it is still cancellable; otherwise re-charge the same
   * amount to the same customer + payment method (off-session).
   */
  async compensate(snap: SnapshotRow): Promise<Record<string, unknown>> {
    return snap.action_type === 'stripe.authorize_hold' ? this.compensateHold(snap) : this.compensateRefund(snap);
  }

  private async compensateRefund(snap: SnapshotRow): Promise<Record<string, unknown>> {
    const stripe = this.stripe;
    const before = snap.before_state as RefundBeforeState;
    let refund = (snap.after_state as Stripe.Refund | null) ?? null;

    if (!refund?.id) {
      // 'pending' snapshot: find out whether the refund actually happened (list is strongly
      // consistent). Every page is searched: a charge with >100 refunds never yields a false noop.
      refund = await this.findRefund({ charge: before.charge.id }, (r) => r.metadata?.rollikey_snapshot_id === snap.id);
      if (!refund) {
        if (isYoung(snap)) throw new RollikeyError('in_flight', `Refund for snapshot ${snap.id} is not visible at Stripe yet; retry the revert shortly`);
        return { type: 'noop', note: 'Refund was never created at Stripe' };
      }
    }

    refund = await stripe.refunds.retrieve(refund.id);
    if (refund.status === 'failed' || refund.status === 'canceled') {
      return { type: 'noop', refundId: refund.id, note: `Refund already ${refund.status}` };
    }
    if (refund.status === 'pending' || refund.status === 'requires_action') {
      try {
        const cancelled = await stripe.refunds.cancel(refund.id);
        return { type: 'refund_cancelled', refundId: cancelled.id, refundStatus: cancelled.status };
      } catch (err) {
        // Never assume: re-read the refund and only re-charge money that definitely left.
        refund = await stripe.refunds.retrieve(refund.id);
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
    const reconciled = (r: Stripe.PaymentIntent) => {
      if (r.status !== 'succeeded') throw new RollikeyError('recharge_failed', `Compensating charge ${r.id} is ${r.status}; manual review required`);
      return { type: 'recharged', refundId, paymentIntentId: r.id, amountCents: r.amount };
    };

    // 1. A prior attempt (any age) left a receipt at Stripe: reconcile, never charge again.
    const createdFrom = Math.floor(new Date(snap.created_at).getTime() / 1000) - 300;
    const prior = await this.findPaymentIntent({ customer, created: { gte: createdFrom } }, (r) => r.metadata?.rollikey_reverses === refundId);
    if (prior) {
      await this.deps.pool.query(
        `INSERT INTO rollikey_compensation_attempts (snapshot_id, provider_id) VALUES ($1, $2)
         ON CONFLICT (snapshot_id) DO UPDATE SET provider_id = EXCLUDED.provider_id`,
        [snap.id, prior.id],
      );
      return { ...reconciled(prior), note: 'Reconciled an earlier compensating charge' };
    }

    // 2. Durable one-shot claim: only the first attempt ever may issue the re-charge.
    const claim = await this.deps.pool.query(
      `INSERT INTO rollikey_compensation_attempts (snapshot_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING snapshot_id`,
      [snap.id],
    );
    if (!claim.rowCount) {
      const { rows } = await this.deps.pool.query<{ provider_id: string | null }>(
        'SELECT provider_id FROM rollikey_compensation_attempts WHERE snapshot_id = $1', [snap.id]);
      const providerId = rows[0]?.provider_id;
      if (providerId) return { ...reconciled(await stripe.paymentIntents.retrieve(providerId)), note: 'Reconciled an earlier compensating charge' };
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
        description: `Rollikey revert of ${refundId} (run ${snap.run_id})`,
        metadata: { rollikey_run_id: snap.run_id, rollikey_snapshot_id: snap.id, rollikey_reverses: refundId },
      },
      { idempotencyKey: `rollikey-revert-${snap.id}` },
    );
    await this.deps.pool.query('UPDATE rollikey_compensation_attempts SET provider_id = $2 WHERE snapshot_id = $1', [snap.id, recharge.id])
      .catch(() => {}); // the metadata receipt at Stripe still reconciles a retry
    return reconciled(recharge);
  }
}
