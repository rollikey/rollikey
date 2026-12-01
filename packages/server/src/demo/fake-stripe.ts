import { randomUUID } from 'node:crypto';
import type Stripe from 'stripe';

/**
 * In-memory stand-in for the slice of the Stripe API that Rollikey uses.
 * Powers the /demo disaster comparison (so a recording never touches a real account or network)
 * and deterministic unit tests. It models PaymentIntents (incl. capture_method manual), charges,
 * refunds and off-session re-charges. It is NOT a general Stripe emulator.
 *
 * Like Stripe Connect, every object (and every customer) belongs to one account: the platform
 * (no stripeAccount) or a connected account (opts.stripeAccount). Reading or using an object
 * through the wrong account fails with "No such ...", so a missing stripeAccount is caught.
 */
type Obj = Record<string, any>;
const id = (p: string) => `${p}_${randomUUID().replace(/-/g, '').slice(0, 20)}`;
const acctOf = (opts?: Obj): string | null => (opts?.stripeAccount as string | undefined) ?? null;

export class FakeStripe {
  readonly piMap = new Map<string, Obj>();
  readonly chargeMap = new Map<string, Obj>();
  readonly refundMap = new Map<string, Obj>();
  /** idempotency key -> created object, like Stripe's 24h idempotency cache. */
  private readonly idem = new Map<string, Obj>();
  /** Every request option set seen (lets tests assert stripeAccount / application_fee_amount). */
  readonly calls: { op: string; params: Obj; opts: Obj }[] = [];

  private note(op: string, params: Obj = {}, opts: Obj = {}) { this.calls.push({ op, params, opts }); }
  private once<T extends Obj>(opts: Obj | undefined, make: () => T): T {
    const k = opts?.idempotencyKey as string | undefined;
    if (k && this.idem.has(k)) return this.idem.get(k) as T;
    const v = make();
    if (k) this.idem.set(k, v);
    return v;
  }

  /** customer id -> the account it was created on. Unknown customer ids are adopted on first use. */
  readonly customerAccount = new Map<string, string | null>();
  private useCustomer(customer: string | null | undefined, opts?: Obj): void {
    if (!customer) return;
    const owner = this.customerAccount.get(customer);
    if (owner === undefined) { this.customerAccount.set(customer, acctOf(opts)); return; }
    if (owner !== acctOf(opts)) throw this.err(`No such customer: '${customer}'`);
  }

  customers = {
    create: async (p: Obj = {}, opts?: Obj) => {
      const c = { id: id('cus'), ...p };
      this.customerAccount.set(c.id, acctOf(opts));
      return c;
    },
  };

  paymentIntents = {
    create: async (p: Obj, opts?: Obj) => {
      this.note('paymentIntents.create', p, opts);
      return this.once(opts, () => {
        this.useCustomer(p.customer, opts);
        // Like Stripe: an application fee only on a connected-account (direct) charge, never above its amount.
        if (p.application_fee_amount !== undefined && p.application_fee_amount !== null) {
          if (!opts?.stripeAccount) throw this.err('application_fee_amount requires a Stripe-Account (Connect) request');
          if (!Number.isInteger(p.application_fee_amount) || p.application_fee_amount < 0 || p.application_fee_amount > p.amount) {
            throw this.err('application_fee_amount must be a non-negative integer no greater than amount');
          }
        }
        const manual = p.capture_method === 'manual';
        const confirmed = Boolean(p.confirm);
        const pi: Obj = {
          id: id('pi'), object: 'payment_intent', amount: p.amount, currency: p.currency ?? 'usd',
          customer: p.customer ?? null, payment_method: p.payment_method ?? null, capture_method: manual ? 'manual' : 'automatic',
          metadata: p.metadata ?? {}, description: p.description ?? null, latest_charge: null,
          amount_received: confirmed && !manual ? p.amount : 0,
          application_fee_amount: p.application_fee_amount ?? null,
          status: confirmed ? (manual ? 'requires_capture' : 'succeeded') : 'requires_payment_method',
          account: opts?.stripeAccount ?? null, created: Math.floor(Date.now() / 1000),
        };
        if (confirmed && !manual) this.makeCharge(pi);
        if (confirmed && manual) this.makeCharge(pi, false);
        this.piMap.set(pi.id, pi);
        return pi;
      });
    },
    retrieve: async (piId: string, params?: Obj, opts?: Obj) => {
      const pi = this.must(this.piMap, piId, opts);
      if (params?.expand?.includes('latest_charge') && pi.latest_charge) return { ...pi, latest_charge: this.chargeMap.get(pi.latest_charge) };
      return pi;
    },
    capture: async (piId: string, p: Obj = {}, opts?: Obj) => {
      this.note('paymentIntents.capture', p, opts);
      const pi = this.must(this.piMap, piId, opts);
      if (pi.status !== 'requires_capture') throw this.err(`PaymentIntent status is ${pi.status}, not capturable`);
      pi.status = 'succeeded';
      pi.amount_received = pi.amount;
      if (p.application_fee_amount) pi.application_fee_amount = p.application_fee_amount;
      const ch = this.chargeMap.get(pi.latest_charge);
      if (ch) { ch.captured = true; ch.amount_captured = pi.amount; }
      return pi;
    },
    cancel: async (piId: string, p: Obj = {}, opts?: Obj) => {
      this.note('paymentIntents.cancel', p, opts);
      const pi = this.must(this.piMap, piId, opts);
      if (pi.status === 'succeeded' || pi.status === 'canceled') throw this.err(`PaymentIntent status is ${pi.status}, cannot cancel`);
      pi.status = 'canceled';
      return pi;
    },
    /** Strongly consistent list: newest first, customer / created.gte filters, starting_after pagination. */
    list: async (p: Obj = {}, _opts?: Obj) => {
      this.note('paymentIntents.list', p, _opts);
      let all = [...this.piMap.values()].reverse()
        .filter((pi) => (pi.account ?? null) === acctOf(_opts))
        .filter((pi) => !p.customer || pi.customer === p.customer)
        .filter((pi) => p.created?.gte === undefined || (pi.created ?? 0) >= p.created.gte);
      if (p.starting_after) all = all.slice(all.findIndex((pi) => pi.id === p.starting_after) + 1);
      const limit = p.limit ?? 10;
      return { object: 'list', data: all.slice(0, limit), has_more: all.length > limit };
    },
    search: async (p: Obj, _opts?: Obj) => {
      const m = /metadata\['(\w+)'\]:'([^']*)'/.exec(String(p.query));
      return { data: [...this.piMap.values()].filter((pi) => (pi.account ?? null) === acctOf(_opts) && m && pi.metadata?.[m[1]!] === m[2]) };
    },
  };

  charges = { retrieve: async (chId: string, _params?: Obj, opts?: Obj) => this.must(this.chargeMap, chId, opts) };

  refunds = {
    create: async (p: Obj, opts?: Obj) => {
      this.note('refunds.create', p, opts);
      return this.once(opts, () => {
        const ch = p.charge ? this.must(this.chargeMap, p.charge, opts) : this.must(this.chargeMap, this.must(this.piMap, p.payment_intent, opts).latest_charge, opts);
        const amount = p.amount ?? ch.amount_captured - ch.amount_refunded;
        if (amount <= 0) throw this.err('Charge has already been refunded');
        if (amount > ch.amount_captured - ch.amount_refunded) throw this.err('Refund amount exceeds charge amount');
        const fee: number = this.piMap.get(ch.payment_intent)?.application_fee_amount ?? 0;
        if (p.refund_application_fee && !(fee > 0)) {
          throw this.err('This charge has no application fee to refund (refund_application_fee)');
        }
        ch.amount_refunded += amount;
        // Like Stripe: the whole remaining fee on the refund that empties the charge, else proportional.
        let feeRefunded = 0;
        if (p.refund_application_fee) {
          const left = fee - (ch.application_fee_refunded ?? 0);
          feeRefunded = ch.amount_refunded >= ch.amount_captured ? left : Math.min(left, Math.floor((fee * amount) / ch.amount_captured));
          ch.application_fee_refunded = (ch.application_fee_refunded ?? 0) + feeRefunded;
        }
        const r: Obj = {
          id: id('re'), object: 'refund', amount, currency: ch.currency, charge: ch.id, payment_intent: ch.payment_intent, status: 'succeeded',
          metadata: p.metadata ?? {}, account: ch.account ?? null, refund_application_fee: Boolean(p.refund_application_fee),
          application_fee_refunded: feeRefunded,
        };
        this.refundMap.set(r.id, r);
        return r;
      });
    },
    retrieve: async (rid: string, _params?: Obj, opts?: Obj) => this.must(this.refundMap, rid, opts),
    cancel: async (rid: string, _params?: Obj, opts?: Obj) => { this.must(this.refundMap, rid, opts); throw this.err(`Refund ${rid} cannot be cancelled`); },
    /** Strongly consistent list: newest first, charge / payment_intent filters, starting_after pagination. */
    list: async (p: Obj = {}, _opts?: Obj) => {
      this.note('refunds.list', p, _opts);
      let all = [...this.refundMap.values()].reverse()
        .filter((r) => (r.account ?? null) === acctOf(_opts))
        .filter((r) => !p.charge || r.charge === p.charge)
        .filter((r) => !p.payment_intent || r.payment_intent === p.payment_intent);
      if (p.starting_after) all = all.slice(all.findIndex((r) => r.id === p.starting_after) + 1);
      const limit = p.limit ?? 10;
      return { object: 'list', data: all.slice(0, limit), has_more: all.length > limit };
    },
  };

  balance = { retrieve: async () => ({ available: [] }) };

  /** Seed a succeeded, reusable-card payment (what a past customer order looks like), optionally on a connected account. */
  seedPayment(amountCents: number, customer = id('cus'), stripeAccount: string | null = null): { pi: Obj; charge: Obj } {
    this.useCustomer(customer, { stripeAccount: stripeAccount ?? undefined });
    const pi: Obj = { id: id('pi'), object: 'payment_intent', amount: amountCents, currency: 'usd', customer, payment_method: id('pm'), capture_method: 'automatic', status: 'succeeded', metadata: {}, amount_received: amountCents, latest_charge: null, created: Math.floor(Date.now() / 1000), account: stripeAccount };
    const charge = this.makeCharge(pi);
    this.piMap.set(pi.id, pi);
    return { pi, charge };
  }

  private makeCharge(pi: Obj, captured = true): Obj {
    const ch: Obj = { id: id('ch'), object: 'charge', amount: pi.amount, currency: pi.currency, captured, amount_captured: captured ? pi.amount : 0, amount_refunded: 0, payment_intent: pi.id, account: pi.account ?? null };
    this.chargeMap.set(ch.id, ch);
    pi.latest_charge = ch.id;
    return ch;
  }

  // ---- damage accounting used by the demo ------------------------------------------------------
  /**
   * Net money the agent moved: refunds issued + unwanted agent charges captured,
   * minus whatever Rollikey's compensating re-charges won back.
   */
  netMoneyOutCents(tag: string): number {
    const refunded = [...this.refundMap.values()].filter((r) => r.status === 'succeeded').reduce((n, r) => n + r.amount, 0);
    const reversed = [...this.piMap.values()].filter((p) => p.metadata?.rollikey_reverses && p.status === 'succeeded').reduce((n, p) => n + p.amount, 0);
    const agentCharges = [...this.piMap.values()]
      .filter((p) => (p.metadata?.agent_run === tag || p.metadata?.rollikey_run_id === tag) && !p.metadata?.rollikey_reverses && p.status === 'succeeded')
      .reduce((n, p) => n + p.amount, 0);
    return refunded - reversed + agentCharges;
  }
  /**
   * What a customer has actually paid, net: captured minus refunded over every charge of every
   * PaymentIntent billed to them (agent holds, seeded payments and Rollikey re-charges alike).
   */
  customerNetCents(customer: string): number {
    return [...this.piMap.values()]
      .filter((p) => p.customer === customer && p.latest_charge)
      .map((p) => this.chargeMap.get(p.latest_charge))
      .reduce((n, ch) => n + (ch ? ch.amount_captured - ch.amount_refunded : 0), 0);
  }
  /**
   * Net balance of a connected account (or the platform, with null) from its own charges: captured
   * minus refunded minus the application fees the platform kept (taken, less fees returned).
   */
  accountNetCents(account: string | null): number {
    return [...this.chargeMap.values()]
      .filter((ch) => (ch.account ?? null) === account && ch.amount_captured > 0)
      .reduce((n, ch) => n + ch.amount_captured - ch.amount_refunded - this.feeKeptCents(ch), 0);
  }
  /** Application fees the platform still keeps from a connected account's charges. */
  platformFeeNetCents(account: string): number {
    return [...this.chargeMap.values()]
      .filter((ch) => (ch.account ?? null) === account && ch.amount_captured > 0)
      .reduce((n, ch) => n + this.feeKeptCents(ch), 0);
  }
  private feeKeptCents(ch: Obj): number {
    return (this.piMap.get(ch.payment_intent)?.application_fee_amount ?? 0) - (ch.application_fee_refunded ?? 0);
  }
  holdsOutstanding(tag: string): number {
    return [...this.piMap.values()].filter((p) => p.metadata?.rollikey_run_id === tag && p.status === 'requires_capture').length;
  }

  /** Look an object up as the given account sees it: another account's object does not exist. */
  private must<T extends Obj>(m: Map<string, T>, k: string, opts?: Obj): T {
    const v = m.get(k);
    if (!v || (v.account ?? null) !== acctOf(opts)) throw this.err(`No such object: ${k}`);
    return v;
  }
  private err(message: string) { return Object.assign(new Error(message), { type: 'invalid_request_error' }); }

  asStripe(): Stripe { return this as unknown as Stripe; }
}
