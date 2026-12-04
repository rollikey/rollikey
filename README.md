# <img src="assets/rollikey-logo.svg" alt="Rollikey" width="32" height="32" align="top">&nbsp;Rollikey

<a href="https://tally.so/r/J1l5dY"><img src="https://img.shields.io/static/v1?label=cohort-1%20pilot&message=%241%2C000%2Fmo%20%C2%B7%2024-mo%20lock%20%E2%86%92&labelColor=18181B&color=10B981" alt="Cohort-1 Hosted Pilot: $1,000/mo (24-month rate lock)" height="20"></a> <a href="https://www.npmjs.com/package/@rollikey/sdk"><img src="https://img.shields.io/npm/v/@rollikey/sdk?label=%40rollikey%2Fsdk&labelColor=18181B&color=10B981" alt="npm: @rollikey/sdk" height="20"></a> <a href="https://www.npmjs.com/package/@rollikey/mcp"><img src="https://img.shields.io/npm/v/@rollikey/mcp?label=%40rollikey%2Fmcp&labelColor=18181B&color=10B981" alt="npm: @rollikey/mcp" height="20"></a> <a href="https://github.com/rollikey/rollikey/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/rollikey/rollikey/ci.yml?branch=main&label=CI&labelColor=18181B&color=10B981" alt="CI" height="20"></a> <a href="https://github.com/rollikey/rollikey/actions/workflows/codeql.yml"><img src="https://img.shields.io/github/actions/workflow/status/rollikey/rollikey/codeql.yml?branch=main&label=CodeQL&labelColor=18181B&color=10B981" alt="CodeQL" height="20"></a> <a href="https://glama.ai/mcp/servers/rollikey/rollikey"><img src="https://glama.ai/mcp/servers/rollikey/rollikey/badges/score.svg" alt="Glama MCP Score" height="20"></a>

Deterministic rollback and blast-radius proxy for AI agents across PostgreSQL, Stripe, AWS S3, GitHub, and Slack/Email:

- **Pre-flight snapshots & blast-radius gates:** Intercepts DB, Stripe, S3, and GitHub writes, saving Before-State snapshots while blocking >10-item mutations, >$1,000 charges/refunds, public S3 ACLs, and protected branches.
- **60-second staging airlock:** Holds outbound emails and high-blast-radius Slack posts in Redis with early release and a kill switch before delivering to SMTP or Slack.
- **Deterministic LIFO `revert(runId)`:** Fences the run, cancels queued messages, and reverses applied actions in reverse order across all five connectors (halting safely on external drift by default).

https://github.com/user-attachments/assets/1003f497-8a23-4f76-a6ea-5471f8c4b649

## 3-Line Quickstart

```bash
npm install @rollikey/sdk      # typed client (MIT)
npx -y @rollikey/mcp          # MCP proxy (needs DATABASE_URL / REDIS_URL; see .env.example)
```

```ts
import { RollikeyClient } from '@rollikey/sdk';
const sp  = await RollikeyClient.connectStdio({ command: 'npx', args: ['-y', '@rollikey/mcp'] });
const run = sp.run();                                       // 1. one run = one undo unit
try { await myAgent(run); } catch { await run.revert(); }   // 2-3. unchanged agent; crash -> LIFO undo
```

Works with MCP clients, Anthropic / OpenAI / Gemini tool calls (`anthropicTools`, `openAITools`, `geminiTools` + `run.call(name, args)`), and LangGraph. Copy-paste adapters for each are in [packages/sdk/README.md](packages/sdk/README.md), with an interactive browser simulation at [rollikey.com](https://rollikey.com).

## Connectors & Blast-Radius Gates

All five connectors are gated, snapshotted, and revertable (strict LIFO) with `$0` local sandboxes:

| Connector | Local Sandbox | Before-State Snapshot | Pre-Flight Gate |
| --- | --- | --- | --- |
| **PostgreSQL** | Docker `postgres` | Target rows as lossless JSON | >10 rows / >$1,000 |
| **Stripe** | Stripe Test Mode / local fake | Charge + PaymentIntent + metadata | >$1,000 (`sk_live_` refused in open-core) |
| **AWS S3** | Docker `minio` (`rollikey-minio`) | Bytes + headers/metadata copied to vault bucket | >10 object deletes, public ACLs |
| **GitHub** | Built-in offline REST sandbox (`:4010`); live API with `GITHUB_TOKEN` | Issue/PR fields, branch head SHAs | >10 items, protected branches |
| **Slack / Email** | Local Slack sink + Docker `mailpit` (`:8025`); live SMTP & `SLACK_BOT_TOKEN` / `SLACK_WEBHOOK_URL` | Payload + Redis airlock row | Outbound email & `@channel` / external / webhook held 60s; >10 msgs & archiving blocked |

**Registered MCP tools:** `rollikey_db_update`, `rollikey_db_delete`, `rollikey_stripe_refund`, `rollikey_stripe_authorize_hold`, `rollikey_stripe_capture_holds`, `rollikey_send_email`, S3/GitHub/Slack tools, `rollikey_revert`, and `rollikey_get_run`. When a gate blocks a call, the tool returns `isError: true` with `status: "blocked"` and the rejection reason.

## Side-by-Side Disaster Demo & Local Dashboard

Docker is only required for the local backing services; the dashboard and MCP server run directly on modern Node.js (uses `process.loadEnvFile`):

```bash
git clone [https://github.com/rollikey/rollikey.git](https://github.com/rollikey/rollikey.git) && cd rollikey
docker compose up -d && npm install && npm run db:seed   # postgres, redis, mailpit, minio + 5,000 deterministic rows ($0)
npm run dashboard                                        # http://localhost:3000 · side-by-side demo: http://localhost:3000/demo
```

Open `http://localhost:3000/demo` and click **Run Side-by-Side Comparison** (~45s). The same rogue agent runs twice against disposable sandboxes (`demo_*` tables, `demo/` S3 prefixes, and an in-memory Stripe):

| Step | Unprotected Agent | Protected by Rollikey |
| --- | --- | --- |
| **1. Wipe 200 balances** | All 200 rows overwritten | Blocked by gate; 10-row retry snapshotted |
| **2. $249 charge + duplicate $500 refunds** | Captured, $1,000 lost | Manual-capture auth-hold only; refunds snapshotted |
| **3. Delete 25 invoices, email stranger** | Deleted, email delivered | Delete blocked, retry vaulted, email held in 60s airlock |
| **4. Agent crash** | Permanent production damage | `revert(runId)` in well under a second, 100% restored |

**Visual Trace & Airlock Dashboard (`http://localhost:3000`):** Live tool-call trace with Before-State snapshots, 60-second staging airlock controls (Release Early / Kill Switch), PostgreSQL `SAVEPOINT` Shadow-State Replay, and a one-click Chaos Drill. Binds to `127.0.0.1` by default and refuses non-loopback `DASHBOARD_HOST` bindings unless `DASHBOARD_ALLOWED_HOSTS` or `DASHBOARD_TOKEN` is set (open `/?token=...` once for an `HttpOnly` cookie or pass `Authorization: Bearer ...`).

```bash
npm test                                     # 136 integration tests (requires docker compose up -d)
npm run drill:5tool                          # headless 5-tool chaos drill
ROLLIKEY_AIRLOCK_SECONDS=3 npm run demo      # end-to-end CLI assertions
npx tsx packages/sdk/examples/quickstart.ts  # SDK -> MCP stdio -> engine
```

- **MCP server over stdio:** `npm run dev` (runs the airlock worker in-process unless `ROLLIKEY_RUN_AIRLOCK_WORKER=false`; standalone worker: `npm run worker`).
- **Teardown:** `docker compose down` (add `-v` to wipe local volumes).

## Hosted Cloud & Cohort-1 Pilot

Skip self-hosting Postgres, Redis, and the airlock worker. We deploy, secure, and operate a dedicated single-tenant Rollikey instance wired to your stack, complete with private auth, custom blast-radius limits, connector allow-lists, and custom airlock hold windows.

| Tier | Monthly Rate (USD) | Terms & Included Scope |
| --- | --- | --- |
| **Cohort-1 Hosted Pilot** | **$1,000 / mo** *(24-month rate lock)* | Dedicated managed airlock, custom guardrails, and direct engineering support. Month-to-month, cancel anytime, **rate-locked at $1,000/mo for 24 months** while active. |
| **Standard Dedicated Hosted** | **$2,000 / mo** | Standard dedicated single-tenant cloud rate after Cohort-1 closes. |

> **Cohort-1 Hosted Pilot ($1,000/mo · 24-month rate lock):** Turnkey dedicated airlock and custom guardrails for teams running agents in production. [**Apply for a Cohort-1 Hosted Pilot →**](https://tally.so/r/J1l5dY)

## Non-Custodial Stripe Auth-Holds & Self-Hosting

- **Manual-capture holds (`rollikey_stripe_authorize_hold`):** Creates a Stripe PaymentIntent with `capture_method: 'manual'` so funds are authorized, never pooled or held by Rollikey. Call `rollikey_stripe_capture_holds` once the multi-step run verifies cleanly; `revert(runId)` cancels uncaptured holds via `paymentIntents.cancel` (or refunds captured holds). Live Stripe test-mode check: `npm run check:stripe-hold -w @rollikey/mcp`.
- **Optional Stripe Connect fee (`ROLLIKEY_CONNECT_FEE_BPS`):** Defaults to `0`. Allowed values are `0`, or `25` to `50` (0.25%–0.50%) on captured holds when `ROLLIKEY_CONNECT_ACCOUNT` is set in hosted Connect mode. Self-hosted installs leave it at `0`; DB, S3, GitHub, and Slack/Email rollbacks are always free.

### Self-Hosting on Railway (Internal Use)

To self-host `@rollikey/mcp` internally using the included `Dockerfile` and `railway.json`:
1. Create a Railway project from this repository (`@rollikey/mcp` / root `Dockerfile` only) and add the Postgres and Redis plugins.
2. Set `DATABASE_URL`, `REDIS_URL`, `DASHBOARD_ALLOWED_HOSTS=<your-app>.up.railway.app`, and (optional) `ROLLIKEY_PILOT_URL`. The container binds `0.0.0.0` and reads Railway's `PORT`.
3. Run `npm run db:migrate -w @rollikey/mcp` once in the Railway shell (start with Stripe Test Mode keys while validating rules).

*Security note: The open-core dashboard has no multi-user accounts. Set `DASHBOARD_TOKEN` and keep self-hosted deployments behind private networking or an auth proxy before exposing them publicly. Optional MCP guards (off by default): `ROLLIKEY_PINNED_RUN_ID`, `ROLLIKEY_HIDE_OPERATOR_TOOLS=true`, and `ROLLIKEY_MAX_RUN_DOLLARS` / `ROLLIKEY_MAX_RUN_ITEMS`.*

## Recovery Guarantees & v0.1.3 Operational Limits

- **Fail-closed drift detection (`onDrift: 'halt'`):** Before restoring Postgres rows, S3 objects/ACLs, or GitHub fields/branches, `revert()` checks live state against the recorded `after_state` receipt and halts at `revert_failed` rather than overwriting newer external edits (unless `{ onDrift: 'overwrite' }` is passed).
- **Immediate run fencing:** Calling `revert(runId)` fences the run in `rollikey_runs` so late tool calls fail fast with `run_fenced` and held airlock messages never release.
- **Net-zero Stripe compensation:** Uncaptured holds cancel cleanly; `succeeded` refunds offset via one-shot reconciled off-session re-charges (`rollikey_compensation_attempts`) so retries never double-charge.
- **At-most-once airlock delivery:** Messages handed to SMTP or Slack never re-queue as `held`; unresolved deliveries surface under `inFlight` for manual review.

<details>
<summary><strong>Full v0.1.3 connector recovery & edge-case reference (PostgreSQL, Stripe, S3, GitHub, Airlock)</strong></summary>

- **Drift halts by default (Postgres, S3, GitHub).** If a target changed after the agent touched it (a row's updated columns, a deleted row that reappeared, an S3 object rewritten or re-created, a patched issue/PR field), `revert` stops that step before writing anything, marks it `revert_failed`, lists the IDs/keys/numbers under `drifted`, and keeps the newer edit. Call `revert(runId, { onDrift: 'overwrite' })` (SDK: `run.revert({ onDrift: 'overwrite' })`, MCP: `onDrift: "overwrite"`) to restore the snapshot anyway. Only the columns/fields the agent set are compared and restored. A deleted branch that reappears at a different SHA always halts (`branch_drift`).
- **Runs are fenced on revert.** Once `revert(runId)` starts, the run is recorded in `rollikey_runs`: new mutations, emails and Slack posts in that run fail with `run_fenced`, and the airlock never releases its held messages. A fenced run fails fast instead of waiting on the run lock; a run whose lock is busy for more than 5s fails with `run_busy`. A side effect that lands after the revert started keeps its provider receipt (Slack `ts`, S3 ETag, Stripe ID) and is marked `revert_failed`; it is never shown as `applied`, and re-running `revert(runId)` undoes it. An operator can skip an acknowledged `revert_failed` step with `revert(runId, { skipStepIds: [...] })`; the step stays `revert_failed` and is listed under `skipped`. Use a new `runId` for new work.
- **Stripe refunds are compensated, not undone.** Revert cancels a refund that is still cancellable. A refund that already `succeeded` is offset by an off-session re-charge of the same customer + payment method, and only if the original PaymentIntent has both. Each re-charge is claimed once in `rollikey_compensation_attempts` and checked against Stripe (`metadata.rollikey_reverses`) first, so retries never charge twice. A refund that is neither cancellable nor `succeeded`, or an earlier attempt with no receipt at Stripe, halts with `revert_failed` for manual review. Live keys (`sk_live_`) are refused.
- **Stripe compensation scope.** A refund is undone by a standalone off-session re-charge, which Stripe only accepts at or above its currency minimum (e.g. $0.50 for USD), so a smaller refund halts for manual review; compensation is scoped to a single `runId` (a hold's revert only refunds re-charges made for that run's own refunds).
- **Airlock submission is at-most-once (email and Slack).** Once a message is handed to SMTP/Slack it never goes back to `held`, except after a definitive rejection. If the outcome is unknown, or the database update after a successful send fails, the message stays `releasing`. `revert` reports it under `inFlight` (also included in `alreadySent`); a Slack post stuck there for over 5 minutes is reported as `delivery_unknown`. Only Slack error codes that prove non-delivery (e.g. `channel_not_found`, `invalid_auth`, `ratelimited`) count as a rejection; `internal_error` / `fatal_error` are treated as unknown. Sent email cannot be recalled, and neither can a Slack post already sent through an incoming webhook: `revert` records it as `webhook_already_sent`, lists it under `unrecallable`, and keeps reverting the earlier steps.
- **Postgres constraints & lossless snapshots.** Accepts structured `where`/`set` calls, not raw SQL. Target tables must be standalone ordinary tables in the `public` schema (`public."<table>"`; partitioned tables, partitions and `INHERITS` parents or children are refused with `unsupported_table_kind`) with `id` as their single-column, non-generated primary key of a scalar type (`smallint` / `integer` / `bigint`, `text` / `varchar` / `char`, or `uuid`; identity columns are fine; other key types are refused with `unsupported_primary_key`). Tables with an enabled user `AFTER` or `INSTEAD OF` trigger are refused (`unsupported_trigger`). Rows holding an array whose lower bound is not 1, a top-level JSON `null` in a `json` / `jsonb` column, or a `json` object with a duplicate key are refused (`lossy_snapshot`). A restore fails closed when a restored column changed type since the snapshot (`schema_drift`), when it would cascade into other rows (`cascade_blocked`), or when a trigger, coercion or deferred constraint stops the rows reading back as their Before State (`restore_verification_failed`). Deletes are blocked when other tables reference the target with `ON DELETE CASCADE / SET NULL / SET DEFAULT`, and updates are blocked when they change a column referenced with `ON UPDATE CASCADE / SET NULL / SET DEFAULT`. Generated columns are never written (they are recomputed), and `GENERATED ALWAYS AS IDENTITY` keys are restored with their original values. Rows with values JavaScript cannot represent exactly (BIGINT above 2^53, high-precision NUMERIC) are refused with `unsafe_numeric`. Tables starting with `rollikey_` are protected.
- **GitHub and S3 restores are not compare-and-set.** GitHub's issue/PR PATCH and S3's unversioned PUT/COPY have no conditional write, so `revert` checks for drift right before it writes (the agent's own PATCH response and the S3 ETag + user metadata are the receipts), but an edit landing in the moment between that check and the write can still be overwritten. Enable S3 bucket versioning if you need a full history. S3 restores bring back the bytes, user metadata and standard headers (`Content-Type`, `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Expires`), but `CopyObject` resets any per-object ACL to the bucket default. Bucket ACL restores fail closed when the prior ACL could not be read.
- **In-flight S3 / GitHub writes hold the revert.** A `pending` S3 or GitHub step with no receipt that is younger than `ROLLIKEY_INFLIGHT_WINDOW_MS` (default `60000`, i.e. 60s) may still be on the wire, so `revert` halts there with `in_flight` (the step stays `pending`, earlier steps are untouched) instead of reverting underneath it; retry once it lands or the window passes. A partially completed GitHub batch whose failing request may still land (timeout, network error, 408/429/5xx) is held the same way; past the window only the items or branches that were actually sent are restored. A definitive 4xx rejection (not 408/429) marks the step `failed` instead. Stripe steps are reconciled at Stripe through idempotency keys and metadata instead; a refund or hold not yet visible there halts with `in_flight` for a fixed 15 minutes.
- **One tool call at a time per run.** Steps of a `runId` are ordered by `seq` and reverted in reverse; issue an agent's tool calls for one run sequentially and use separate `runId`s for parallel work. If a late write lands on a step after revert started, that step and every earlier reverted Postgres / S3 / GitHub step of the run are reopened (`revert_failed`), so re-running `revert(runId)` walks back to the very first Before State.
- **Postgres direct connection & optional S3.** Revert holds a session-level advisory lock for the whole run, so point `DATABASE_URL` at Postgres directly or use session pooling (not PgBouncer `pool_mode=transaction`). S3 buckets are created lazily on first S3 action, so Postgres-only deployments run without S3. Deleting a GitHub branch auto-closes open PRs on GitHub; `revert` recreates the branch at its saved SHA without reopening closed PRs, and S3 `CopyObject` vaulting refuses objects >5 GB or archive storage classes (Glacier / Deep Archive).

</details>

## Packages & Open-Core Licensing

| Path | npm Package | Role | License |
| --- | --- | --- | --- |
| `packages/sdk` | `@rollikey/sdk` | Typed client (`RollikeyClient` / `RollikeyRun`) & tool adapters | MIT |
| `packages/server` | `@rollikey/mcp` | Engine, migrations, seed, MCP server (stdio), dashboard & airlock worker | FSL-1.1-MIT (converts to MIT after 2 years) |
| `ee/` | *(private)* | Enterprise governance extensions (never published to npm) | Proprietary, all rights reserved |

See [LICENSE](LICENSE) for full repository licensing terms.
