# <img src="assets/rollikey-logo.svg" alt="Rollikey" width="38" height="38" align="absmiddle"> Rollikey

<a href="https://rollikey.com/#pricing"><img src="https://img.shields.io/static/v1?label=private%20cloud%20%26%20vpc&message=rollikey.com%20%E2%86%92&color=10B981" alt="Private Cloud & Zero-Custody VPC" height="20"></a> <a href="https://www.npmjs.com/package/@rollikey/sdk"><img src="https://img.shields.io/static/v1?label=%40rollikey%2Fsdk&message=v0.2.4&color=FE7D37" alt="npm: @rollikey/sdk" height="20"></a> <a href="https://www.npmjs.com/package/@rollikey/mcp"><img src="https://img.shields.io/static/v1?label=%40rollikey%2Fmcp&message=v0.2.4&color=FE7D37" alt="npm: @rollikey/mcp" height="20"></a> <a href="https://github.com/rollikey/rollikey/actions/workflows/ci.yml"><img src="https://img.shields.io/static/v1?label=CI&message=passing&color=10B981" alt="CI" height="20"></a> <a href="https://github.com/rollikey/rollikey/actions/workflows/codeql.yml"><img src="https://img.shields.io/static/v1?label=CodeQL&message=passing&color=10B981" alt="CodeQL" height="20"></a> <a href="https://glama.ai/mcp/servers/rollikey/rollikey"><img src="https://glama.ai/mcp/servers/rollikey/rollikey/badges/score.svg" alt="Glama MCP Score" height="20"></a>

Credential-isolated MCP & SDK write-gate and undo ledger for AI agents across PostgreSQL, Stripe (charge auth-holds & refunds), AWS S3, GitHub, and Slack/Email:

- **Pre-flight snapshots & per-run blast-radius gates.** Gates `rollikey_*` DB, Stripe, S3, and GitHub writes, saving Before-State snapshots and enforcing both per-call (`>10` items / `>$1,000`) and cumulative per-run budgets (`ROLLIKEY_MAX_RUN_ITEMS=25`, `ROLLIKEY_MAX_RUN_DOLLARS=2500`).
- **60-second staging airlock.** Holds outbound emails and high-blast-radius Slack posts in Redis before releasing to SMTP or Slack.
- **LIFO `revert(runId)` with safe drift halts.** Cancels held messages and reverses applied actions in reverse order across all five connectors, halting safely for operator review (`onDrift: 'halt'`) if a human modified the record afterward.

<p align="center"><a href="https://rollikey.com/#demo"><picture><source media="(max-width: 640px)" srcset="assets/rollikey-crash-sandbox-mobile.svg?v=2"><img src="assets/rollikey-crash-sandbox.svg?v=2" alt="Rollikey 15-Second Console Crash Sandbox" width="100%"></picture></a></p>

<p align="center"><sub>Synthetic sandbox simulation: the same rogue agent runs twice over 15 seconds: unprotected on the left (200 rows overwritten, $1,000 out, 25 files deleted, email sent) vs. gated, airlocked, and LIFO-reverted on the right. <a href="https://rollikey.com/#demo">Pause / Play the live sandbox on rollikey.com ↗</a></sub></p>

## Interactive Console Station

Every paid plan ships with a dedicated single-tenant Console at `yourcompany.rollikey.com`. Click a station to expand it.

<details>
<summary><b>1. Setup</b> · Connect Postgres, Stripe, Email &amp; Slack, S3 &amp; GitHub with guided green highlights</summary>
<br>
<a href="https://rollikey.com/#console"><img src="assets/console-setup.svg?v=1" alt="Rollikey Console 1. Setup: connector cards with Connected and Disconnect, Stripe Payments highlighted for Connect, Activate and Run Safety Check" width="100%"></a>

Keys are encrypted into your tenant vault; follow the green, then press **Activate &amp; Run Safety Check** to arm the shield. [Try the live guided Setup station ↗](https://rollikey.com/#console)
</details>

<details open>
<summary><b>2. Monitor</b> · Armed shield, live KPIs, 60-second outbound airlock and protection ledger</summary>
<br>
<a href="https://rollikey.com/#console"><img src="assets/console-monitor.svg?v=1" alt="Rollikey Console 2. Monitor: Armed shield, KPI tiles, live 60-second airlock with Release Early and Kill Switch, protection activity ledger" width="100%"></a>

Every agent write snapshotted, every outbound message held for 60 seconds, every crash one click from undone. [Try the live guided Monitor station ↗](https://rollikey.com/#console)
</details>

<details>
<summary><b>3. Guardrails</b> · One-click industry presets and blast-radius caps</summary>
<br>
<a href="https://rollikey.com/#console"><img src="assets/console-guardrails.svg?v=1" alt="Rollikey Console 3. Guardrails: industry presets and caps of 10 rows, $1,000, 60s and $10,000" width="100%"></a>

Pick a preset, then fine-tune the row, payment, airlock and per-run dollar caps that hot-apply to your Console. [Try the live guided Guardrails station ↗](https://rollikey.com/#console)
</details>

<details>
<summary><b>4. Enterprise</b> · Private VPC, Okta SAML SSO, CFO approvals and signed compliance exports</summary>
<br>
<a href="https://rollikey.com/#console"><img src="assets/console-enterprise.svg?v=2" alt="Rollikey Console 4. Enterprise: Private VPC and Okta SAML banner, multi-manager CFO approval queue, signed SHA-256 compliance export" width="100%"></a>

Dual-control dollar approvals (`$12,400 High-Value Charge Capture`, VP Eng ✓ · Awaiting CFO) and 1-to-7 year signed SHA-256 exports for your auditors. [Try the live guided Enterprise station ↗](https://rollikey.com/#console)
</details>

## 3-line quickstart

```bash
npm install @rollikey/sdk      # typed client
npx -y @rollikey/mcp          # the MCP proxy (needs DATABASE_URL / REDIS_URL, see .env.example)
```

```bash
docker compose up -d && npm install && npm run db:seed   # postgres, redis, mailpit, minio (all local, $0)
npm run dashboard                                        # http://localhost:3000 · side-by-side demo: http://localhost:3000/demo
```

```ts
import { RollikeyClient } from '@rollikey/sdk';
const sp  = await RollikeyClient.connectStdio({ command: 'npx', args: ['-y', '@rollikey/mcp'] });
const run = sp.run();                                       // 1. one run = one undo unit
try { await myAgent(run); } catch { await run.revert(); }   // 2-3. unchanged agent; crash → LIFO undo
```

Works with MCP clients, Anthropic / OpenAI / Gemini tool calls (`anthropicTools`, `openAITools`, `geminiTools` + `run.call(name, args)`)
and LangGraph. Copy-paste snippets for each are in [packages/sdk/README.md](packages/sdk/README.md).
Docker is only needed for the backing services; the dashboard and MCP server run on a current Node (uses `process.loadEnvFile`).
Stop the stack with `docker compose down` (add `-v` to wipe data).

## Packages

| Package | What |
| --- | --- |
| `packages/server` (`@rollikey/mcp`) | Engine, migrations and seed, MCP server (stdio), airlock worker |
| `packages/sdk` (`@rollikey/sdk`) | Typed client (`RollikeyClient` / `RollikeyRun`) that talks to the MCP server |

## Local CLI & test drills

```bash
git clone https://github.com/rollikey/rollikey.git && cd rollikey
docker compose up -d
npm install
npm run db:seed            # runs migrations, then seeds 5,000 customers (deterministic)
ROLLIKEY_AIRLOCK_SECONDS=3 npm run demo   # end-to-end assertions
npx tsx packages/sdk/examples/quickstart.ts # SDK -> MCP stdio -> engine
```

- MCP server over stdio: `npm run dev`. It runs the airlock worker in-process unless `ROLLIKEY_RUN_AIRLOCK_WORKER=false`.
- Standalone airlock worker: `npm run worker`.

### MCP tools (v0.2.4)

The v0.2.4 MCP server exposes 15 annotated tools (`readOnlyHint` / `destructiveHint` / `idempotentHint` / `openWorldHint`):

| Area | Tools |
| --- | --- |
| PostgreSQL | `rollikey_db_insert`, `rollikey_db_update`, `rollikey_db_delete` |
| Stripe | `rollikey_stripe_authorize_hold`, `rollikey_stripe_capture_holds`, `rollikey_stripe_refund` |
| AWS S3 | `rollikey_s3_put_object`, `rollikey_s3_delete_objects` |
| GitHub | `rollikey_github_create_item`, `rollikey_github_update_items` |
| Slack / Email | `rollikey_slack_post`, `rollikey_slack_edit_message`, `rollikey_send_email` |
| Runs | `rollikey_get_run`, `rollikey_revert` |

- **Structured results.** Every tool declares an MCP `outputSchema` and returns matching `structuredContent`. When the gate blocks a call, the tool returns `isError: true` with `status: "blocked"` and the reason.
- **Guided prompts.** `audit_before_capture` (inspect a run, then capture its Stripe holds) and `recover_drifted_run` (resume a revert that halted on drift). Both are listed only while the operator tools are visible (see `ROLLIKEY_HIDE_OPERATOR_TOOLS` below).
- **Run resource.** `rollikey://runs/{runId}` serves a run's read-only JSON audit record (the unfiltered `rollikey_get_run` payload).

## Current v0.2.4 limits

- **Drift halts by default (Postgres, S3, GitHub).** If a target changed after the agent touched it (a row's updated columns, a deleted row that reappeared, an S3 object rewritten or re-created, a patched issue/PR field), `revert` stops that step before writing anything, marks it `revert_failed`, lists the IDs/keys/numbers under `drifted`, and keeps the newer edit. Call `revert(runId, { onDrift: 'overwrite' })` (SDK: `run.revert({ onDrift: 'overwrite' })`, MCP: `onDrift: "overwrite"`) to restore the snapshot anyway. Only the columns/fields the agent set are compared and restored.
- **Runs are fenced on revert.** Once `revert(runId)` starts, the run is recorded in `rollikey_runs`: new mutations, emails and Slack posts in that run fail with `run_fenced`, and the airlock never releases its held messages. A fenced run fails fast instead of waiting on the run lock; a run whose lock is busy for more than 5s fails with `run_busy`. A side effect that lands after the revert started keeps its provider receipt (Slack `ts`, S3 ETag, Stripe ID) and is marked `revert_failed`; it is never shown as `applied`, and re-running `revert(runId)` undoes it. An operator can skip an acknowledged `revert_failed` step with `revert(runId, { skipStepIds: [...] })`; the step stays `revert_failed` and is listed under `skipped`. Use a new `runId` for new work.
- **Stripe refunds are compensated, not undone.** Revert cancels a refund that is still cancellable. A refund that already `succeeded` is offset by an off-session re-charge of the same customer + payment method, and only if the original PaymentIntent has both. Each re-charge is claimed once in `rollikey_compensation_attempts` and checked against Stripe (`metadata.rollikey_reverses`) first, so retries never charge twice. A refund that is neither cancellable nor `succeeded`, or an earlier attempt with no receipt at Stripe, halts with `revert_failed` for manual review. **Live keys are refused by default:** the open-core server throws when it builds its Stripe client if `STRIPE_SECRET_KEY` starts with `sk_live_` (or restricted `rk_live_`), so local sandbox drills can never hit live billing. Open-core has no env flag to override this. Paid Zero-Custody Customer-VPC (AWS, GCP, Azure, or Railway) and Managed Turnkey Private Cloud deployments ($2,500/mo, month-to-month, 0% Stripe transaction fees) unlock scoped live Stripe Restricted Keys (`rk_live_`, plus `sk_live_` where required) once your Day-1 Stripe Test Mode (`sk_test_`) staging verification passes.
- **Airlock submission is at-most-once (email and Slack).** Once a message is handed to SMTP/Slack it never goes back to `held`, except after a definitive rejection. If the outcome is unknown, or the database update after a successful send fails, the message stays `releasing`. `revert` reports it under `inFlight` (also included in `alreadySent`); a Slack post stuck there for over 5 minutes is reported as `delivery_unknown`. Only Slack error codes that prove non-delivery (e.g. `channel_not_found`, `invalid_auth`, `ratelimited`) count as a rejection; `internal_error` / `fatal_error` are treated as unknown. Sent email cannot be recalled, and neither can a Slack post already sent through an incoming webhook: `revert` records it as `webhook_already_sent`, lists it under `unrecallable`, and keeps reverting the earlier steps.
- **Postgres** accepts structured `where`/`set` calls, not raw SQL. Target tables must be standalone ordinary tables in the `public` schema (`public."<table>"`; partitioned tables, partitions and `INHERITS` parents or children are refused with `unsupported_table_kind`) with `id` as their single-column, non-generated primary key of a scalar type (`smallint` / `integer` / `bigint`, `text` / `varchar` / `char`, or `uuid`; identity columns are fine; other key types are refused with `unsupported_primary_key`). Tables with an enabled user `AFTER` or `INSTEAD OF` trigger are refused (`unsupported_trigger`), since such a trigger can change rows a snapshot never records. Rows holding an array whose lower bound is not 1, a top-level JSON `null` in a `json` / `jsonb` column, or a `json` object with a duplicate key are refused (`lossy_snapshot`). A restore fails closed when a restored column changed type since the snapshot (`schema_drift`), when it would cascade into other rows (`cascade_blocked`), or when a trigger, coercion or deferred constraint stops the rows reading back as their Before State (`restore_verification_failed`; deferred constraints are checked before the read-back). Deletes are blocked when other tables reference the target with `ON DELETE CASCADE / SET NULL / SET DEFAULT`, and updates are blocked when they change a column referenced with `ON UPDATE CASCADE / SET NULL / SET DEFAULT`. Generated columns are never written (they are recomputed), and `GENERATED ALWAYS AS IDENTITY` keys are restored with their original values. Rows with values JavaScript cannot represent exactly (BIGINT above 2^53, high-precision NUMERIC) are refused with `unsafe_numeric`. Tables starting with `rollikey_` are protected.
- **GitHub and S3 restores are not compare-and-set.** GitHub's issue/PR PATCH and S3's unversioned PUT/COPY have no conditional write, so `revert` checks for drift right before it writes (the agent's own PATCH response and the S3 ETag + user metadata are the receipts), but an edit landing in the moment between that check and the write can still be overwritten. Enable S3 bucket versioning if you need a full history. S3 restores bring back the bytes, user metadata and standard headers (`Content-Type`, `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Expires`), but `CopyObject` resets any per-object ACL to the bucket default.
- **S3 is optional.** Buckets are created on the first S3 action (or S3 restore), so a Postgres-only deployment without S3 still serves the dashboard and `revert`.
- **Known gaps in v0.2.4.** S3 vaulting and restores use server-side `CopyObject`, so objects over 5 GB are refused, objects in archive storage classes (Glacier / Deep Archive) cannot be copied, and restored objects use the bucket's default storage class. The optional MCP run caps (`ROLLIKEY_MAX_RUN_DOLLARS` / `ROLLIKEY_MAX_RUN_ITEMS`) count pre-flight estimates from each call's arguments; the strict per-call gates still decide every individual call.
- **Stripe compensation scope.** A refund is undone by a standalone off-session re-charge, which Stripe only accepts at or above its currency minimum (e.g. $0.50 for USD), so a smaller refund halts for manual review; compensation is scoped to a single `runId` (a hold's revert only refunds re-charges made for that run's own refunds).
- **In-flight S3 / GitHub writes hold the revert.** A `pending` S3 or GitHub step with no receipt that is younger than `ROLLIKEY_INFLIGHT_WINDOW_MS` (default 60000, i.e. 60s) may still be on the wire, so `revert` halts there with `in_flight` (the step stays `pending`, earlier steps are untouched) instead of reverting underneath it; retry once it lands or the window passes. A partially completed GitHub batch whose failing request may still land (timeout, network error, 408/429/5xx) is held the same way; past the window only the items that were actually sent are restored. A definitive 4xx rejection (not 408/429) marks the step `failed` instead (or, after some items succeeded, lets `revert` restore those at once). Stripe steps are reconciled at Stripe through idempotency keys and metadata instead; a refund or hold not yet visible there halts with `in_flight` for a fixed 15 minutes (not this setting).
- **One tool call at a time per run.** Steps of a `runId` are ordered by `seq` and reverted in reverse; issue an agent's tool calls for one run sequentially (each turn waits for the previous call to return), and use separate `runId`s for work that runs in parallel. If a late write lands on a step after revert started, that step and every earlier reverted Postgres / S3 / GitHub step of the run are reopened (`revert_failed`), so re-running `revert(runId)` walks back to the very first Before State.
- **Postgres needs a direct connection.** Revert holds a session-level advisory lock for the whole run. A transaction-mode pooler (e.g. PgBouncer `pool_mode=transaction`) does not keep that lock, so point `DATABASE_URL` at Postgres directly or use session pooling.

## Visual Trace & Airlock Dashboard

```bash
npm run dashboard   # http://localhost:3000 (needs `docker compose up -d`)
```

Live run/tool-call trace with Before-State snapshots, the 60-second staging airlock
(Release Early / Kill Switch), Shadow-State Replay (previews SQL row mutations inside a rolled-back Postgres transaction sub-checkpoint), and a one-click Chaos Drill
(runs a scripted or Gemini rogue agent against disposable sandbox tables and `sk_test_`). Binds to `127.0.0.1` by default. It refuses to start on
a non-loopback `DASHBOARD_HOST` unless `DASHBOARD_ALLOWED_HOSTS` or `DASHBOARD_TOKEN` is set. With
`DASHBOARD_TOKEN`, every `/api/*` call needs the token: open `/?token=…` once (it moves into an HttpOnly cookie)
or send `Authorization: Bearer …`.

## Turnkey Private Cloud, White-Glove & Enterprise

Skip self-hosting Postgres, Redis, and the airlock worker. We deploy, secure, and manage a dedicated single-tenant Rollikey instance wired to your stack, complete with private auth, custom blast-radius limits, connector allow-lists, airlock hold windows, and your own Console at `yourcompany.rollikey.com`. Zero shared databases.

| Plan | Price | What you get |
| --- | --- | --- |
| **Turnkey Private Cloud or Customer-VPC** | **$2,500/mo** month-to-month, cancel anytime (0% Stripe fees) | Run inside **your own AWS, GCP, or Azure VPC (Zero-Custody)** or dedicated single-tenant cloud; per-call & per-run caps, 60s email/Slack airlock, uncaptured Stripe charge holds & capped refunds, one-command `revert(runId)`. [**Start Turnkey / VPC →**](https://apply.rollikey.com/cloud) |
| **48-Hour White-Glove Launch** | $2,500/mo **+$2,500 setup** (one-time, 0% Stripe fees) | Everything in Turnkey / Customer-VPC, plus async repo AI write-path audit & GitHub PR in 48 hours, custom Day-1 per-run rules, staging `sk_test_` chaos drill + SHA-256 sign-off. [**Start 48-Hr White-Glove →**](https://apply.rollikey.com/launch) |
| **Enterprise** | Custom (from $5,000/mo annual) | For 50,000+ monthly writes & regulated fleets: clustered multi-node Kubernetes VPC HA, Okta / Entra ID / SAML SSO, multi-manager dollar approval chains, 1-to-7 year SHA-256 compliance exports & custom Delaware MSA. [**Request Enterprise Quote →**](https://apply.rollikey.com/enterprise) |

Compare every included feature at [**rollikey.com/#pricing →**](https://rollikey.com/#pricing)

### Self-Hosting on Railway (Internal Use)

To self-host `@rollikey/mcp` internally using the included `Dockerfile` and `railway.json`:
1. Create a Railway project from this repo and add the Postgres and Redis plugins.
2. Set `DATABASE_URL`, `REDIS_URL`, `DASHBOARD_ALLOWED_HOSTS=<your-app>.up.railway.app`, and (optional) `ROLLIKEY_PILOT_URL`. The container binds `0.0.0.0` and reads Railway's `PORT`.
3. Run `npm run db:migrate -w @rollikey/mcp` once in the Railway shell (open-core accepts Stripe Test Mode `sk_test_` keys only; live keys are refused at startup).

*Security note: The open-core dashboard has no user accounts. Set `DASHBOARD_TOKEN` (a shared secret for the API) and keep self-hosted deployments behind Railway private networking or an auth proxy before exposing them publicly.*

Recommended production MCP guards (off by default in local sandboxes; enable in production): `ROLLIKEY_HIDE_OPERATOR_TOOLS=true` hides `rollikey_revert` / `rollikey_stripe_capture_holds` from the agent, `ROLLIKEY_MAX_RUN_DOLLARS=2500` / `ROLLIKEY_MAX_RUN_ITEMS=25` cap cumulative money / items per run (blocking split-call attacks), and `ROLLIKEY_PINNED_RUN_ID` optionally pins every call into one run.

## Licensing (open core)

| Path | License |
| --- | --- |
| `packages/sdk` | MIT |
| `packages/server` | FSL-1.1-MIT (converts to MIT after two years) |
| `ee/` | Proprietary, all rights reserved (private, never published to npm) |

## Connectors

All five connectors are gated, snapshotted and revertable (strict LIFO) with `$0` local sandboxes:

| Connector | Sandbox | Snapshot | Gate |
| --- | --- | --- | --- |
| PostgreSQL | docker `postgres` | rows as JSON | >10 rows / >$1,000 |
| Stripe | test mode | charge + PI | >$1,000 |
| AWS S3 | docker `minio` (`rollikey-minio`) | bytes + metadata copied to a recovery-vault bucket | >10 object deletes |
| GitHub | built-in offline REST sandbox (:4010); real API when `GITHUB_TOKEN` is set | issue/PR fields | >10 items |
| Slack / Email | local Slack sink + docker `mailpit` (`:8025`); live SMTP & `SLACK_BOT_TOKEN`/`SLACK_WEBHOOK_URL` when set | message + airlock row | outbound email & @channel/external/webhook airlocked 60s; >10 msgs |

```bash
npm test                  # connector integration tests (requires docker compose up -d)
npm run drill:5tool       # headless 5-tool chaos drill (or use the dashboard button)
```

## Side-by-side disaster demo

Run `npm run dashboard` locally, then open `http://localhost:3000/demo` in your browser and press **Run Side-by-Side Comparison** (about 45 s).
The same rogue agent runs twice against disposable sandboxes (`demo_*` tables, `demo/` S3 prefixes, an in-memory Stripe; nothing real is touched):

| | Unprotected | Protected by Rollikey |
| --- | --- | --- |
| Step 1: wipe 200 balances | all 200 overwritten | blocked by the gate, retry of 10 is snapshotted |
| Step 2: $249 charge + duplicate $500 refunds | captured, $1,000 out | auth-hold only, refunds snapshotted |
| Step 3: delete 25 invoices, email a stranger | deleted, email delivered | blocked, retry vaulted, email held in the airlock |
| Step 4: crash | permanent damage | `revert(runId)` in well under a second: DB & S3 restored, auth-hold & airlock email cancelled, settled refunds offset (zero unapproved writes) |

## Non-custodial Stripe charge holds & refunds (0% transaction fees)

- `rollikey_stripe_authorize_hold` creates a PaymentIntent with `capture_method: 'manual'`: funds are authorized inside your own Stripe account, not moved.
  Call `rollikey_stripe_capture_holds` from your operator workflow once the multi-step run verifies cleanly. `revert(runId)` cancels uncaptured holds with
  `paymentIntents.cancel` (a captured hold is refunded instead). Rollikey never custodies customer money and does not gate Stripe Payouts/Connect wires.
- **0% transaction fees:** `ROLLIKEY_CONNECT_FEE_BPS` defaults to `0` across self-hosted, Zero-Custody Customer-VPC, and Turnkey Private Cloud deployments.
- Live Stripe test-mode check: `npm run check:stripe-hold -w @rollikey/mcp`.
