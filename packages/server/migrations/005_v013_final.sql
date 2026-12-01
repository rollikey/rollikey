-- v0.1.3: fence every legacy run whose airlock email or Slack post was cancelled. Rows only ever
-- become 'cancelled' through revert() (cancelRun) or a release that lost the race with a fence,
-- so such a run was reverted even if it predates rollikey_runs.
INSERT INTO rollikey_runs (run_id)
SELECT run_id FROM rollikey_airlock_queue WHERE status = 'cancelled'
UNION
SELECT run_id FROM rollikey_slack_queue WHERE status = 'cancelled'
ON CONFLICT DO NOTHING;

-- The backend ('bot' | 'webhook' | 'sink') that actually delivered a released airlock post:
-- revert() retracts it through exactly that backend, never whatever is configured at revert time.
ALTER TABLE rollikey_slack_queue ADD COLUMN IF NOT EXISTS delivery_backend TEXT;

-- The local Slack sink is idempotent per direct-post snapshot / airlock queue entry: a retry after a
-- lost reply (the insert committed, the response never arrived) returns the same stored message.
ALTER TABLE rollikey_slack_sink ADD COLUMN IF NOT EXISTS dedup_key TEXT UNIQUE;

-- pg.* snapshots record format_type() of every column, so a restore fails closed (schema_drift)
-- when a column was narrowed or retyped after the snapshot (e.g. numeric(6,2) -> numeric(6,1)).
ALTER TABLE rollikey_snapshots ADD COLUMN IF NOT EXISTS column_types JSONB;
