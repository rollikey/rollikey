-- v0.1.1 hardening: run fencing, durable one-shot compensation attempts,
-- 'reverting' claim status, delivery timestamps for airlock in-flight reporting.

-- A run listed here has been (or is being) reverted. Every later mutation, airlock
-- enqueue and airlock release for that run is refused.
CREATE TABLE IF NOT EXISTS rollikey_runs (
  run_id    TEXT        PRIMARY KEY,
  fenced_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per compensating money movement (e.g. an off-session re-charge that undoes a
-- refund). Claimed with INSERT ... ON CONFLICT DO NOTHING before the external call, so a
-- crash or a retry after Stripe's 24h idempotency window can never charge twice.
CREATE TABLE IF NOT EXISTS rollikey_compensation_attempts (
  snapshot_id BIGINT      PRIMARY KEY REFERENCES rollikey_snapshots(id) ON DELETE CASCADE,
  provider_id TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE rollikey_snapshots DROP CONSTRAINT IF EXISTS rollikey_snapshots_status_check;
ALTER TABLE rollikey_snapshots ADD CONSTRAINT rollikey_snapshots_status_check CHECK (status IN (
  'pending', 'applied', 'blocked', 'failed', 'reverting', 'reverted', 'revert_failed'));

ALTER TABLE rollikey_snapshots DROP CONSTRAINT IF EXISTS rollikey_snapshots_action_type_check;
ALTER TABLE rollikey_snapshots ADD CONSTRAINT rollikey_snapshots_action_type_check CHECK (action_type IN (
  'pg.update', 'pg.delete', 'stripe.refund', 'stripe.authorize_hold',
  's3.put', 's3.delete', 's3.acl',
  'github.issue_update', 'github.pr_update', 'github.branch_delete',
  'slack.post', 'slack.archive'));

-- When a row entered 'releasing' (so a stuck in-flight delivery can be detected), and the
-- channel ID Slack returned for the post (used to retract it).
ALTER TABLE rollikey_airlock_queue ADD COLUMN IF NOT EXISTS releasing_at TIMESTAMPTZ;
ALTER TABLE rollikey_slack_queue ADD COLUMN IF NOT EXISTS releasing_at TIMESTAMPTZ;
ALTER TABLE rollikey_slack_queue ADD COLUMN IF NOT EXISTS message_channel TEXT;
