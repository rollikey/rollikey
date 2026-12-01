-- v0.1.2 polish: fence every run that was reverted (or partially reverted) before
-- rollikey_runs existed, so late side effects and new mutations in those runs are refused.
INSERT INTO rollikey_runs (run_id)
SELECT DISTINCT run_id
  FROM rollikey_snapshots
 WHERE status IN ('reverted', 'reverting', 'revert_failed')
ON CONFLICT DO NOTHING;

-- 'email.send' rows record airlock emails refused by a per-run cap (ROLLIKEY_MAX_RUN_*), so every
-- blocked attempt carries a ledger seq + snapshot id like the other connectors. Only ever 'blocked'.
ALTER TABLE rollikey_snapshots DROP CONSTRAINT IF EXISTS rollikey_snapshots_action_type_check;
ALTER TABLE rollikey_snapshots ADD CONSTRAINT rollikey_snapshots_action_type_check CHECK (action_type IN (
  'pg.update', 'pg.delete', 'stripe.refund', 'stripe.authorize_hold',
  's3.put', 's3.delete', 's3.acl',
  'github.issue_update', 'github.pr_update', 'github.branch_delete',
  'slack.post', 'slack.archive', 'email.send'));
