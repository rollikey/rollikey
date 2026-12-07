-- v0.2.0: reversible create lifecycles (db.insert, github.create_item) and Slack message edits.
ALTER TABLE rollikey_snapshots DROP CONSTRAINT IF EXISTS rollikey_snapshots_action_type_check;
ALTER TABLE rollikey_snapshots ADD CONSTRAINT rollikey_snapshots_action_type_check CHECK (action_type IN (
  'pg.update', 'pg.delete', 'db.insert', 'stripe.refund', 'stripe.authorize_hold',
  's3.put', 's3.delete', 's3.acl',
  'github.issue_update', 'github.pr_update', 'github.branch_delete', 'github.create_item',
  'slack.post', 'slack.archive', 'slack.edit_message', 'email.send'));

-- Offline GitHub sandbox: a pull request can be merged, which a revert can never undo by closing it.
ALTER TABLE sandbox_gh_items ADD COLUMN IF NOT EXISTS merged BOOLEAN NOT NULL DEFAULT false;
