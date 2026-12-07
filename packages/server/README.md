# @rollikey/mcp

Rollikey MCP proxy: blast-radius gate, 60-second staging airlock and deterministic LIFO revert for AI agent actions.

```bash
npx -y @rollikey/mcp   # MCP over stdio; needs DATABASE_URL / REDIS_URL
```

v0.2.4 serves 15 annotated MCP tools with `outputSchema` (`rollikey_db_insert`, `rollikey_db_update`, `rollikey_db_delete`,
`rollikey_stripe_authorize_hold`, `rollikey_stripe_capture_holds`, `rollikey_stripe_refund`, `rollikey_s3_put_object`,
`rollikey_s3_delete_objects`, `rollikey_github_create_item`, `rollikey_github_update_items`, `rollikey_slack_post`,
`rollikey_slack_edit_message`, `rollikey_send_email`, `rollikey_get_run`, `rollikey_revert`), the guided prompts
`audit_before_capture` and `recover_drifted_run`, and the resource `rollikey://runs/{runId}`.

Pair it with the typed client: `npm install @rollikey/sdk`. Full docs: https://github.com/rollikey/rollikey

Licensed under FSL-1.1-MIT (see LICENSE). Copyright Rollikey
