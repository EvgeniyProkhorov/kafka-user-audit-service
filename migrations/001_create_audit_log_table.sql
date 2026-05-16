CREATE TABLE IF NOT EXISTS audit_log (
    event_id UUID PRIMARY KEY,
    user_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('login', 'view', 'purchase')),
    resource_id TEXT NOT NULL,
    meta JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_log_user_timestamp
ON audit_log (user_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_log_user_action_timestamp
ON audit_log (user_id, action, occurred_at DESC);