CREATE TABLE IF NOT EXISTS stats_cache (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('login', 'view', 'purchase')),
    count BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (window_start, window_end, action)
);

CREATE INDEX IF NOT EXISTS idx_stats_cache_window
ON stats_cache (window_start, window_end);