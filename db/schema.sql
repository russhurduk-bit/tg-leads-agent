-- Schema for the TG leads store (created automatically by monitor.py::init_db,
-- provided here for reference and manual bootstrapping).

CREATE TABLE IF NOT EXISTS posts (
    id         TEXT PRIMARY KEY,   -- "<channel>_<msg_id>"
    channel    TEXT,               -- source channel username
    text       TEXT,               -- post text (truncated to 2000 chars)
    score      INTEGER,            -- computed relevance score
    reasons    TEXT,               -- JSON array of scoring reasons
    msg_date   TEXT,               -- ISO timestamp of the original message
    alerted    INTEGER DEFAULT 0,  -- 1 once the lead has been dispatched
    created_at TEXT,               -- ISO timestamp of ingestion
    source_url TEXT DEFAULT ''     -- inline-button URL (e.g. exchange project link)
);

CREATE TABLE IF NOT EXISTS channel_state (
    channel     TEXT PRIMARY KEY,
    last_msg_id INTEGER DEFAULT 0  -- highest message id already processed
);
