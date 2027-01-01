CREATE TABLE IF NOT EXISTS connections (
  id INTEGER PRIMARY KEY CHECK(id BETWEEN 1 AND 3),
  source_id INTEGER, source_title TEXT,
  destination_id INTEGER, destination_title TEXT,
  interval_minutes INTEGER NOT NULL DEFAULT 180,
  batch_size INTEGER NOT NULL DEFAULT 5,
  next_run INTEGER NOT NULL DEFAULT 0,
  paused INTEGER NOT NULL DEFAULT 1,
  enabled INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  created_at INTEGER NOT NULL DEFAULT (unixepoch()),
  updated_at INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE TABLE IF NOT EXISTS queue (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  connection_id INTEGER NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
  source_message_id INTEGER NOT NULL,
  media_group_id TEXT,
  status TEXT NOT NULL DEFAULT 'queued',
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  added_at INTEGER NOT NULL DEFAULT (unixepoch()),
  posted_at INTEGER,
  UNIQUE(connection_id, source_message_id)
);
CREATE TABLE IF NOT EXISTS posting_history (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  connection_id INTEGER NOT NULL,
  source_message_ids TEXT NOT NULL,
  destination_message_ids TEXT,
  result TEXT NOT NULL,
  error TEXT,
  posted_at INTEGER NOT NULL DEFAULT (unixepoch())
);
