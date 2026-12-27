-- The links that show one trace without a sign-in (41-saga-build.md section 6.4). token_hash is the SHA-256 of the secret
-- in the address, which is kept nowhere. seen_to is the newest written_at of the spans when the link was made: what was
-- written later is not shown. Times are in milliseconds, and an ended_at of 0 is a link that nobody ended. ended_with names
-- the request that ended it, so that this request finds the links that it ended.
CREATE TABLE saga_share (id TEXT PRIMARY KEY, trace TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE, content INTEGER NOT NULL, seen_to INTEGER NOT NULL,
  maker_kind TEXT NOT NULL, maker_id TEXT NOT NULL, expires_at INTEGER NOT NULL, ended_at INTEGER NOT NULL DEFAULT 0,
  ender_kind TEXT NOT NULL DEFAULT '', ender_id TEXT NOT NULL DEFAULT '', ended_with TEXT NOT NULL DEFAULT '',
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
CREATE INDEX saga_share_trace ON saga_share (tenant_id, trace);
