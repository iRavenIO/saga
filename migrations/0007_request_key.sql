-- The Idempotency-Keys of requests, as odin/pkg/once has them: hashes of the caller, the key and the request, the id of
-- what the request made, and its answer. A row lives 24 hours.
CREATE TABLE saga_request_key (
  place TEXT PRIMARY KEY, user TEXT NOT NULL, request TEXT NOT NULL,
  run TEXT NOT NULL, claimed_until INTEGER NOT NULL,
  made TEXT NOT NULL DEFAULT '', answer TEXT, ends_at INTEGER NOT NULL
) STRICT;
CREATE INDEX saga_request_key_end ON saga_request_key (ends_at);
CREATE INDEX saga_request_key_user ON saga_request_key (user) WHERE user <> '';

-- One write of items to a dataset, and the version it took. The items are in the trace store, so they cannot be in one
-- transaction with the key of their request. The key names this row, and from its id come the ids of the items: a
-- repeated request writes the same items again. A row goes after two days, once no key names it.
CREATE TABLE saga_dataset_write (id TEXT PRIMARY KEY, dataset TEXT NOT NULL, version INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
