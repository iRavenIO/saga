-- The users who were deleted and are not yet gone from Saga. A row is written before the message is taken and goes
-- when all is done, so that no table keeps the id. items are the dataset items made from the user's spans, sent the
-- marks of the mutations of the round under way and written_to the time of writing up to which it empties, reached how far a try ever got, and hashes the files that those spans named. Times are in milliseconds,
-- and a cleaned_at of 0 is never.
CREATE TABLE saga_deleted_user (user_id TEXT NOT NULL, deleted_at INTEGER NOT NULL, cleaned_at INTEGER NOT NULL DEFAULT 0,
  tries INTEGER NOT NULL DEFAULT 0, next_at INTEGER NOT NULL DEFAULT 0, sent TEXT NOT NULL DEFAULT '[]', written_to INTEGER NOT NULL DEFAULT 0, reached INTEGER NOT NULL DEFAULT 0, items TEXT NOT NULL DEFAULT '[]',
  hashes TEXT NOT NULL DEFAULT '[]', tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, user_id)) STRICT;

-- The files that nothing named any more, and since when. The object goes when that has lasted longer than the queue
-- keeps a message.
CREATE TABLE saga_file_gone (sha TEXT NOT NULL, marked_at INTEGER NOT NULL, tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, sha)) STRICT;

-- The traces of a deleted user, until the second look is done: their rows are made again, and in those that were the
-- user's own, spans without a user that arrive later are emptied.
CREATE TABLE saga_deleted_trace (user_id TEXT NOT NULL, trace TEXT NOT NULL, owned INTEGER NOT NULL, tenant_id TEXT NOT NULL,
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, user_id, trace)) STRICT;
