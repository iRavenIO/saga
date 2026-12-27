-- The traces that show a file are asked for by the file's address (internal/chq/whose.go), with two seconds to
-- answer. Without an index a large store is read from end to end.
ALTER TABLE {saga}.span ADD INDEX IF NOT EXISTS ix_media media TYPE bloom_filter(0.01) GRANULARITY 1 SETTINGS lock_acquire_timeout = 30;
-- +next
-- The index of the rows that are there already, made in the background.
ALTER TABLE {saga}.span MATERIALIZE INDEX IF EXISTS ix_media SETTINGS alter_sync = 0, mutations_sync = 0, lock_acquire_timeout = 30;
