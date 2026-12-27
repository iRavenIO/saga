-- What review queues, judges and datasets need (41-saga-build.md sections 7 and 9).
-- An item keeps the version it came with when it is removed. ClickHouse merges the two rows into the later one, and
-- without this nobody could say of an old version of the dataset whether the item was in it.
ALTER TABLE {saga}.dataset_item ADD COLUMN IF NOT EXISTS added UInt32 DEFAULT version;
-- +next
-- Queues and judges ask each minute for what was written since they last looked. Old parts hold only old times, so this
-- leaves them out.
ALTER TABLE {saga}.span ADD INDEX IF NOT EXISTS ix_written written_at TYPE minmax GRANULARITY 1 SETTINGS lock_acquire_timeout = 30;
-- +next
ALTER TABLE {saga}.span MATERIALIZE INDEX IF EXISTS ix_written SETTINGS alter_sync = 0, mutations_sync = 0, lock_acquire_timeout = 30;
-- +next
ALTER TABLE {saga}.trace ADD INDEX IF NOT EXISTS ix_written written_at TYPE minmax GRANULARITY 1 SETTINGS lock_acquire_timeout = 30;
-- +next
ALTER TABLE {saga}.trace MATERIALIZE INDEX IF EXISTS ix_written SETTINGS alter_sync = 0, mutations_sync = 0, lock_acquire_timeout = 30;
