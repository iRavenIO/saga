-- Whose the trace of a span is (41-saga-build.md section 4.3): "u:" and a user, or "k:" and a key. A row written
-- before holds nothing, and then the user and key of the first row that was written count.
ALTER TABLE {saga}.span ADD COLUMN IF NOT EXISTS owner String;
-- +next
-- A comment is content and ends with the content of its trace.
ALTER TABLE {saga}.score ADD COLUMN IF NOT EXISTS comment_until DateTime DEFAULT toDateTime(at + INTERVAL 90 DAY);
-- +next
ALTER TABLE {saga}.score MODIFY COLUMN comment String TTL comment_until;
