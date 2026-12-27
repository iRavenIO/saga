-- Which application wrote a score for its user (41-saga-build.md section 7). It is empty for a member, a user's own
-- token, a key and a judge, and in every row from before.
ALTER TABLE {saga}.score ADD COLUMN IF NOT EXISTS app LowCardinality(String);
