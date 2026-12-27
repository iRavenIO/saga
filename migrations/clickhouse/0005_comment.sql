-- The latest end a comment may have, whatever content comes to its trace: when it was given and the days of content.
-- comment_until is moved up and down below it as spans arrive (41-saga-build.md section 10).
ALTER TABLE {saga}.score ADD COLUMN IF NOT EXISTS comment_most DateTime DEFAULT comment_until;
-- +next
-- A comment is not shown after comment_until. Its text stays at least a day after it was given, so that spans in any
-- order, of which the queue keeps none longer than a day, do not lose it. A row that was replaced keeps its own text
-- until the store merges the two, or until its own end, which is comment_most at the latest.
ALTER TABLE {saga}.score MODIFY COLUMN comment String TTL greatest(comment_until, toDateTime(at + INTERVAL 1 DAY));
