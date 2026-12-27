-- What the judgements of an alert rule have come to (41-saga-build.md section 6.3). Times are in milliseconds, and 0
-- is never. A rule from before has the defaults: it is judged as a new one.
ALTER TABLE saga_alert_rule ADD COLUMN for_minutes INTEGER NOT NULL DEFAULT 2;
ALTER TABLE saga_alert_rule ADD COLUMN result TEXT NOT NULL DEFAULT '';
ALTER TABLE saga_alert_rule ADD COLUMN value REAL;
ALTER TABLE saga_alert_rule ADD COLUMN judged_to INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_alert_rule ADD COLUMN since INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_alert_rule ADD COLUMN skipped INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_alert_rule ADD COLUMN told_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_alert_rule ADD COLUMN failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_alert_rule ADD COLUMN next_at INTEGER NOT NULL DEFAULT 0;
-- Why the rule cannot be judged now, and empty when it can.
ALTER TABLE saga_alert_rule ADD COLUMN fault TEXT NOT NULL DEFAULT '';

-- Which copy does a work that only one may do, until when, and a number that grows with each new holder. A write of
-- the holder asks for its number in the same statement, so one that lost the lease writes nothing.
CREATE TABLE saga_lease (name TEXT NOT NULL, holder TEXT NOT NULL, fence INTEGER NOT NULL, until INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (tenant_id, name)) STRICT;

-- What is still to be told of the rules, in the order of seq. A row goes when the queue has taken it.
CREATE TABLE saga_alert_news (seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, rule TEXT NOT NULL,
  what TEXT NOT NULL CHECK (what IN ('raised','cleared','created','changed','deleted','not_judged')), severity TEXT NOT NULL DEFAULT '', data TEXT NOT NULL,
  actor_kind TEXT NOT NULL DEFAULT '', actor_id TEXT NOT NULL DEFAULT '',
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
CREATE INDEX saga_alert_news_rule ON saga_alert_news (rule, seq);
