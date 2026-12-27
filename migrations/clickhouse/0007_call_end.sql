-- The calls of the last days in the order in which they ended, for the alert rules (41-saga-build.md section 6.3).
-- saga.span is in the order of the traces, whose ids are random, so a rule over some minutes would read the month. No
-- content, person or session is in here. A row goes three days after its end at the latest: no window is that old.
CREATE TABLE IF NOT EXISTS {saga}.call_end (
  tenant String, ended DateTime64(3,'UTC'), trace String, span String,
  name String, model LowCardinality(String), provider LowCardinality(String), tags Map(String,String),
  status LowCardinality(String), ms UInt32, first_ms UInt32, credits UInt64, guard_credits UInt64,
  written_at DateTime64(3,'UTC'), row_until DateTime
) ENGINE = ReplacingMergeTree(written_at) PARTITION BY toYYYYMMDD(ended) ORDER BY (tenant, ended, trace, span)
  TTL toDateTime(ended) + INTERVAL 2 DAY SETTINGS ttl_only_drop_parts = 1;
-- +next
-- The store fills it with each insert into span, whichever version of Saga sends that. Older calls stay out, so an
-- insert of many months makes no part for each of their days.
CREATE MATERIALIZED VIEW IF NOT EXISTS {saga}.call_end_fill TO {saga}.call_end DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT
  tenant, at + toIntervalMillisecond(ms) AS ended, trace, span, name, model, provider, tags, status, ms, first_ms,
  credits, guard_credits, written_at, row_until
FROM {saga}.span WHERE kind = 'call' AND ended > now() - INTERVAL 2 DAY;
-- +next
-- The calls that are there already. One that comes in at the same time is written by both and counts once.
INSERT INTO {saga}.call_end
  (tenant, ended, trace, span, name, model, provider, tags, status, ms, first_ms, credits, guard_credits, written_at, row_until)
SELECT tenant, at + toIntervalMillisecond(ms) AS ended, trace, span, name, model, provider, tags, status, ms, first_ms,
  credits, guard_credits, written_at, row_until
FROM {saga}.span WHERE kind = 'call' AND at > now() - INTERVAL 3 DAY AND ended > now() - INTERVAL 2 DAY;
