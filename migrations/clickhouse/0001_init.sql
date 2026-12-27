-- The tables of Saga in the trace store (41-saga-build.md section 2).
CREATE TABLE IF NOT EXISTS {saga}.span (
  tenant String, trace String, span String, parent String, session String,
  kind LowCardinality(String), name String, source LowCardinality(String),
  at DateTime64(3,'UTC'), ms UInt32, first_ms UInt32, status LowCardinality(String), code LowCardinality(String),
  user String, groups Array(String), key String, client String, caller LowCardinality(String),
  model_name LowCardinality(String), model LowCardinality(String), provider LowCardinality(String), route String,
  door LowCardinality(String), rule String, policy LowCardinality(String), cached UInt8, stream UInt8,
  tries String, guards String, prompt_name String, prompt_version UInt32,
  input_token UInt64, cached_input_token UInt64, cache_write_token UInt64, output_token UInt64, reasoning_token UInt64,
  image UInt32, audio_second Float32, video_second Float32, character UInt64, request UInt32,
  credits UInt64, guard_credits UInt64,
  tags Map(String,String), meta Map(String,String),
  input String TTL toDateTime(content_until), output String TTL toDateTime(content_until),
  media Array(String) TTL toDateTime(content_until), cut Array(String),
  level LowCardinality(String), written_at DateTime64(3,'UTC'), content_until DateTime, row_until DateTime,
  INDEX ix_in lower(input) TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 4,
  INDEX ix_out lower(output) TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 4
) ENGINE = ReplacingMergeTree(written_at) PARTITION BY toYYYYMM(at) ORDER BY (trace, span) TTL row_until;
-- +next
-- The columns are named, so that a column added to span later is not in the view until it is written here.
-- The view reads with the rights of its maker, so its reader needs no right on span.
CREATE VIEW IF NOT EXISTS {saga}.span_facts DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT
  tenant, trace, span, parent, session, kind, name, source, at, ms, first_ms, status, code, user, groups,
  key, client, caller, model_name, model, provider, route, door, rule, policy, cached, stream, tries, guards,
  prompt_name, prompt_version, input_token, cached_input_token, cache_write_token, output_token,
  reasoning_token, image, audio_second, video_second, character, request, credits, guard_credits, tags, meta,
  cut, level, written_at, content_until, row_until
FROM {saga}.span;
-- +next
CREATE TABLE IF NOT EXISTS {saga}.trace (
  tenant String, trace String, first_at DateTime64(3,'UTC'), last_at DateTime64(3,'UTC'), root_name String, root_kind LowCardinality(String),
  user String, session String, spans UInt32, calls UInt32, errors UInt32, ms UInt32,
  input_token UInt64, output_token UInt64, credits UInt64,
  names Array(String), models Array(String), providers Array(String), tags Map(String,String),
  written_at DateTime64(3,'UTC'), row_until DateTime,
  INDEX ix_first first_at TYPE minmax GRANULARITY 1
) ENGINE = ReplacingMergeTree(written_at) ORDER BY trace TTL row_until;
-- +next
CREATE TABLE IF NOT EXISTS {saga}.score (
  tenant String, id String, trace String, span String, config String, name LowCardinality(String),
  value_number Float64, value_text String, source LowCardinality(String), author String, judge String, comment String,
  at DateTime64(3,'UTC'), removed UInt8
) ENGINE = ReplacingMergeTree(at) ORDER BY (trace, id);
-- +next
CREATE TABLE IF NOT EXISTS {saga}.media (sha String, type LowCardinality(String), bytes UInt64, until DateTime)
  ENGINE = ReplacingMergeTree ORDER BY (sha, until);
-- +next
CREATE TABLE IF NOT EXISTS {saga}.dataset_item (
  tenant String, dataset String, item String, version UInt32, input String, expected String, meta String,
  from_trace String, from_span String, added_at DateTime64(3,'UTC'), removed_at Nullable(DateTime64(3,'UTC'))
) ENGINE = ReplacingMergeTree(version) ORDER BY (dataset, item);
-- +next
CREATE TABLE IF NOT EXISTS {saga}.experiment_row (
  tenant String, experiment String, item String, trace String, output String, ms UInt32, credits UInt64, error String, at DateTime64(3,'UTC')
) ENGINE = ReplacingMergeTree(at) ORDER BY (experiment, item);
