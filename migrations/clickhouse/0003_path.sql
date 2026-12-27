-- What the path of a call needs (41-saga-build.md section 2). A row written before holds the empty values,
-- which read as unknown.
ALTER TABLE {saga}.span
  ADD COLUMN IF NOT EXISTS held_credits UInt64, ADD COLUMN IF NOT EXISTS ceiling_kind LowCardinality(String),
  ADD COLUMN IF NOT EXISTS ceiling_window LowCardinality(String), ADD COLUMN IF NOT EXISTS withheld UInt8,
  ADD COLUMN IF NOT EXISTS stands_for UInt32;
-- +next
CREATE OR REPLACE VIEW {saga}.span_facts DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT
  tenant, trace, span, parent, session, kind, name, source, at, ms, first_ms, status, code, user, groups,
  key, client, caller, model_name, model, provider, route, door, rule, policy, cached, stream, tries, guards,
  prompt_name, prompt_version, input_token, cached_input_token, cache_write_token, output_token,
  reasoning_token, image, audio_second, video_second, character, request, credits, guard_credits, tags, meta,
  cut, level, written_at, content_until, row_until, held_credits, ceiling_kind, ceiling_window, withheld, stands_for
FROM {saga}.span;
-- +next
-- codes are those of the steps that failed. The call_ columns are of one call of the trace; call_source is
-- empty when there is none. A guard is "stage:action:verdict".
ALTER TABLE {saga}.trace
  ADD COLUMN IF NOT EXISTS codes Array(String), ADD COLUMN IF NOT EXISTS call_source LowCardinality(String),
  ADD COLUMN IF NOT EXISTS call_code String, ADD COLUMN IF NOT EXISTS call_rule String,
  ADD COLUMN IF NOT EXISTS call_cached UInt8, ADD COLUMN IF NOT EXISTS call_tries UInt32,
  ADD COLUMN IF NOT EXISTS call_guards Array(String), ADD COLUMN IF NOT EXISTS call_ceiling_kind LowCardinality(String),
  ADD COLUMN IF NOT EXISTS call_ceiling_window LowCardinality(String), ADD COLUMN IF NOT EXISTS call_held UInt64,
  ADD COLUMN IF NOT EXISTS stands_for UInt32;
