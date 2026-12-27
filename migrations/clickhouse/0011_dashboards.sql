-- A call that was written twice is one call for the reader of the view too. FINAL on a view is not passed on to its
-- table, so the view asks for it itself. The columns are those of 0003.
CREATE OR REPLACE VIEW {saga}.span_facts DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT
  tenant, trace, span, parent, session, kind, name, source, at, ms, first_ms, status, code, user, groups,
  key, client, caller, model_name, model, provider, route, door, rule, policy, cached, stream, tries, guards,
  prompt_name, prompt_version, input_token, cached_input_token, cache_write_token, output_token,
  reasoning_token, image, audio_second, video_second, character, request, credits, guard_credits, tags, meta,
  cut, level, written_at, content_until, row_until, held_credits, ceiling_kind, ceiling_window, withheld, stands_for
FROM {saga}.span FINAL;
-- +next
-- What one query of Grafana's user may take, since a member can send any query to the data source. SETTINGS
-- replaces all that was set, so all is named. Only the time may be chosen, within its bounds: 0 would be none. Grafana's
-- driver sends its own limit, five seconds over the data source's, which a person may raise.
ALTER USER {odin}_grafana SETTINGS readonly = 1,
  max_execution_time = 30 MIN 1 MAX 90 CHANGEABLE_IN_READONLY,
  max_memory_usage = 1073741824 CONST,
  max_threads = 4 CONST,
  max_concurrent_queries_for_user = 8 CONST,
  max_result_rows = 200000 CONST,
  result_overflow_mode = 'throw' CONST;
