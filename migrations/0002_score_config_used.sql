-- 1 from the first score that names the config on: its type stays then (41-saga-build.md section 7).
ALTER TABLE saga_score_config ADD COLUMN scored INTEGER NOT NULL DEFAULT 0;
