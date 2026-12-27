-- The tables of Saga (41-saga-build.md section 3). Every table carries the tenant and when a row was made and
-- last written. A table changed with PATCH also carries the version of the row.

CREATE TABLE saga_mask (id TEXT PRIMARY KEY, position INTEGER NOT NULL UNIQUE, detector TEXT NOT NULL, config TEXT NOT NULL DEFAULT '{}', enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE saga_view (id TEXT PRIMARY KEY, name TEXT NOT NULL, owner TEXT NOT NULL, shared INTEGER NOT NULL DEFAULT 0, page TEXT NOT NULL, filter TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;

CREATE TABLE saga_alert_rule (id TEXT PRIMARY KEY, title TEXT NOT NULL, measure TEXT NOT NULL, filter TEXT NOT NULL DEFAULT '{}', window_minutes INTEGER NOT NULL,
  op TEXT NOT NULL CHECK (op IN ('above','below')), threshold REAL NOT NULL, severity TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1, firing INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE saga_score_config (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, type TEXT NOT NULL CHECK (type IN ('number','category','boolean')),
  min REAL, max REAL, categories TEXT NOT NULL DEFAULT '[]', description TEXT NOT NULL DEFAULT '',
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE saga_review_queue (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, configs TEXT NOT NULL, filter TEXT NOT NULL DEFAULT '{}', sample_percent INTEGER NOT NULL DEFAULT 100, position INTEGER NOT NULL DEFAULT 0, enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE saga_review_item (id TEXT PRIMARY KEY, queue TEXT NOT NULL, trace TEXT NOT NULL, span TEXT NOT NULL DEFAULT '',
  state TEXT NOT NULL CHECK (state IN ('open','done','skipped')), assignee TEXT, claimed_at INTEGER, done_by TEXT, done_at INTEGER,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  UNIQUE (queue, trace, span)) STRICT;

CREATE INDEX saga_review_item_open ON saga_review_item (queue, state, id);

CREATE TABLE saga_dataset (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, description TEXT NOT NULL DEFAULT '', item_version INTEGER NOT NULL DEFAULT 0, items INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE saga_experiment (id TEXT PRIMARY KEY, name TEXT NOT NULL, dataset TEXT NOT NULL, dataset_version INTEGER NOT NULL, target TEXT NOT NULL, settings TEXT NOT NULL DEFAULT '{}',
  judges TEXT NOT NULL DEFAULT '[]', state TEXT NOT NULL CHECK (state IN ('queued','running','stopped','finished','failed')), total INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0, made_by TEXT NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;

CREATE TABLE saga_judge (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, model_name TEXT NOT NULL, instruction TEXT NOT NULL, config TEXT NOT NULL, filter TEXT NOT NULL DEFAULT '{}',
  sample_percent INTEGER NOT NULL DEFAULT 100, enabled INTEGER NOT NULL DEFAULT 0, paused_until INTEGER,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE saga_prompt (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, kind TEXT NOT NULL CHECK (kind IN ('text','chat')),
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;

CREATE TABLE saga_prompt_version (prompt TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, variables TEXT NOT NULL, config TEXT NOT NULL DEFAULT '{}', note TEXT NOT NULL DEFAULT '', made_by TEXT NOT NULL, made_at INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  PRIMARY KEY (prompt, version)) STRICT;

CREATE TABLE saga_prompt_label (prompt TEXT NOT NULL, label TEXT NOT NULL, version INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
  PRIMARY KEY (prompt, label)) STRICT;

CREATE TABLE saga_export (id TEXT PRIMARY KEY, made_by TEXT NOT NULL, filter TEXT NOT NULL, format TEXT NOT NULL, with_content INTEGER NOT NULL, state TEXT NOT NULL, rows INTEGER NOT NULL DEFAULT 0, expires_at INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL) STRICT;
