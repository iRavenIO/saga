-- The read-only user for Grafana (41-saga-build.md section 2). It is made unable to sign in; the program gives
-- it the password of the setting saga.grafana.clickhouse_password. It is granted what it may read and nothing
-- else, so a table or column made later is closed to it.
CREATE USER IF NOT EXISTS {odin}_grafana IDENTIFIED WITH no_authentication;
-- +next
-- It may change no setting of its queries. With additional_table_filters a reader could otherwise filter on a
-- column it may not read, and learn its contents. The time limit is the one setting Grafana has to send.
ALTER USER {odin}_grafana SETTINGS readonly = 1, max_execution_time CHANGEABLE_IN_READONLY;
-- +next
GRANT SELECT ON {saga}.span_facts TO {odin}_grafana;
-- +next
GRANT SELECT ON {saga}.trace TO {odin}_grafana;
-- +next
GRANT SELECT ON {huginn}.usage TO {odin}_grafana;
-- +next
GRANT SELECT ON {odin}.event TO {odin}_grafana;
-- +next
GRANT SELECT(tenant, id, trace, span, config, name, value_number, value_text, source, author, judge, at, removed)
  ON {saga}.score TO {odin}_grafana;
