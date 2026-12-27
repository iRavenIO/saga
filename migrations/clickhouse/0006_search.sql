-- One index over the words of both sides of a span (41-saga-build.md section 2). A word of a search may be in either
-- side, and the store could use neither of the two indexes of 0001 for that: they left nothing out. The expression is
-- that of internal/chq/words.go, letter for letter, or the store does not use the index.
ALTER TABLE {saga}.span ADD INDEX IF NOT EXISTS ix_text replaceAll(lowerUTF8(replaceRegexpAll(replaceAll(replaceAll(normalizeUTF8NFC(toValidUTF8(concat(input, ' ', output))), '\xE2\x80\x8C', ''), '\xE2\x80\x8D', ''), '([^\\x00-\\x7F\\p{L}\\p{M}\\p{Nd}]|[\\x{FE00}-\\x{FE0F}\\x{20D0}-\\x{20FF}])+', ' ')), 'ς', 'σ') TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 1 SETTINGS lock_acquire_timeout = 30;
-- +next
-- To drop an index is a mutation, which comes after the merges that run. Nothing here waits for it: system.mutations
-- says when it is done.
ALTER TABLE {saga}.span DROP INDEX IF EXISTS ix_in, DROP INDEX IF EXISTS ix_out SETTINGS alter_sync = 0, mutations_sync = 0, lock_acquire_timeout = 30;
-- +next
-- The index of the rows that are there already. The store makes it in the background and reads the content of all of
-- them once. Until then those rows are found without it, only slower.
ALTER TABLE {saga}.span MATERIALIZE INDEX IF EXISTS ix_text SETTINGS alter_sync = 0, mutations_sync = 0, lock_acquire_timeout = 30;
