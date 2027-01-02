-- Whom an item that somebody sent is about: a hash with the secret of its dataset, and never what was sent. It is empty without one,
-- and for an item that was made from a trace: its person is the user of the trace, which is asked when the item is read.
ALTER TABLE {saga}.dataset_item ADD COLUMN IF NOT EXISTS person String;
