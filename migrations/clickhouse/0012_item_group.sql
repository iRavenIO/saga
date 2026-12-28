-- The group of an item, a hash by which a dataset is cut into parts. It is empty in rows from before, until the evals
-- service has filled it in.
ALTER TABLE {saga}.dataset_item ADD COLUMN IF NOT EXISTS item_group String;
