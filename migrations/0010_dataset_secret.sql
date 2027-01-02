-- The key of the hash that stands for a person in the items of a dataset, so that it says nothing in another one. It is made when it is
-- first needed, and never changes.
ALTER TABLE saga_dataset ADD COLUMN secret TEXT NOT NULL DEFAULT '';
