-- Which request made a version of a prompt, so that one that is sent twice makes one version.
ALTER TABLE saga_prompt_version ADD COLUMN made_with TEXT NOT NULL DEFAULT '';
-- Up to which span a judge has looked: the time it was written in milliseconds, its trace and its id. 0 is from the
-- moment the judge was switched on.
ALTER TABLE saga_judge ADD COLUMN position INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_judge ADD COLUMN position_trace TEXT NOT NULL DEFAULT '';
ALTER TABLE saga_judge ADD COLUMN position_span TEXT NOT NULL DEFAULT '';
-- Why an experiment failed.
ALTER TABLE saga_experiment ADD COLUMN reason TEXT NOT NULL DEFAULT '';
