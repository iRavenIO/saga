-- How many items an experiment left out: with a system text of its own, a chat that is longer than one question.
ALTER TABLE saga_experiment ADD COLUMN skipped INTEGER NOT NULL DEFAULT 0;
