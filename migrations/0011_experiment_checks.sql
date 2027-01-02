-- What an experiment finds out about each answer by plain code: a list of {config, kind}.
ALTER TABLE saga_experiment ADD COLUMN checks TEXT NOT NULL DEFAULT '[]';
