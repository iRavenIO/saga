-- The part of a dataset that is kept aside, as {"of": 3, "take": [2]}, and empty when none is named. seen lists the parts
-- that experiments took, in the same form: it stays when an experiment is removed. {"of": 1, "take": [0]} is every item.
ALTER TABLE saga_dataset ADD COLUMN held_out TEXT NOT NULL DEFAULT '';
ALTER TABLE saga_dataset ADD COLUMN seen TEXT NOT NULL DEFAULT '[]';
UPDATE saga_dataset SET seen = '[{"of":1,"take":[0]}]' WHERE id IN (SELECT dataset FROM saga_experiment);

-- What an experiment takes: parts are those it asked for, leaves the held-out part that it goes past because it asked for
-- none, and left_out how many items that part has. held_out is 1 when it takes exactly the held-out part.
ALTER TABLE saga_experiment ADD COLUMN parts TEXT NOT NULL DEFAULT '';
ALTER TABLE saga_experiment ADD COLUMN leaves TEXT NOT NULL DEFAULT '';
ALTER TABLE saga_experiment ADD COLUMN left_out INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_experiment ADD COLUMN held_out INTEGER NOT NULL DEFAULT 0;

-- A copy of release 0.6 beside a newer one knows no parts and would run the held-out part with the others.
CREATE TRIGGER saga_experiment_held_out BEFORE INSERT ON saga_experiment
WHEN NEW.parts = '' AND NEW.leaves = '' AND EXISTS (SELECT 1 FROM saga_dataset WHERE id = NEW.dataset AND held_out <> '')
BEGIN
  SELECT RAISE(ABORT, 'the dataset has a held-out part');
END;

-- Whichever copy makes an experiment, the dataset keeps what it sees. Once a part is held out this matters no more.
CREATE TRIGGER saga_experiment_seen AFTER INSERT ON saga_experiment
BEGIN
  UPDATE saga_dataset SET seen = json_insert(seen, '$[#]', json(iif(NEW.parts = '', '{"of":1,"take":[0]}', NEW.parts)))
  WHERE id = NEW.dataset AND held_out = '' AND instr(seen, iif(NEW.parts = '', '{"of":1,"take":[0]}', NEW.parts)) = 0;
END;
