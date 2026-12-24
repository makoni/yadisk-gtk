-- A running operation stays in the queue until it finishes, so that a crash or
-- a restart in the middle does not lose it.
ALTER TABLE ops_queue ADD COLUMN in_progress INTEGER NOT NULL DEFAULT 0;
