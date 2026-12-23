ALTER TABLE shunt_queue_state
    ADD COLUMN IF NOT EXISTS merge_labels jsonb NOT NULL DEFAULT '{}';
