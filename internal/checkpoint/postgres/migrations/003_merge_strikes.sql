ALTER TABLE shunt_queue_state
    ADD COLUMN IF NOT EXISTS merge_strikes jsonb NOT NULL DEFAULT '{}';
