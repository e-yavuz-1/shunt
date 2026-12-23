ALTER TABLE shunt_queue_state
    ADD COLUMN IF NOT EXISTS trace jsonb;
