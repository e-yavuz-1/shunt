ALTER TABLE shunt_queue_state
    ADD COLUMN IF NOT EXISTS pending_heads jsonb NOT NULL DEFAULT '{}';
