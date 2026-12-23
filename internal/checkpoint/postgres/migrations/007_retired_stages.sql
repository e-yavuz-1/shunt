ALTER TABLE shunt_queue_state
    ADD COLUMN IF NOT EXISTS retired_stages jsonb NOT NULL DEFAULT '[]';
