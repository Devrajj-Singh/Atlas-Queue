ALTER TABLE tasks
    ADD COLUMN priority SMALLINT NOT NULL DEFAULT 1; -- 0=low, 1=normal, 2=high

CREATE INDEX idx_tasks_dequeue_priority
    ON tasks (priority DESC, created_at)
    WHERE status = ANY (ARRAY['pending', 'running']);