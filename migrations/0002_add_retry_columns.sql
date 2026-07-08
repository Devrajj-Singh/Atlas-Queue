ALTER TABLE tasks
    ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0,
    -- Store the retry budget on each row so the policy chosen at submission
    -- remains stable even if the handler configuration changes later.
    ADD COLUMN max_retries INTEGER NOT NULL DEFAULT 3,
    ADD COLUMN next_attempt_at TIMESTAMPTZ;

ALTER TABLE tasks
    DROP CONSTRAINT valid_status;

ALTER TABLE tasks
    ADD CONSTRAINT valid_status CHECK (
        status IN ('pending', 'running', 'completed', 'failed', 'dead_lettered')
    );

DROP INDEX idx_tasks_dequeue;

CREATE INDEX idx_tasks_dequeue ON tasks (status, next_attempt_at, created_at)
    WHERE status IN ('pending', 'running');
