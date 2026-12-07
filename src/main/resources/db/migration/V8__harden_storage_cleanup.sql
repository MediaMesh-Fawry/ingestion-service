ALTER TABLE storage_cleanup
    ADD COLUMN status VARCHAR(12) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'DEAD')),
    ADD COLUMN last_error TEXT,
    ADD COLUMN cursor TEXT;

DROP INDEX IF EXISTS idx_storage_cleanup_due;
CREATE INDEX idx_storage_cleanup_due
    ON storage_cleanup (run_after)
    WHERE status = 'PENDING';
