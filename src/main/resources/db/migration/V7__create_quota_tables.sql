CREATE TABLE group_storage_quota (
    group_id             UUID        PRIMARY KEY,
    quota_bytes          BIGINT      NOT NULL CHECK (quota_bytes >= 0),
    reserved_bytes       BIGINT      NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
    raw_used_bytes       BIGINT      NOT NULL DEFAULT 0 CHECK (raw_used_bytes >= 0),
    processed_used_bytes BIGINT      NOT NULL DEFAULT 0 CHECK (processed_used_bytes >= 0),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_group_storage_quota_within_limit
        CHECK (raw_used_bytes + reserved_bytes <= quota_bytes)
);

CREATE TABLE quota_ledger (
    ledger_id             UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key       VARCHAR(160) NOT NULL UNIQUE,
    group_id              UUID         NOT NULL,
    upload_id             UUID         REFERENCES storage_objects(upload_id),
    delta_reserved_bytes  BIGINT       NOT NULL DEFAULT 0,
    delta_raw_used_bytes  BIGINT       NOT NULL DEFAULT 0,
    delta_processed_bytes BIGINT       NOT NULL DEFAULT 0,
    reason                VARCHAR(32)  NOT NULL
                              CHECK (reason IN (
                                  'UPLOAD_RESERVE',
                                  'UPLOAD_COMMIT',
                                  'UPLOAD_RELEASE',
                                  'DERIVED_SET',
                                  'MEDIA_DELETE',
                                  'LIBRARY_DELETE',
                                  'GROUP_DELETE',
                                  'ADMIN_ADJUST'
                              )),
    created_at            TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX idx_quota_ledger_group_created_at
    ON quota_ledger (group_id, created_at);

CREATE INDEX idx_storage_objects_group_committed_user
    ON storage_objects (group_id, user_id)
    WHERE status = 'COMMITTED';
