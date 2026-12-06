CREATE TABLE deleted_media_tombstones (
    media_id   UUID PRIMARY KEY,
    group_id   UUID NOT NULL,
    deleted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE deleted_library_tombstones (
    library_id UUID PRIMARY KEY,
    group_id   UUID NOT NULL,
    deleted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE deleted_group_tombstones (
    group_id   UUID PRIMARY KEY,
    deleted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE storage_objects
    ADD COLUMN processed_size_bytes BIGINT NOT NULL DEFAULT 0 CHECK (processed_size_bytes >= 0),
    ADD COLUMN last_transcode_attempt INT NOT NULL DEFAULT 0 CHECK (last_transcode_attempt >= 0);

CREATE INDEX idx_storage_objects_library_id ON storage_objects (library_id);
CREATE INDEX idx_storage_objects_group_id ON storage_objects (group_id);
