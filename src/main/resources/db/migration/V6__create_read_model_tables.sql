CREATE TABLE local_group_memberships (
    group_id           UUID        NOT NULL,
    user_id            UUID        NOT NULL,
    is_removed         BOOLEAN     NOT NULL DEFAULT FALSE,
    removed_at         TIMESTAMPTZ,
    source_occurred_at TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, user_id)
);

CREATE TABLE local_libraries (
    library_id         UUID        PRIMARY KEY,
    group_id           UUID        NOT NULL,
    is_deleted         BOOLEAN     NOT NULL DEFAULT FALSE,
    source_occurred_at TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_local_libraries_active_group
    ON local_libraries (group_id)
    WHERE NOT is_deleted;
