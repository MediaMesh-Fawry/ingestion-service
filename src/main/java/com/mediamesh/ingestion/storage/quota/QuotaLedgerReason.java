package com.mediamesh.ingestion.storage.quota;

/**
 * Canonical reasons recorded in {@code quota_ledger}.
 */
public enum QuotaLedgerReason {
    UPLOAD_RESERVE,
    UPLOAD_COMMIT,
    UPLOAD_RELEASE,
    DERIVED_SET,
    MEDIA_DELETE,
    LIBRARY_DELETE,
    GROUP_DELETE,
    ADMIN_ADJUST
}
