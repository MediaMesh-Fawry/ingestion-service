package com.mediamesh.ingestion.common.web;

import java.io.IOException;

/**
 * Raised when an HTTP request body exceeds the configured maximum size.
 * Extends {@link IOException} so it can be thrown from a wrapped request input stream.
 */
public class RequestBodyTooLargeException extends IOException {

    private final long maxBytes;

    public RequestBodyTooLargeException(long maxBytes) {
        super("Request body exceeds the maximum allowed size of " + maxBytes + " bytes");
        this.maxBytes = maxBytes;
    }

    public long getMaxBytes() {
        return maxBytes;
    }
}
