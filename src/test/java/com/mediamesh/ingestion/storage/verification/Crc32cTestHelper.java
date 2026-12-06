package com.mediamesh.ingestion.storage.verification;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.zip.CRC32C;

/**
 * Test helper for computing Base64-encoded CRC32C checksums from raw bytes.
 */
public final class Crc32cTestHelper {

    private Crc32cTestHelper() {}

    public static String computeBase64(byte[] data) {
        CRC32C crc = new CRC32C();
        crc.update(data, 0, data.length);
        byte[] bytes = ByteBuffer.allocate(4).putInt((int) crc.getValue()).array();
        return Base64.getEncoder().encodeToString(bytes);
    }
}
