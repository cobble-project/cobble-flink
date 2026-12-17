package io.cobble.flink.state;

import java.nio.ByteBuffer;

/** Checks scope trailers for scans already bounded by [prefix + 0x00, prefix + 0x01). */
final class CobbleMapKeyScope {
    private CobbleMapKeyScope() {}

    static boolean matches(
            ByteBuffer row,
            int prefixLength,
            int keyLength,
            boolean keyLengthStored,
            boolean namespaceLengthStored,
            int userKeyFixedLength) {
        int start = row.position();
        int trailerLength =
                (keyLengthStored ? Integer.BYTES : 0) + (namespaceLengthStored ? Integer.BYTES : 0);
        int userKeyLength = row.remaining() - prefixLength - 1 - trailerLength;
        if (userKeyLength < 0 || (userKeyFixedLength >= 0 && userKeyLength != userKeyFixedLength)) {
            return false;
        }
        if (row.get(start + prefixLength) != 0) {
            return false;
        }
        if (keyLengthStored && readInt(row, row.limit() - trailerLength) != keyLength) {
            return false;
        }
        return !namespaceLengthStored
                || readInt(row, row.limit() - Integer.BYTES) == prefixLength - keyLength;
    }

    private static int readInt(ByteBuffer bytes, int offset) {
        return ((bytes.get(offset) & 0xFF) << 24)
                | ((bytes.get(offset + 1) & 0xFF) << 16)
                | ((bytes.get(offset + 2) & 0xFF) << 8)
                | (bytes.get(offset + 3) & 0xFF);
    }
}
