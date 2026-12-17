package io.cobble.flink.state;

import io.cobble.DirectDeleteBatch;
import io.cobble.structured.Db;
import io.cobble.structured.DirectScanBatch;
import io.cobble.structured.DirectScanCursor;
import io.cobble.structured.ScanOptions;
import io.cobble.structured.WriteOptions;

import java.nio.ByteBuffer;
import java.util.function.Predicate;

/** Thread-confined, reusable bounded clear operation for synchronous and asynchronous maps. */
final class CobbleMapClear {
    private static final int BATCH_ROWS = 128;

    private final DirectDeleteBatch deletes = new DirectDeleteBatch(4096);
    private ByteBuffer start = ByteBuffer.allocateDirect(128);
    private ByteBuffer end = ByteBuffer.allocateDirect(128);

    void clear(
            Db db,
            int bucket,
            int column,
            byte[] prefix,
            Predicate<ByteBuffer> keyFilter,
            ScanOptions scanOptions,
            WriteOptions writeOptions) {
        start = bound(start, prefix, (byte) 0);
        end = bound(end, prefix, (byte) 1);
        int boundLength = prefix.length + 1;
        try (DirectScanCursor cursor =
                db.scanDirectWithOptions(
                        bucket, start, boundLength, end, boundLength, scanOptions)) {
            while (true) {
                DirectScanBatch rows = cursor.nextBatch(BATCH_ROWS);
                deletes.clear();
                if (rows.isEmpty()) {
                    return;
                }
                for (int i = 0; i < rows.size(); i++) {
                    ByteBuffer key = rows.get(i).getKey();
                    if (keyFilter == null || keyFilter.test(key)) {
                        deletes.delete(key, key.remaining());
                    }
                }
                if (!deletes.isEmpty()) {
                    db.deleteDirectBatchWithOptions(bucket, column, deletes, writeOptions);
                }
            }
        }
    }

    private static ByteBuffer bound(ByteBuffer buffer, byte[] prefix, byte delimiter) {
        int length = Math.addExact(prefix.length, 1);
        if (buffer.capacity() < length) {
            buffer = ByteBuffer.allocateDirect(length);
        }
        buffer.clear();
        buffer.put(prefix).put(delimiter);
        return buffer;
    }
}
