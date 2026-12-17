package io.cobble.flink.state;

import io.cobble.structured.Db;
import io.cobble.structured.DirectEncodedRow;
import io.cobble.structured.DirectScanBatch;
import io.cobble.structured.DirectScanCursor;
import io.cobble.structured.DirectScanRow;
import io.cobble.structured.DirectWriteBatch;
import io.cobble.structured.ScanOptions;
import io.cobble.flink.common.CobbleStateDescriptor;

import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.MapSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.queryablestate.client.state.serialization.KvStateSerializer;
import org.apache.flink.runtime.state.internal.InternalMapState;
import org.apache.flink.util.Preconditions;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.BiConsumer;

/** Cobble-backed {@link org.apache.flink.api.common.state.MapState}. */
final class CobbleMapState<K, N, UK, UV> extends AbstractCobbleState<K, N, Map<UK, UV>>
        implements InternalMapState<K, N, UK, UV> {

    private static final int MAP_ITERATION_READ_AHEAD_BYTES = 64 * 1024;
    private static final int MAP_ITERATION_BATCH_ROWS = 64;

    private final TypeSerializer<UK> userKeySerializer;
    private final TypeSerializer<UV> userValueSerializer;
    /**
     * Cached adapter that fronts {@link #userValueSerializer} with the canonical {@code isNull}
     * byte. Reused on every encode/decode so the put/get hot path stays allocation-free.
     */
    private final TypeSerializer<UV> userValueRowCodec;
    private final ReusableDataInputView directUserValueInput;
    private final DirectEncodedRow.ColumnDecoder<UV> directUserValueDecoder;
    private final DirectWriteBatch directWriteBatch;
    private CobbleMapClear mapClear;

    private final ScanOptions emptyCheckScanOptions;
    private final ScanOptions emptyCheckFastScanOptions;
    private final ScanOptions mapIterationScanOptions;
    // State access and backend disposal are confined to the Flink task thread.
    private final Set<StreamingMapIterator<?>> activeIterators = new HashSet<>();
    private boolean iterationClosed;
    // Fixed user-key length from serializer.getLength(); -1 means variable.
    private final int userKeyFixedLength;
    // Whether map row-key trailer persists key length / namespace length.
    private final boolean mapKeyLengthStored;
    private final boolean namespaceLengthStored;
    // Total trailer bytes at row-key tail (0/4/8).
    private final int mapRowTrailerBytes;
    private ByteBuffer directScanStartBuffer;
    private ByteBuffer directScanEndBuffer;

    CobbleMapState(
            CobbleKeyedStateBackend<K> backend,
            Db db,
            CobbleStateDescriptor stateDescriptor,
            TypeSerializer<K> keySerializer,
            TypeSerializer<N> namespaceSerializer,
            MapSerializer<UK, UV> mapSerializer,
            StateTtlConfig ttlConfig) {
        super(
                backend,
                db,
                stateDescriptor,
                keySerializer,
                namespaceSerializer,
                mapSerializer,
                ttlConfig);
        this.userKeySerializer = mapSerializer.getKeySerializer();
        this.userValueSerializer = mapSerializer.getValueSerializer();
        this.userValueRowCodec = MapValueCodec.adapterFor(this.userValueSerializer);
        this.directUserValueInput = new ReusableDataInputView();
        this.directUserValueDecoder = this::decodeDirectUserValue;
        this.directWriteBatch = new DirectWriteBatch(1024);
        this.emptyCheckScanOptions = ScanOptions.defaults().columnFamily(this.columnFamily);
        this.emptyCheckFastScanOptions =
                ScanOptions.defaults().columnFamily(this.columnFamily).maxRows(1);
        this.mapIterationScanOptions =
                ScanOptions.defaults()
                        .columnFamily(this.columnFamily)
                        .readAheadBytes(MAP_ITERATION_READ_AHEAD_BYTES);
        this.userKeyFixedLength = CobbleStateKeySerializer.maybeFixedLength(userKeySerializer);
        int keyFixedLength = CobbleStateKeySerializer.maybeFixedLength(keySerializer);
        int namespaceFixedLength = CobbleStateKeySerializer.maybeFixedLength(namespaceSerializer);
        this.mapKeyLengthStored =
                CobbleStateKeySerializer.shouldStoreMapKeyLength(
                        keyFixedLength, namespaceFixedLength, userKeyFixedLength);
        this.namespaceLengthStored =
                CobbleStateKeySerializer.shouldStoreMapNamespaceLength(
                        keyFixedLength, namespaceFixedLength, userKeyFixedLength);
        this.mapRowTrailerBytes =
                (mapKeyLengthStored ? Integer.BYTES : 0)
                        + (namespaceLengthStored ? Integer.BYTES : 0);
        this.directScanStartBuffer = ByteBuffer.allocateDirect(128);
        this.directScanEndBuffer = ByteBuffer.allocateDirect(128);
    }

    @Override
    public UV get(UK userKey) throws IOException {
        Preconditions.checkNotNull(userKey, "MapState user key must not be null.");
        return getEntryValueDirect(currentKey(), currentNamespace(), userKey);
    }

    @Override
    public void put(UK userKey, UV userValue) throws IOException {
        Preconditions.checkNotNull(userKey, "MapState user key must not be null.");
        CobbleStateKeySerializer.DirectBufferSlice directKey =
                directMapEntryRowKey(currentKey(), currentNamespace(), userKeySerializer, userKey);
        putEntry(currentBucket(), directKey, userValue);
    }

    private void putEntry(int bucket, CobbleStateKeySerializer.DirectBufferSlice directKey, UV userValue)
            throws IOException {
        // userValue may legitimately be null: Flink/RocksDB MapState semantics distinguish a
        // present-null entry from an absent one; both surface as null from get(...) but
        // contains(...) returns true for present-null.
        CobbleStateKeySerializer.DirectBufferSlice directValue =
                MapValueCodec.encode(directValueSerializer, userValueRowCodec, userValue);
        db.putDirectWithOptions(
                bucket,
                directKey.buffer(),
                directKey.length(),
                STATE_COLUMN_INDEX,
                directValue.buffer(),
                directValue.length(),
                writeOptions);
    }

    @Override
    public void putAll(Map<UK, UV> value) throws IOException {
        Preconditions.checkNotNull(value, "MapState putAll value must not be null.");
        if (value.isEmpty()) {
            return;
        }
        K key = currentKey();
        N namespace = currentNamespace();
        directWriteBatch.clear();
        for (Map.Entry<UK, UV> entry : value.entrySet()) {
            UK userKey =
                    Preconditions.checkNotNull(
                            entry.getKey(), "MapState user key must not be null.");
            CobbleStateKeySerializer.DirectBufferSlice directKey =
                    directMapEntryRowKey(key, namespace, userKeySerializer, userKey);
            CobbleStateKeySerializer.DirectBufferSlice directValue =
                    MapValueCodec.encode(
                            directValueSerializer, userValueRowCodec, entry.getValue());
            directWriteBatch.put(
                    directKey.buffer(),
                    directKey.length(),
                    directValue.buffer(),
                    directValue.length());
        }
        db.putDirectBatchWithOptions(
                currentBucket(), STATE_COLUMN_INDEX, directWriteBatch, writeOptions);
    }

    @Override
    public void remove(UK userKey) throws IOException {
        Preconditions.checkNotNull(userKey, "MapState user key must not be null.");
        CobbleStateKeySerializer.DirectBufferSlice directKey =
                directMapEntryRowKey(currentKey(), currentNamespace(), userKeySerializer, userKey);
        db.deleteDirectWithOptions(
                currentBucket(),
                directKey.buffer(),
                directKey.length(),
                STATE_COLUMN_INDEX,
                writeOptions);
    }

    @Override
    public boolean contains(UK userKey) throws IOException {
        Preconditions.checkNotNull(userKey, "MapState user key must not be null.");
        // Physical row presence: get(...) returning null could mean absent OR present-null, so we
        // must not derive contains from it. We probe the encoded row directly.
        CobbleStateKeySerializer.DirectBufferSlice directKey =
                directMapEntryRowKey(currentKey(), currentNamespace(), userKeySerializer, userKey);
        try (DirectEncodedRow encodedRow =
                db.getDirectEncodedRowWithOptions(
                        currentBucket(), directKey.buffer(), directKey.length(), readOptions)) {
            return encodedRow != null;
        }
    }

    @Override
    public Iterable<Map.Entry<UK, UV>> entries() {
        return streamingEntriesIterable(currentKey(), currentBucket(), currentNamespace());
    }

    @Override
    public Iterable<UK> keys() {
        return streamingKeysIterable(currentKey(), currentBucket(), currentNamespace());
    }

    @Override
    public Iterable<UV> values() {
        return streamingValuesIterable(currentKey(), currentBucket(), currentNamespace());
    }

    @Override
    public Iterator<Map.Entry<UK, UV>> iterator() throws IOException {
        return streamEntries(currentKey(), currentBucket(), currentNamespace());
    }

    @Override
    public boolean isEmpty() throws IOException {
        return !hasAnyEntry(currentKey(), currentBucket(), currentNamespace());
    }

    @Override
    public byte[] getSerializedValue(
            byte[] serializedKeyAndNamespace,
            TypeSerializer<K> safeKeySerializer,
            TypeSerializer<N> safeNamespaceSerializer,
            TypeSerializer<Map<UK, UV>> safeValueSerializer)
            throws Exception {
        Tuple2<K, N> keyAndNamespace =
                KvStateSerializer.deserializeKeyAndNamespace(
                        serializedKeyAndNamespace, safeKeySerializer, safeNamespaceSerializer);
        MapSerializer<UK, UV> safeMapSerializer = (MapSerializer<UK, UV>) safeValueSerializer;
        Map<UK, UV> entries =
                readEntries(
                        keyAndNamespace.f0,
                        bucketForKey(keyAndNamespace.f0),
                        keyAndNamespace.f1,
                        safeMapSerializer.getKeySerializer(),
                        safeMapSerializer.getValueSerializer());
        return entries.isEmpty()
                ? null
                : KvStateSerializer.serializeMap(
                        entries.entrySet(),
                        safeMapSerializer.getKeySerializer(),
                        safeMapSerializer.getValueSerializer());
    }

    @Override
    protected void clearState(K key, N namespace) throws IOException {
        int bucket = currentBucket();
        byte[] prefix = mapKeyNamespacePrefix(key, namespace);
        int keyLength = rowKeyBuilder.serializedKeyLength();
        if (mapClear == null) {
            mapClear =
                    new CobbleMapClear(
                            mapKeyLengthStored, namespaceLengthStored, userKeyFixedLength);
        }
        mapClear.clear(
                db,
                bucket,
                STATE_COLUMN_INDEX,
                prefix,
                keyLength,
                mapIterationScanOptions,
                writeOptions);
    }

    private N currentNamespace() {
        Preconditions.checkState(
                currentNamespaceSet,
                "Current namespace is not set for Cobble state '%s'.",
                columnFamily);
        return currentNamespace;
    }

    private Iterator<Map.Entry<UK, UV>> streamEntries(K key, int bucket, N namespace)
            throws IOException {
        MapValueDecoder<UV> valueDecoder = new MapValueDecoder<>(userValueSerializer);
        // Entries can outlive the cursor. Share its immutable prefix, not a borrowed row buffer.
        ScanPrefix prefix = scanPrefix(key, namespace);
        BiConsumer<UK, UV> writer =
                (userKey, value) -> {
                    Preconditions.checkState(!iterationClosed, "Cobble map state is closed.");
                    try {
                        CobbleStateKeySerializer.DirectBufferSlice directKey =
                                directRowKeyBuilder.buildMapKeyFromPrefix(
                                        prefix.bytes, prefix.keyLength, userKeySerializer, userKey);
                        putEntry(bucket, directKey, value);
                    } catch (IOException e) {
                        throw new IllegalStateException(
                                "Failed to update Cobble map row for state '" + columnFamily + "'.",
                                e);
                    }
                };
        return streamRows(
                bucket,
                prefix,
                (row, rowKey, keyNamespacePrefixLength) ->
                        new WriteThroughEntry<>(
                                deserializeUserKey(
                                        userKeySerializer, rowKey, keyNamespacePrefixLength),
                                valueDecoder.decode(row),
                                writer));
    }

    private static final class WriteThroughEntry<K, V> extends AbstractMap.SimpleEntry<K, V> {
        private static final long serialVersionUID = 1L;
        private transient BiConsumer<K, V> writer;

        private WriteThroughEntry(K key, V value, BiConsumer<K, V> writer) {
            super(key, value);
            this.writer = writer;
        }

        @Override
        public V setValue(V value) {
            Preconditions.checkState(writer != null, "Map entry is no longer writable.");
            // Interval joins mutate the existing list in place, so even the same object must
            // be written back. Update the local value only after the write succeeds.
            writer.accept(getKey(), value);
            return super.setValue(value);
        }
    }

    private Iterator<UK> streamKeys(K key, int bucket, N namespace) throws IOException {
        return streamRows(
                bucket,
                scanPrefix(key, namespace),
                (ignored, rowKey, keyNamespacePrefixLength) ->
                        deserializeUserKey(userKeySerializer, rowKey, keyNamespacePrefixLength));
    }

    private Iterator<UV> streamValues(K key, int bucket, N namespace) throws IOException {
        MapValueDecoder<UV> valueDecoder = new MapValueDecoder<>(userValueSerializer);
        return streamRows(
                bucket,
                scanPrefix(key, namespace),
                (row, ignoredKey, ignoredPrefixLength) -> valueDecoder.decode(row));
    }

    private ScanPrefix scanPrefix(K key, N namespace) throws IOException {
        Preconditions.checkState(!iterationClosed, "Cobble map state is closed.");
        DataOutputSerializer scope = new DataOutputSerializer(128);
        keySerializer.serialize(key, scope);
        // Capture the boundary before appending the namespace; neither part needs a separate copy.
        int keyLength = scope.length();
        if (namespace != null) {
            namespaceSerializer.serialize(namespace, scope);
        }
        return new ScanPrefix(scope.getCopyOfBuffer(), keyLength);
    }

    private <T> Iterator<T> streamRows(
            int bucket, ScanPrefix prefix, MapRowDecoder<T> rowDecoder) {
        StreamingMapIterator<T> iterator =
                new StreamingMapIterator<>(bucket, prefix, rowDecoder);
        iterator.openCursor();
        return iterator;
    }

    private Iterable<Map.Entry<UK, UV>> streamingEntriesIterable(K key, int bucket, N namespace) {
        return () -> {
            try {
                return streamEntries(key, bucket, namespace);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Failed to open Cobble map entry iterator for state '"
                                + columnFamily
                                + "'.",
                        e);
            }
        };
    }

    private Iterable<UK> streamingKeysIterable(K key, int bucket, N namespace) {
        return () -> {
            try {
                return streamKeys(key, bucket, namespace);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Failed to open Cobble map key iterator for state '" + columnFamily + "'.",
                        e);
            }
        };
    }

    private Iterable<UV> streamingValuesIterable(K key, int bucket, N namespace) {
        return () -> {
            try {
                return streamValues(key, bucket, namespace);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Failed to open Cobble map value iterator for state '"
                                + columnFamily
                                + "'.",
                        e);
            }
        };
    }

    private boolean hasAnyEntry(K key, int bucket, N namespace) throws IOException {
        byte[] keyNamespacePrefix = mapKeyNamespacePrefix(key, namespace);
        int keyLength = rowKeyBuilder.serializedKeyLength();
        DirectScanBounds directScanBounds = prepareDirectScanBounds(keyNamespacePrefix);
        EmptyCheckProbeResult fastResult =
                probeAnyEntryFast(
                        bucket,
                        keyNamespacePrefix,
                        keyLength,
                        directScanBounds.startKeyBuffer,
                        directScanBounds.startKeyLength,
                        directScanBounds.endKeyBuffer,
                        directScanBounds.endKeyLength);
        if (fastResult != EmptyCheckProbeResult.UNKNOWN) {
            return fastResult == EmptyCheckProbeResult.PRESENT;
        }
        return hasAnyEntrySlowPath(
                bucket,
                keyNamespacePrefix,
                keyLength,
                directScanBounds.startKeyBuffer,
                directScanBounds.startKeyLength,
                directScanBounds.endKeyBuffer,
                directScanBounds.endKeyLength);
    }

    private EmptyCheckProbeResult probeAnyEntryFast(
            int bucket,
            byte[] keyNamespacePrefix,
            int keyLength,
            ByteBuffer startKeyInclusive,
            int startKeyLength,
            ByteBuffer endKeyExclusive,
            int endKeyLength) {
        try (DirectScanCursor cursor =
                scanDirectRowsWithOptions(
                        bucket,
                        startKeyInclusive,
                        startKeyLength,
                        endKeyExclusive,
                        endKeyLength,
                        emptyCheckFastScanOptions)) {
            DirectScanRow row = cursor.nextRow();
            if (row == null) {
                // Fast scan capped at maxRows(1) may have consumed a tombstone before
                // surfacing a live row, in which case Cobble returns null even when the
                // map is non-empty. Falling through to the slow path (no maxRows cap)
                // gives the caller the authoritative answer. Treating this as ABSENT
                // here would make isEmpty() incorrectly report true after a remove(...)
                // that left tombstones in front of live rows.
                return EmptyCheckProbeResult.UNKNOWN;
            }
            ByteBuffer rowKey = row.getKey();
            if (startsWithMapKeyNamespacePrefix(rowKey, keyNamespacePrefix, keyLength)) {
                return EmptyCheckProbeResult.PRESENT;
            }
            if (isDefinitelyOutsideMapKeyNamespacePrefix(rowKey, keyNamespacePrefix)) {
                return EmptyCheckProbeResult.ABSENT;
            }
            return EmptyCheckProbeResult.UNKNOWN;
        }
    }

    private boolean hasAnyEntrySlowPath(
            int bucket,
            byte[] keyNamespacePrefix,
            int keyLength,
            ByteBuffer startKeyInclusive,
            int startKeyLength,
            ByteBuffer endKeyExclusive,
            int endKeyLength) {
        try (DirectScanCursor cursor =
                scanDirectRowsWithOptions(
                        bucket,
                        startKeyInclusive,
                        startKeyLength,
                        endKeyExclusive,
                        endKeyLength,
                        emptyCheckScanOptions)) {
            while (true) {
                DirectScanRow row = cursor.nextRow();
                if (row == null) {
                    return false;
                }
                if (startsWithMapKeyNamespacePrefix(row.getKey(), keyNamespacePrefix, keyLength)) {
                    return true;
                }
            }
        }
    }

    @Override
    void pauseCursorsForKey(byte[] selectedKey) {
        for (StreamingMapIterator<?> iterator : new ArrayList<>(activeIterators)) {
            if (!iterator.prefix.matchesKey(selectedKey)) {
                iterator.pause();
            }
        }
    }

    @Override
    void beforeNamespaceSelection(N namespace) {
        if (activeIterators.isEmpty()) {
            return;
        }
        DataOutputSerializer output = new DataOutputSerializer(128);
        try {
            if (namespace != null) {
                namespaceSerializer.serialize(namespace, output);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed to serialize selected Cobble namespace.", e);
        }
        byte[] selectedNamespace = output.getCopyOfBuffer();
        for (StreamingMapIterator<?> iterator : new ArrayList<>(activeIterators)) {
            if (!iterator.prefix.matchesNamespace(selectedNamespace)) {
                iterator.pause();
            }
        }
    }

    @Override
    void closeCursors() {
        iterationClosed = true;
        ArrayList<StreamingMapIterator<?>> iterators = new ArrayList<>(activeIterators);
        RuntimeException error = null;
        for (StreamingMapIterator<?> iterator : iterators) {
            try {
                iterator.finish();
            } catch (RuntimeException e) {
                if (error == null) {
                    error = e;
                } else {
                    error.addSuppressed(e);
                }
            }
        }
        if (error != null) {
            throw error;
        }
    }

    @Override
    public void close() {
        try {
            closeCursors();
        } finally {
            try {
                mapIterationScanOptions.close();
            } finally {
                try {
                    emptyCheckFastScanOptions.close();
                } finally {
                    try {
                        emptyCheckScanOptions.close();
                    } finally {
                        super.close();
                    }
                }
            }
        }
    }

    /** Rebuilds the visible map by scanning the key + namespace-specific KV range. */
    private <DUK, DUV> Map<DUK, DUV> readEntries(
            K key,
            int bucket,
            N namespace,
            TypeSerializer<DUK> deserializedUserKeySerializer,
            TypeSerializer<DUV> deserializedUserValueSerializer)
            throws IOException {
        byte[] keyNamespacePrefix = mapKeyNamespacePrefix(key, namespace);
        int keyLength = rowKeyBuilder.serializedKeyLength();
        LinkedHashMap<DUK, DUV> entries = new LinkedHashMap<>();
        // Queryable state provides a freshly duplicated serializer per invocation. Keep both its
        // null-prefix adapter and input view local to this scan and reuse them across rows.
        MapValueDecoder<DUV> valueDecoder =
                new MapValueDecoder<>(deserializedUserValueSerializer);

        DirectScanBounds directScanBounds = prepareDirectScanBounds(keyNamespacePrefix);
        try (DirectScanCursor cursor =
                scanDirectRowsWithOptions(
                        bucket,
                        directScanBounds.startKeyBuffer,
                        directScanBounds.startKeyLength,
                        directScanBounds.endKeyBuffer,
                        directScanBounds.endKeyLength,
                        mapIterationScanOptions)) {
            while (true) {
                DirectScanRow row = cursor.nextRow();
                if (row == null) {
                    break;
                }
                ByteBuffer rowKey = row.getKey();
                if (!startsWithMapKeyNamespacePrefix(rowKey, keyNamespacePrefix, keyLength)) {
                    continue;
                }
                DUK userKey =
                        deserializeUserKey(
                                deserializedUserKeySerializer, rowKey, keyNamespacePrefix.length);
                DUV userValue = valueDecoder.decode(row);
                entries.put(userKey, userValue);
            }
        }

        return entries.isEmpty() ? Collections.emptyMap() : entries;
    }

    private UV getEntryValueDirect(K key, N namespace, UK userKey) throws IOException {
        CobbleStateKeySerializer.DirectBufferSlice directKey =
                directMapEntryRowKey(key, namespace, userKeySerializer, userKey);
        try (DirectEncodedRow encodedRow =
                db.getDirectEncodedRowWithOptions(
                        bucketForKey(key), directKey.buffer(), directKey.length(), readOptions)) {
            if (encodedRow == null) {
                return null;
            }
            // A present-null entry decodes to null too — get(...) cannot distinguish the two; use
            // contains(...) for physical row presence.
            return encodedRow.decodeBytesColumn(STATE_COLUMN_INDEX, directUserValueDecoder);
        }
    }

    private UV decodeDirectUserValue(InputStream input) throws IOException {
        directUserValueInput.setInput(input);
        return userValueRowCodec.deserialize(directUserValueInput);
    }

    private <DUK> DUK deserializeUserKey(
            TypeSerializer<DUK> deserializedUserKeySerializer,
            ByteBuffer rowKey,
            int keyNamespacePrefixLength)
            throws IOException {
        int userKeyEnd = rowKey.limit() - mapRowTrailerBytes;
        int userKeyLength = userKeyEnd - keyNamespacePrefixLength - 1;
        if (userKeyLength < 0) {
            throw new IOException("Corrupted map entry row key: negative user key length.");
        }
        if (userKeyFixedLength >= 0 && userKeyLength != userKeyFixedLength) {
            throw new IOException(
                    "Corrupted map entry row key: unexpected user key length "
                            + userKeyLength
                            + " (expected "
                            + userKeyFixedLength
                            + ").");
        }
        ByteBuffer userKeyView = rowKey.duplicate();
        userKeyView.position(keyNamespacePrefixLength + 1);
        userKeyView.limit(userKeyEnd);
        return deserializeValue(deserializedUserKeySerializer, userKeyView.slice());
    }

    /** Reuses DataInputStream's UTF scratch arrays on the task-thread-only point-read path. */
    private static final class ReusableDataInputView extends DataInputViewStreamWrapper {
        private static final InputStream EMPTY_INPUT =
                new InputStream() {
                    @Override
                    public int read() {
                        return -1;
                    }
                };

        private ReusableDataInputView() {
            super(EMPTY_INPUT);
        }

        private void setInput(InputStream input) {
            this.in = Preconditions.checkNotNull(input, "input");
        }
    }

    /** Checks map-entry row shape by separator + encoded key/namespace lengths. */
    private boolean startsWithMapKeyNamespacePrefix(
            ByteBuffer rowKey, byte[] keyNamespacePrefix, int keyLength) {
        return CobbleMapKeyScope.matches(
                rowKey,
                keyNamespacePrefix.length,
                keyLength,
                mapKeyLengthStored,
                namespaceLengthStored,
                userKeyFixedLength);
    }

    private static boolean isDefinitelyOutsideMapKeyNamespacePrefix(
            ByteBuffer rowKey, byte[] keyNamespacePrefix) {
        int prefixLength = keyNamespacePrefix.length;
        if (rowKey.limit() <= prefixLength) {
            return true;
        }
        int compareLength = Math.min(prefixLength, rowKey.limit());
        for (int i = 0; i < compareLength; i++) {
            if (rowKey.get(i) != keyNamespacePrefix[i]) {
                return true;
            }
        }
        return rowKey.get(prefixLength) != 0;
    }

    private DirectScanBounds prepareDirectScanBounds(byte[] keyNamespacePrefix) {
        int keyLength = keyNamespacePrefix.length + 1;
        directScanStartBuffer = ensureCapacity(directScanStartBuffer, keyLength);
        directScanEndBuffer = ensureCapacity(directScanEndBuffer, keyLength);
        directScanStartBuffer.clear();
        directScanStartBuffer.put(keyNamespacePrefix);
        directScanStartBuffer.put((byte) 0x00);
        directScanEndBuffer.clear();
        directScanEndBuffer.put(keyNamespacePrefix);
        directScanEndBuffer.put((byte) 0x01);
        return new DirectScanBounds(
                directScanStartBuffer, keyLength, directScanEndBuffer, keyLength);
    }

    private static ByteBuffer ensureCapacity(ByteBuffer buffer, int requiredCapacity) {
        if (buffer.capacity() >= requiredCapacity) {
            return buffer;
        }
        int newCapacity = buffer.capacity();
        while (newCapacity < requiredCapacity) {
            newCapacity = Math.max(requiredCapacity, newCapacity << 1);
        }
        return ByteBuffer.allocateDirect(newCapacity);
    }

    private DirectScanCursor scanDirectRowsWithOptions(
            int bucket,
            ByteBuffer startKeyInclusive,
            int startKeyLength,
            ByteBuffer endKeyExclusive,
            int endKeyLength,
            ScanOptions scanOptions) {
        return db.scanDirectWithOptions(
                bucket,
                startKeyInclusive,
                startKeyLength,
                endKeyExclusive,
                endKeyLength,
                scanOptions);
    }

    private enum EmptyCheckProbeResult {
        PRESENT,
        ABSENT,
        UNKNOWN
    }

    private static final class DirectScanBounds {
        private final ByteBuffer startKeyBuffer;
        private final int startKeyLength;
        private final ByteBuffer endKeyBuffer;
        private final int endKeyLength;

        private DirectScanBounds(
                ByteBuffer startKeyBuffer,
                int startKeyLength,
                ByteBuffer endKeyBuffer,
                int endKeyLength) {
            this.startKeyBuffer = startKeyBuffer;
            this.startKeyLength = startKeyLength;
            this.endKeyBuffer = endKeyBuffer;
            this.endKeyLength = endKeyLength;
        }
    }

    @FunctionalInterface
    private interface MapRowDecoder<T> {
        T decode(DirectScanRow row, ByteBuffer rowKey, int keyNamespacePrefixLength)
                throws IOException;
    }

    /** Decodes a map row value with input state isolated to one streaming iterator. */
    private final class MapValueDecoder<DUV> {
        private final TypeSerializer<DUV> userValueRowCodec;
        private final ReusableDataInputView input = new ReusableDataInputView();
        private final DirectEncodedRow.ColumnDecoder<DUV> columnDecoder = this::decodeInput;

        private MapValueDecoder(TypeSerializer<DUV> deserializedUserValueSerializer) {
            this.userValueRowCodec = MapValueCodec.adapterFor(deserializedUserValueSerializer);
        }

        private DUV decode(DirectScanRow row) throws IOException {
            return row.decodeBytesColumn(STATE_COLUMN_INDEX, columnDecoder);
        }

        private DUV decodeInput(InputStream stream) throws IOException {
            input.setInput(stream);
            return userValueRowCodec.deserialize(input);
        }
    }

    /**
     * The part of a map row key shared by all entries in one iterator:
     * {@code [state key][namespace]}. The separator, map user key and length trailer are not
     * included. {@code keyLength} is the byte offset where the namespace starts.
     *
     * <p>The cursor uses these bytes for scan bounds. Entries reuse them for {@code setValue()}
     * even after the backend selects another key or the native scan buffer is recycled.
     */
    private static final class ScanPrefix {
        private final byte[] bytes;
        private final int keyLength;

        private ScanPrefix(byte[] bytes, int keyLength) {
            this.bytes = bytes;
            this.keyLength = keyLength;
        }

        private boolean matchesKey(byte[] key) {
            return key.length == keyLength && matchesAt(0, key);
        }

        private boolean matchesNamespace(byte[] namespace) {
            return namespace.length == bytes.length - keyLength && matchesAt(keyLength, namespace);
        }

        // Only used when selecting a key or namespace to decide whether to pause the cursor.
        private boolean matchesAt(int offset, byte[] expected) {
            for (int i = 0; i < expected.length; i++) {
                if (bytes[offset + i] != expected[i]) {
                    return false;
                }
            }
            return true;
        }
    }

    /** Shared cursor lifecycle and batch traversal for all MapState streaming projections. */
    private final class StreamingMapIterator<T> implements Iterator<T> {
        private DirectScanCursor cursor;
        private final int bucket;
        private final ScanPrefix prefix;
        private final MapRowDecoder<T> rowDecoder;

        private DirectScanBatch currentBatch;
        private int currentBatchIndex;
        private T nextItem;
        private boolean hasNextItem;
        private boolean finished;
        private ByteBuffer nextRowKey;
        private ByteBuffer lastReturnedKey;
        private WriteThroughEntry<?, ?> lastReturnedEntry;
        private byte[] resumeKey;
        private boolean skipResumeKey;
        private boolean canRemove;

        private StreamingMapIterator(int bucket, ScanPrefix prefix, MapRowDecoder<T> rowDecoder) {
            this.bucket = bucket;
            this.prefix = prefix;
            this.rowDecoder = rowDecoder;
        }

        private void openCursor() {
            Preconditions.checkState(!iterationClosed, "Cobble map state is closed.");
            DirectScanBounds bounds = prepareDirectScanBounds(prefix.bytes);
            int startLength = bounds.startKeyLength;
            if (resumeKey != null) {
                directScanStartBuffer = ensureCapacity(directScanStartBuffer, resumeKey.length);
                directScanStartBuffer.clear();
                directScanStartBuffer.put(resumeKey);
                startLength = resumeKey.length;
            }
            cursor =
                    scanDirectRowsWithOptions(
                            bucket,
                            directScanStartBuffer,
                            startLength,
                            bounds.endKeyBuffer,
                            bounds.endKeyLength,
                            mapIterationScanOptions);
            skipResumeKey = resumeKey != null;
            activeIterators.add(this);
            backend.registerOpenCursorState(CobbleMapState.this);
        }

        @Override
        public boolean hasNext() {
            if (iterationClosed) {
                finish();
                return false;
            }
            if (hasNextItem) {
                return true;
            }
            if (finished) {
                return false;
            }
            fetchNextItem();
            return hasNextItem;
        }

        @Override
        public T next() {
            if (!hasNext()) {
                throw new NoSuchElementException("No more map entries.");
            }
            T result = nextItem;
            if (result instanceof WriteThroughEntry) {
                lastReturnedEntry = (WriteThroughEntry<?, ?>) result;
            }
            lastReturnedKey = nextRowKey;
            resumeKey = null;
            nextRowKey = null;
            nextItem = null;
            hasNextItem = false;
            canRemove = true;
            return result;
        }

        @Override
        public void remove() {
            Preconditions.checkState(canRemove, "No map entry available to remove.");
            Preconditions.checkState(!iterationClosed, "Cobble map state is closed.");
            // The captured physical key includes the original keyed-state key and namespace.
            try {
                if (lastReturnedKey != null) {
                    ByteBuffer key = lastReturnedKey.slice();
                    db.deleteDirectWithOptions(
                            bucket, key, key.remaining(), STATE_COLUMN_INDEX, writeOptions);
                } else {
                    delete(bucket, resumeKey);
                }
                canRemove = false;
                if (lastReturnedEntry != null) {
                    lastReturnedEntry.writer = null;
                    lastReturnedEntry = null;
                }
                if (finished) {
                    resumeKey = null;
                }
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Failed to remove Cobble map row for state '" + columnFamily + "'.", e);
            }
        }

        private void fetchNextItem() {
            while (!finished) {
                try {
                    if (cursor == null) {
                        openCursor();
                    }
                    if (currentBatch == null || currentBatchIndex >= currentBatch.size()) {
                        // The next native batch overwrites the borrowed key's direct buffer.
                        saveResumeKey();
                        currentBatch = cursor.nextBatch(MAP_ITERATION_BATCH_ROWS);
                        currentBatchIndex = 0;
                    }
                    if (currentBatch.isEmpty()) {
                        finish();
                        continue;
                    }
                    DirectScanRow row = currentBatch.get(currentBatchIndex++);
                    ByteBuffer rowKey = row.getKey();
                    if (skipResumeKey) {
                        skipResumeKey = false;
                        if (rowKey.equals(ByteBuffer.wrap(resumeKey))) {
                            continue;
                        }
                    }
                    if (!startsWithMapKeyNamespacePrefix(rowKey, prefix.bytes, prefix.keyLength)) {
                        continue;
                    }
                    nextItem = rowDecoder.decode(row, rowKey, prefix.bytes.length);
                    nextRowKey = rowKey;
                    hasNextItem = true;
                    return;
                } catch (IOException e) {
                    finish();
                    throw new IllegalStateException(
                            "Failed to stream Cobble map rows for state '" + columnFamily + "'.",
                            e);
                } catch (RuntimeException e) {
                    finish();
                    throw e;
                }
            }
        }

        private void saveResumeKey() {
            if (lastReturnedKey != null) {
                ByteBuffer key = lastReturnedKey.duplicate();
                resumeKey = new byte[key.remaining()];
                key.get(resumeKey);
                lastReturnedKey = null;
            }
        }

        private void pause() {
            // Keep only a logical position; the original scope can reopen after selection changes.
            saveResumeKey();
            releaseCursor();
        }

        private void finish() {
            if (finished) {
                return;
            }
            finished = true;
            // Exhaustion closes the native buffer, but remove() still targets the last next().
            saveResumeKey();
            releaseCursor();
        }

        private void releaseCursor() {
            currentBatch = null;
            currentBatchIndex = 0;
            nextItem = null;
            hasNextItem = false;
            nextRowKey = null;
            if (cursor != null) {
                DirectScanCursor closing = cursor;
                cursor = null;
                try {
                    closing.close();
                } finally {
                    activeIterators.remove(this);
                    if (activeIterators.isEmpty()) {
                        backend.unregisterOpenCursorState(CobbleMapState.this);
                    }
                }
            }
        }
    }
}
