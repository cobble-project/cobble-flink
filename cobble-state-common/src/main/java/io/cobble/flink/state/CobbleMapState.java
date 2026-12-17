package io.cobble.flink.state;

import io.cobble.structured.Db;
import io.cobble.structured.DirectEncodedRow;
import io.cobble.structured.DirectScanBatch;
import io.cobble.structured.DirectScanCursor;
import io.cobble.structured.DirectScanRow;
import io.cobble.structured.DirectWriteBatch;
import io.cobble.structured.Row;
import io.cobble.structured.ScanCursor;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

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
        // userValue may legitimately be null: Flink/RocksDB MapState semantics distinguish a
        // present-null entry from an absent one; both surface as null from get(...) but
        // contains(...) returns true for present-null.
        CobbleStateKeySerializer.DirectBufferSlice directKey =
                directMapEntryRowKey(currentKey(), currentNamespace(), userKeySerializer, userKey);
        CobbleStateKeySerializer.DirectBufferSlice directValue =
                MapValueCodec.encode(directValueSerializer, userValueRowCodec, userValue);
        db.putDirectWithOptions(
                currentBucket(),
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
        delete(currentBucket(), entryRowKey(currentKey(), currentNamespace(), userKey));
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
        for (byte[] rowKey : scanMatchingRowKeys(bucket, key, namespace)) {
            delete(bucket, rowKey);
        }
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
        return streamRows(
                key,
                bucket,
                namespace,
                (row, rowKey, keyNamespacePrefixLength) ->
                        new AbstractMap.SimpleImmutableEntry<>(
                                deserializeUserKey(
                                        userKeySerializer, rowKey, keyNamespacePrefixLength),
                                valueDecoder.decode(row)));
    }

    private Iterator<UK> streamKeys(K key, int bucket, N namespace) throws IOException {
        return streamRows(
                key,
                bucket,
                namespace,
                (ignored, rowKey, keyNamespacePrefixLength) ->
                        deserializeUserKey(userKeySerializer, rowKey, keyNamespacePrefixLength));
    }

    private Iterator<UV> streamValues(K key, int bucket, N namespace) throws IOException {
        MapValueDecoder<UV> valueDecoder = new MapValueDecoder<>(userValueSerializer);
        return streamRows(
                key,
                bucket,
                namespace,
                (row, ignoredKey, ignoredPrefixLength) -> valueDecoder.decode(row));
    }

    private <T> Iterator<T> streamRows(
            K key, int bucket, N namespace, MapRowDecoder<T> rowDecoder) throws IOException {
        Preconditions.checkState(!iterationClosed, "Cobble map state is closed.");
        DataOutputSerializer scope = new DataOutputSerializer(128);
        keySerializer.serialize(key, scope);
        byte[] serializedKey = scope.getCopyOfBuffer();
        if (namespace != null) {
            namespaceSerializer.serialize(namespace, scope);
        }
        byte[] keyNamespacePrefix = scope.getCopyOfBuffer();
        StreamingMapIterator<T> iterator =
                new StreamingMapIterator<>(bucket, serializedKey, keyNamespacePrefix, rowDecoder);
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
        DirectScanBounds directScanBounds = prepareDirectScanBounds(keyNamespacePrefix);
        EmptyCheckProbeResult fastResult =
                probeAnyEntryFast(
                        bucket,
                        keyNamespacePrefix,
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
                directScanBounds.startKeyBuffer,
                directScanBounds.startKeyLength,
                directScanBounds.endKeyBuffer,
                directScanBounds.endKeyLength);
    }

    private EmptyCheckProbeResult probeAnyEntryFast(
            int bucket,
            byte[] keyNamespacePrefix,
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
            if (startsWithMapKeyNamespacePrefix(rowKey, keyNamespacePrefix)) {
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
                if (!startsWithMapKeyNamespacePrefix(row.getKey(), keyNamespacePrefix)) {
                    return false;
                }
                return true;
            }
        }
    }

    @Override
    void pauseCursorsForKey(byte[] selectedKey) {
        for (StreamingMapIterator<?> iterator : new ArrayList<>(activeIterators)) {
            if (!Arrays.equals(iterator.serializedKey, selectedKey)) {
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
            if (!Arrays.equals(iterator.serializedNamespace, selectedNamespace)) {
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
            boolean done = false;
            while (!done) {
                DirectScanRow row = cursor.nextRow();
                if (row == null) {
                    break;
                }
                ByteBuffer rowKey = row.getKey();
                if (!startsWithMapKeyNamespacePrefix(rowKey, keyNamespacePrefix)) {
                    done = true;
                    break;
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

    /** Collects the raw entry row keys for the current logical map so clear() can delete them. */
    private ArrayList<byte[]> scanMatchingRowKeys(int bucket, K key, N namespace)
            throws IOException {
        byte[] keyNamespacePrefix = mapKeyNamespacePrefix(key, namespace);
        ArrayList<byte[]> rowKeys = new ArrayList<>();

        try (ScanCursor cursor =
                scanRows(
                        bucket, scanStartKey(keyNamespacePrefix), scanEndKey(keyNamespacePrefix))) {
            for (Row row : cursor) {
                byte[] rowKey = row.getKey();
                if (!startsWithMapKeyNamespacePrefix(rowKey, keyNamespacePrefix)) {
                    break;
                }
                rowKeys.add(Arrays.copyOf(rowKey, rowKey.length));
            }
        }

        return rowKeys;
    }

    private byte[] entryRowKey(K key, N namespace, UK userKey) throws IOException {
        return mapEntryRowKey(key, namespace, userKeySerializer, userKey);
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
    private boolean startsWithMapKeyNamespacePrefix(byte[] rowKey, byte[] keyNamespacePrefix) {
        if (rowKey.length <= keyNamespacePrefix.length || rowKey[keyNamespacePrefix.length] != 0) {
            return false;
        }
        return keyNamespaceShapeMatches(rowKey.length, keyNamespacePrefix.length, rowKey);
    }

    private boolean startsWithMapKeyNamespacePrefix(ByteBuffer rowKey, byte[] keyNamespacePrefix) {
        if (rowKey.limit() <= keyNamespacePrefix.length
                || rowKey.get(keyNamespacePrefix.length) != 0) {
            return false;
        }
        return keyNamespaceShapeMatches(rowKey.limit(), keyNamespacePrefix.length, rowKey);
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

    private static int readTrailingInt(byte[] bytes, int fromEnd) {
        int start = bytes.length - fromEnd;
        return ((bytes[start] & 0xFF) << 24)
                | ((bytes[start + 1] & 0xFF) << 16)
                | ((bytes[start + 2] & 0xFF) << 8)
                | (bytes[start + 3] & 0xFF);
    }

    private static int readTrailingInt(ByteBuffer bytes, int fromEnd) {
        int start = bytes.limit() - fromEnd;
        return ((bytes.get(start) & 0xFF) << 24)
                | ((bytes.get(start + 1) & 0xFF) << 16)
                | ((bytes.get(start + 2) & 0xFF) << 8)
                | (bytes.get(start + 3) & 0xFF);
    }

    private boolean keyNamespaceShapeMatches(
            int rowKeyLength, int keyNamespacePrefixLength, byte[] rowKey) {
        if (rowKeyLength < keyNamespacePrefixLength + 1 + mapRowTrailerBytes) {
            return false;
        }
        if (!mapKeyLengthStored && !namespaceLengthStored) {
            return true;
        }
        if (mapKeyLengthStored && namespaceLengthStored) {
            int keyLength = readTrailingInt(rowKey, Integer.BYTES * 2);
            int namespaceLength = readTrailingInt(rowKey, Integer.BYTES);
            return keyLength >= 0
                    && namespaceLength >= 0
                    && keyLength + namespaceLength == keyNamespacePrefixLength;
        }
        if (mapKeyLengthStored) {
            int keyLength = readTrailingInt(rowKey, Integer.BYTES);
            return keyLength >= 0 && keyLength <= keyNamespacePrefixLength;
        }
        int namespaceLength = readTrailingInt(rowKey, Integer.BYTES);
        return namespaceLength >= 0 && namespaceLength <= keyNamespacePrefixLength;
    }

    private boolean keyNamespaceShapeMatches(
            int rowKeyLength, int keyNamespacePrefixLength, ByteBuffer rowKey) {
        if (rowKeyLength < keyNamespacePrefixLength + 1 + mapRowTrailerBytes) {
            return false;
        }
        if (!mapKeyLengthStored && !namespaceLengthStored) {
            return true;
        }
        if (mapKeyLengthStored && namespaceLengthStored) {
            int keyLength = readTrailingInt(rowKey, Integer.BYTES * 2);
            int namespaceLength = readTrailingInt(rowKey, Integer.BYTES);
            return keyLength >= 0
                    && namespaceLength >= 0
                    && keyLength + namespaceLength == keyNamespacePrefixLength;
        }
        if (mapKeyLengthStored) {
            int keyLength = readTrailingInt(rowKey, Integer.BYTES);
            return keyLength >= 0 && keyLength <= keyNamespacePrefixLength;
        }
        int namespaceLength = readTrailingInt(rowKey, Integer.BYTES);
        return namespaceLength >= 0 && namespaceLength <= keyNamespacePrefixLength;
    }

    /** The map-entry scan starts at key + namespace + 0x00. */
    private static byte[] scanStartKey(byte[] keyNamespacePrefix) {
        return appendByte(keyNamespacePrefix, (byte) 0x00);
    }

    /** The map-entry scan stops before key + namespace + 0x01. */
    private static byte[] scanEndKey(byte[] keyNamespacePrefix) {
        return appendByte(keyNamespacePrefix, (byte) 0x01);
    }

    private static byte[] appendByte(byte[] bytes, byte suffix) {
        byte[] result = Arrays.copyOf(bytes, bytes.length + 1);
        result[bytes.length] = suffix;
        return result;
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

    /** Shared cursor lifecycle and batch traversal for all MapState streaming projections. */
    private final class StreamingMapIterator<T> implements Iterator<T> {
        private DirectScanCursor cursor;
        private final int bucket;
        private final byte[] serializedKey;
        private final byte[] serializedNamespace;
        private final byte[] keyNamespacePrefix;
        private final MapRowDecoder<T> rowDecoder;

        private DirectScanBatch currentBatch;
        private int currentBatchIndex;
        private T nextItem;
        private boolean hasNextItem;
        private boolean finished;
        private ByteBuffer nextRowKey;
        private ByteBuffer lastReturnedKey;
        private byte[] resumeKey;
        private boolean skipResumeKey;
        private boolean canRemove;

        private StreamingMapIterator(
                int bucket,
                byte[] serializedKey,
                byte[] keyNamespacePrefix,
                MapRowDecoder<T> rowDecoder) {
            this.bucket = bucket;
            this.serializedKey = serializedKey;
            this.serializedNamespace =
                    Arrays.copyOfRange(keyNamespacePrefix, serializedKey.length, keyNamespacePrefix.length);
            this.keyNamespacePrefix = keyNamespacePrefix;
            this.rowDecoder = rowDecoder;
        }

        private void openCursor() {
            Preconditions.checkState(!iterationClosed, "Cobble map state is closed.");
            DirectScanBounds bounds = prepareDirectScanBounds(keyNamespacePrefix);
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
                saveResumeKey();
                delete(bucket, resumeKey);
                canRemove = false;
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
                    if (!startsWithMapKeyNamespacePrefix(rowKey, keyNamespacePrefix)) {
                        finish();
                        return;
                    }
                    nextItem = rowDecoder.decode(row, rowKey, keyNamespacePrefix.length);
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
