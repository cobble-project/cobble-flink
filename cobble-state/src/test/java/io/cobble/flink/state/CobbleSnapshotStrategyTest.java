package io.cobble.flink.state;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.cobble.Config;
import io.cobble.ShardSnapshot;
import io.cobble.flink.common.CobbleFlinkStorageConfig;
import io.cobble.flink.common.CobbleStateDescriptor;
import io.cobble.structured.Db;
import io.cobble.structured.ImportStorageMode;

import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.runtime.state.SnapshotStrategy;
import org.apache.flink.runtime.state.filesystem.AbstractFsCheckpointStorageAccess;
import org.apache.flink.runtime.state.memory.MemCheckpointStreamFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

class CobbleSnapshotStrategyTest {
    @Test
    void nativeSavepointCapturesBeforeAsyncMaterializationWithoutPublishingOnlineSnapshot(
            @TempDir Path root) throws Exception {
        Config config = config(root.resolve("source"));
        try (Db db = Db.open(config)) {
            db.put(0, new byte[] {1}, 0, new byte[] {11});
            ShardSnapshot online = db.snapshot();
            Map<Path, String> before = onlineFiles(root.resolve("source"));
            CobbleSnapshotStrategy strategy = strategy(db, config);
            CheckpointOptions options = nativeOptions(root.resolve("savepoint"));
            SnapshotStrategy<KeyedStateHandle, CobbleSnapshotStrategy.CobbleSnapshotResources>
                    bound = strategy.forOptions(options);
            CobbleSnapshotStrategy.CobbleSnapshotResources resources =
                    bound.syncPrepareResources(42L);
            assertNull(strategy.snapshotIdForCheckpoint(42L));
            db.put(0, new byte[] {1}, 0, new byte[] {22});
            db.put(0, new byte[] {2}, 0, new byte[] {33});
            ShardSnapshot exported = resources.awaitSnapshot();
            assertEquals(before, onlineFiles(root.resolve("source")));
            try (CloseableRegistry registry = new CloseableRegistry()) {
                SnapshotResult<KeyedStateHandle> result =
                        bound.asyncSnapshot(
                                        resources,
                                        42L,
                                        0L,
                                        new MemCheckpointStreamFactory(1024 * 1024),
                                        options)
                                .get(registry);
                IncrementalRemoteKeyedStateHandle handle =
                        (IncrementalRemoteKeyedStateHandle) result.getJobManagerOwnedSnapshot();
                try (FSDataInputStream input = handle.getMetaStateHandle().openInputStream()) {
                    assertTrue(
                            CobbleSnapshotMetadata.read(new DataInputViewStreamWrapper(input))
                                    .exportedSavepoint());
                }
                result.discardState();
            }
            resources.release();
            assertFalse(strategy.hasTrackedSnapshot(42L));
            assertEquals(before, onlineFiles(root.resolve("source")));
            try (Db restored =
                    Db.openNewWithManifestPath(
                            config(root.resolve("savepoint/cobble")),
                            exported.manifestPath,
                            null,
                            null,
                            ImportStorageMode.REFERENCE_PERSISTENT)) {
                assertArrayEquals(new byte[] {11}, restored.get(0, new byte[] {1}).getBytes(0));
                assertNull(restored.get(0, new byte[] {2}));
            }
            assertTrue(db.expireSnapshot(online.snapshotId));
            strategy.close();
        }
    }

    @Test
    void releasingSynchronousCaptureCancelsAndCleansOnlyItsDestination(@TempDir Path root)
            throws Exception {
        Config config = config(root.resolve("source"));
        try (Db db = Db.open(config)) {
            db.put(0, new byte[] {1}, 0, new byte[4 * 1024 * 1024]);
            CobbleSnapshotStrategy strategy = strategy(db, config);
            Path savepoint = root.resolve("savepoint");
            Path sibling = savepoint.resolve("cobble/sibling");
            Files.createDirectories(sibling);
            CobbleSnapshotStrategy.CobbleSnapshotResources resources =
                    strategy.forOptions(nativeOptions(savepoint)).syncPrepareResources(42L);
            resources.release();
            resources.release();
            strategy.notifyCheckpointAborted(42L);
            strategy.close();
            assertTrue(Files.isDirectory(sibling));
            try (Stream<Path> files = Files.walk(savepoint)) {
                assertFalse(files.anyMatch(Files::isRegularFile));
            }
            assertTrue(onlineFiles(root.resolve("source")).isEmpty());
            assertNotNull(db.get(0, new byte[] {1}));
            assertEquals(1L, db.snapshot().snapshotId);
        }
    }

    @Test
    void concurrentCallsKeepCaptureDestinationsAndStateSeparate(@TempDir Path root)
            throws Exception {
        Config config = config(root.resolve("source"));
        try (Db db = Db.open(config)) {
            CobbleSnapshotStrategy strategy = strategy(db, config);
            assertSame(
                    strategy,
                    strategy.forOptions(CheckpointOptions.forCheckpointWithDefaultLocation()));
            db.put(0, new byte[] {1}, 0, new byte[] {11});
            CobbleSnapshotStrategy.CobbleSnapshotResources first =
                    strategy.forOptions(nativeOptions(root.resolve("first")))
                            .syncPrepareResources(41L);
            db.put(0, new byte[] {1}, 0, new byte[] {22});
            CobbleSnapshotStrategy.CobbleSnapshotResources second =
                    strategy.forOptions(nativeOptions(root.resolve("second")))
                            .syncPrepareResources(42L);
            db.put(0, new byte[] {1}, 0, new byte[] {33});
            ShardSnapshot a = first.awaitSnapshot();
            ShardSnapshot b = second.awaitSnapshot();
            assertTrue(Path.of(URI.create(a.manifestPath)).startsWith(root.resolve("first")));
            assertTrue(Path.of(URI.create(b.manifestPath)).startsWith(root.resolve("second")));
            try (Db restored =
                    Db.openNewWithManifestPath(
                            config(root.resolve("first/cobble")),
                            a.manifestPath,
                            null,
                            null,
                            ImportStorageMode.REFERENCE_PERSISTENT)) {
                assertArrayEquals(new byte[] {11}, restored.get(0, new byte[] {1}).getBytes(0));
            }
            try (Db restored =
                    Db.openNewWithManifestPath(
                            config(root.resolve("second/cobble")),
                            b.manifestPath,
                            null,
                            null,
                            ImportStorageMode.REFERENCE_PERSISTENT)) {
                assertArrayEquals(new byte[] {22}, restored.get(0, new byte[] {1}).getBytes(0));
            }
            assertTrue(onlineFiles(root.resolve("source")).isEmpty());
            first.release();
            second.release();
            strategy.close();
        }
    }

    private static Config config(Path directory) {
        Config config = new Config().addVolume(directory.toString()).numColumns(1).totalBuckets(1);
        config.jniDirectBufferSize = 8192;
        config.jniDirectBufferPoolSize = 128;
        config.snapshotOnFlush = false;
        return config;
    }

    private static CobbleSnapshotStrategy strategy(Db db, Config config) {
        return new CobbleSnapshotStrategy(
                db,
                KeyGroupRange.of(0, 0),
                () -> true,
                () -> false,
                () ->
                        Collections.singletonList(
                                CobbleStateDescriptor.forKeyValue(
                                        "value", "", CobbleStateDescriptor.StateKind.VALUE)),
                () -> null,
                config,
                new CobbleSnapshotConfig(
                        CobbleFlinkStorageConfig.empty().withRoutes(config), 30000L));
    }

    private static CheckpointOptions nativeOptions(Path destination) {
        return CheckpointOptions.alignedNoTimeout(
                SavepointType.savepoint(SavepointFormatType.NATIVE),
                AbstractFsCheckpointStorageAccess.encodePathAsReference(
                        new org.apache.flink.core.fs.Path(destination.toUri())));
    }

    private static Map<Path, String> onlineFiles(Path root) throws Exception {
        Map<Path, String> files = new TreeMap<>();
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : (Iterable<Path>) paths.filter(Files::isRegularFile)::iterator) {
                String name = path.getFileName().toString();
                if (name.equals("CURRENT") || name.startsWith("SNAPSHOT-")) {
                    files.put(path, Base64.getEncoder().encodeToString(Files.readAllBytes(path)));
                }
            }
        }
        return files;
    }
}
