package io.cobble.flink.table;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.cobble.Config;
import io.cobble.Db;
import io.cobble.DbCoordinator;
import io.cobble.ShardSnapshot;
import io.cobble.flink.common.CobbleFlinkStorageConfig;
import io.cobble.flink.common.CobbleSnapshotMetadataCodec;
import io.cobble.flink.common.CobbleSnapshotMetadataPayload;
import io.cobble.table.TablePathRequest;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.StateObjectCollection;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;

class CobbleEmbeddedCheckpointReadPlannerTest {
    @TempDir java.nio.file.Path tempDir;

    @Test
    void keepsInheritedVolumesInTheConfigUsedByThePhysicalReader() throws Exception {
        java.nio.file.Path checkpoint = tempDir.resolve("with-old-root").resolve("chk-1");
        writeCheckpoint(
                checkpoint,
                1L,
                Arrays.asList(
                        checkpoint.resolve("old-volume").toUri().toString(),
                        "s3://bucket/old-checkpoint",
                        "s3://explicit/old-checkpoint",
                        "oss://bucket/old-checkpoint"),
                new OperatorID(13L, 14L));
        Config config = new Config().addVolume(checkpoint.toString()).numColumns(1).totalBuckets(4);
        Config.VolumeDescriptor explicit = new Config.VolumeDescriptor();
        explicit.baseDir = "s3://explicit/current";
        explicit.kinds = Collections.singletonList(Config.VolumeUsageKind.READONLY);
        explicit.accessId = "explicit-access";
        explicit.secretKey = "explicit-secret";
        explicit.customOptions = Collections.singletonMap("region", "explicit-region");
        config.addVolume(explicit);
        Configuration global = new Configuration();
        global.setString("s3.region", "global-region");
        global.setString("s3.endpoint", "localhost:9000");
        global.setString("s3.access-key", "global-access");
        global.setString("s3.secret-key", "global-secret");
        assertTrue(
                CobbleEmbeddedCheckpointReadPlanner.resolve(
                                config,
                                request(checkpoint, Collections.emptyMap()),
                                CobbleFlinkStorageConfig.from(global))
                        .isPresent());
        assertTrue(
                config.volumes.stream()
                        .anyMatch(
                                volume ->
                                        volume.baseDir.endsWith("/old-volume")
                                                && volume.kinds.equals(
                                                        Collections.singletonList(
                                                                Config.VolumeUsageKind.READONLY))));
        Config.VolumeDescriptor remote =
                config.volumes.stream()
                        .filter(volume -> volume.baseDir.equals("s3://bucket/old-checkpoint"))
                        .findFirst()
                        .get();
        assertEquals("global-region", remote.customOptions.get("region"));
        assertEquals("http://localhost:9000", remote.customOptions.get("endpoint"));
        assertEquals("global-access", remote.accessId);
        Config.VolumeDescriptor inheritedExplicit =
                config.volumes.stream()
                        .filter(volume -> volume.baseDir.equals("s3://explicit/old-checkpoint"))
                        .findFirst()
                        .get();
        assertEquals("explicit-access", inheritedExplicit.accessId);
        assertEquals("explicit-region", inheritedExplicit.customOptions.get("region"));
        assertEquals(
                null,
                config.volumes.stream()
                        .filter(volume -> volume.baseDir.startsWith("oss:"))
                        .findFirst()
                        .get()
                        .accessId);
    }

    @Test
    void preservesNativeRootWhenItAlsoContainsCheckpointChildren() throws Exception {
        java.nio.file.Path root = Files.createDirectory(tempDir.resolve("native-root"));
        Config config = new Config().addVolume(root.toString()).numColumns(1).totalBuckets(1);
        ShardSnapshot shard;
        try (Db db = Db.open(config)) {
            shard = db.snapshot();
        }
        try (DbCoordinator coordinator = DbCoordinator.open(config)) {
            coordinator.materializeGlobalSnapshot(1, 1L, Collections.singletonList(shard));
        }
        Files.createDirectories(root.resolve("job").resolve("chk-1"));
        Files.write(root.resolve("job").resolve("chk-1").resolve("_metadata"), new byte[] {1});

        assertTrue(
                !CobbleEmbeddedCheckpointReadPlanner.resolve(
                                config,
                                new TablePathRequest(
                                        root.toUri().toString(),
                                        "data",
                                        null,
                                        Collections.<String, String>emptyMap()))
                        .isPresent());
    }

    @Test
    void publishedAtomicPointerWinsUnlessFlinkCheckpointIsExplicitlySelected() throws Exception {
        java.nio.file.Path root = Files.createDirectory(tempDir.resolve("mixed-root"));
        writeCheckpoint(root.resolve("job").resolve("chk-1"), 1L, new OperatorID(1L, 2L));
        java.nio.file.Path atomic =
                Files.createDirectories(root.resolve("snapshot").resolve("CURRENT-ATOMIC"));
        Files.write(atomic.resolve("00000000000000000001.data"), new byte[] {1});

        Config config = new Config().addVolume(tempDir.toString()).numColumns(1).totalBuckets(4);
        TablePathRequest automatic =
                new TablePathRequest(
                        new Path(root.toUri()).toString(), "state", null, Collections.emptyMap());
        assertTrue(
                CobbleEmbeddedCheckpointReadPlanner.resolve(config.copy(), automatic).isPresent());

        Files.createFile(atomic.resolve("00000000000000000001.complete-1-a505df1b"));
        assertFalse(
                CobbleEmbeddedCheckpointReadPlanner.resolve(config.copy(), automatic).isPresent());
        assertTrue(
                CobbleEmbeddedCheckpointReadPlanner.resolve(
                                config.copy(),
                                request(
                                        root,
                                        Collections.singletonMap(
                                                CobbleEmbeddedCheckpointReadPlanner
                                                        .CHECKPOINT_ID_OPTION,
                                                "1")))
                        .isPresent());
    }

    @Test
    void rejectsMultipleJobTreesAndOperatorsBeforeReadingShardData() throws Exception {
        java.nio.file.Path jobs = Files.createDirectory(tempDir.resolve("jobs"));
        writeCheckpoint(jobs.resolve("job-a").resolve("chk-1"), 1L, new OperatorID(1L, 2L));
        writeCheckpoint(jobs.resolve("job-b").resolve("chk-2"), 2L, new OperatorID(3L, 4L));
        Config config = new Config().addVolume(jobs.toString()).numColumns(1).totalBuckets(4);

        IOException jobsError =
                assertThrows(
                        IOException.class,
                        () ->
                                CobbleEmbeddedCheckpointReadPlanner.resolve(
                                        config,
                                        request(jobs, Collections.<String, String>emptyMap())));
        assertTrue(jobsError.getMessage().contains("multiple job checkpoint trees"));

        java.nio.file.Path checkpoint = Files.createDirectory(tempDir.resolve("savepoint"));
        writeCheckpoint(checkpoint, 3L, new OperatorID(5L, 6L), new OperatorID(7L, 8L));
        IOException operatorsError =
                assertThrows(
                        IOException.class,
                        () ->
                                CobbleEmbeddedCheckpointReadPlanner.resolve(
                                        new Config()
                                                .addVolume(checkpoint.toString())
                                                .numColumns(1)
                                                .totalBuckets(4),
                                        request(
                                                checkpoint,
                                                Collections.<String, String>emptyMap())));
        assertTrue(operatorsError.getMessage().contains("multiple Cobble operators"));
    }

    @Test
    void explicitCheckpointSelectionIgnoresBrokenNewerMetadataButLatestRejectsIt()
            throws Exception {
        java.nio.file.Path job = Files.createDirectory(tempDir.resolve("single-job"));
        java.nio.file.Path older = job.resolve("chk-1");
        writeCheckpoint(older, 1L, new OperatorID(9L, 10L));
        java.nio.file.Path newer = Files.createDirectories(job.resolve("chk-2"));
        Files.write(newer.resolve("_metadata"), new byte[] {1, 2, 3});

        Path entry = new Path(job.toUri());
        assertEquals(
                1L,
                CobbleEmbeddedCheckpointReadPlanner.selectLocation(entry, "1")
                        .checkpoint()
                        .checkpointId());

        assertThrows(
                IOException.class,
                () -> CobbleEmbeddedCheckpointReadPlanner.selectLocation(entry, "latest"));
    }

    private static TablePathRequest request(
            java.nio.file.Path path, java.util.Map<String, String> options) {
        return new TablePathRequest(path.toUri().toString(), "state", null, options);
    }

    private static void writeCheckpoint(
            java.nio.file.Path checkpoint, long checkpointId, OperatorID... operators)
            throws Exception {
        writeCheckpoint(checkpoint, checkpointId, null, operators);
    }

    private static void writeCheckpoint(
            java.nio.file.Path checkpoint,
            long checkpointId,
            java.util.List<String> roots,
            OperatorID... operators)
            throws Exception {
        Files.createDirectories(checkpoint);
        OperatorState[] states = new OperatorState[operators.length];
        for (int index = 0; index < operators.length; index++) {
            java.nio.file.Path payload = checkpoint.resolve("state-" + index);
            writePayload(payload, "db-" + index, checkpointId, roots);
            states[index] = operatorState(operators[index], payload);
        }
        try (DataOutputStream output =
                new DataOutputStream(Files.newOutputStream(checkpoint.resolve("_metadata")))) {
            Checkpoints.storeCheckpointMetadata(
                    new CheckpointMetadata(
                            checkpointId, Arrays.asList(states), Collections.emptyList()),
                    output);
        }
    }

    private static void writePayload(
            java.nio.file.Path payload,
            String dbId,
            long checkpointId,
            java.util.List<String> roots)
            throws Exception {
        ShardSnapshot shard = new ShardSnapshot();
        shard.dbId = dbId;
        // Checkpoint IDs and shard snapshot IDs are intentionally independent.
        shard.snapshotId = 0L;
        shard.manifestPath =
                payload.getParent()
                        .resolve("volume")
                        .resolve("snapshot")
                        .resolve("SNAPSHOT-0")
                        .toUri()
                        .toString();
        ShardSnapshot.Range range = new ShardSnapshot.Range();
        range.start = 0;
        range.end = 3;
        shard.ranges.add(range);
        ShardSnapshot.SnapshotColumnFamily family = new ShardSnapshot.SnapshotColumnFamily();
        family.numColumns = 1;
        family.options.metadata = "{\"format\":\"flink-state\"}";
        shard.columnFamilies.put("state", family);
        try (DataOutputStream output = new DataOutputStream(Files.newOutputStream(payload))) {
            CobbleSnapshotMetadataCodec.write(
                    new CobbleSnapshotMetadataPayload(
                            roots == null
                                    ? Collections.singletonList(
                                            payload.getParent()
                                                    .resolve("old-volume")
                                                    .toUri()
                                                    .toString())
                                    : roots,
                            shard,
                            false,
                            Collections.emptyList(),
                            null),
                    new DataOutputViewStreamWrapper(output));
        }
    }

    private static OperatorState operatorState(OperatorID operatorId, java.nio.file.Path payload)
            throws Exception {
        IncrementalRemoteKeyedStateHandle handle =
                new IncrementalRemoteKeyedStateHandle(
                        UUID.randomUUID(),
                        new KeyGroupRange(0, 3),
                        0L,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new FileStateHandle(new Path(payload.toUri()), Files.size(payload)));
        OperatorState state = new OperatorState(operatorId, 1, 4);
        state.putState(
                0,
                OperatorSubtaskState.builder()
                        .setManagedKeyedState(
                                StateObjectCollection.<KeyedStateHandle>singleton(handle))
                        .build());
        return state;
    }
}
