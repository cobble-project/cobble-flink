package io.cobble.flink.state;

import io.cobble.Config;
import io.cobble.RecoveryMode;
import io.cobble.RescaleOptions;
import io.cobble.ShardSnapshot;
import io.cobble.flink.common.CobbleFlinkStorageConfig;
import io.cobble.flink.common.CobbleNativeMetrics;
import io.cobble.flink.common.CobbleSnapshotVolumeRoots;
import io.cobble.flink.common.CobbleStateDescriptor;
import io.cobble.structured.Db;
import io.cobble.structured.ImportStorageMode;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.query.TaskKvStateRegistry;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.InternalKeyContextImpl;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupsSavepointStateHandle;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.StateSerializerProvider;
import org.apache.flink.runtime.state.metrics.LatencyTrackingStateConfig;
import org.apache.flink.runtime.state.metrics.SizeTrackingStateConfig;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.Preconditions;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

/** Builder that prepares Cobble resources for the current keyed backend shell. */
final class CobbleKeyedStateBackendBuilder<K> {

    private static final String COBBLE_CONFIG_FILE_PREFIX = "cobble-config-";
    private static final String COBBLE_DB_DIR_NAME = "cobble-db";
    private static final String COBBLE_LOG_FILE_NAME = "cobble.log";
    private final Environment env;
    private final MetricGroup metricGroup;
    private final TaskKvStateRegistry kvStateRegistry;
    private final TypeSerializer<K> keySerializer;
    private final int numberOfKeyGroups;
    private final KeyGroupRange keyGroupRange;
    private final TtlTimeProvider ttlTimeProvider;
    private final LatencyTrackingStateConfig latencyTrackingStateConfig;
    private final SizeTrackingStateConfig sizeTrackingStateConfig;
    private final CloseableRegistry cancelStreamRegistry;
    private final Collection<KeyedStateHandle> restoreStateHandles;
    private final File instanceBasePath;
    private final String checkpointScopeDirectoryName;
    private final CobbleMemoryConfiguration memoryConfiguration;
    private final String checkpointDirectory;
    private final boolean localDirPrimaryHighPriority;
    private final double managedMemoryFraction;
    private final boolean manualTtlTimeProviderForTests;
    private final Configuration flinkConfig;
    private final CobbleStateBackend.PriorityQueueStateType priorityQueueStateType;
    /**
     * Populated by {@link #openDb} on the canonical-savepoint branch and consumed by {@link
     * #build()} when constructing the backend. Empty (not {@code null}) for native Cobble restore
     * and fresh-start cases so the backend always sees a deterministic value.
     */
    private Map<String, RestoredKeyedStateMetadata> restoredCanonicalMetadata =
            Collections.emptyMap();

    CobbleKeyedStateBackendBuilder(
            Environment env,
            MetricGroup metricGroup,
            TaskKvStateRegistry kvStateRegistry,
            TypeSerializer<K> keySerializer,
            int numberOfKeyGroups,
            KeyGroupRange keyGroupRange,
            TtlTimeProvider ttlTimeProvider,
            LatencyTrackingStateConfig latencyTrackingStateConfig,
            SizeTrackingStateConfig sizeTrackingStateConfig,
            CloseableRegistry cancelStreamRegistry,
            Collection<KeyedStateHandle> restoreStateHandles,
            File instanceBasePath,
            String checkpointScopeDirectoryName,
            CobbleMemoryConfiguration memoryConfiguration,
            String checkpointDirectory,
            boolean localDirPrimaryHighPriority,
            double managedMemoryFraction,
            boolean manualTtlTimeProviderForTests,
            Configuration flinkConfig,
            CobbleStateBackend.PriorityQueueStateType priorityQueueStateType) {
        this.env = env;
        this.metricGroup = metricGroup;
        this.kvStateRegistry = kvStateRegistry;
        this.keySerializer = keySerializer;
        this.numberOfKeyGroups = numberOfKeyGroups;
        this.keyGroupRange = keyGroupRange;
        this.ttlTimeProvider = ttlTimeProvider;
        this.latencyTrackingStateConfig = latencyTrackingStateConfig;
        this.sizeTrackingStateConfig = sizeTrackingStateConfig;
        this.cancelStreamRegistry = cancelStreamRegistry;
        this.restoreStateHandles = restoreStateHandles;
        this.instanceBasePath = instanceBasePath;
        this.checkpointScopeDirectoryName = checkpointScopeDirectoryName;
        this.memoryConfiguration = memoryConfiguration;
        this.checkpointDirectory = checkpointDirectory;
        this.localDirPrimaryHighPriority = localDirPrimaryHighPriority;
        this.managedMemoryFraction = managedMemoryFraction;
        this.manualTtlTimeProviderForTests = manualTtlTimeProviderForTests;
        this.flinkConfig = flinkConfig;
        this.priorityQueueStateType = priorityQueueStateType;
    }

    /** Builds the keyed backend after Cobble resources are prepared. */
    CobbleKeyedStateBackend<K> build() throws IOException {
        CloseableRegistry cancelStreamRegistryForBackend = new CloseableRegistry();
        validateTimerBackendRestoreCompatibility();
        StateSerializerProvider<K> keySerializerProvider =
                StateSerializerProvider.fromNewRegisteredSerializer(keySerializer);
        CobbleBackendResources resources =
                prepareCobbleResources(keySerializerProvider, cancelStreamRegistryForBackend);
        boolean success = false;
        try {
            // Restored native timer queues can contain rows before Flink recreates their logical
            // queue objects. Mark their cached sizes unknown so size() discovers them lazily.
            boolean restoredNativeQueuesMayContainEntries =
                    restoreStateHandles != null && !restoreStateHandles.isEmpty();
            List<CobbleStateDescriptor> restoredStateDescriptors = readRestoredStateDescriptors();
            CobbleKeyedStateBackend<K> backend =
                    new CobbleKeyedStateBackend<>(
                            kvStateRegistry,
                            keySerializerProvider.currentSchemaSerializer(),
                            env.getUserCodeClassLoader().asClassLoader(),
                            env.getExecutionConfig(),
                            ttlTimeProvider,
                            latencyTrackingStateConfig,
                            sizeTrackingStateConfig,
                            cancelStreamRegistryForBackend,
                            new InternalKeyContextImpl<>(keyGroupRange, numberOfKeyGroups),
                            resources.instanceBasePath,
                            resources.volumePath,
                            resources.configPath,
                            resources.config,
                            new CobbleSnapshotConfig(
                                    CobbleFlinkStorageConfig.from(flinkConfig)
                                            .withRoutes(resources.config),
                                    flinkConfig
                                            .get(
                                                    org.apache.flink.configuration
                                                            .CheckpointingOptions
                                                            .CHECKPOINTING_TIMEOUT)
                                            .toMillis()),
                            resources.db,
                            resources.nativeMetricsMonitor,
                            manualTtlTimeProviderForTests,
                            restoredNativeQueuesMayContainEntries,
                            priorityQueueStateType,
                            restoredCanonicalMetadata,
                            restoredStateDescriptors);
            success = true;
            return backend;
        } finally {
            if (!success) {
                IOUtils.closeQuietly(cancelStreamRegistryForBackend);
                resources.close();
            }
        }
    }

    private int positiveAsyncThreadCount(ConfigOption<Integer> option) {
        int value = flinkConfig.get(option);
        Preconditions.checkArgument(value > 0, "%s must be greater than zero.", option.key());
        return value;
    }

    /** Builds Flink 2.1's asynchronous keyed-state backend over the same Cobble resources. */
    CobbleAsyncKeyedStateBackend<K> buildAsync() throws IOException {
        CloseableRegistry cancelStreamRegistryForBackend = new CloseableRegistry();
        validateTimerBackendRestoreCompatibility();
        StateSerializerProvider<K> keySerializerProvider =
                StateSerializerProvider.fromNewRegisteredSerializer(keySerializer);
        CobbleBackendResources resources =
                prepareCobbleResources(keySerializerProvider, cancelStreamRegistryForBackend);
        boolean success = false;
        try {
            boolean restoredNativeQueuesMayContainEntries =
                    restoreStateHandles != null && !restoreStateHandles.isEmpty();
            CobbleAsyncKeyedStateBackend<K> backend =
                    new CobbleAsyncKeyedStateBackend<>(
                            env.getExecutionConfig(),
                            ttlTimeProvider,
                            keySerializerProvider.currentSchemaSerializer(),
                            new InternalKeyContextImpl<>(keyGroupRange, numberOfKeyGroups),
                            cancelStreamRegistryForBackend,
                            resources.instanceBasePath,
                            resources.volumePath,
                            resources.configPath,
                            resources.config,
                            new CobbleSnapshotConfig(
                                    CobbleFlinkStorageConfig.from(flinkConfig)
                                            .withRoutes(resources.config),
                                    flinkConfig
                                            .get(
                                                    org.apache.flink.configuration
                                                            .CheckpointingOptions
                                                            .CHECKPOINTING_TIMEOUT)
                                            .toMillis()),
                            resources.db,
                            resources.nativeMetricsMonitor,
                            positiveAsyncThreadCount(CobbleOptions.ASYNC_READ_THREADS),
                            positiveAsyncThreadCount(CobbleOptions.ASYNC_WRITE_THREADS),
                            restoredNativeQueuesMayContainEntries,
                            priorityQueueStateType,
                            restoredCanonicalMetadata,
                            readRestoredStateDescriptors());
            success = true;
            return backend;
        } finally {
            if (!success) {
                IOUtils.closeQuietly(cancelStreamRegistryForBackend);
                resources.close();
            }
        }
    }

    /**
     * Prevents a Cobble-backed timer checkpoint from silently losing native timers when restored
     * into heap queues. Cobble checkpoints split timer state between native priority-queue column
     * families and Flink's legacy overlay snapshot; restoring only the overlay into HEAP would drop
     * the native tail.
     */
    private void validateTimerBackendRestoreCompatibility() throws IOException {
        if (priorityQueueStateType != CobbleStateBackend.PriorityQueueStateType.HEAP
                || restoreStateHandles == null
                || restoreStateHandles.isEmpty()) {
            return;
        }
        for (RestoreSource restoreSource : readRestoreSources()) {
            if (restoreSource.metadata.containsCobbleTimers()) {
                throw new UnsupportedOperationException(
                        "Cannot restore a checkpoint written with the COBBLE timer-service "
                                + "backend into HEAP timer queues. Keep "
                                + CobbleOptions.TIMER_SERVICE_FACTORY.key()
                                + " unchanged across restore.");
            }
        }
    }

    /** Normalizes checkpoint URIs into the set of schemes Cobble currently understands. */
    static String normalizeCheckpointDirectory(String checkpointDirectory) {
        return CobblePathUtils.normalizeStorageDirectory(checkpointDirectory);
    }

    /** Creates the Cobble volume descriptors that mirror the resolved local/remote layout. */
    static List<Config.VolumeDescriptor> createVolumeDescriptors(
            File instanceBasePath,
            String checkpointScopeDirectoryName,
            String checkpointDirectory,
            boolean localDirPrimaryHighPriority) {
        return createVolumeDescriptors(
                instanceBasePath,
                checkpointScopeDirectoryName,
                checkpointDirectory,
                localDirPrimaryHighPriority,
                new Configuration());
    }

    /** Creates the Cobble volume descriptors that mirror the resolved local/remote layout. */
    static List<Config.VolumeDescriptor> createVolumeDescriptors(
            File instanceBasePath,
            String checkpointScopeDirectoryName,
            String checkpointDirectory,
            boolean localDirPrimaryHighPriority,
            Configuration flinkConfig) {
        File localVolumePath = new File(instanceBasePath, COBBLE_DB_DIR_NAME);
        String normalizedLocalVolumePath = normalizeLocalPath(localVolumePath);
        String normalizedCheckpointDirectory = normalizeCheckpointDirectory(checkpointDirectory);

        if (normalizedCheckpointDirectory == null) {
            return Collections.singletonList(
                    Config.VolumeDescriptor.singleVolume(normalizedLocalVolumePath));
        }

        Config.VolumeDescriptor checkpointVolume = new Config.VolumeDescriptor();
        checkpointVolume.baseDir =
                createCheckpointVolumeBaseDir(
                        normalizedCheckpointDirectory, checkpointScopeDirectoryName);
        checkpointVolume.kinds =
                Arrays.asList(
                        localDirPrimaryHighPriority
                                ? Config.VolumeUsageKind.PRIMARY_DATA_PRIORITY_LOW
                                : Config.VolumeUsageKind.PRIMARY_DATA_PRIORITY_HIGH,
                        Config.VolumeUsageKind.META,
                        Config.VolumeUsageKind.SNAPSHOT);
        CobbleFlinkStorageConfig.from(flinkConfig).fill(checkpointVolume);

        Config.VolumeDescriptor localVolume = new Config.VolumeDescriptor();
        localVolume.baseDir = normalizedLocalVolumePath;
        localVolume.kinds =
                Collections.singletonList(
                        localDirPrimaryHighPriority
                                ? Config.VolumeUsageKind.PRIMARY_DATA_PRIORITY_HIGH
                                : Config.VolumeUsageKind.CACHE);

        return Arrays.asList(checkpointVolume, localVolume);
    }

    /** Creates the local working directory, writes config JSON, and opens the Cobble DB. */
    private CobbleBackendResources prepareCobbleResources(
            StateSerializerProvider<K> keySerializerProvider,
            CloseableRegistry cancelStreamRegistryForBackend)
            throws IOException {
        // Everything that creates on-disk artifacts for this backend instance must live inside a
        // single failure-cleanup try/finally. Even calls that look read-only (createVolumeLayout)
        // invoke rejectMixedRestoreHandles() / readRestoreSources() and can throw after
        // instanceBasePath has already been materialized on disk. Wrapping them here ensures a
        // failed restore never leaves a job_<id>/op_<name> tree behind.
        Files.createDirectories(instanceBasePath.toPath());
        Db db = null;
        CobbleNativeMetrics.Monitor nativeMetricsMonitor = null;
        boolean success = false;
        try {
            VolumeLayout volumeLayout = createVolumeLayout();
            Files.createDirectories(volumeLayout.localVolumePath.toPath());

            Path configPath =
                    new File(
                                    instanceBasePath,
                                    COBBLE_CONFIG_FILE_PREFIX + UUID.randomUUID() + ".json")
                            .toPath();
            Config config = createCobbleConfig(volumeLayout);
            Files.write(configPath, config.toJson().getBytes(StandardCharsets.UTF_8));

            db = openDb(configPath, keySerializerProvider);
            nativeMetricsMonitor = CobbleNativeMetrics.register(metricGroup, db::metrics);
            cancelStreamRegistryForBackend.registerCloseable(nativeMetricsMonitor);
            CobbleBackendResources resources =
                    new CobbleBackendResources(
                            instanceBasePath,
                            volumeLayout.localVolumePath,
                            configPath,
                            config,
                            db,
                            nativeMetricsMonitor);
            success = true;
            return resources;
        } finally {
            if (!success) {
                IOUtils.closeQuietly(nativeMetricsMonitor);
                if (db != null) {
                    db.close();
                }
                deleteInstanceDirectories(instanceBasePath);
            }
        }
    }

    /**
     * Deletes the per-subtask instance directory and, only when the parent {@code
     * job_<id>/op_<name>} wrapper has been observed as empty, deletes that wrapper too. We do not
     * remove the wrapper when {@code listFiles()} returns {@code null} (I/O failure or wrapper
     * already gone) — leaving the directory in place is preferable to deleting a tree we cannot
     * safely characterize, especially when another concurrent subtask may still own a sibling. The
     * configured {@code LOCAL_DIRECTORIES} root is shared across backends and is never removed
     * here.
     */
    @org.apache.flink.annotation.VisibleForTesting
    static void deleteInstanceDirectories(File instanceBasePath) throws IOException {
        org.apache.flink.util.FileUtils.deleteDirectory(instanceBasePath);
        File jobOperatorDir = instanceBasePath.getParentFile();
        if (jobOperatorDir == null || !jobOperatorDir.isDirectory()) {
            return;
        }
        File[] siblings = jobOperatorDir.listFiles();
        if (siblings != null && siblings.length == 0) {
            org.apache.flink.util.FileUtils.deleteDirectory(jobOperatorDir);
        }
    }

    /** Computes the local volume root and the full Cobble volume list for this backend instance. */
    private VolumeLayout createVolumeLayout() throws IOException {
        boolean dedicatedCompaction = CobbleFlinkConfigMapper.usesDedicatedCompaction(flinkConfig);
        if (dedicatedCompaction && normalizeCheckpointDirectory(checkpointDirectory) == null) {
            throw new IOException(
                    CobbleOptions.COMPACTION_MODE.key()
                            + "=dedicated requires shared checkpoint storage");
        }
        boolean useLocalPrimary = localDirPrimaryHighPriority && !dedicatedCompaction;
        File localVolumePath = new File(instanceBasePath, COBBLE_DB_DIR_NAME);
        List<Config.VolumeDescriptor> volumes =
                new ArrayList<>(
                        createVolumeDescriptors(
                                instanceBasePath,
                                checkpointScopeDirectoryName,
                                checkpointDirectory,
                                useLocalPrimary,
                                flinkConfig));
        addRestoreSourceVolumes(volumes);
        return new VolumeLayout(localVolumePath, volumes);
    }

    /**
     * Keeps source checkpoint volumes available while a restored backend opens its writable DB.
     *
     * <p>Snapshot manifests contain absolute paths into the source operator's shared-state volume.
     * A new Flink job receives a fresh shared-state directory, so native restore cannot resolve
     * those paths unless the source volume is also present in the new config. A same-range restore
     * claims its single source DB and resumes it in place, so that source volume remains writable.
     * Rescale creates a new DB from one or more source manifests instead, so its source volumes
     * stay READONLY.
     */
    private void addRestoreSourceVolumes(List<Config.VolumeDescriptor> volumes) throws IOException {
        if (restoreStateHandles == null
                || restoreStateHandles.isEmpty()
                || isCanonicalSavepointRestore()) {
            return;
        }

        rejectMixedRestoreHandles();

        List<RestoreSource> restoreSources = readRestoreSources();
        boolean useLocalPrimary =
                localDirPrimaryHighPriority
                        && !CobbleFlinkConfigMapper.usesDedicatedCompaction(flinkConfig);
        boolean resumeSingleSource = canResumeSingleSource(restoreSources);
        List<Config.VolumeDescriptor> claimedSourceVolumes = new ArrayList<>();
        Set<String> configuredBaseDirectories = new LinkedHashSet<>();
        for (Config.VolumeDescriptor volume : volumes) {
            configuredBaseDirectories.add(volume.baseDir);
        }
        for (RestoreSource restoreSource : restoreSources) {
            String sourceVolumeDirectory =
                    CobblePathUtils.snapshotVolumeDirectory(
                            restoreSource.metadata.shardSnapshot().manifestPath,
                            restoreSource.metadata.shardSnapshot().dbId);
            if (!configuredBaseDirectories.add(sourceVolumeDirectory)) {
                continue;
            }

            Config.VolumeDescriptor sourceVolume = new Config.VolumeDescriptor();
            sourceVolume.baseDir = sourceVolumeDirectory;
            sourceVolume.kinds =
                    resumeSingleSource
                            ? Arrays.asList(
                                    useLocalPrimary
                                            ? Config.VolumeUsageKind.PRIMARY_DATA_PRIORITY_LOW
                                            : Config.VolumeUsageKind.PRIMARY_DATA_PRIORITY_HIGH,
                                    Config.VolumeUsageKind.META,
                                    Config.VolumeUsageKind.SNAPSHOT)
                            : Collections.singletonList(Config.VolumeUsageKind.READONLY);
            CobbleFlinkStorageConfig.from(flinkConfig).fill(sourceVolume);
            if (resumeSingleSource) {
                claimedSourceVolumes.add(sourceVolume);
            } else {
                volumes.add(sourceVolume);
            }
        }
        // Exact snapshot resume loads the selected manifest from the first snapshot-persistable
        // volume. Put the claimed source first before the restored DB starts writing snapshots for
        // the new job.
        volumes.addAll(0, claimedSourceVolumes);
        List<String> inheritedRoots = new ArrayList<>();
        for (RestoreSource source : restoreSources) {
            inheritedRoots.addAll(source.metadata.volumeDirectories());
        }
        CobbleSnapshotVolumeRoots.addReadonlyVolumes(
                volumes,
                inheritedRoots,
                volume -> CobbleFlinkStorageConfig.from(flinkConfig).fill(volume));
    }

    /** Fills the Cobble config object with volume, bucket, and memory settings. */
    private Config createCobbleConfig(VolumeLayout volumeLayout) {
        Config config = new Config().numColumns(1).totalBuckets(numberOfKeyGroups);
        for (Config.VolumeDescriptor volume : volumeLayout.volumes) {
            config.addVolume(volume);
        }
        config.ttlEnabled = Boolean.TRUE;
        config.timeProvider =
                manualTtlTimeProviderForTests
                        ? Config.TimeProviderKind.MANUAL
                        : Config.TimeProviderKind.SYSTEM;
        config.logPath = new File(instanceBasePath, COBBLE_LOG_FILE_NAME).getAbsolutePath();
        config.logConsole = Boolean.FALSE;

        OptionalLong totalMemoryBytes =
                memoryConfiguration.resolveTotalMemoryBytes(env, managedMemoryFraction);
        config.memtableBufferCount = memoryConfiguration.getMemtableBufferCount();

        if (totalMemoryBytes.isPresent()) {
            long totalMemoryBudget = totalMemoryBytes.getAsLong();
            int memtableBufferCount = memoryConfiguration.getMemtableBufferCount();
            long minimumWriteBudget = Math.min(totalMemoryBudget, memtableBufferCount);
            long desiredWriteBudget =
                    Math.round(totalMemoryBudget * memoryConfiguration.getMemtableBufferRatio());
            long writeBufferBudget =
                    Math.max(minimumWriteBudget, Math.min(totalMemoryBudget, desiredWriteBudget));
            long perMemtableCapacity = Math.max(1L, writeBufferBudget / memtableBufferCount);
            long blockCacheBudget = Math.max(0L, totalMemoryBudget - writeBufferBudget);

            config.memtableCapacity = toIntBytes("memtable capacity", perMemtableCapacity);
            config.blockCacheSize = toIntBytes("block cache size", blockCacheBudget);

            Config.ReaderConfigEntry reader = new Config.ReaderConfigEntry();
            reader.blockCacheSize = config.blockCacheSize;
            config.reader = reader;
        }

        CobbleFlinkConfigMapper.applyExposedOptions(config, flinkConfig);
        return config;
    }

    private Db openDb(Path configPath, StateSerializerProvider<K> keySerializerProvider)
            throws IOException {
        if (restoreStateHandles == null || restoreStateHandles.isEmpty()) {
            return Db.open(
                    configPath.toString(),
                    keyGroupRange.getStartKeyGroup(),
                    keyGroupRange.getEndKeyGroup());
        }

        rejectMixedRestoreHandles();

        if (isCanonicalSavepointRestore()) {
            Db db =
                    Db.open(
                            configPath.toString(),
                            keyGroupRange.getStartKeyGroup(),
                            keyGroupRange.getEndKeyGroup());
            boolean success = false;
            try {
                restoredCanonicalMetadata =
                        new CanonicalSavepointRestoreOperation<>(
                                        db,
                                        keyGroupRange,
                                        numberOfKeyGroups,
                                        env.getUserCodeClassLoader().asClassLoader(),
                                        restoreStateHandles,
                                        // Throw-away provider for the preflight pass: Flink mutates
                                        // it once via
                                        // setPreviousSerializerSnapshotForRestoredState,
                                        // so it cannot be the same instance the import pass uses.
                                        () ->
                                                StateSerializerProvider.fromNewRegisteredSerializer(
                                                        keySerializer),
                                        // Import pass must run on the builder's own provider so
                                        // that currentSchemaSerializer() reflects any reconfigured
                                        // key serializer Flink returned for the running job; the
                                        // backend below is constructed from this same instance.
                                        keySerializerProvider)
                                .restore();
                success = true;
                return db;
            } catch (org.apache.flink.util.StateMigrationException e) {
                throw new IOException("Failed to restore canonical savepoint state.", e);
            } finally {
                if (!success) {
                    db.close();
                }
            }
        }

        List<RestoreSource> restoreSources = readRestoreSources();
        if (restoreSources.isEmpty()) {
            throw new IOException(
                    "Cobble restore did not receive any readable checkpoint handles.");
        }
        if (canResumeSingleSource(restoreSources)) {
            ShardSnapshot snapshot = restoreSources.get(0).metadata.shardSnapshot();
            return Db.resumeFromSnapshot(
                    configPath.toString(),
                    snapshot.snapshotId,
                    snapshot.dbId,
                    RecoveryMode.SNAPSHOT_ONLY);
        }
        return restoreRescaledDb(configPath, restoreSources);
    }

    private boolean canResumeSingleSource(List<RestoreSource> restoreSources) {
        return restoreSources.size() == 1
                && !restoreSources.get(0).metadata.exportedSavepoint()
                && keyGroupRange.equals(restoreSources.get(0).keyGroupRange);
    }

    private List<RestoreSource> readRestoreSources() throws IOException {
        List<RestoreSource> restoreSources = new ArrayList<>(restoreStateHandles.size());
        for (KeyedStateHandle restoreHandle : restoreStateHandles) {
            Preconditions.checkNotNull(
                    restoreHandle, "Cobble restore received a null keyed state handle.");
            if (!(restoreHandle instanceof IncrementalRemoteKeyedStateHandle)) {
                throw new UnsupportedOperationException(
                        "Cobble restore currently supports only IncrementalRemoteKeyedStateHandle, but found "
                                + restoreHandle.getClass().getName()
                                + '.');
            }
            IncrementalRemoteKeyedStateHandle incrementalHandle =
                    (IncrementalRemoteKeyedStateHandle) restoreHandle;
            if (incrementalHandle.getMetaDataStateHandle() == null) {
                throw new IOException("Cobble restore handle did not include checkpoint metadata.");
            }
            CobbleSnapshotMetadata metadata;
            try (org.apache.flink.core.fs.FSDataInputStream inputStream =
                    incrementalHandle.getMetaDataStateHandle().openInputStream()) {
                metadata = CobbleSnapshotMetadata.read(new DataInputViewStreamWrapper(inputStream));
            }
            restoreSources.add(new RestoreSource(incrementalHandle.getKeyGroupRange(), metadata));
        }
        restoreSources.sort(
                Comparator.comparingInt(source -> source.keyGroupRange.getStartKeyGroup()));
        return restoreSources;
    }

    private List<CobbleStateDescriptor> readRestoredStateDescriptors() throws IOException {
        if (restoreStateHandles == null
                || restoreStateHandles.isEmpty()
                || isCanonicalSavepointRestore()) {
            return Collections.emptyList();
        }
        Map<String, CobbleStateDescriptor> descriptors = new LinkedHashMap<>();
        for (RestoreSource source : readRestoreSources()) {
            for (CobbleStateDescriptor descriptor : source.metadata.stateDescriptors()) {
                String key = descriptor.stateIdentity();
                CobbleStateDescriptor existing = descriptors.putIfAbsent(key, descriptor);
                if (existing != null && !existing.equals(descriptor)) {
                    throw new IOException(
                            "Cobble restore found conflicting row format descriptors for state '"
                                    + descriptor.stateName()
                                    + "': "
                                    + existing
                                    + " and "
                                    + descriptor
                                    + '.');
                }
            }
        }
        return new ArrayList<>(descriptors.values());
    }

    private boolean isCanonicalSavepointRestore() {
        if (restoreStateHandles == null || restoreStateHandles.isEmpty()) {
            return false;
        }
        for (KeyedStateHandle restoreStateHandle : restoreStateHandles) {
            if (!(restoreStateHandle instanceof KeyGroupsSavepointStateHandle)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Fails fast when canonical savepoint handles are mixed with any other Flink keyed-state handle
     * class. Mixing cannot produce a consistent restore: canonical handles require importing into a
     * fresh DB, while every other handle (native Cobble incremental, or any third-party handle)
     * resumes an existing Cobble DB. This is enforced before any writable DB is opened so a partial
     * import never leaves a usable backend behind. The error lists the distinct conflicting handle
     * class names so the operator can identify the offending source.
     */
    private void rejectMixedRestoreHandles() {
        if (restoreStateHandles == null || restoreStateHandles.isEmpty()) {
            return;
        }
        Set<String> canonicalClasses = new LinkedHashSet<>();
        Set<String> nonCanonicalClasses = new LinkedHashSet<>();
        for (KeyedStateHandle handle : restoreStateHandles) {
            if (handle == null) {
                continue;
            }
            String className = handle.getClass().getName();
            if (handle instanceof KeyGroupsSavepointStateHandle) {
                canonicalClasses.add(className);
            } else {
                nonCanonicalClasses.add(className);
            }
        }
        if (!canonicalClasses.isEmpty() && !nonCanonicalClasses.isEmpty()) {
            throw new UnsupportedOperationException(
                    "Cobble cannot restore from a mix of canonical savepoint handles "
                            + canonicalClasses
                            + " and non-canonical handles "
                            + nonCanonicalClasses
                            + ". Restart the job from a single source: either a canonical "
                            + "savepoint or a Cobble checkpoint.");
        }
    }

    private Db restoreRescaledDb(Path configPath, List<RestoreSource> restoreSources)
            throws IOException {
        List<RestoreSource> relevantSources = new ArrayList<>(restoreSources.size());
        for (RestoreSource source : restoreSources) {
            if (hasIntersection(source.keyGroupRange, keyGroupRange)) {
                relevantSources.add(source);
            }
        }
        if (relevantSources.isEmpty()) {
            throw new UnsupportedOperationException(
                    "Cobble restore could not find any checkpoint shard covering backend range "
                            + keyGroupRange
                            + '.');
        }
        ensureRestoreCoverage(relevantSources);

        RestoreSource baseSource = selectBaseSource(relevantSources);
        CobbleSnapshotMetadata baseMetadata = baseSource.metadata;
        // Flink can retry from the source checkpoint. The next checkpoint persists the final
        // topology, so skip snapshots around intermediate bucket changes.
        RescaleOptions rescaleOptions = new RescaleOptions();
        rescaleOptions.snapshotBefore = false;
        rescaleOptions.snapshotAfter = false;
        Db db =
                Db.openNewWithManifestPath(
                        configPath.toString(),
                        baseMetadata.shardSnapshot().manifestPath,
                        null,
                        null,
                        ImportStorageMode.ADOPT_ASYNC);
        boolean success = false;
        try {
            shrinkBaseSourceToTargetRange(db, baseSource.keyGroupRange, rescaleOptions);
            for (RestoreSource source : relevantSources) {
                if (source == baseSource) {
                    continue;
                }
                int[] intersectionStarts = new int[] {intersectionStart(source.keyGroupRange)};
                int[] intersectionEnds = new int[] {intersectionEnd(source.keyGroupRange)};
                db.expandBucketFromManifest(
                        source.metadata.shardSnapshot().dbId,
                        source.metadata.shardSnapshot().manifestPath,
                        intersectionStarts,
                        intersectionEnds,
                        ImportStorageMode.ADOPT_ASYNC,
                        rescaleOptions);
            }
            if (relevantSources.stream().anyMatch(source -> source.metadata.exportedSavepoint())) {
                db.waitForImportAdoption(
                        flinkConfig
                                .get(
                                        org.apache.flink.configuration.CheckpointingOptions
                                                .CHECKPOINTING_TIMEOUT)
                                .toMillis());
            }
            success = true;
            return db;
        } finally {
            if (!success) {
                db.close();
            }
        }
    }

    private RestoreSource selectBaseSource(List<RestoreSource> restoreSources) {
        RestoreSource baseSource = null;
        int bestOverlap = -1;
        for (RestoreSource source : restoreSources) {
            int overlapSize = overlapSize(source.keyGroupRange);
            if (overlapSize > bestOverlap) {
                bestOverlap = overlapSize;
                baseSource = source;
            }
        }
        return Preconditions.checkNotNull(baseSource);
    }

    private void shrinkBaseSourceToTargetRange(
            Db db, KeyGroupRange sourceRange, RescaleOptions rescaleOptions) {
        List<Integer> rangeStarts = new ArrayList<>(2);
        List<Integer> rangeEnds = new ArrayList<>(2);
        if (sourceRange.getStartKeyGroup() < keyGroupRange.getStartKeyGroup()) {
            rangeStarts.add(sourceRange.getStartKeyGroup());
            rangeEnds.add(keyGroupRange.getStartKeyGroup() - 1);
        }
        if (sourceRange.getEndKeyGroup() > keyGroupRange.getEndKeyGroup()) {
            rangeStarts.add(keyGroupRange.getEndKeyGroup() + 1);
            rangeEnds.add(sourceRange.getEndKeyGroup());
        }
        if (!rangeStarts.isEmpty()) {
            db.shrinkBucket(
                    rangeStarts.stream().mapToInt(Integer::intValue).toArray(),
                    rangeEnds.stream().mapToInt(Integer::intValue).toArray(),
                    rescaleOptions);
        }
    }

    private void ensureRestoreCoverage(List<RestoreSource> restoreSources) {
        int nextExpected = keyGroupRange.getStartKeyGroup();
        for (RestoreSource source : restoreSources) {
            int intersectionStart = intersectionStart(source.keyGroupRange);
            int intersectionEnd = intersectionEnd(source.keyGroupRange);
            if (intersectionStart > nextExpected) {
                throw new UnsupportedOperationException(
                        "Cobble restore is missing checkpoint shards for key-group range "
                                + KeyGroupRange.of(nextExpected, intersectionStart - 1)
                                + '.');
            }
            nextExpected = Math.max(nextExpected, intersectionEnd + 1);
            if (nextExpected > keyGroupRange.getEndKeyGroup()) {
                return;
            }
        }
        throw new UnsupportedOperationException(
                "Cobble restore is missing checkpoint shards for key-group range "
                        + KeyGroupRange.of(nextExpected, keyGroupRange.getEndKeyGroup())
                        + '.');
    }

    private boolean hasIntersection(KeyGroupRange sourceRange, KeyGroupRange targetRange) {
        return sourceRange.getStartKeyGroup() <= targetRange.getEndKeyGroup()
                && targetRange.getStartKeyGroup() <= sourceRange.getEndKeyGroup();
    }

    private int intersectionStart(KeyGroupRange sourceRange) {
        return Math.max(sourceRange.getStartKeyGroup(), keyGroupRange.getStartKeyGroup());
    }

    private int intersectionEnd(KeyGroupRange sourceRange) {
        return Math.min(sourceRange.getEndKeyGroup(), keyGroupRange.getEndKeyGroup());
    }

    private int overlapSize(KeyGroupRange sourceRange) {
        return intersectionEnd(sourceRange) - intersectionStart(sourceRange) + 1;
    }

    /** Maps the remote checkpoint location to Flink's shared-state base directory. */
    private static String createCheckpointVolumeBaseDir(
            String normalizedCheckpointDirectory, String checkpointScopeDirectoryName) {
        return CobblePathUtils.checkpointOperatorSharedStatePath(
                normalizedCheckpointDirectory, checkpointScopeDirectoryName);
    }

    /** Converts any local filesystem path into a stable file:// URI for Cobble config. */
    static String normalizeLocalPath(File localPath) {
        return CobblePathUtils.normalizeLocalPath(localPath);
    }

    /** Converts long-sized memory values into the int-sized fields expected by Cobble config. */
    private static int toIntBytes(String fieldName, long value) {
        Preconditions.checkArgument(
                value >= 0L, "Cobble %s must be >= 0, but was %s.", fieldName, value);
        try {
            return Math.toIntExact(value);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(
                    "Cobble " + fieldName + " exceeds Integer.MAX_VALUE bytes: " + value + '.', e);
        }
    }

    private static final class CobbleBackendResources implements AutoCloseable {
        private final File instanceBasePath;
        private final File volumePath;
        private final Path configPath;
        private final Config config;
        private final Db db;
        private final CobbleNativeMetrics.Monitor nativeMetricsMonitor;

        private CobbleBackendResources(
                File instanceBasePath,
                File volumePath,
                Path configPath,
                Config config,
                Db db,
                CobbleNativeMetrics.Monitor nativeMetricsMonitor) {
            this.instanceBasePath = instanceBasePath;
            this.volumePath = volumePath;
            this.configPath = configPath;
            this.config = config;
            this.db = db;
            this.nativeMetricsMonitor = nativeMetricsMonitor;
        }

        /** Releases the native DB and removes the temporary local working directory. */
        @Override
        public void close() throws IOException {
            nativeMetricsMonitor.close();
            db.close();
            org.apache.flink.util.FileUtils.deleteDirectory(instanceBasePath);
        }
    }

    private static final class VolumeLayout {
        private final File localVolumePath;
        private final List<Config.VolumeDescriptor> volumes;

        private VolumeLayout(File localVolumePath, List<Config.VolumeDescriptor> volumes) {
            this.localVolumePath = localVolumePath;
            this.volumes = volumes;
        }
    }

    private static final class RestoreSource {
        private final KeyGroupRange keyGroupRange;
        private final CobbleSnapshotMetadata metadata;

        private RestoreSource(KeyGroupRange keyGroupRange, CobbleSnapshotMetadata metadata) {
            this.keyGroupRange = keyGroupRange;
            this.metadata = metadata;
        }
    }
}
