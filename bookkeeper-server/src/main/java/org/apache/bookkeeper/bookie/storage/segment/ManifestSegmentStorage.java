/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.bookkeeper.bookie.storage.segment;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import javax.crypto.SecretKey;
import org.apache.bookkeeper.common.profile.ProfileDescriptorIdentity;
import org.apache.bookkeeper.common.profile.ProfileDescriptorValidator;
import org.apache.bookkeeper.common.profile.control.ProfileControlRequest;
import org.apache.bookkeeper.common.profile.control.ProfileControlScope;
import org.apache.bookkeeper.common.profile.control.ProfileControlStore;
import org.apache.bookkeeper.common.profile.startup.BookieCompatibilityFact;
import org.apache.bookkeeper.common.profile.startup.Generation;
import org.apache.bookkeeper.common.profile.startup.LocalRecoveryFacts;
import org.apache.bookkeeper.common.profile.startup.ManifestIdentity;
import org.apache.bookkeeper.common.profile.startup.RequiredDeviceManifest;
import org.apache.bookkeeper.common.profile.startup.RollbackSafetyFacts;
import org.apache.bookkeeper.common.profile.startup.StorageIncarnation;
import org.apache.bookkeeper.common.profile.wire.ProfileLedgerContext;
import org.apache.bookkeeper.common.profile.wire.ProfileOperationCodec;
import org.apache.bookkeeper.common.util.nativeio.NativeIO.FileIdentity;
import org.apache.bookkeeper.common.util.nativeio.NativeIOImpl;
import org.apache.bookkeeper.discover.profile.ProfileClosedReconstruction;
import org.apache.bookkeeper.discover.profile.ProfileClosedReconstructionSources;
import org.apache.bookkeeper.discover.profile.ProfileDeleteDelivery;
import org.apache.bookkeeper.discover.profile.ProfileDeleteRecord;
import org.apache.bookkeeper.discover.profile.ProfileLedgerMetadataStore;
import org.apache.bookkeeper.discover.profile.ProfileManifestClosedAdmission;
import org.apache.bookkeeper.discover.profile.ProfileManifestClosedReady;
import org.apache.bookkeeper.discover.profile.ProfileManifestPreparation;
import org.apache.bookkeeper.discover.profile.ProfileManifestWriterConsumption;
import org.apache.bookkeeper.discover.profile.ZKProfileEphemeralRegistrationStore;
import org.apache.bookkeeper.discover.profile.ZKProfileRegistrationStore;
import org.apache.bookkeeper.discover.profile.ZKProfileReservationStore;
import org.apache.bookkeeper.discover.profile.ZKProfileStartupRequirementsStore;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.profile.ProfileInboundPipeline;
import org.apache.bookkeeper.proto.profile.ProfileReceiveBudget;
import org.apache.bookkeeper.tls.SecurityException;
import org.apache.bookkeeper.tls.TLSContextFactory;
import org.apache.bookkeeper.util.DiskChecker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Local Profile-only graph. The manifest fixes routing independently of execution placement. */
final class ManifestSegmentStorage implements AutoCloseable, SegmentProfileAddHandler.DataOperations {
    private static final Logger LOG = LoggerFactory.getLogger(ManifestSegmentStorage.class);
    private static final Set<PosixFilePermission> IMAGE_STAGE_MODE = PosixFilePermissions.fromString("rwx------");

    record Capacity(long dataBytes, long controlBytes) {
        Capacity withAdditionalData(long bytes) {
            return new Capacity(SegmentControlCapacity.sum(dataBytes, bytes), controlBytes);
        }

        Capacity withAdditionalControl(long bytes) {
            return new Capacity(dataBytes, SegmentControlCapacity.sum(controlBytes, bytes));
        }

        Capacity withRecoveryDependencies(int arenas, int maximumRows) throws IOException {
            var layout = SegmentControlCapacity.Layout.hotSpot();
            // A recovery grant can project both its original and terminal scope. Allow for copied
            // identifier arrays and strings, plus temporary and immutable row containers.
            long scope = SegmentControlCapacity.sum(layout.object(ProfileControlScope.class),
                    layout.object(ProfileDescriptorIdentity.class), layout.bytes(36),
                    SegmentControlCapacity.times(8, layout.bytes(32)),
                    layout.string(ProfileControlScope.MAX_TARGET_BOOKIE_BYTES));
            long row = SegmentControlCapacity.sum(SegmentControlCapacity.times(2, scope), layout.string(64),
                    SegmentControlCapacity.times(8, layout.captured(16)));
            long projection = SegmentControlCapacity.sum(SegmentControlCapacity.times(maximumRows, row),
                    SegmentControlCapacity.times(arenas + 1L, 16 * layout.captured(16)),
                    4L * SegmentArenaManifest.MAX_BYTES);
            // Each vector can retain references from its original replay while the other is assembled.
            return new Capacity(dataBytes,
                    SegmentControlCapacity.times(2, SegmentControlCapacity.sum(controlBytes, projection)));
        }
    }

    record ArenaRecoveryDependencies(SegmentFileHeader identity,
            SegmentArenaControlLog.RecoveryDependencies control) { }

    record LedgerRoute(int shard, int arena) { }

    record RecoveryDependencies(ManifestIdentity manifest, SegmentFileHeader bookieIdentity,
            SegmentBookieControlLog.RecoveryDependencies bookie, List<ArenaRecoveryDependencies> arenas,
            Map<ProfileLedgerContext, LedgerRoute> ledgerRoutes) { }

    record ClosedArenaData(SegmentFileHeader identity, FileIdentity rootObject,
            List<ProfileClosedReconstruction.FileImage> files,
            Map<ProfileLedgerContext, List<SegmentDataRecovery.ClosedImageEntry>> entries) { }

    record ClosedDataObservation(SegmentClosedReconstruction.ManifestClosedObservation closed,
            List<ClosedArenaData> arenas) { }

    record ClosedSourceObservation(ClosedDataObservation data, SegmentClosedReconstruction.PublisherExit publisher,
            List<ProfileClosedReconstruction.Member> sources) { }

    record PreparedArenaImages(UUID arena, Path stage, FileIdentity stageObject,
            List<ProfileClosedReconstruction.FileImage> files) { }

    /** Completed local observations. This value carries no publication authority after the guards drain. */
    record ManifestImageObservation(ProfileManifestPreparation.Receipt attempt, List<PreparedArenaImages> arenas) { }

    record SwitchPrefixObservation(ProfileManifestClosedReady.Receipt ready,
            List<List<SegmentManifestSwitchPrefix.Phase>> arenas) { }

    record ManifestSettlementObservation(ProfileManifestClosedReady.Receipt ready, List<UUID> settledArenas) { }

    record ManifestFirstOpenObservation(ProfileManifestClosedReady.Receipt ready,
            List<SegmentClosedReconstruction.ManifestClosedMember> members, SegmentManifestAccessObservation access) { }

    record ManifestFirstOpenResult(ProfileManifestClosedReady.Receipt ready, List<ArenaCut> arenas) { }

    static final class ManifestFirstOpenPermit {
        private final ProfileManifestClosedReady.Receipt ready;
        private final int ordinal;
        private final SegmentArenaControlLog.ManifestSettlementInspection before;
        private final SegmentManifestAccessObservation access;
        private final SegmentDataRecovery.AuditCheckpoint live;

        private ManifestFirstOpenPermit(ProfileManifestClosedReady.Receipt ready, int ordinal,
                SegmentArenaControlLog.ManifestSettlementInspection before,
                SegmentManifestAccessObservation access, SegmentDataRecovery.AuditCheckpoint live) {
            this.ready = ready;
            this.ordinal = ordinal;
            this.before = before;
            this.access = access;
            this.live = live;
        }

        ProfileManifestClosedReady.Receipt ready() {
            return ready;
        }

        int ordinal() {
            return ordinal;
        }

        SegmentArenaControlLog.ManifestSettlementInspection before() {
            return before;
        }

        SegmentManifestAccessObservation access() {
            return access;
        }

        SegmentDataRecovery.AuditCheckpoint live() {
            return live;
        }
    }

    private record PreparedManifestReads(ProfileManifestClosedReady.Receipt ready,
            ManifestSettlementInspection control, List<SegmentClosedReconstruction.ManifestClosedMember> cohort,
            List<FileIdentity> paths, List<SegmentDerivedIndex.Coverage> coverage,
            SegmentManifestAccessObservation access, Map<Path, String> authorityDigests, Set<Path> auditedElsewhere,
            ZKProfileReservationStore reservations, ProfileLedgerMetadataStore metadata,
            SegmentClosedReconstruction.OldPublisher publisher, SegmentManifestStartupPolicy policy, Path probe) { }

    static final class WriterConsumption {
        private final ManifestSegmentStorage owner;
        private final long deadline;
        private final ProfileManifestClosedReady.Receipt ready;
        private final ProfileManifestWriterConsumption request;

        private WriterConsumption(ManifestSegmentStorage owner, long deadline,
                ProfileManifestClosedReady.Receipt ready, String opens) {
            this.owner = owner;
            this.deadline = deadline;
            this.ready = ready;
            request = new ProfileManifestWriterConsumption(ready.birth(), ready.digest(), UUID.randomUUID(), opens);
        }

        ManifestSegmentStorage owner() {
            return owner;
        }

        long deadline() {
            return deadline;
        }

        ProfileManifestClosedReady.Receipt ready() {
            return ready;
        }

        ProfileManifestWriterConsumption request() {
            return request;
        }
    }

    record ManifestWriterHistory(ProfileManifestWriterConsumption.Receipt consumed, List<UUID> healthyCloses) { }

    static final class ManifestWriterBinding {
        private final SegmentArenaControlLog arena;
        private final IsolatedSegmentFiles writer;
        private final SegmentBookieControlLog bookie;
        private final long bookieCut;
        private final ProfileManifestWriterConsumption.Receipt consumed;
        private UUID closeOperation;

        private ManifestWriterBinding(Member member, SegmentBookieControlLog bookie, long bookieCut,
                ProfileManifestWriterConsumption.Receipt consumed) {
            arena = member.arena;
            writer = member.files;
            this.bookie = bookie;
            this.bookieCut = bookieCut;
            this.consumed = consumed;
        }

        IsolatedSegmentFiles writer() {
            return writer;
        }

        SegmentArenaControlLog arena() {
            return arena;
        }

        SegmentBookieControlLog bookie() {
            return bookie;
        }

        long bookieCut() {
            return bookieCut;
        }

        ProfileManifestWriterConsumption.Receipt consumed() {
            return consumed;
        }

        UUID closeOperation() {
            return closeOperation;
        }
    }

    private record ManifestSettlementInspection(SegmentBookieControlLog.RecoveryDependencies bookie,
            List<SegmentArenaControlLog.ManifestSettlementInspection> arenas) {
        List<SegmentArenaControlLog.ManifestSettlementState> states() {
            return arenas.stream().map(SegmentArenaControlLog.ManifestSettlementInspection::state).toList();
        }
    }

    static final class ManifestSettlementPermit {
        private final ProfileManifestClosedReady.Receipt ready;
        private final int ordinal;
        private final SegmentArenaControlLog.ManifestSettlementState state;
        private final SegmentDataRecovery.AuditCheckpoint checkpoint;
        private final boolean rotate;

        private ManifestSettlementPermit(ProfileManifestClosedReady.Receipt ready, int ordinal,
                SegmentArenaControlLog.ManifestSettlementState state, SegmentDataRecovery.AuditCheckpoint checkpoint,
                boolean rotate) {
            this.ready = ready;
            this.ordinal = ordinal;
            this.state = state;
            this.checkpoint = checkpoint;
            this.rotate = rotate;
        }

        ProfileManifestClosedReady.Receipt ready() {
            return ready;
        }

        int ordinal() {
            return ordinal;
        }

        SegmentArenaControlLog.ManifestSettlementState state() {
            return state;
        }

        SegmentDataRecovery.AuditCheckpoint checkpoint() {
            return checkpoint;
        }

        boolean rotate() {
            return rotate;
        }
    }

    static final class LockedManifestImages {
        final SegmentClosedReconstruction.PreparedManifestAdmission admission;
        final ProfileManifestPreparation.Receipt attempt;
        final List<PreparedArenaImages> images;

        private LockedManifestImages(SegmentClosedReconstruction.PreparedManifestAdmission admission,
                ProfileManifestPreparation.Receipt attempt, List<PreparedArenaImages> images) {
            this.admission = admission;
            this.attempt = attempt;
            this.images = images;
        }
    }

    static final class AuditedClosedGraph {
        final ManifestSegmentStorage owner;
        final ClosedSourceObservation observation;
        final Map<ProfileClosedReconstructionSources, String> registrations;

        private AuditedClosedGraph(ManifestSegmentStorage owner, ClosedSourceObservation observation,
                Map<ProfileClosedReconstructionSources, String> registrations) {
            this.owner = owner;
            this.observation = observation;
            this.registrations = registrations;
        }
    }

    @FunctionalInterface
    private interface CheckedRecoveryResult<T, R> {
        R finish(T observation) throws Exception;
    }

    @FunctionalInterface
    private interface LockedRecoveryObservation<T> {
        T observe(List<FileIdentity> paths) throws Exception;
    }

    static long closedDataCapacity(SegmentArenaManifest manifest, int maximumRows, int maximumEntries)
            throws IOException {
        var layout = SegmentControlCapacity.Layout.hotSpot();
        long files = manifest.arenas().stream().mapToLong(SegmentArenaManifest.Arena::dataFiles).sum();
        long entry = SegmentControlCapacity.sum(layout.object(SegmentDataRecovery.ClosedImageEntry.class),
                SegmentControlCapacity.times(2, layout.string(64)), 4 * 8);
        long file = SegmentControlCapacity.sum(layout.object(ProfileClosedReconstruction.FileImage.class),
                layout.object(ProfileClosedReconstruction.Image.class), layout.object(FileIdentity.class),
                layout.string(64), layout.hashEntry(), 8 * 8);
        // The base manifest reservation includes page and batch parser workspaces. One CLOSED scan at a time
        // adds grant/selector maps, boxed positions, stream state and retired/reused extent trees.
        long scanRow = SegmentControlCapacity.sum(6 * layout.hashEntry(), 4 * layout.treeEntry(),
                8 * layout.captured(16));
        long arena = SegmentControlCapacity.sum(layout.object(ClosedArenaData.class), layout.object(FileIdentity.class),
                8 * layout.hashMap(), 4 * layout.list());
        return SegmentControlCapacity.sum(layout.object(ClosedDataObservation.class),
                layout.object(ClosedSourceObservation.class),
                layout.object(SegmentClosedReconstruction.ManifestClosedObservation.class),
                layout.object(SegmentDataRecovery.ClosedImageAudit.class),
                SegmentControlCapacity.times(manifest.arenas().size(), arena),
                SegmentControlCapacity.times(ProfileClosedReconstruction.MAX_MEMBERS, 12 * layout.captured(16)),
                SegmentControlCapacity.times(files, file), SegmentControlCapacity.times(maximumRows, scanRow),
                SegmentControlCapacity.times((long) maximumEntries + SegmentBatchFormat.MAX_RECORDS, entry));
    }

    @FunctionalInterface
    interface RecoveryDependencyObserver<T> {
        T observe(RecoveryDependencies dependencies) throws Exception;
    }

    enum RecoveryFactsStatus { COMPLETE, SOURCE_UNVERIFIED, GRAPH_UNAVAILABLE, DELETE_INCOMPLETE, DEADLINE_EXPIRED }

    record ArenaCut(UUID arena, long controlThrough) { }

    /** Native format capability, independent of which checkpoint, if any, was used. */
    record NativeFormats(int identityPage, int controlFrame, List<Integer> readableCheckpointImages,
            int checkpointWriter) { }

    record RecoveredFacts(ZKProfileStartupRequirementsStore.SourceIdentity source,
            BookieCompatibilityFact commissioned, BookieId bookie, StorageIncarnation incarnation,
            ManifestIdentity manifest, NativeFormats formats, long bookieControlThrough, List<ArenaCut> arenas,
            LocalRecoveryFacts recovery, RollbackSafetyFacts rollback, ProfileDeleteDelivery.Head requiredDelete,
            ProfileControlRequest.DeleteBinding appliedDelete) { }

    record RecoveryFactsAttempt(RecoveryFactsStatus status, RecoveredFacts facts,
            IsolatedSegmentStorage.DeleteCatchUpAttempt delete) {
        CompletableFuture<Void> completion() {
            return delete == null ? CompletableFuture.completedFuture(null) : delete.completion();
        }
    }

    /** The original graph and its current cold facts, with only a checked external declaration. */
    static final class CheckedStartup {
        private final ManifestSegmentStorage owner;
        private final SegmentManifestStartupPolicy policy;
        private final RequiredDeviceManifest requiredDevices;
        private final RecoveredFacts facts;

        private CheckedStartup(ManifestSegmentStorage owner, SegmentManifestStartupPolicy policy,
                RequiredDeviceManifest requiredDevices, RecoveredFacts facts) {
            this.owner = owner;
            this.policy = policy;
            this.requiredDevices = requiredDevices;
            this.facts = facts;
        }

        SegmentManifestStartupPolicy policy() {
            return policy;
        }

        RequiredDeviceManifest requiredDevices() {
            return requiredDevices;
        }

        RecoveredFacts facts() {
            return facts;
        }
    }

    record StartupPreflightAttempt(RecoveryFactsAttempt recovery, CheckedStartup checked) { }

    record RecoveryStartup(ProfileManifestClosedAdmission.Scope scope, UUID operation, Path probe,
                           int maximumRows, long maximumDataReadBytes, SegmentFileIo arenaIo) {
        RecoveryStartup(ProfileManifestClosedAdmission.Scope scope, UUID operation, Path probe,
                int maximumRows, long maximumDataReadBytes) {
            this(scope, operation, probe, maximumRows, maximumDataReadBytes, new SegmentFileIo());
        }

        RecoveryStartup {
            Objects.requireNonNull(scope);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(probe);
            Objects.requireNonNull(arenaIo);
        }
    }

    static final class ManifestRecovery {
        private final ProfileManifestClosedReady.Receipt ready;
        private final ProfileManifestWriterConsumption.Receipt consumed;

        private ManifestRecovery(ProfileManifestClosedReady.Receipt ready,
                ProfileManifestWriterConsumption.Receipt consumed) {
            this.ready = ready;
            this.consumed = consumed;
        }

        ProfileManifestClosedReady.Receipt ready() {
            return ready;
        }

        ProfileManifestWriterConsumption.Receipt consumed() {
            return consumed;
        }
    }

    static final class BookieHistoryRotation {
        private final SegmentBookieControlLog bookie;
        private final SegmentBookieCutHistory history;
        private final SegmentDataRecovery.AuditCheckpoint live;
        private final SegmentControlRotation.RotationSpaceReader spaceReader;
        private final SegmentDataRecovery.AuditCheckpoint requireLiveBeforeWrite;

        private BookieHistoryRotation(SegmentBookieControlLog bookie, SegmentBookieCutHistory history,
                SegmentDataRecovery.AuditCheckpoint live) {
            this(bookie, history, live, null, null);
        }

        private BookieHistoryRotation(SegmentBookieControlLog bookie, SegmentBookieCutHistory history,
                SegmentDataRecovery.AuditCheckpoint live, SegmentControlRotation.RotationSpaceReader spaceReader,
                SegmentDataRecovery.AuditCheckpoint requireLiveBeforeWrite) {
            this.bookie = bookie;
            this.history = history;
            this.live = live;
            this.spaceReader = spaceReader;
            this.requireLiveBeforeWrite = requireLiveBeforeWrite;
        }

        SegmentBookieControlLog bookie() {
            return bookie;
        }

        SegmentBookieCutHistory history() {
            return history;
        }

        SegmentDataRecovery.AuditCheckpoint live() {
            return live;
        }

        SegmentControlRotation.RotationSpaceReader spaceReader() {
            return spaceReader;
        }

        SegmentDataRecovery.AuditCheckpoint requireLiveBeforeWrite() {
            return requireLiveBeforeWrite;
        }
    }

    static final class ArenaHistoryRotation {
        private final SegmentArenaControlLog arena;
        private final int ordinal;
        private final int maximumRows;
        private final long bookieCut;
        private final ManifestRecovery recovery;
        private final byte[] openVector;
        private final SegmentDataRecovery.AuditCheckpoint live;
        private final SegmentControlRotation.RotationSpaceReader spaceReader;
        private final SegmentDataRecovery.AuditCheckpoint requireLiveBeforeWrite;

        private ArenaHistoryRotation(SegmentArenaControlLog arena, int ordinal, int maximumRows,
                long bookieCut, ManifestRecovery recovery, byte[] openVector,
                SegmentDataRecovery.AuditCheckpoint live) {
            this(arena, ordinal, maximumRows, bookieCut, recovery, openVector, live, null, null);
        }

        private ArenaHistoryRotation(SegmentArenaControlLog arena, int ordinal, int maximumRows,
                long bookieCut, ManifestRecovery recovery, byte[] openVector,
                SegmentDataRecovery.AuditCheckpoint live, SegmentControlRotation.RotationSpaceReader spaceReader,
                SegmentDataRecovery.AuditCheckpoint requireLiveBeforeWrite) {
            this.arena = arena;
            this.ordinal = ordinal;
            this.maximumRows = maximumRows;
            this.bookieCut = bookieCut;
            this.recovery = recovery;
            this.openVector = openVector;
            this.live = live;
            this.spaceReader = spaceReader;
            this.requireLiveBeforeWrite = requireLiveBeforeWrite;
        }

        SegmentArenaControlLog arena() {
            return arena;
        }

        int maximumRows() {
            return maximumRows;
        }

        long bookieCut() {
            return bookieCut;
        }

        SegmentDataRecovery.AuditCheckpoint live() {
            return live;
        }

        SegmentControlRotation.RotationSpaceReader spaceReader() {
            return spaceReader;
        }

        SegmentDataRecovery.AuditCheckpoint requireLiveBeforeWrite() {
            return requireLiveBeforeWrite;
        }

        void requireCoordinate(byte[] coordinate) throws IOException {
            var vector = ByteBuffer.wrap(openVector.clone());
            int prefix = vector.capacity() - 88 * recovery.ready().admitted().admission().arenas().size();
            vector.position(prefix + 88 * ordinal).put(coordinate);
            if (!recovery.consumed().record().openVectorDigest().equals(manifestOpenDigest(vector))) {
                throw new IOException("Arena rotation differs from the protected full manifest OPEN vector");
            }
        }
    }

    private record ContinuationInspection(ManifestRecovery recovery,
            ZKProfileReservationStore.RetainedG1DeleteReplay retained,
            SegmentBookieControlLog.ManifestBookieInspection bookie,
            List<SegmentArenaControlLog.ManifestContinuationState> arenas, List<Path> stages,
            Set<Path> writes, SegmentManifestAccessObservation access, boolean continued, byte[] openVector) { }

    private record RestartPlan(long bookieCut, List<SegmentArenaControlLog.ManifestRestart> arenas) { }

    record PreflightEpisode(SegmentManifestStartupPolicy.PreOpen preflight,
            ProfileLedgerMetadataStore metadata, ZKProfileReservationStore.RetainedG1DeleteReplay retained,
            long deadline) { }

    static final class ColdPublicationOwner {
        final ManifestSegmentStorage storage;
        final CheckedStartup checked;
        final PreflightEpisode episode;
        final Path directory;
        final OwnedListener pending;

        private ColdPublicationOwner(ManifestSegmentStorage storage, CheckedStartup checked, OwnedListener pending) {
            this.storage = storage;
            this.checked = checked;
            episode = storage.startupPreflight;
            directory = storage.control.directory();
            this.pending = pending;
        }
    }

    static final class OwnedListener {
        final SegmentManifestOwnedService service;
        final CheckedStartup checked;
        final ZKProfileEphemeralRegistrationStore.Admission admission;
        final SegmentProfileListener listener;

        private OwnedListener(SegmentManifestOwnedService service, CheckedStartup checked,
                ZKProfileEphemeralRegistrationStore.Admission admission,
                SegmentProfileListener listener) {
            this.service = service;
            this.checked = checked;
            this.admission = admission;
            this.listener = listener;
        }
    }

    private record LocalCuts(long bookie, List<ArenaCut> arenas, RollbackSafetyFacts rollback,
            ProfileControlRequest.DeleteBinding applied) { }

    private record OnlineHistory(RecoveryStartup startup, ManifestRecovery recovery, List<FileIdentity> paths,
                                 byte[] openVector, int originalBookieRows) { }

    private static final Generation INITIAL_GENERATION = new Generation(1);
    private static final NativeFormats NATIVE_FORMATS = new NativeFormats(2, 1, List.of(1, 2), 2);
    private static final long MAX_MAINTENANCE_DRAIN_RECHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(50);

    private static final class Member {
        final IsolatedSegmentConfig config;
        final SegmentFileHeader identity;
        final SegmentOwnedFiles owned;
        final FreeSweep[] freeSweeps;
        final CompactionSweep[] compactionSweeps;
        SegmentDataFileLock dataGuard;
        SegmentDataFileLock controlGuard;
        SegmentArenaControlLog arena;
        IsolatedSegmentFiles files;
        SegmentDerivedIndex index;
        SegmentArenaControlDriver allocator;
        ArenaRotationBlock rotationBlock;
        IndexPageRefusal indexPageRefusal;
        long indexCleanupAttemptedThrough = -1;
        SegmentDerivedIndex pendingIndexFlush;

        boolean needsIndexFlush() {
            return pendingIndexFlush != null && pendingIndexFlush == index && !index.failed();
        }

        Member(IsolatedSegmentConfig config, SegmentFileHeader identity, List<Path> locks) {
            this.config = config;
            this.identity = identity;
            owned = new SegmentOwnedFiles(locks);
            freeSweeps = new FreeSweep[config.dataFiles()];
            compactionSweeps = new CompactionSweep[config.dataFiles()];
        }
    }

    private final Object gate = new Object();
    private final Object lifecycle = new Object();
    private final SegmentArenaManifest manifest;
    private final IsolatedSegmentConfig control;
    private final SegmentFileHeader bookieIdentity;
    private final SecretKey key;
    private final ProfileDescriptorValidator validator;
    private final SegmentExecutionGroup.Settings settings;
    private final IsolatedSegmentStorage.Limits limits;
    private final ProfileReceiveBudget budget;
    private final List<Path> roots;
    private final List<Path> lockPaths;
    private final SegmentOwnedFiles bookieFiles;
    private final List<Member> members;
    private final int maxEntryBytes;
    private final SegmentDataPhysicalDriver.NormalBatcher[] writes;
    private IntPredicate foregroundDataAdmission;
    private final SegmentPointRead.Reader[] reads;
    private final SegmentHotDirectory[] hot;
    private SegmentDataFileLock bookieGuard;
    private SegmentBookieControlLog bookie;
    private SegmentBookieControlDriver controls;
    private volatile SegmentExecutionGroup execution;
    private ProfileReceiveBudget.DataWorkingSet dataCredit;
    private ProfileReceiveBudget.ControlWorkingSet controlCredit;
    private boolean attempted;
    private boolean accepting;
    private boolean recovered;
    private boolean stopping;
    private boolean freeing;
    private boolean cleanupAttempted;
    private IOException cleanupFailure;
    private IOException manifestWriterEndFailure;
    private boolean listenerBorrowed;
    private OwnedListener ownedListener;
    private OnlineHistory onlineHistory;
    private OnlineControlRotation onlineControlRotation;
    private ManifestIndexCleanup indexCleanup;
    private ManifestCompaction manifestCompaction;
    private ManifestPhysicalDelete physicalDelete;
    private final AtomicBoolean physicalDeleteRunning = new AtomicBoolean();
    private BookieRotationBlock bookieRotationBlock;
    private MaintenanceDrain maintenanceDrain;
    private long automaticArenaRetryAt = System.nanoTime();
    private long automaticIndexRetryAt = System.nanoTime();
    private long automaticFreeRetryAt = System.nanoTime();
    private long automaticCompactionRetryAt = System.nanoTime();
    private PreflightEpisode startupPreflight;
    private SegmentManifestColdPublication coldPublication;
    private ZKProfileReservationStore.ManifestAdmissionMutation manifestAdmissionMutation;
    private SegmentManifestAccessObservation.Probe accessProbe;
    private boolean observingAccess;
    private boolean observingRecoveryDependencies;
    private PreparedManifestReads preparedManifestReads;
    private boolean preparedReadInCall;
    private boolean preparedReadInExecution;
    private boolean writerConsumptionStarted;
    private boolean writerConsumptionInCall;
    private ProfileReceiveBudget.ControlWorkingSet writerConsumptionCredit;
    private ProfileManifestWriterConsumption.Receipt writerActivation;
    private boolean writerBindingStarted;
    private boolean writerBindingInCall;
    private boolean manifestWritersBound;

    ManifestSegmentStorage(SegmentArenaManifest manifest, ManifestIdentity expected, IsolatedSegmentConfig runtime,
            SecretKey key, ProfileDescriptorValidator validator, SegmentExecutionGroup.Settings settings,
            IsolatedSegmentStorage.Limits limits, ProfileReceiveBudget budget) throws IOException {
        this.manifest = Objects.requireNonNull(manifest, "manifest");
        this.key = Objects.requireNonNull(key, "key");
        this.validator = Objects.requireNonNull(validator, "validator");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.budget = Objects.requireNonNull(budget, "budget");
        int shards = manifest.shardArenas().size();
        int largestEntry = SegmentBatchFormat.ENTRY_OVERHEAD + SegmentBatchFormat.maxPayload(runtime);
        int largestBatch = Math.max(limits.batches().bytes(),
                SegmentBatchFormat.alignedLength(SegmentBatchFormat.RECORD_HEADER + largestEntry));
        if (!manifest.identity().equals(expected) || !manifest.classicRoots().isEmpty()
                || runtime.logicalShards() != shards || !runtime.affinity().equals("OFF")
                || !runtime.numaPolicy().equals("SYSTEM") || !runtime.waitStrategy().equals("PARK")
                || limits.controlLogBytes() < 4096 + 2048 || limits.hotEntries() < shards
                || settings.workers() > shards || settings.workers() > runtime.maxPendingEntries()
                || settings.inputBudgetBytes() < largestEntry || settings.bufferBytes() < largestBatch
                || limits.poolBlocks() * SegmentArenaControlLog.BLOCK_BYTES < largestBatch) {
            throw new IOException("Exact Profile-only manifest and bounded local execution geometry required");
        }
        control = manifest.bookieConfig(runtime);
        bookieIdentity = SegmentFileHeader.forBookie(manifest);
        var directories = new ArrayList<Path>();
        var locks = new ArrayList<Path>();
        directories.add(control.directory());
        locks.add(control.directory().resolve("bookie-control.lock"));
        for (var member : manifest.arenas()) {
            directories.add(member.directory());
            locks.add(member.directory().resolve("isolated.lock"));
            locks.add(member.directory().resolve("arena-control.lock"));
            long blocks = (member.bytesPerFile() - runtime.alignment()) / SegmentArenaControlLog.BLOCK_BYTES;
            if ((long) limits.poolBlocks() + limits.maintenanceBlocks() > blocks) {
                throw new IOException("Each manifest DATA file needs its foreground pool and maintenance reserve");
            }
        }
        roots = List.copyOf(directories);
        lockPaths = List.copyOf(locks);
        bookieFiles = new SegmentOwnedFiles(lockPaths);
        var arenas = new ArrayList<Member>(manifest.arenas().size());
        for (int i = 0; i < manifest.arenas().size(); i++) {
            arenas.add(new Member(manifest.arenaConfig(runtime, i), SegmentFileHeader.forArena(manifest, i),
                    lockPaths));
        }
        members = List.copyOf(arenas);
        maxEntryBytes = SegmentBatchFormat.ENTRY_OVERHEAD + members.stream()
                .mapToInt(member -> SegmentBatchFormat.maxPayload(member.config)).min().orElseThrow();
        writes = new SegmentDataPhysicalDriver.NormalBatcher[shards];
        reads = new SegmentPointRead.Reader[shards];
        hot = new SegmentHotDirectory[shards];
    }

    static Capacity capacity(SegmentArenaManifest manifest, IsolatedSegmentConfig runtime,
            SegmentExecutionGroup.Settings settings, IsolatedSegmentStorage.Limits limits) throws IOException {
        var global = manifest.bookieConfig(runtime);
        int[] shardCounts = new int[manifest.arenas().size()];
        for (int arena : manifest.shardArenas()) {
            shardCounts[arena]++;
        }
        try {
            var layout = SegmentControlCapacity.Layout.hotSpot();
            long data = SegmentControlCapacity.sum(settings.reservedBufferBytes(), settings.inputBudgetBytes(),
                    SegmentHotDirectory.metadataCapacity(global, settings, limits.hotEntries()),
                    SegmentDataPhysicalDriver.parsingCapacity(global, settings),
                    SegmentPointRead.runtimeCapacity(global, settings),
                    SegmentExecutionGroup.metadataCapacity(global, settings),
                    SegmentEntryInputs.metadataCapacity(settings.inputBudgetBytes()),
                    SegmentDataPhysicalDriver.metadataCapacity(global, settings),
                    IsolatedSegmentStorage.IndexCheckpoint.metadataCapacity(layout, settings.workers(),
                            global.logicalShards()), layout.object(ManifestIndexCleanup.class),
                    layout.object(MaintenanceDrain.class), layout.object(FreeCandidate.class),
                    layout.object(CompactionCandidate.class),
                    SegmentControlCapacity.times(2, SegmentControlCapacity.sum(
                            layout.object(SegmentArenaControlLog.CompactionWindow.class), layout.immutableList(16))),
                    layout.object(SegmentProfileListener.class), layout.object(Connection.class));
            for (int i = 0; i < shardCounts.length; i++) {
                var config = manifest.arenaConfig(runtime, i);
                data = SegmentControlCapacity.sum(data, SegmentDerivedIndex.CONFIGURED_CAPACITY_BYTES,
                        layout.reference(), // Pending automatic flush for this member.
                        SegmentDataRecovery.inventoryCapacity(config, limits.indexedEntries()),
                        SegmentDataRecovery.manifestScanCapacity(config, limits.controlLogBytes(),
                                limits.indexedEntries()),
                        SegmentControlCapacity.times(2, layout.refs(config.dataFiles())),
                        SegmentControlCapacity.times(config.dataFiles(), SegmentControlCapacity.sum(
                                layout.object(FreeSweep.class), layout.object(CompactionSweep.class),
                                layout.longs(shardCounts.length))),
                        shardCounts[i] == 0 ? 0
                                : SegmentHotDirectory.occupiedCapacity(shardCounts[i], limits.indexedEntries()));
            }
            return new Capacity(data, SegmentControlCapacity.requiredForManifest(manifest, global,
                    limits.controlLogBytes()));
        } catch (ArithmeticException | IllegalArgumentException unsupported) {
            throw new IOException("Manifest DATA capacity cannot be represented", unsupported);
        }
    }

    void startNew() throws IOException, InterruptedException {
        start(false, null, null);
    }

    void restart() throws IOException, InterruptedException {
        start(true, null, null);
    }

    void restart(SegmentManifestAccessObservation observed) throws IOException, InterruptedException {
        start(true, Objects.requireNonNull(observed), null);
    }

    /** Recheck the native source and declared access scope before opening this retained graph. */
    void restartForStartupPreflight(SegmentManifestStartupPolicy.PreOpen preflight,
            SegmentManifestAccessObservation observed, ProfileLedgerMetadataStore metadata, long deadline)
            throws IOException, InterruptedException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0 || remaining > TimeUnit.MINUTES.toNanos(1)) {
            throw new IOException("Manifest startup requires a bounded remaining deadline");
        }
        var retained = preflight.requireCurrent(manifest, control, observed, metadata, deadline);
        start(true, observed, new PreflightEpisode(preflight, metadata, retained, deadline));
    }

    void restartConsumedManifest(SegmentManifestStartupPolicy.PreOpen preflight, RecoveryStartup startup,
            ProfileLedgerMetadataStore metadata, ZKProfileRegistrationStore registry, long deadline)
            throws IOException, InterruptedException {
        requireSwitchScope(startup.scope());
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0 || remaining > TimeUnit.MINUTES.toNanos(1)) {
            throw new IOException("Manifest continuation requires a bounded remaining deadline");
        }
        if (startup.maximumDataReadBytes() < manifestFirstOpenDataReadBytes(manifest)) {
            throw new IOException("Manifest continuation needs bounded full DATA verification");
        }
        preflight.reservations.requireManifestRecoveryClients(registry, metadata, preflight.requirements,
                preflight.source, manifest.bookieId().toString());
        start(true, null, new PreflightEpisode(preflight, metadata, null, deadline), startup, registry);
    }

    void requireOwnedTransport(SegmentProfileService.Transport transport, DiskChecker diskChecker) throws IOException {
        requireLoopbackTransport(transport);
        for (var root : SegmentManifestAccessObservation.expectedRoots(manifest, control)) {
            try {
                diskChecker.checkExistingDir(Path.of(root.get("path")).toFile());
            } catch (DiskChecker.DiskWarnThresholdException warning) {
                // The original DiskChecker reports the advisory; its hard threshold still rejects startup.
            }
        }
    }

    void installForegroundDataAdmission(IntPredicate admission) {
        synchronized (gate) {
            if (execution != null || foregroundDataAdmission != null) {
                throw new IllegalStateException("Manifest foreground DATA admission must be installed before startup");
            }
            foregroundDataAdmission = Objects.requireNonNull(admission);
        }
    }

    /** The adopted startup has bound the graph and files before publication. Called only on the cold worker. */
    ManifestFilesystemPressure.Scope foregroundFilesystemScope() throws IOException {
        var paths = new ArrayList<ManifestFilesystemPressure.BoundPath>();
        var journals = new ArrayList<ManifestFilesystemPressure.Journal>();
        var shared = ManifestFilesystemPressure.BoundPath.bind(control.directory(), true);
        paths.add(shared);
        journals.add(new ManifestFilesystemPressure.Journal(shared, bookie::manifestRestartJournal,
                onlineHistory == null ? 0 : bookie.onlineManifestRotationBudget()));
        var memberFiles = new ArrayList<List<Set<Long>>>(members.size());
        var nativeIo = new NativeIOImpl();
        for (int ordinal = 0; ordinal < members.size(); ordinal++) {
            var member = members.get(ordinal);
            var root = ManifestFilesystemPressure.BoundPath.bind(member.config.directory(), true);
            var index = ManifestFilesystemPressure.BoundPath.bind(SegmentDerivedIndex.directory(member.config), true);
            paths.add(root);
            paths.add(index);
            long page = manifest.shardArenas().contains(ordinal) ? SegmentDerivedIndex.COVERAGE_BYTES : 0;
            journals.add(new ManifestFilesystemPressure.Journal(root, member.arena::manifestRestartJournal,
                    onlineHistory == null ? 0 : Math.max(page, member.arena.onlineManifestRotationBudget())));
            member.files.requireOwnedData(nativeIo);
            var files = new ArrayList<Set<Long>>(member.config.dataFiles());
            for (int file = 0; file < member.config.dataFiles(); file++) {
                var data = ManifestFilesystemPressure.BoundPath.bind(
                        IsolatedSegmentFiles.dataPath(member.config, file), false);
                paths.add(data);
                var devices = new HashSet<Long>();
                devices.add(shared.identity().device());
                devices.add(root.identity().device());
                devices.add(index.identity().device());
                devices.add(data.identity().device());
                files.add(Set.copyOf(devices));
            }
            memberFiles.add(files);
        }
        var shardDevices = new ArrayList<Set<Long>>(writes.length);
        for (int shard = 0; shard < writes.length; shard++) {
            var files = memberFiles.get(manifest.arenaForShard(shard));
            shardDevices.add(files.get(shard % files.size()));
        }
        return new ManifestFilesystemPressure.Scope(paths, journals, shardDevices);
    }

    void requireLoopbackTransport(SegmentProfileService.Transport transport) {
        if (transport.budget() != budget || !transport.address().getAddress().isLoopbackAddress()
                || transport.control() == null || transport.read() == null) {
            throw new IllegalArgumentException("Manifest service needs its original budget and loopback transport");
        }
    }

    /** The observer borrows an immutable control cut while this one-use owner holds the complete graph. */
    <T> T withRecoveryDependencies(int maximumRows, Duration timeout, RecoveryDependencyObserver<T> observer)
            throws Exception {
        Objects.requireNonNull(observer, "observer");
        long nanos = timeout.toNanos();
        if (nanos <= 0 || nanos > TimeUnit.MINUTES.toNanos(1)) {
            throw new IllegalArgumentException("Manifest recovery observation requires a bounded deadline");
        }
        return withRecoveryDependenciesUntil(maximumRows, System.nanoTime() + nanos, 0, observer);
    }

    <T> T withRecoveryDependenciesUntil(int maximumRows, long deadline, long additionalControlBytes,
            RecoveryDependencyObserver<T> observer) throws Exception {
        return withRecoveryDependenciesUntil(maximumRows, deadline, 0, additionalControlBytes, observer);
    }

    private <T> T withRecoveryDependenciesUntil(int maximumRows, long deadline, long additionalDataBytes,
            long additionalControlBytes, RecoveryDependencyObserver<T> observer) throws Exception {
        return withRecoveryDependenciesUntil(maximumRows, deadline, additionalDataBytes, additionalControlBytes,
                observer, result -> result);
    }

    private <T, R> R withRecoveryDependenciesUntil(int maximumRows, long deadline, long additionalDataBytes,
            long additionalControlBytes, RecoveryDependencyObserver<T> observer,
            CheckedRecoveryResult<T, R> complete) throws Exception {
        Objects.requireNonNull(observer, "observer");
        var rows = new SegmentStorageInspector.RecoveryRows(maximumRows);
        return withRecoveryGuardsUntil(maximumRows, deadline, additionalDataBytes, additionalControlBytes, paths -> {
            var before = readRecoveryDependencies(rows, deadline);
            requireRecoveryPaths(paths, deadline);
            T observed = observer.observe(before);
            requireRecoveryPaths(paths, deadline);
            if (!before.equals(readRecoveryDependencies(new SegmentStorageInspector.RecoveryRows(maximumRows),
                    deadline))) {
                throw new IOException("Manifest recovery control dependencies changed during observation");
            }
            requireRecoveryPaths(paths, deadline);
            return complete.finish(observed);
        });
    }

    private <T> T withRecoveryGuardsUntil(int maximumRows, long deadline, long additionalDataBytes,
            long additionalControlBytes, LockedRecoveryObservation<T> observer) throws Exception {
        return withRecoveryGuardsUntil(maximumRows, deadline, additionalDataBytes, additionalControlBytes,
                observer, null);
    }

    private <T> T withRecoveryGuardsUntil(int maximumRows, long deadline, long additionalDataBytes,
            long additionalControlBytes, LockedRecoveryObservation<T> observer, Consumer<T> retain)
            throws Exception {
        if (deadline - System.nanoTime() > TimeUnit.MINUTES.toNanos(1)
                || additionalDataBytes < 0 || additionalControlBytes < 0) {
            throw new IllegalArgumentException("Manifest recovery observation requires bounded time and capacity");
        }
        synchronized (lifecycle) {
            claimStartup();
            observingRecoveryDependencies = true;
        }
        Throwable failed = null;
        boolean retained = false;
        T result;
        try {
            requireRecoveryObservationLive(deadline);
            reserveCapacity(capacity(manifest, control, settings, limits)
                    .withRecoveryDependencies(members.size(), maximumRows)
                    .withAdditionalData(additionalDataBytes)
                    .withAdditionalControl(additionalControlBytes));
            requireRoots(true);
            acquireGuards(true);
            result = observer.observe(recoveryPathIdentities());
            if (retain != null) {
                synchronized (lifecycle) {
                    synchronized (gate) {
                        requireRecoveryObservationLive(deadline);
                        retain.accept(result);
                        observingRecoveryDependencies = false;
                        retained = true;
                    }
                }
            }
        } catch (Exception | Error failure) {
            failed = failure;
            throw failure;
        } finally {
            if (!retained) {
                finishOfflineObservation(failed);
            }
        }
        if (!retained) {
            requireRecoveryObservationTime(deadline);
        }
        return result;
    }

    /** Local full-byte evidence bound to the current native CLOSED cohort under the original guards. */
    ClosedDataObservation observeClosedData(int maximumRows, long maximumDataBytes, int maximumEntries,
            Duration timeout, ProfileLedgerMetadataStore metadata, ZKProfileReservationStore reservations)
            throws Exception {
        return observeClosedGraph(maximumRows, maximumDataBytes, maximumEntries, timeout, metadata, reservations,
                null, null).data();
    }

    /** Borrow the registered transports from an external caller while retaining the original graph. */
    ClosedSourceObservation observeClosedSources(int maximumRows, long maximumDataBytes, int maximumEntries,
            Duration timeout, ProfileLedgerMetadataStore metadata, ZKProfileReservationStore reservations,
            SegmentClosedReconstruction.Sources sources, SegmentClosedReconstruction.OldPublisher publisher)
            throws Exception {
        Objects.requireNonNull(sources, "sources");
        if (publisher == null) {
            throw new IOException("Manifest CLOSED source audit requires the original controlled publisher witness");
        }
        return observeClosedGraph(maximumRows, maximumDataBytes, maximumEntries, timeout, metadata, reservations,
                sources, publisher);
    }

    private ClosedSourceObservation observeClosedGraph(int maximumRows, long maximumDataBytes, int maximumEntries,
            Duration timeout, ProfileLedgerMetadataStore metadata, ZKProfileReservationStore reservations,
            SegmentClosedReconstruction.Sources sources, SegmentClosedReconstruction.OldPublisher publisher)
            throws Exception {
        long deadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
        return inspectClosedGraph(maximumRows, maximumDataBytes, maximumEntries, deadline, metadata, reservations,
                sources, publisher, null, 0, 0, audited -> audited.observation);
    }

    ProfileManifestClosedAdmission.Receipt admitClosedManifest(int maximumRows, long maximumDataBytes,
            int maximumEntries, Duration timeout, ProfileLedgerMetadataStore metadata,
            ZKProfileReservationStore reservations, SegmentClosedReconstruction.Sources sources,
            SegmentClosedReconstruction.OldPublisher publisher, UUID operation) throws Exception {
        Objects.requireNonNull(sources, "sources");
        Objects.requireNonNull(publisher, "publisher");
        Objects.requireNonNull(operation, "operation");
        reservations.requireManifestAdmissionClient(sources.registry());
        var reader = reservations.closedReconstructionReader(metadata, bookieIdentity.bookieId(),
                bookieIdentity.incarnation(), SegmentClosedReconstruction.manifestClosedDeadline(timeout));
        return inspectClosedGraph(maximumRows, maximumDataBytes, maximumEntries, reader.deadline(),
                metadata, reservations, sources, publisher, reader, 0,
                ZKProfileReservationStore.manifestAdmissionControlBytes(),
                audited -> {
                    var root = SegmentClosedReconstruction.observeDirectory(bookieFiles, new NativeIOImpl(),
                            control.directory());
                    var prepared = SegmentClosedReconstruction.prepareManifestAdmission(
                            audited, reader, sources.registry(), publisher, root, operation);
                    return reservations.admitManifestClosed(metadata, prepared);
                });
    }

    ManifestImageObservation prepareClosedManifestImages(int maximumRows, long maximumDataBytes, int maximumEntries,
            Duration timeout, ProfileLedgerMetadataStore metadata, ZKProfileReservationStore reservations,
            SegmentClosedReconstruction.Sources sources, SegmentClosedReconstruction.OldPublisher publisher,
            UUID operation, SegmentFileIo imageIo) throws Exception {
        return prepareClosedManifestImages(maximumRows, maximumDataBytes, maximumEntries, timeout, metadata,
                reservations, sources, publisher, operation, imageIo,
                candidates -> new ManifestImageObservation(candidates.attempt, candidates.images), null);
    }

    ProfileManifestClosedReady.Receipt sealClosedManifestImages(int maximumRows, long maximumDataBytes,
            int maximumEntries, Duration timeout, ProfileLedgerMetadataStore metadata,
            ZKProfileReservationStore reservations, SegmentClosedReconstruction.Sources sources,
            SegmentClosedReconstruction.OldPublisher publisher, UUID operation, SegmentFileIo imageIo)
            throws Exception {
        return prepareClosedManifestImages(maximumRows, maximumDataBytes, maximumEntries, timeout, metadata,
                reservations, sources, publisher, operation, imageIo,
                candidates -> reservations.sealManifestPreparation(
                        metadata, SegmentClosedReconstruction.prepareManifestReady(candidates)), receipt -> receipt);
    }

    private <R> R prepareClosedManifestImages(int maximumRows, long maximumDataBytes, int maximumEntries,
            Duration timeout, ProfileLedgerMetadataStore metadata, ZKProfileReservationStore reservations,
            SegmentClosedReconstruction.Sources sources, SegmentClosedReconstruction.OldPublisher publisher,
            UUID operation, SegmentFileIo imageIo, CheckedRecoveryResult<LockedManifestImages, R> finish,
            CheckedRecoveryResult<ProfileManifestClosedReady.Receipt, R> reuse) throws Exception {
        Objects.requireNonNull(sources, "sources");
        Objects.requireNonNull(publisher, "publisher");
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(imageIo, "imageIo");
        reservations.requireManifestAdmissionClient(sources.registry());
        var reader = reservations.closedReconstructionReader(metadata, bookieIdentity.bookieId(),
                bookieIdentity.incarnation(), SegmentClosedReconstruction.manifestClosedDeadline(timeout));
        long deadline = reader.deadline();
        long controlBytes = SegmentControlCapacity.sum(ZKProfileReservationStore.manifestAdmissionControlBytes(),
                manifestImageControlBytes(manifest), reuse == null ? 0 : manifestReadyControlBytes(manifest));
        return inspectClosedGraph(maximumRows, maximumDataBytes, maximumEntries, deadline, metadata, reservations,
                sources, publisher, reader, manifestImageDataBytes(), controlBytes, audited -> {
                    var nativeIo = new NativeIOImpl();
                    var paths = recoveryPathIdentities();
                    var original = audited.observation.data();
                    var root = SegmentClosedReconstruction.observeDirectory(bookieFiles, nativeIo, control.directory());
                    var prepared = SegmentClosedReconstruction.prepareManifestAdmission(audited, reader,
                            sources.registry(), publisher, root, operation);
                    var admitted = reservations.requireManifestAdmission(prepared);
                    var stages = new ArrayList<Path>(members.size());
                    for (var member : members) {
                        requireRecoveryObservationLive(deadline);
                        stages.add(member.config.directory().resolve(".closed-manifest-image-" + operation));
                    }
                    SegmentDataRecovery.AuditCheckpoint checkpoint = () -> requireClosedAuditLive(reader);
                    var buffer = ByteBuffer.allocate(SegmentClosedReconstruction.COPY_BYTES);
                    if (reuse != null) {
                        var existing = reservations.readManifestClosedReady(prepared);
                        if (existing != null) {
                            if (!existing.admitted().equals(admitted)) {
                                throw new IOException("Manifest READY lost its original admission birth");
                            }
                            var candidates = manifestReadyImages(existing.ready(), stages);
                            verifyManifestImageCut(original, paths, maximumRows, deadline);
                            verifyManifestImages(original, candidates, nativeIo, buffer, checkpoint);
                            reservations.requireCurrentManifestReady(prepared, existing);
                            verifyManifestImagePaths(original, candidates, nativeIo, checkpoint);
                            requireRecoveryPaths(paths, deadline);
                            return reuse.finish(existing);
                        }
                    }
                    requireAbsentImageStages(stages, deadline);
                    requireRecoveryPaths(paths, deadline);
                    var attempt = reservations.claimManifestPreparation(metadata, prepared, admitted);
                    requireRecoveryPaths(paths, deadline);
                    requireAbsentImageStages(stages, deadline);
                    var candidates = copyManifestImages(original, stages, paths, nativeIo, buffer, imageIo, checkpoint);
                    verifyManifestImageCut(original, paths, maximumRows, deadline);
                    verifyManifestImages(original, candidates, nativeIo, buffer, checkpoint);
                    reservations.requireCurrentManifestPreparation(prepared, attempt);
                    verifyManifestImagePaths(original, candidates, nativeIo, checkpoint);
                    requireRecoveryPaths(paths, deadline);
                    R result = finish.finish(new LockedManifestImages(prepared, attempt, candidates));
                    if (reuse != null) {
                        verifyManifestImagePaths(original, candidates, nativeIo, checkpoint);
                        requireRecoveryPaths(paths, deadline);
                    }
                    return result;
                });
    }

    private void verifyManifestImageCut(ClosedDataObservation original, List<FileIdentity> paths, int maximumRows,
            long deadline) throws IOException, InterruptedException {
        if (!original.closed().dependencies().equals(readRecoveryDependencies(
                new SegmentStorageInspector.RecoveryRows(maximumRows), deadline))) {
            throw new IOException("Original manifest controls changed during image preparation");
        }
        requireRecoveryPaths(paths, deadline);
    }

    private List<PreparedArenaImages> manifestReadyImages(ProfileManifestClosedReady ready, List<Path> stages) {
        var candidates = new ArrayList<PreparedArenaImages>(members.size());
        for (int i = 0; i < members.size(); i++) {
            var arena = ready.arenas().get(i);
            candidates.add(new PreparedArenaImages(members.get(i).identity.arenaId(), stages.get(i),
                    arena.stage(), arena.files()));
        }
        return List.copyOf(candidates);
    }

    static long manifestReadyControlBytes(SegmentArenaManifest manifest) throws IOException {
        return SegmentControlCapacity.sum(SegmentControlCapacity.times(2, manifestImageControlBytes(manifest)),
                4L * ProfileManifestClosedReady.MAX_BYTES);
    }

    /** A historical placement observation under the original graph, including a missing active DATA name. */
    SwitchPrefixObservation observeClosedManifestSwitchPrefix(ProfileManifestClosedAdmission.Scope scope,
            UUID operation, int maximumRows, long maximumDataReadBytes, Duration timeout,
            ZKProfileReservationStore reservations) throws Exception {
        return inspectOrSwitchClosedManifest(scope, operation, maximumRows, maximumDataReadBytes, timeout,
                reservations, null, new NativeIOImpl());
    }

    /** Controlled physical DATA switch only. Retained originals, stages and controls remain in place. */
    SwitchPrefixObservation switchClosedManifestData(ProfileManifestClosedAdmission.Scope scope,
            UUID operation, int maximumRows, long maximumDataReadBytes, Duration timeout,
            ZKProfileReservationStore reservations, SegmentClosedReconstruction.OldPublisher publisher,
            NativeIOImpl nativeIo) throws Exception {
        return inspectOrSwitchClosedManifest(scope, operation, maximumRows, maximumDataReadBytes, timeout,
                reservations, Objects.requireNonNull(publisher), Objects.requireNonNull(nativeIo));
    }

    private SwitchPrefixObservation inspectOrSwitchClosedManifest(ProfileManifestClosedAdmission.Scope scope,
            UUID operation, int maximumRows, long maximumDataReadBytes, Duration timeout,
            ZKProfileReservationStore reservations, SegmentClosedReconstruction.OldPublisher publisher,
            NativeIOImpl nativeIo) throws Exception {
        requireSwitchScope(scope);
        Objects.requireNonNull(operation, "operation");
        var rows = new SegmentStorageInspector.RecoveryRows(maximumRows);
        if (maximumDataReadBytes < manifestSwitchDataReadBytes(manifest)) {
            throw new IOException("Manifest READY switch exceeds its full DATA read bound");
        }
        long deadline = reservations.manifestReadyReadDeadline(
                SegmentClosedReconstruction.manifestClosedDeadline(timeout));
        return withRecoveryGuardsUntil(maximumRows, deadline, manifestImageDataBytes(),
                manifestSwitchControlBytes(manifest), paths -> {
                    var ready = reservations.readManifestClosedReady(scope, deadline);
                    if (ready == null || !ready.ready().operation().equals(operation)) {
                        throw new IOException("Manifest switch inspection requires its original native READY");
                    }
                    var stages = members.stream().map(member -> member.config.directory()
                            .resolve(".closed-manifest-image-" + operation)).toList();
                    var buffer = ByteBuffer.allocate(SegmentClosedReconstruction.COPY_BYTES);
                    var protectedObjects = new HashSet<>(paths);
                    SegmentDataRecovery.AuditCheckpoint checkpoint = () -> requireSwitchAuditLive(deadline);
                    var placement = observeSwitchPlacements(ready, stages, protectedObjects, nativeIo,
                            buffer, checkpoint);
                    requireRecoveryPaths(paths, deadline);
                    var original = readRecoveryDependencies(rows, deadline, stages, placement);
                    requireOriginalSwitchCut(ready.admitted().admission(), paths, original);
                    if (publisher != null) {
                        SegmentDataRecovery.AuditCheckpoint authority = () ->
                                requireSwitchAuthority(ready, reservations, publisher, deadline);
                        authority.check();
                        installSwitchData(stages, placement, nativeIo, authority);
                    }
                    var installed = observeSwitchPlacements(ready, stages, protectedObjects, nativeIo,
                            buffer, checkpoint);
                    if (publisher == null ? !placement.equals(installed) : installed.stream().flatMap(List::stream)
                            .anyMatch(phase -> phase != SegmentManifestSwitchPrefix.Phase.INSTALLED)) {
                        throw new IOException("Manifest READY switch has an unexpected final DATA placement");
                    }
                    var after = readRecoveryDependencies(new SegmentStorageInspector.RecoveryRows(maximumRows),
                            deadline, stages, installed);
                    if (!original.equals(after)) {
                        throw new IOException("Manifest switch original controls changed during observation");
                    }
                    requireRecoveryPaths(paths, deadline);
                    if (publisher != null) {
                        requireSwitchAuthority(ready, reservations, publisher, deadline);
                    } else if (!ready.equals(reservations.readManifestClosedReady(scope, deadline))) {
                        throw new IOException("Manifest switch lost its original native READY during observation");
                    }
                    return new SwitchPrefixObservation(ready, installed);
                });
    }

    private void requireSwitchAuthority(ProfileManifestClosedReady.Receipt ready,
            ZKProfileReservationStore reservations, SegmentClosedReconstruction.OldPublisher publisher,
            long deadline) throws IOException {
        var admission = ready.admitted().admission();
        requireSwitchAuditLive(deadline);
        try {
            publisher.requireManifestSwitch(manifest, reservations, admission, deadline);
            if (!ready.equals(reservations.readManifestClosedReady(admission.scope(), deadline))) {
                throw new IOException("Manifest switch lost its original native READY");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Manifest switch authority read interrupted", interrupted);
        } catch (TimeoutException timeout) {
            throw new IOException("Manifest switch authority read timed out", timeout);
        }
        requireSwitchAuditLive(deadline);
    }

    /** Resolve only the original granted Arena epochs. Ordinary startup still rejects this pending graph. */
    ManifestSettlementObservation settleClosedManifest(ProfileManifestClosedAdmission.Scope scope, UUID operation,
            int maximumRows, long maximumDataReadBytes, Duration timeout, ZKProfileReservationStore reservations,
            SegmentClosedReconstruction.OldPublisher publisher, SegmentFileIo io) throws Exception {
        return settleClosedManifest(scope, operation, maximumRows, maximumDataReadBytes, timeout, reservations,
                publisher, io, null);
    }

    ManifestSettlementObservation rotateSettledManifestArena(ProfileManifestClosedAdmission.Scope scope,
            UUID operation, UUID arena, int maximumRows, long maximumDataReadBytes, Duration timeout,
            ZKProfileReservationStore reservations, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentFileIo io) throws Exception {
        return settleClosedManifest(scope, operation, maximumRows, maximumDataReadBytes, timeout, reservations,
                publisher, io, Objects.requireNonNull(arena));
    }

    private ManifestSettlementObservation settleClosedManifest(ProfileManifestClosedAdmission.Scope scope,
            UUID operation, int maximumRows, long maximumDataReadBytes, Duration timeout,
            ZKProfileReservationStore reservations, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentFileIo io, UUID rotationTarget) throws Exception {
        requireSwitchScope(scope);
        Objects.requireNonNull(operation);
        Objects.requireNonNull(publisher);
        Objects.requireNonNull(io);
        if (maximumDataReadBytes < manifestSettlementDataReadBytes(manifest)) {
            throw new IOException("Manifest settlement exceeds its full DATA read bound");
        }
        long deadline = reservations.manifestReadyReadDeadline(
                SegmentClosedReconstruction.manifestClosedDeadline(timeout));
        return withRecoveryGuardsUntil(maximumRows, deadline, manifestImageDataBytes(),
                manifestSwitchControlBytes(manifest), paths -> {
                    var ready = reservations.readManifestClosedReady(scope, deadline);
                    if (ready == null || !operation.equals(ready.ready().operation())) {
                        throw new IOException("Manifest settlement requires its original native READY");
                    }
                    var stages = members.stream().map(member -> member.config.directory()
                            .resolve(".closed-manifest-image-" + operation)).toList();
                    var nativeIo = new NativeIOImpl();
                    var buffer = ByteBuffer.allocate(SegmentClosedReconstruction.COPY_BYTES);
                    var protectedObjects = new HashSet<>(paths);
                    SegmentDataRecovery.AuditCheckpoint live = () -> requireSwitchAuditLive(deadline);
                    SegmentDataRecovery.AuditCheckpoint authority =
                            () -> requireSwitchAuthority(ready, reservations, publisher, deadline);
                    var placement = observeSwitchPlacements(ready, stages, protectedObjects, nativeIo, buffer, live);
                    requireInstalledSwitch(placement);
                    requireRecoveryPaths(paths, deadline);
                    var states = inspectManifestSettlement(ready, paths, stages, placement, maximumRows,
                            deadline, false).states();
                    if (rotationTarget != null) {
                        requireManifestRotationTarget(states, rotationTarget);
                    }
                    authority.check();
                    for (int i = 0; i < members.size(); i++) {
                        live.check();
                        var member = members.get(i);
                        SegmentClosedReconstruction.syncPublicationDirectories(member.owned, member.config.directory(),
                                stages.get(i));
                    }
                    for (int i = 0; i < members.size(); i++) {
                        var state = states.get(i);
                        if (state == SegmentArenaControlLog.ManifestSettlementState.UNCHANGED) {
                            continue;
                        }
                        authority.check();
                        var member = members.get(i);
                        List<Path> originals = SegmentManifestSwitchPrefix.originalPaths(member.config.directory(),
                                stages.get(i), placement.get(i));
                        SegmentArenaControlLog.settleManifestReconstruction(member.config, member.identity,
                                limits.controlLogBytes(), io, member.dataGuard, member.controlGuard, member.owned,
                                originals, new ManifestSettlementPermit(ready, i, state, authority,
                                        member.identity.arenaId().equals(rotationTarget)));
                        authority.check();
                    }
                    requireInstalledSwitch(observeSwitchPlacements(ready, stages, protectedObjects,
                            nativeIo, buffer, live));
                    requireRecoveryPaths(paths, deadline);
                    var after = inspectManifestSettlement(ready, paths, stages, placement, maximumRows,
                            deadline, false).states();
                    var settled = new ArrayList<UUID>();
                    for (int i = 0; i < members.size(); i++) {
                        var expected = states.get(i) == SegmentArenaControlLog.ManifestSettlementState.UNCHANGED
                                ? SegmentArenaControlLog.ManifestSettlementState.UNCHANGED
                                : SegmentArenaControlLog.ManifestSettlementState.SETTLED;
                        if (after.get(i) != expected) {
                            throw new IOException("Manifest settlement did not confirm the complete original vector");
                        }
                        if (expected == SegmentArenaControlLog.ManifestSettlementState.SETTLED) {
                            settled.add(members.get(i).identity.arenaId());
                        }
                    }
                    authority.check();
                    return new ManifestSettlementObservation(ready, List.copyOf(settled));
                });
    }

    private void requireManifestRotationTarget(List<SegmentArenaControlLog.ManifestSettlementState> states,
            UUID target) throws IOException {
        boolean settledTarget = false;
        for (int i = 0; i < states.size(); i++) {
            var state = states.get(i);
            if (state == SegmentArenaControlLog.ManifestSettlementState.PENDING) {
                throw new IOException("Manifest rotation requires the complete settled Arena vector");
            }
            settledTarget |= members.get(i).identity.arenaId().equals(target)
                    && state == SegmentArenaControlLog.ManifestSettlementState.SETTLED;
        }
        if (!settledTarget) {
            throw new IOException("Manifest rotation target is outside the original settled Arena vector");
        }
    }

    private ManifestSettlementInspection inspectManifestSettlement(
            ProfileManifestClosedReady.Receipt ready, List<FileIdentity> paths, List<Path> stages,
            List<List<SegmentManifestSwitchPrefix.Phase>> placement, int maximumRows, long deadline,
            boolean firstOpen) throws Exception {
        var rows = new SegmentStorageInspector.RecoveryRows(maximumRows);
        var admitted = ready.admitted().admission();
        var bookie = SegmentBookieControlLog.inspectRecoveryDependencies(control, bookieIdentity,
                limits.controlLogBytes(), key, validator, rows, bookieGuard, bookieFiles, List.of());
        requireOriginalSwitchBookie(admitted, paths, bookie);
        var inspected = new ArrayList<SegmentArenaControlLog.ManifestSettlementInspection>(members.size());
        boolean unfinished = false;
        boolean participating = false;
        boolean waitingToOpen = false;
        for (int i = 0; i < members.size(); i++) {
            requireRecoveryObservationLive(deadline);
            var member = members.get(i);
            var root = member.config.directory();
            if (!admitted.arenas().get(i).control().root().equals(paths.get(i + 1))) {
                throw new IOException("Manifest settlement lost the original Arena root");
            }
            member.dataGuard.requireHeld(root.resolve("isolated.lock"));
            member.identity.requireStoredManifest(member.config, -4, member.owned);
            var arena = SegmentArenaControlLog.inspectManifestSettlement(member.config, member.identity,
                    limits.controlLogBytes(), member.controlGuard, member.owned,
                    SegmentManifestSwitchPrefix.originalPaths(root, stages.get(i), placement.get(i)),
                    ready, i, rows, firstOpen);
            var state = arena.state();
            if (unfinished && state == SegmentArenaControlLog.ManifestSettlementState.SETTLED) {
                throw new IOException("Manifest settlement skips an earlier unresolved Arena");
            }
            unfinished |= state == SegmentArenaControlLog.ManifestSettlementState.PENDING;
            participating |= state != SegmentArenaControlLog.ManifestSettlementState.UNCHANGED;
            if (firstOpen) {
                var phase = arena.firstOpen();
                if (waitingToOpen && phase != SegmentArenaControlLog.ManifestFirstOpenState.WAITING) {
                    throw new IOException("Manifest first OPEN skips an earlier Arena");
                }
                waitingToOpen |= phase != SegmentArenaControlLog.ManifestFirstOpenState.OPEN;
            }
            inspected.add(arena);
        }
        if (!participating) {
            throw new IOException("Manifest settlement requires at least one original granted epoch");
        }
        return new ManifestSettlementInspection(bookie, List.copyOf(inspected));
    }

    /** Checks the currently settled graph and actual Unix access without giving a later writer permission. */
    ManifestFirstOpenObservation observeManifestFirstOpen(ProfileManifestClosedAdmission.Scope scope, UUID operation,
            int maximumRows, long maximumDataReadBytes, Duration timeout, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentManifestStartupPolicy policy, Path probe) throws Exception {
        var observed = withManifestFirstOpen(scope, operation, maximumRows, maximumDataReadBytes, timeout,
                reservations, metadata, publisher, policy, probe, null, null);
        return new ManifestFirstOpenObservation(observed.ready(), observed.cohort().members(), observed.access());
    }

    /** Prepare real writers and persist only the exact successor OPEN vector, with no service admission. */
    ManifestFirstOpenResult openSettledManifest(ProfileManifestClosedAdmission.Scope scope, UUID operation,
            int maximumRows, long maximumDataReadBytes, Duration timeout, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentManifestStartupPolicy policy, Path probe, SegmentFileIo io) throws Exception {
        var opened = withManifestFirstOpen(scope, operation, maximumRows, maximumDataReadBytes, timeout,
                reservations, metadata, publisher, policy, probe, Objects.requireNonNull(io), null);
        var arenas = new ArrayList<ArenaCut>(members.size());
        for (int i = 0; i < members.size(); i++) {
            arenas.add(new ArenaCut(members.get(i).identity.arenaId(), opened.arenas().get(i).cut().appliedSequence()));
        }
        return new ManifestFirstOpenResult(opened.ready(), List.copyOf(arenas));
    }

    /** Keep this exact guarded graph for internal point reads of its original native CLOSED members. */
    void prepareSettledManifestReads(ProfileManifestClosedAdmission.Scope scope, UUID operation, int maximumRows,
            long maximumDataReadBytes, Duration timeout, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentManifestStartupPolicy policy, Path probe) throws Exception {
        prepareSettledManifestReads(scope, operation, maximumRows, maximumDataReadBytes, timeout, reservations,
                metadata, publisher, policy, probe, () -> { });
    }

    void prepareSettledManifestReads(ProfileManifestClosedAdmission.Scope scope, UUID operation, int maximumRows,
            long maximumDataReadBytes, Duration timeout, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentManifestStartupPolicy policy, Path probe, SegmentDataRecovery.AuditCheckpoint beforeRead)
            throws Exception {
        prepareSettledManifestReads(scope, operation, maximumRows, maximumDataReadBytes, timeout, reservations,
                metadata, publisher, policy, probe, beforeRead, new SegmentFileIo());
    }

    void prepareSettledManifestReads(ProfileManifestClosedAdmission.Scope scope, UUID operation, int maximumRows,
            long maximumDataReadBytes, Duration timeout, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentManifestStartupPolicy policy, Path probe, SegmentDataRecovery.AuditCheckpoint beforeRead,
            SegmentFileIo arenaIo) throws Exception {
        withManifestFirstOpen(scope, operation, maximumRows, maximumDataReadBytes, timeout, reservations,
                metadata, publisher, policy, probe, null,
                new ManifestReadPreparation(Objects.requireNonNull(beforeRead), Objects.requireNonNull(arenaIo)));
    }

    private record ManifestReadPreparation(SegmentDataRecovery.AuditCheckpoint beforeRead, SegmentFileIo arenaIo) { }

    @FunctionalInterface
    private interface FirstOpenRecheck {
        void check() throws Exception;
    }

    private record FirstOpenCheck(ProfileManifestClosedReady.Receipt ready,
            List<SegmentArenaControlLog.ManifestSettlementInspection> arenas,
            SegmentClosedReconstruction.ManifestClosedCohort cohort, SegmentManifestAccessObservation access,
            PreparedManifestReads prepared) { }

    private FirstOpenCheck withManifestFirstOpen(ProfileManifestClosedAdmission.Scope scope, UUID operation,
            int maximumRows, long maximumDataReadBytes, Duration timeout, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, SegmentClosedReconstruction.OldPublisher publisher,
            SegmentManifestStartupPolicy policy, Path probe, SegmentFileIo openIo,
            ManifestReadPreparation readPreparation) throws Exception {
        requireSwitchScope(scope);
        Objects.requireNonNull(operation);
        Objects.requireNonNull(probe);
        publisher.requireManifestPreOpenPolicy(policy, control, manifest, reservations);
        boolean opening = openIo != null;
        boolean preparing = readPreparation != null;
        long requiredReadBytes = opening || preparing ? manifestFirstOpenDataReadBytes(manifest)
                : manifestSwitchDataReadBytes(manifest);
        if (maximumDataReadBytes < requiredReadBytes) {
            throw new IOException("Manifest first OPEN exceeds its full DATA read bound");
        }
        long deadline = reservations.manifestReadyReadDeadline(
                SegmentClosedReconstruction.manifestClosedDeadline(timeout));
        var reader = reservations.closedReconstructionReader(metadata, manifest.bookieId(), manifest.incarnation(),
                deadline);
        long workspace = SegmentControlCapacity.sum(manifestSwitchControlBytes(manifest),
                SegmentClosedReconstruction.manifestClosedControlBytes(),
                SegmentManifestAccessObservation.observationControlBytes() * (preparing ? 2 : 1));
        long dataWorkspace = preparing ? manifestReadOwnerDataBytes() : manifestImageDataBytes();
        return withRecoveryGuardsUntil(maximumRows, deadline, dataWorkspace, workspace, paths -> {
            var ready = reservations.readManifestClosedReady(scope, deadline);
            if (ready == null || !operation.equals(ready.ready().operation())) {
                throw new IOException("Manifest first OPEN observation requires its original native READY");
            }
            if ((opening || preparing) && reservations.readManifestWriterConsumption(ready, deadline) != null) {
                throw new IOException("The original manifest successor OPEN vector is already consumed");
            }
            requireSwitchAuthority(ready, reservations, publisher, deadline);
            var stages = members.stream().map(member -> member.config.directory()
                    .resolve(".closed-manifest-image-" + operation)).toList();
            var nativeIo = new NativeIOImpl();
            var buffer = ByteBuffer.allocate(SegmentClosedReconstruction.COPY_BYTES);
            var protectedObjects = new HashSet<>(paths);
            SegmentDataRecovery.AuditCheckpoint live = () -> requireSwitchAuditLive(deadline);
            var placement = observeSwitchPlacements(ready, stages, protectedObjects, nativeIo, buffer, live);
            requireInstalledSwitch(placement);
            requireRecoveryPaths(paths, deadline);
            var original = inspectManifestSettlement(ready, paths, stages, placement, maximumRows, deadline,
                    opening || preparing);
            if (original.states().contains(SegmentArenaControlLog.ManifestSettlementState.PENDING)) {
                throw new IOException("Manifest first OPEN observation requires the complete settled Arena vector");
            }
            if (preparing && original.arenas().stream().anyMatch(arena ->
                    arena.firstOpen() != SegmentArenaControlLog.ManifestFirstOpenState.OPEN)) {
                throw new IOException("Manifest read owner requires every exact successor OPEN");
            }
            var cohort = readFirstOpenCohort(ready, original.bookie(), reader);
            var writes = manifestFirstOpenWrites(original);
            var access = observeSettledAccess(policy, writes, probe, deadline);
            requireInstalledSwitch(observeSwitchPlacements(ready, stages, protectedObjects,
                        nativeIo, buffer, live));
            requireRecoveryPaths(paths, deadline);
            var after = inspectManifestSettlement(ready, paths, stages, placement, maximumRows, deadline,
                    opening || preparing);
            if (!after.equals(original) || !cohort.members().equals(readFirstOpenCohort(ready, after.bookie(), reader)
                    .members())) {
                throw new IOException("Manifest first OPEN evidence changed during its access probe");
            }
            access.requirePolicyScope(policy);
            access.requireCurrent(manifest, control, manifestFirstOpenWrites(after));
            requireSwitchAuthority(ready, reservations, publisher, deadline);
            requireRecoveryPaths(paths, deadline);
            var expected = new ArrayList<>(after.arenas());
            if (opening) {
                var growth = new HashMap<Path, Long>();
                FirstOpenRecheck recheck = () -> {
                    requireSwitchAuthority(ready, reservations, publisher, deadline);
                    requireRecoveryPaths(paths, deadline);
                    for (int i = 0; i < members.size(); i++) {
                        requireOriginalSwitchStage(members.get(i), nativeIo, stages.get(i), paths.get(i + 1),
                                ready.ready().arenas().get(i).stage(), live);
                    }
                    var checked = inspectManifestSettlement(ready, paths, stages, placement, maximumRows,
                            deadline, true);
                    var current = readFirstOpenCohort(ready, checked.bookie(), reader);
                    if (!checked.bookie().equals(original.bookie()) || !checked.arenas().equals(expected)
                            || !cohort.members().equals(current.members())) {
                        throw new IOException("Manifest first OPEN lost its current control or CLOSED vector");
                    }
                    access.requireCurrentAfterJournalAppends(manifest, control, writes, growth);
                    requireRecoveryPaths(paths, deadline);
                };
                prepareManifestFirstOpenWriters(ready, stages, placement, after, access, live, openIo);
                for (int i = 0; i < members.size(); i++) {
                    var member = members.get(i);
                    while (expected.get(i).firstOpen() != SegmentArenaControlLog.ManifestFirstOpenState.OPEN) {
                        recheck.check();
                        var before = expected.get(i);
                        var next = member.files.advanceManifestFirstOpen(
                                new ManifestFirstOpenPermit(ready, i, before, access, live));
                        growth.merge(before.activeJournal(), next.journalBytes() - before.journalBytes(), Long::sum);
                        expected.set(i, next);
                    }
                }
                requireInstalledSwitch(observeSwitchPlacements(ready, stages, protectedObjects,
                        nativeIo, buffer, live));
                recheck.check();
            }
            PreparedManifestReads prepared = null;
            if (preparing) {
                var checkedElsewhere = new HashSet<>(lockPaths);
                for (int ordinal = 0; ordinal < members.size(); ordinal++) {
                    var config = members.get(ordinal).config;
                    for (int file = 0; file < config.dataFiles(); file++) {
                        checkedElsewhere.add(IsolatedSegmentFiles.dataPath(config, file));
                        checkedElsewhere.add(SegmentManifestSwitchPrefix.retained(stages.get(ordinal), file));
                    }
                }
                long fileLimit = Math.max(12288, limits.controlLogBytes());
                var stable = access.stableFileDigests(manifest, control, checkedElsewhere, fileLimit,
                        bookieFiles, nativeIo, buffer, live);
                var rebuilt = prepareDormantReaders(ready, stages, placement, after, access, live,
                        readPreparation, deadline);
                var writesAfter = manifestFirstOpenWrites(after);
                var fresh = observeSettledAccess(policy, writesAfter, probe, deadline, true);
                fresh.requirePolicyScope(policy);
                fresh.requireCurrentWithOpenIndexes(manifest, control, writesAfter);
                var coverage = new HashSet<Path>();
                for (int ordinal = 0; ordinal < members.size(); ordinal++) {
                    live.check();
                    var member = members.get(ordinal);
                    var originalCoverage = rebuilt.get(ordinal);
                    if (!originalCoverage.equals(member.index.coverage().orElse(null))) {
                        throw new IOException("Prepared manifest index coverage changed during access observation");
                    }
                    int slot = (int) ((originalCoverage.publication() - 1) % 2);
                    coverage.add(SegmentDerivedIndex.publication(member.config, slot));
                }
                access.requireOnlyDerivedChanges(fresh, manifest, control, coverage);
                var checked = fresh.stableFileDigests(manifest, control, checkedElsewhere, fileLimit,
                        bookieFiles, nativeIo, buffer, live);
                coverage.forEach(path -> {
                    checked.remove(path);
                    stable.remove(path);
                });
                if (!stable.equals(checked)) {
                    throw new IOException("Manifest index rebuild changed original file content");
                }
                requireInstalledSwitch(observeSwitchPlacements(ready, stages, protectedObjects,
                        nativeIo, buffer, live));
                var current = inspectManifestSettlement(ready, paths, stages, placement, maximumRows, deadline, true);
                if (!current.equals(after)) {
                    throw new IOException("Manifest read owner lost its exact control cuts");
                }
                requireSwitchAuthority(ready, reservations, publisher, deadline);
                requireRecoveryPaths(paths, deadline);
                if (!cohort.members().equals(readFirstOpenCohort(ready, current.bookie(), reader).members())) {
                    throw new IOException("Manifest read owner lost its current CLOSED cohort");
                }
                checkedElsewhere.addAll(coverage);
                prepared = new PreparedManifestReads(ready, current, cohort.members(), paths, rebuilt, fresh,
                        Map.copyOf(checked), Set.copyOf(checkedElsewhere), reservations, metadata, publisher,
                        policy, probe);
            }
            return new FirstOpenCheck(ready, List.copyOf(expected), cohort, access, prepared);
        }, preparing ? checked -> preparedManifestReads = checked.prepared() : null);
    }

    private List<SegmentDerivedIndex.Coverage> prepareDormantReaders(ProfileManifestClosedReady.Receipt ready,
            List<Path> stages,
            List<List<SegmentManifestSwitchPrefix.Phase>> placement, ManifestSettlementInspection original,
            SegmentManifestAccessObservation access, SegmentDataRecovery.AuditCheckpoint live,
            ManifestReadPreparation preparation, long deadline) throws IOException, InterruptedException {
        prepareManifestFirstOpenWriters(ready, stages, placement, original, access, live, preparation.arenaIo());
        var indexes = new ArrayList<SegmentPointRead.PreparedIndex>(members.size());
        var publications = new ArrayList<SegmentDerivedIndex.Coverage>(members.size());
        for (int i = 0; i < members.size(); i++) {
            live.check();
            var member = members.get(i);
            var cut = original.arenas().get(i).cut().appliedSequence();
            long bookieCut = original.bookie().observedSequence();
            member.index = SegmentDerivedIndex.open(member.config, member.identity, limits.indexedEntries(),
                    member.owned);
            var coverage = member.index.rebuild(member.files.startupInventory(), member.arena, bookie);
            if (coverage.arenaCut() != cut || coverage.bookieCut() != bookieCut
                    || !coverage.equals(member.index.coverage().orElse(null))) {
                throw new IOException("Prepared manifest index did not retain its exact coverage");
            }
            indexes.add(new SegmentPointRead.PreparedIndex(member.index, cut, bookieCut, preparation.beforeRead()));
            publications.add(coverage);
        }
        live.check();
        execution = SegmentExecutionGroup.prepareOff(control, settings);
        execution.startThreads();
        for (int shard = 0; shard < reads.length; shard++) {
            live.check();
            int selected = shard;
            int ordinal = manifest.arenaForShard(shard);
            var member = members.get(ordinal);
            var owner = execution.owner(shard);
            var task = new FutureTask<Void>(() -> {
                reads[selected] = SegmentPointRead.Reader.preparedManifest(owner, execution.io(),
                        member.files, member.arena, bookie, indexes.get(ordinal));
                return null;
            });
            if (!owner.control(task)) {
                throw new IOException("Manifest read owner bootstrap control capacity exhausted");
            }
            IsolatedSegmentStorage.await(task, deadline);
        }
        return List.copyOf(publications);
    }

    /** Read one original nonempty CLOSED member coordinate while this owner and its native cohort stay current. */
    byte[] readPreparedManifest(ProfileLedgerContext context, long entryId, Duration timeout)
            throws Exception {
        Objects.requireNonNull(context);
        long deadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
        PreparedManifestReads prepared;
        synchronized (gate) {
            prepared = preparedManifestReads;
            if (prepared == null || stopping || preparedReadInCall || preparedReadInExecution
                    || writerConsumptionStarted || execution.onOwnerThread()) {
                throw new IOException("Prepared manifest read owner is not available for another request");
            }
            preparedReadInCall = true;
        }
        SegmentPointRead.ReadRequest request = null;
        try {
            var member = prepared.cohort().stream().filter(candidate -> candidate.ledger().equals(context))
                    .findFirst().orElseThrow(() -> new IOException("Coordinate is outside the original CLOSED cohort"));
            if (entryId < 0 || entryId > member.lastEntry() || member.kind()
                    != ProfileClosedReconstruction.Kind.NONEMPTY_SELF || !member.route().equals(
                            new LedgerRoute(shard(context), manifest.arenaForShard(shard(context))))) {
                throw new IOException("Coordinate is outside the original CLOSED route and prefix");
            }
            var reader = prepared.reservations().closedReconstructionReader(prepared.metadata(), manifest.bookieId(),
                    manifest.incarnation(), deadline);
            requirePreparedManifestRead(prepared, reader, deadline);
            var response = new CompletableFuture<byte[]>();
            var terminal = new CompletableFuture<Void>();
            request = new SegmentPointRead.ReadRequest((status, result, failure) -> {
                try (result) {
                    if (failure != null) {
                        response.completeExceptionally(failure);
                    } else if (status != SegmentPointRead.ReadStatus.FOUND || result == null) {
                        response.completeExceptionally(new IOException("Prepared manifest coordinate is " + status));
                    } else {
                        var entry = result.result().record().entry();
                        if (entry.remaining() < SegmentBatchFormat.ENTRY_OVERHEAD
                                || entry.remaining() > maxEntryBytes) {
                            response.completeExceptionally(
                                    new IOException("Prepared manifest entry exceeds its bound"));
                        } else {
                            entry.position(entry.position() + SegmentBatchFormat.ENTRY_OVERHEAD);
                            byte[] bytes = new byte[entry.remaining()];
                            entry.get(bytes);
                            response.complete(bytes);
                        }
                    }
                }
            }, () -> {
                synchronized (gate) {
                    preparedReadInExecution = false;
                    gate.notifyAll();
                }
                terminal.complete(null);
            });
            synchronized (gate) {
                requireRecoveryObservationLive(deadline);
                preparedReadInExecution = true;
                boolean submitted = false;
                try {
                    submitted = reads[member.route().shard()].submit(context, entryId, request);
                    if (!submitted) {
                        throw new IOException("Prepared manifest read admission is unavailable");
                    }
                } finally {
                    if (!submitted) {
                        preparedReadInExecution = false;
                    }
                }
            }
            byte[] entry = response.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            terminal.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            requirePreparedManifestRead(prepared, reader, deadline);
            return entry;
        } finally {
            if (request != null) {
                request.stopWaiting();
            }
            synchronized (gate) {
                preparedReadInCall = false;
                gate.notifyAll();
            }
        }
    }

    private void requirePreparedManifestRead(PreparedManifestReads prepared,
            ZKProfileReservationStore.ClosedReconstructionReader reader, long deadline)
            throws IOException, InterruptedException {
        requireRecoveryPaths(prepared.paths(), deadline);
        requireSwitchAuthority(prepared.ready(), prepared.reservations(), prepared.publisher(), deadline);
        var current = readFirstOpenCohort(prepared.ready(), prepared.control().bookie(), reader);
        if (!prepared.cohort().equals(current.members())) {
            throw new IOException("Prepared manifest read lost the original CLOSED cohort");
        }
        requireRecoveryObservationLive(deadline);
    }

    /** Permanently consume this graph's prepared OPENs and install activation authority on this one live owner. */
    void consumePreparedManifestWriter(int maximumRows, long maximumDataReadBytes, Duration timeout)
            throws Exception {
        long requestedDeadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
        if (maximumDataReadBytes < manifestSwitchDataReadBytes(manifest)) {
            throw new IOException("Manifest writer consumption exceeds its full DATA read bound");
        }
        PreparedManifestReads prepared;
        synchronized (gate) {
            prepared = preparedManifestReads;
            if (prepared == null || stopping || writerConsumptionStarted || writerActivation != null
                    || execution.onOwnerThread()) {
                throw new IOException("Manifest writer consumption requires its unconsumed prepared read owner");
            }
            try {
                writerConsumptionCredit = budget.reserveControlWorkingSet(manifestWriterConsumptionControlBytes());
            } catch (ProfileReceiveBudget.CapacityExceededException exhausted) {
                throw new IOException("Manifest writer consumption exceeds its native multi workspace", exhausted);
            }
            writerConsumptionStarted = true;
            writerConsumptionInCall = true;
        }
        try {
            var reservations = prepared.reservations();
            long deadline = reservations.manifestReadyReadDeadline(requestedDeadline);
            awaitPreparedReaders(deadline);
            var reader = reservations.closedReconstructionReader(prepared.metadata(), manifest.bookieId(),
                    manifest.incarnation(), deadline);
            requirePreparedManifestRead(prepared, reader, deadline);
            var writes = manifestFirstOpenWrites(prepared.control());
            var access = observeSettledAccess(prepared.policy(), writes, prepared.probe(), deadline, true);
            access.requirePolicyScope(prepared.policy());
            prepared.access().requireOnlyDerivedChanges(access, manifest, control, Set.of());
            String opens = verifyWriterConsumptionGraph(prepared, access, writes, maximumRows, deadline);
            var attempt = new WriterConsumption(this, deadline, prepared.ready(), opens);
            var receipt = prepared.publisher().consumeManifestWriter(attempt, prepared.metadata(), reservations);
            try {
                requirePreparedManifestRead(prepared, reader, deadline);
                var postAccess = observeSettledAccess(prepared.policy(), writes, prepared.probe(), deadline, true);
                postAccess.requirePolicyScope(prepared.policy());
                access.requireOnlyDerivedChanges(postAccess, manifest, control, Set.of());
                if (!opens.equals(verifyWriterConsumptionGraph(prepared, postAccess, writes, maximumRows, deadline))) {
                    throw new IOException("Exact successor OPEN vector changed");
                }
                requirePreparedManifestRead(prepared, reader, deadline);
                synchronized (gate) {
                    requireRecoveryObservationLive(deadline);
                    if (writerActivation != null || !attempt.request().equals(receipt.record())) {
                        throw new IOException("Original manifest writer consumption did not confirm its owner");
                    }
                    writerActivation = receipt;
                }
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new IOException("Manifest writer consumption persisted without owner activation authority",
                        failure);
            }
        } finally {
            synchronized (gate) {
                writerConsumptionInCall = false;
                gate.notifyAll();
            }
        }
    }

    /** Attach the still-held descriptors as real writers. Their only enabled write is their own healthy CLOSE. */
    void bindConsumedManifestWriters(int maximumRows, long maximumDataReadBytes, Duration timeout) throws Exception {
        bindConsumedManifestWriters(maximumRows, maximumDataReadBytes, timeout, () -> { });
    }

    void bindConsumedManifestWriters(int maximumRows, long maximumDataReadBytes, Duration timeout,
            SegmentDataRecovery.AuditCheckpoint beforeBinding) throws Exception {
        long requestedDeadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
        if (maximumDataReadBytes < manifestSwitchDataReadBytes(manifest)) {
            throw new IOException("Manifest writer binding exceeds its full DATA read bound");
        }
        PreparedManifestReads prepared;
        ProfileManifestWriterConsumption.Receipt consumed;
        synchronized (gate) {
            prepared = preparedManifestReads;
            consumed = writerActivation;
            if (prepared == null || consumed == null || stopping || writerConsumptionInCall
                    || writerBindingStarted || manifestWritersBound || execution.onOwnerThread()) {
                throw new IOException("Manifest writer binding requires this live owner's private activation");
            }
            writerBindingStarted = true;
            writerBindingInCall = true;
        }
        try {
            var reservations = prepared.reservations();
            long deadline = reservations.manifestReadyReadDeadline(requestedDeadline);
            awaitPreparedReaders(deadline);
            var reader = reservations.closedReconstructionReader(prepared.metadata(), manifest.bookieId(),
                    manifest.incarnation(), deadline);
            requirePreparedManifestRead(prepared, reader, deadline);
            var writes = manifestFirstOpenWrites(prepared.control());
            var access = observeSettledAccess(prepared.policy(), writes, prepared.probe(), deadline, true);
            access.requirePolicyScope(prepared.policy());
            prepared.access().requireOnlyDerivedChanges(access, manifest, control, Set.of());
            if (!consumed.record().openVectorDigest().equals(
                    verifyWriterConsumptionGraph(prepared, access, writes, maximumRows, deadline))) {
                throw new IOException("Manifest writer binding lost the consumed successor OPEN vector");
            }
            long bookieCut = prepared.control().bookie().observedSequence();
            var placements = new ArrayList<ManifestWriterBinding>(members.size());
            for (var member : members) {
                requireRecoveryObservationLive(deadline);
                var binding = new ManifestWriterBinding(member, bookie, bookieCut, consumed);
                binding.closeOperation = member.files.prepareManifestWriter(binding);
                placements.add(binding);
            }
            if (!consumed.equals(reservations.readManifestWriterConsumption(prepared.ready(), deadline))) {
                throw new IOException("Manifest writer binding lost its immutable native consumption");
            }
            requirePreparedManifestRead(prepared, reader, deadline);
            beforeBinding.check();
            synchronized (lifecycle) {
                synchronized (gate) {
                    requireRecoveryObservationLive(deadline);
                    if (writerActivation != consumed || preparedManifestReads != prepared) {
                        throw new IOException("Original manifest owner lost its private writer activation");
                    }
                    try {
                        for (var binding : placements) {
                            binding.writer().bindManifestWriter(binding);
                        }
                        manifestWritersBound = true;
                        writerActivation = null;
                    } catch (RuntimeException | Error failure) {
                        for (var binding : placements) {
                            binding.writer().unbindUndeliveredManifestWriter(binding);
                        }
                        throw failure;
                    }
                }
            }
        } finally {
            synchronized (gate) {
                writerBindingInCall = false;
            }
        }
    }

    /** Authenticate the surviving per-Arena CLOSE history under the original guards without reissuing the epoch. */
    ManifestWriterHistory observeManifestWriterHistory(ProfileManifestClosedAdmission.Scope scope, UUID operation,
            int maximumRows, Duration timeout, ZKProfileReservationStore reservations) throws Exception {
        requireSwitchScope(scope);
        long deadline = reservations.manifestReadyReadDeadline(
                SegmentClosedReconstruction.manifestClosedDeadline(timeout));
        return withRecoveryGuardsUntil(maximumRows, deadline, manifestImageDataBytes(),
                manifestSwitchControlBytes(manifest), paths -> {
                    var ready = reservations.readManifestClosedReady(scope, deadline);
                    if (ready == null || !ready.ready().operation().equals(operation)) {
                        throw new IOException("Manifest writer history requires its original READY");
                    }
                    var consumed = reservations.readManifestWriterConsumption(ready, deadline);
                    if (consumed == null) {
                        throw new IOException("Manifest writer history requires its protected native consumption");
                    }
                    var rows = new SegmentStorageInspector.RecoveryRows(maximumRows);
                    var shared = SegmentBookieControlLog.inspectRecoveryDependencies(control, bookieIdentity,
                            limits.controlLogBytes(), key, validator, rows, bookieGuard, bookieFiles, List.of());
                    var admitted = ready.admitted().admission();
                    requireOriginalSwitchBookie(admitted, paths, shared);
                    var vector = manifestOpenVector();
                    var closes = new ArrayList<UUID>();
                    for (int i = 0; i < members.size(); i++) {
                        requireRecoveryPaths(paths, deadline);
                        var member = members.get(i);
                        if (!paths.get(i + 1).equals(admitted.arenas().get(i).control().root())) {
                            throw new IOException("Manifest writer history lost its original Arena root");
                        }
                        member.identity.requireStoredManifest(member.config, -4, member.owned);
                        if (SegmentArenaControlLog.inspectManifestWriterEnd(member.config, member.identity,
                                limits.controlLogBytes(), member.controlGuard, member.owned, ready,
                                consumed, i, vector, rows)) {
                            closes.add(member.identity.arenaId());
                        }
                    }
                    if (!consumed.record().openVectorDigest().equals(manifestOpenDigest(vector))
                            || !consumed.equals(reservations.readManifestWriterConsumption(ready, deadline))) {
                        throw new IOException("Manifest writer history differs from its exact consumed OPEN vector");
                    }
                    requireRecoveryPaths(paths, deadline);
                    return new ManifestWriterHistory(consumed, List.copyOf(closes));
                });
    }

    static long manifestWriterConsumptionControlBytes() throws IOException {
        return SegmentControlCapacity.sum(ZKProfileReservationStore.manifestAdmissionControlBytes(),
                SegmentManifestAccessObservation.observationControlBytes());
    }

    private void awaitPreparedReaders(long deadline) throws IOException, InterruptedException {
        synchronized (gate) {
            while (preparedReadInCall || preparedReadInExecution) {
                requireRecoveryObservationLive(deadline);
                TimeUnit.NANOSECONDS.timedWait(gate, Math.max(1, deadline - System.nanoTime()));
            }
        }
        for (int worker = 0; worker < settings.workers(); worker++) {
            while (execution.owner(worker).hasPendingCommands()) {
                requireRecoveryObservationLive(deadline);
                LockSupport.parkNanos(Math.min(Math.max(1, deadline - System.nanoTime()),
                        TimeUnit.MILLISECONDS.toNanos(1)));
            }
        }
        requireRecoveryObservationLive(deadline);
    }

    private String verifyWriterConsumptionGraph(PreparedManifestReads prepared, SegmentManifestAccessObservation access,
            Set<Path> writes, int maximumRows, long deadline) throws Exception {
        var ready = prepared.ready();
        var operation = ready.ready().operation();
        var stages = members.stream().map(member -> member.config.directory()
                .resolve(".closed-manifest-image-" + operation)).toList();
        var nativeIo = new NativeIOImpl();
        var buffer = ByteBuffer.allocate(SegmentClosedReconstruction.COPY_BYTES);
        SegmentDataRecovery.AuditCheckpoint live = () -> requireSwitchAuditLive(deadline);
        requireRecoveryPaths(prepared.paths(), deadline);
        access.requireCurrentWithOpenIndexes(manifest, control, writes);
        var placement = observeSwitchPlacements(ready, stages, new HashSet<>(prepared.paths()), nativeIo, buffer, live);
        requireInstalledSwitch(placement);
        var exact = inspectManifestSettlement(ready, prepared.paths(), stages, placement, maximumRows, deadline, true);
        if (!exact.equals(prepared.control()) || execution.hasFailedOwner() || !execution.accepting()
                || bookie.recoveryReadCut(control, bookieIdentity) != exact.bookie().observedSequence()) {
            throw new IOException("Manifest writer consumption lost the exact prepared control vector");
        }
        bookie.requireObservedJournal(access);
        if (!prepared.authorityDigests().equals(access.stableFileDigests(manifest, control, prepared.auditedElsewhere(),
                Math.max(12288, limits.controlLogBytes()), bookieFiles, nativeIo, buffer, live))) {
            throw new IOException("Manifest writer consumption lost its original non-derived file bytes");
        }
        var vector = manifestOpenVector();
        for (int i = 0; i < members.size(); i++) {
            live.check();
            var member = members.get(i);
            if (!prepared.coverage().get(i).equals(member.index.coverage().orElse(null))) {
                throw new IOException("Manifest writer consumption lost its prepared index coverage");
            }
            member.files.requirePendingManifestDescriptors(member.arena, access, nativeIo);
            member.arena.writeManifestOpenCut(vector,
                    new ManifestFirstOpenPermit(ready, i, exact.arenas().get(i), access, live));
        }
        access.requireCurrentWithOpenIndexes(manifest, control, writes);
        requireRecoveryPaths(prepared.paths(), deadline);
        return manifestOpenDigest(vector);
    }

    private ByteBuffer manifestOpenVector() {
        byte[] domain = "UW-MANIFEST-SUCCESSOR-OPENS-V1".getBytes(StandardCharsets.US_ASCII);
        // An Arena UUID, its exact OPEN UUID, applied/physical/checkpoint cuts, and the rotation root digest.
        return ByteBuffer.allocate(domain.length + 1 + 88 * members.size())
                .put(domain).put((byte) members.size());
    }

    private static String manifestOpenDigest(ByteBuffer vector) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(vector.array()));
        } catch (NoSuchAlgorithmException unsupported) {
            throw new IllegalStateException(unsupported);
        }
    }

    private void prepareManifestFirstOpenWriters(ProfileManifestClosedReady.Receipt ready, List<Path> stages,
            List<List<SegmentManifestSwitchPrefix.Phase>> placement, ManifestSettlementInspection original,
            SegmentManifestAccessObservation access, SegmentDataRecovery.AuditCheckpoint live, SegmentFileIo io)
            throws IOException {
        live.check();
        bookie = SegmentBookieControlLog.openManifestWhileLocked(control, bookieIdentity,
                limits.controlLogBytes(), key, validator, new SegmentFileIo(), bookieGuard, bookieFiles);
        bookie.requireObservedJournal(access);
        if (bookie.appliedThrough() != original.bookie().observedSequence()) {
            throw new IOException("Manifest first OPEN lost its original Bookie read cut");
        }
        for (int i = 0; i < members.size(); i++) {
            live.check();
            var member = members.get(i);
            var originals = SegmentManifestSwitchPrefix.originalPaths(member.config.directory(), stages.get(i),
                    placement.get(i));
            member.arena = SegmentArenaControlLog.openManifestFirstOpenWhileLocked(member.config, member.identity,
                    limits.controlLogBytes(), io, member.controlGuard, member.owned, originals);
            member.files = IsolatedSegmentFiles.prepareManifestFirstOpen(member.config, member.identity, member.arena,
                    bookie, limits.indexedEntries(), writes.length, member.dataGuard, member.owned,
                    new ManifestFirstOpenPermit(ready, i, original.arenas().get(i), access, live));
        }
    }

    static long manifestReadOwnerDataBytes() throws IOException {
        return SegmentControlCapacity.sum(manifestImageDataBytes(),
                SegmentControlCapacity.Layout.hotSpot().bytes(SegmentBatchFormat.READ_FRAME_CAPACITY));
    }

    static long manifestFirstOpenDataReadBytes(SegmentArenaManifest manifest) throws IOException {
        try {
            long bytes = manifestSwitchDataReadBytes(manifest);
            for (var arena : manifest.arenas()) {
                // Third full placement check and one unseeded writer scan. Allow DATA identity
                // pages for mutable recovery and each of up to two phases per Arena plus final replay.
                long headers = 8L + 2L * manifest.arenas().size();
                long fileReads = Math.addExact(Math.multiplyExact(4, arena.bytesPerFile()), headers * 4096);
                bytes = Math.addExact(bytes, Math.multiplyExact(arena.dataFiles(), fileReads));
            }
            return bytes;
        } catch (ArithmeticException unbounded) {
            throw new IOException("Manifest first OPEN DATA read bound overflowed", unbounded);
        }
    }

    private SegmentClosedReconstruction.ManifestClosedCohort readFirstOpenCohort(
            ProfileManifestClosedReady.Receipt ready, SegmentBookieControlLog.RecoveryDependencies bookie,
            ZKProfileReservationStore.ClosedReconstructionReader reader) throws IOException, InterruptedException {
        var admitted = ready.admitted().admission().ledgers();
        var routes = new HashMap<ProfileLedgerContext, LedgerRoute>();
        for (var ledger : bookie.ledgers()) {
            int shard = shard(ledger.context());
            routes.put(ledger.context(), new LedgerRoute(shard, manifest.arenaForShard(shard)));
        }
        var cohort = SegmentClosedReconstruction.readManifestClosedCohort(bookie, routes, reader);
        for (int i = 0; i < admitted.size(); i++) {
            var original = admitted.get(i);
            var current = cohort.members().get(i);
            if (!original.member().context().equals(current.ledger()) || original.member().kind() != current.kind()
                    || !original.member().closed().equals(current.closedDigest())
                    || original.lastEntry() != current.lastEntry() || original.length() != current.length()
                    || !new LedgerRoute(original.shard(), original.arena()).equals(current.route())) {
                throw new IOException("Current CLOSED ledger differs from the original manifest admission");
            }
        }
        return cohort;
    }

    private Set<Path> manifestFirstOpenWrites(ManifestSettlementInspection settled) throws IOException {
        var writes = new HashSet<Path>();
        collectBookieRestartWrites(writes, settled.bookie().activeJournal());
        addCheckpointPublicationWrites(writes, control, settled.bookie().checkpointGeneration());
        for (int i = 0; i < members.size(); i++) {
            var member = members.get(i);
            var arena = settled.arenas().get(i);
            collectArenaRestartWrites(member, writes, arena.activeJournal());
            addCheckpointPublicationWrites(writes, member.config, arena.cut().checkpointGeneration());
        }
        return writes;
    }

    private static void addCheckpointPublicationWrites(Set<Path> writes, IsolatedSegmentConfig config,
            long checkpointGeneration) {
        // Startup can recover from either published slot and re-sync its superblock.
        if (checkpointGeneration > 0) {
            writes.add(SegmentControlCheckpoint.superblock(config, 0));
            writes.add(SegmentControlCheckpoint.superblock(config, 1));
        }
    }

    private SegmentManifestAccessObservation observeSettledAccess(SegmentManifestStartupPolicy policy,
            Set<Path> writes, Path probe, long deadline) throws IOException, InterruptedException {
        return observeSettledAccess(policy, writes, probe, deadline, false);
    }

    private SegmentManifestAccessObservation observeSettledAccess(SegmentManifestStartupPolicy policy,
            Set<Path> writes, Path probe, long deadline, boolean openIndexes) throws IOException, InterruptedException {
        SegmentManifestAccessObservation.Probe pending;
        synchronized (lifecycle) {
            requireRecoveryObservationLive(deadline);
            if (accessProbe != null) {
                if (!accessProbe.closeWhenDrained()) {
                    throw new IOException("Previous manifest access probe is still draining");
                }
                accessProbe = null;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining < TimeUnit.SECONDS.toNanos(1)) {
                throw new IOException("Manifest first OPEN observation has no remaining access probe budget");
            }
            pending = SegmentManifestAccessObservation.startProbe(manifest, control, policy.oldScope(),
                    policy.newUid(), probe, writes, Duration.ofNanos(remaining), openIndexes);
            accessProbe = pending;
        }
        requireRecoveryObservationLive(deadline);
        return pending.await(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())));
    }

    static long manifestSettlementDataReadBytes(SegmentArenaManifest manifest) throws IOException {
        long files = manifest.arenas().stream().mapToLong(SegmentArenaManifest.Arena::dataFiles).sum();
        return Math.addExact(manifestSwitchDataReadBytes(manifest), Math.multiplyExact(files, 4096L));
    }

    private static void requireInstalledSwitch(List<List<SegmentManifestSwitchPrefix.Phase>> placement)
            throws IOException {
        if (placement.stream().flatMap(List::stream)
                .anyMatch(phase -> phase != SegmentManifestSwitchPrefix.Phase.INSTALLED)) {
            throw new IOException("Manifest settlement requires its complete installed DATA vector");
        }
    }

    private void installSwitchData(List<Path> stages, List<List<SegmentManifestSwitchPrefix.Phase>> placements,
            NativeIOImpl nativeIo, SegmentDataRecovery.AuditCheckpoint authority) throws IOException {
        for (int arena = 0; arena < members.size(); arena++) {
            if (placements.get(arena).get(0) != SegmentManifestSwitchPrefix.Phase.ORIGINAL) {
                var member = members.get(arena);
                authority.check();
                SegmentClosedReconstruction.syncPublicationDirectories(member.owned, member.config.directory(),
                        stages.get(arena));
            }
        }
        for (int arena = 0; arena < members.size(); arena++) {
            var member = members.get(arena);
            Path root = member.config.directory();
            Path stage = stages.get(arena);
            for (int file = 0; file < placements.get(arena).size(); file++) {
                var phase = placements.get(arena).get(file);
                Path active = root.resolve("data-" + file);
                if (phase == SegmentManifestSwitchPrefix.Phase.ORIGINAL) {
                    moveSwitchData(member, nativeIo, active, SegmentManifestSwitchPrefix.retained(stage, file),
                            stage, authority);
                }
                if (phase != SegmentManifestSwitchPrefix.Phase.INSTALLED) {
                    moveSwitchData(member, nativeIo, stage.resolve("image-" + file), active, stage, authority);
                }
            }
        }
    }

    private static void moveSwitchData(Member member, NativeIOImpl nativeIo, Path from, Path to, Path stage,
            SegmentDataRecovery.AuditCheckpoint authority) throws IOException {
        authority.check();
        // The native observations are not atomic with rename. A failure here can leave this move applied.
        SegmentClosedReconstruction.rename(nativeIo, from, to);
        SegmentClosedReconstruction.syncPublicationDirectories(member.owned, member.config.directory(), stage);
        authority.check();
    }

    static long manifestSwitchDataReadBytes(SegmentArenaManifest manifest) throws IOException {
        // Both full objects are hashed twice. Their identity pages are read during each hash verification and
        // the original identity page is read again in each read-only control replay.
        long bytes = 0;
        try {
            for (var arena : manifest.arenas()) {
                long fileReads = Math.addExact(Math.multiplyExact(4, arena.bytesPerFile()), 6L * 4096);
                bytes = Math.addExact(bytes, Math.multiplyExact(arena.dataFiles(), fileReads));
            }
        } catch (ArithmeticException unbounded) {
            throw new IOException("Manifest READY switch DATA read bound overflowed", unbounded);
        }
        return bytes;
    }

    static long manifestSwitchControlBytes(SegmentArenaManifest manifest) throws IOException {
        var layout = SegmentControlCapacity.Layout.hotSpot();
        int largest = manifest.arenas().stream().mapToInt(SegmentArenaManifest.Arena::dataFiles).max().orElseThrow();
        long files = manifest.arenas().stream().mapToLong(SegmentArenaManifest.Arena::dataFiles).sum();
        // Exact alternate paths and the stage listing are materialized for at most one Arena at a time.
        long onePath = SegmentControlCapacity.sum(4 * layout.string(4096 + 128), layout.hashEntry(),
                layout.captured(8));
        return SegmentControlCapacity.sum(manifestReadyControlBytes(manifest),
                4L * ProfileManifestClosedAdmission.MAX_BYTES, layout.object(SwitchPrefixObservation.class),
                SegmentControlCapacity.times(3L * largest, onePath), layout.refs(4 * files),
                SegmentControlCapacity.times(manifest.arenas().size() + 1L, onePath + 4 * layout.list()));
    }

    private void requireSwitchScope(ProfileManifestClosedAdmission.Scope scope) throws IOException {
        if (!scope.bookie().equals(bookieIdentity.bookieId().toString())
                || !scope.incarnation().equals(bookieIdentity.incarnation())
                || !scope.manifest().equals(manifest.identity()) || scope.arenas().size() != members.size()) {
            throw new IOException("Manifest READY scope differs from the commissioned graph");
        }
        for (int i = 0; i < members.size(); i++) {
            if (!scope.arenas().get(i).id().equals(members.get(i).identity.arenaId())) {
                throw new IOException("Manifest READY scope differs from the commissioned Arena order");
            }
        }
    }

    private List<List<SegmentManifestSwitchPrefix.Phase>> observeSwitchPlacements(
            ProfileManifestClosedReady.Receipt ready, List<Path> stages, Set<FileIdentity> protectedObjects,
            NativeIOImpl nativeIo, ByteBuffer buffer, SegmentDataRecovery.AuditCheckpoint checkpoint)
            throws IOException {
        return observeSwitchPlacements(ready, stages, protectedObjects, nativeIo, buffer, checkpoint, false);
    }

    private List<List<SegmentManifestSwitchPrefix.Phase>> observeSwitchPlacements(
            ProfileManifestClosedReady.Receipt ready, List<Path> stages, Set<FileIdentity> protectedObjects,
            NativeIOImpl nativeIo, ByteBuffer buffer, SegmentDataRecovery.AuditCheckpoint checkpoint,
            boolean continued) throws IOException {
        var placements = new ArrayList<List<SegmentManifestSwitchPrefix.Phase>>(members.size());
        for (int i = 0; i < members.size(); i++) {
            var member = members.get(i);
            var admitted = ready.admitted().admission().arenas().get(i);
            var candidates = ready.ready().arenas().get(i);
            Path stage = stages.get(i);
            var root = admitted.control().root();
            requireOriginalSwitchStage(member, nativeIo, stage, root, candidates.stage(), checkpoint);
            placements.add(SegmentManifestSwitchPrefix.inspectArena(member.config, member.identity, member.owned,
                    nativeIo, stage, admitted, candidates, protectedObjects, buffer, checkpoint, continued));
            requireOriginalSwitchStage(member, nativeIo, stage, root, candidates.stage(), checkpoint);
        }
        SegmentManifestSwitchPrefix.requireGlobalOrder(placements);
        return List.copyOf(placements);
    }

    private static void requireOriginalSwitchStage(Member member, NativeIOImpl nativeIo, Path stage,
            FileIdentity root, FileIdentity expected, SegmentDataRecovery.AuditCheckpoint checkpoint)
            throws IOException {
        if (!expected.equals(observeImageStage(member, nativeIo, stage, root, checkpoint))) {
            throw new IOException("Manifest READY switch lost its original staging object");
        }
    }

    private void requireOriginalSwitchCut(ProfileManifestClosedAdmission admitted, List<FileIdentity> paths,
            RecoveryDependencies actual) throws IOException {
        requireOriginalSwitchBookie(admitted, paths, actual.bookie());
        for (int i = 0; i < members.size(); i++) {
            var original = admitted.arenas().get(i);
            var current = actual.arenas().get(i).control();
            var cut = current.cut();
            var arenaPoint = new ProfileManifestClosedAdmission.ControlPoint(paths.get(i + 1), cut.appliedSequence(),
                    cut.physicalGeneration(), cut.checkpointGeneration(), current.historyDigest());
            if (!arenaPoint.equals(original.control()) || cut.sessionOpen() != original.sessionOpen()
                    || cut.sessionEpoch() != admitted.scope().arenas().get(i).epoch()
                    || current.mode() != original.mode()) {
                throw new IOException("Manifest READY switch lost its original Arena control cut");
            }
        }
    }

    private void requireOriginalSwitchBookie(ProfileManifestClosedAdmission admitted, List<FileIdentity> paths,
            SegmentBookieControlLog.RecoveryDependencies bookie) throws IOException {
        var point = new ProfileManifestClosedAdmission.ControlPoint(paths.get(0), bookie.observedSequence(),
                bookie.physicalGeneration(), bookie.checkpointGeneration(), bookie.historyDigest());
        if (!point.equals(admitted.bookie()) || bookie.ledgers().size() != admitted.ledgers().size()) {
            throw new IOException("Manifest READY switch lost its original Bookie control cut");
        }
        for (int i = 0; i < admitted.ledgers().size(); i++) {
            var member = admitted.ledgers().get(i);
            var context = bookie.ledgers().get(i).context();
            int shard = shard(context);
            if (!context.equals(member.member().context())
                    || member.shard() != shard || member.arena() != manifest.arenaForShard(shard)) {
                throw new IOException("Manifest READY switch lost its original local ledger route");
            }
        }
    }

    private void requireSwitchAuditLive(long deadline) throws IOException {
        try {
            requireRecoveryObservationLive(deadline);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            var failure = new InterruptedIOException("Manifest READY switch observation interrupted");
            failure.initCause(interrupted);
            throw failure;
        }
    }

    static long manifestImageDataBytes() throws IOException {
        var layout = SegmentControlCapacity.Layout.hotSpot();
        return SegmentControlCapacity.sum(layout.bytes(SegmentClosedReconstruction.COPY_BYTES),
                layout.bytes(4096), 6 * layout.buffer());
    }

    static long manifestImageControlBytes(SegmentArenaManifest manifest) throws IOException {
        var layout = SegmentControlCapacity.Layout.hotSpot();
        long files = manifest.arenas().stream().mapToLong(SegmentArenaManifest.Arena::dataFiles).sum();
        long file = SegmentControlCapacity.sum(layout.object(ProfileClosedReconstruction.FileImage.class),
                layout.object(ProfileClosedReconstruction.Image.class), layout.object(FileIdentity.class),
                2 * layout.hashEntry(), layout.string(64), layout.refs(4));
        // The retained paths are one stage per Arena. Source and destination file paths are transient.
        long arena = SegmentControlCapacity.sum(layout.object(PreparedArenaImages.class),
                4 * layout.string(4096 + 128), layout.list(), 5 * layout.captured(16));
        return SegmentControlCapacity.sum(layout.object(ManifestImageObservation.class), layout.hashMap(),
                SegmentControlCapacity.times(manifest.arenas().size() + 1L, arena),
                SegmentControlCapacity.times(files, file), layout.refs(8L * manifest.arenas().size()));
    }

    private static void requireAbsentImageStage(Path stage) throws IOException {
        try {
            Files.readAttributes(stage, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException absent) {
            return;
        }
        throw new IOException("Manifest image staging already exists: " + stage);
    }

    private void requireAbsentImageStages(List<Path> stages, long deadline) throws IOException, InterruptedException {
        for (Path stage : stages) {
            requireRecoveryObservationLive(deadline);
            requireAbsentImageStage(stage);
        }
    }

    private List<PreparedArenaImages> copyManifestImages(ClosedDataObservation original, List<Path> stages,
            List<FileIdentity> paths, NativeIOImpl nativeIo, ByteBuffer buffer, SegmentFileIo imageIo,
            SegmentDataRecovery.AuditCheckpoint checkpoint) throws Exception {
        var objects = new HashSet<>(paths);
        for (var arena : original.arenas()) {
            arena.files().forEach(file -> objects.add(file.image().object()));
        }
        var result = new ArrayList<PreparedArenaImages>(members.size());
        for (int i = 0; i < members.size(); i++) {
            checkpoint.check();
            var member = members.get(i);
            var before = original.arenas().get(i);
            Path root = member.config.directory();
            Path stage = stages.get(i);
            Files.createDirectory(stage, PosixFilePermissions.asFileAttribute(IMAGE_STAGE_MODE));
            var stageObject = observeImageStage(member, nativeIo, stage, before.rootObject(), checkpoint);
            if (!objects.add(stageObject)) {
                throw new IOException("Manifest image stage aliases an original graph object");
            }
            var files = new ArrayList<ProfileClosedReconstruction.FileImage>(before.files().size());
            for (var file : before.files()) {
                int index = file.index();
                var image = SegmentClosedReconstruction.copyFreshImage(member.owned, nativeIo,
                        root.resolve("data-" + index), stage.resolve("image-" + index), file.image(),
                        buffer, imageIo, checkpoint);
                if (!objects.add(image.object())) {
                    throw new IOException("Manifest candidate aliases another graph object");
                }
                files.add(new ProfileClosedReconstruction.FileImage(index, image));
            }
            syncImageDirectory(member.owned, nativeIo, stage, stageObject, checkpoint);
            syncImageDirectory(member.owned, nativeIo, root, before.rootObject(), checkpoint);
            result.add(new PreparedArenaImages(member.identity.arenaId(), stage, stageObject, List.copyOf(files)));
        }
        return List.copyOf(result);
    }

    private void verifyManifestImages(ClosedDataObservation original, List<PreparedArenaImages> candidates,
            NativeIOImpl nativeIo, ByteBuffer buffer, SegmentDataRecovery.AuditCheckpoint checkpoint) throws Exception {
        for (int i = 0; i < members.size(); i++) {
            checkpoint.check();
            var member = members.get(i);
            var before = original.arenas().get(i);
            var image = candidates.get(i);
            if (!image.stageObject().equals(observeImageStage(member, nativeIo, image.stage(), before.rootObject(),
                    checkpoint))) {
                throw new IOException("Manifest image stage changed after synchronization");
            }
            SegmentClosedReconstruction.verifyOriginalPaths(member.config.directory(), before.files());
            for (var file : image.files()) {
                SegmentClosedReconstruction.verifyImage(member.owned, nativeIo, member.config, member.identity,
                        image.stage().resolve("image-" + file.index()), file, buffer, checkpoint);
            }
            member.owned.requireHealthy();
        }
        bookieFiles.requireHealthy();
    }

    private void verifyManifestImagePaths(ClosedDataObservation original, List<PreparedArenaImages> candidates,
            NativeIOImpl nativeIo, SegmentDataRecovery.AuditCheckpoint checkpoint) throws IOException {
        for (int i = 0; i < members.size(); i++) {
            var member = members.get(i);
            var before = original.arenas().get(i);
            var image = candidates.get(i);
            if (!image.stageObject().equals(observeImageStage(member, nativeIo, image.stage(), before.rootObject(),
                    checkpoint))) {
                throw new IOException("Manifest image stage changed during final native verification");
            }
            SegmentClosedReconstruction.verifyOriginalPaths(member.config.directory(), before.files());
            for (var file : image.files()) {
                checkpoint.check();
                if (!file.image().object().equals(SegmentClosedReconstruction.requireOriginalFile(
                        image.stage().resolve("image-" + file.index()), file.image().length()))) {
                    throw new IOException("Manifest candidate path changed during final native verification");
                }
            }
        }
    }

    private static FileIdentity observeImageStage(Member member, NativeIOImpl nativeIo, Path stage,
            FileIdentity expectedRoot, SegmentDataRecovery.AuditCheckpoint checkpoint) throws IOException {
        checkpoint.check();
        Path root = member.config.directory();
        var object = SegmentClosedReconstruction.observeDirectory(member.owned, nativeIo, stage);
        if (object.device() != expectedRoot.device()
                || !Files.getPosixFilePermissions(stage, LinkOption.NOFOLLOW_LINKS).equals(IMAGE_STAGE_MODE)
                || !Files.getOwner(stage, LinkOption.NOFOLLOW_LINKS)
                        .equals(Files.getOwner(root, LinkOption.NOFOLLOW_LINKS))
                || !expectedRoot.equals(SegmentClosedReconstruction.observeDirectory(member.owned, nativeIo, root))) {
            throw new IOException("Manifest image stage does not belong to its original Arena");
        }
        checkpoint.check();
        return object;
    }

    private static void syncImageDirectory(SegmentOwnedFiles files, NativeIOImpl nativeIo, Path directory,
            FileIdentity expected, SegmentDataRecovery.AuditCheckpoint checkpoint) throws IOException {
        checkpoint.check();
        try (var channel = SegmentOwnedFiles.open(files, directory, StandardOpenOption.READ,
                LinkOption.NOFOLLOW_LINKS)) {
            if (!expected.equals(files.fileIdentity(channel, nativeIo))) {
                throw new IOException("Manifest image directory changed before synchronization");
            }
            checkpoint.check();
            channel.force(true);
        }
        if (!expected.equals(SegmentClosedReconstruction.observeDirectory(files, nativeIo, directory))) {
            throw new IOException("Manifest image directory changed after synchronization");
        }
        checkpoint.check();
    }

    private <R> R inspectClosedGraph(int maximumRows, long maximumDataBytes, int maximumEntries, long deadline,
            ProfileLedgerMetadataStore metadata, ZKProfileReservationStore reservations,
            SegmentClosedReconstruction.Sources sources, SegmentClosedReconstruction.OldPublisher publisher,
            ZKProfileReservationStore.ClosedReconstructionReader admissionReader, long additionalDataBytes,
            long additionalControlBytes,
            CheckedRecoveryResult<AuditedClosedGraph, R> complete) throws Exception {
        if (maximumDataBytes < 1 || maximumEntries < 1 || maximumEntries > 65536) {
            throw new IllegalArgumentException("Manifest CLOSED audit requires bounded DATA geometry");
        }
        long totalBytes = 0;
        for (Member member : members) {
            totalBytes = Math.addExact(totalBytes, dataBytes(member.config));
        }
        if (totalBytes > maximumDataBytes) {
            throw new IOException("Manifest CLOSED audit exceeds its total DATA byte limit");
        }
        long controlBytes = SegmentControlCapacity.sum(SegmentClosedReconstruction.manifestClosedControlBytes(),
                sources == null ? 0 : SegmentClosedReconstruction.manifestSourceControlBytes(),
                additionalControlBytes);
        return withRecoveryDependenciesUntil(maximumRows, deadline,
                SegmentControlCapacity.sum(closedDataCapacity(manifest, maximumRows, maximumEntries),
                        additionalDataBytes), controlBytes, graph -> {
                    var reader = admissionReader != null ? admissionReader
                            : reservations.closedReconstructionReader(metadata, bookieIdentity.bookieId(),
                                    bookieIdentity.incarnation(), deadline);
                    var exited = publisher == null ? null
                            : publisher.requireManifestExit(bookieIdentity, sources.registry(), reader.deadline());
                    var cohort = SegmentClosedReconstruction.readManifestClosedCohort(graph, reader);
                    var nativeIo = new NativeIOImpl();
                    var images = auditClosedData(graph, cohort, maximumEntries, nativeIo);
                    Map<ProfileClosedReconstructionSources, String> registrations = sources == null ? Map.of()
                            : new LinkedHashMap<>();
                    List<ProfileClosedReconstruction.Member> verified = sources == null ? List.of()
                            : auditClosedSources(graph, cohort, images, sources, registrations);
                    cohort.revalidate(graph);
                    if (publisher != null) {
                        SegmentClosedReconstruction.verifySourceRegistrations(registrations);
                        publisher.requireManifestExit(bookieIdentity, sources.registry(), reader.deadline());
                    }
                    for (int i = 0; i < images.size(); i++) {
                        requireClosedAuditLive(cohort);
                        var member = members.get(i);
                        var image = images.get(i);
                        Path root = member.config.directory();
                        if (!image.rootObject().equals(SegmentClosedReconstruction.observeDirectory(
                                member.owned, nativeIo, root))) {
                            throw new IOException("Original Arena root changed during the manifest CLOSED audit");
                        }
                        SegmentClosedReconstruction.verifyOriginalPaths(root, image.files());
                    }
                    requireClosedAuditLive(cohort);
                    var data = new ClosedDataObservation(new SegmentClosedReconstruction.ManifestClosedObservation(
                            graph, cohort.members()), images);
                    return new AuditedClosedGraph(this, new ClosedSourceObservation(data, exited, verified),
                            registrations);
                }, complete);
    }

    void beginManifestAdmission(ZKProfileReservationStore.ManifestAdmissionMutation mutation,
            ZKProfileReservationStore.ManifestAdmissionMutation expected, long deadline)
            throws IOException, InterruptedException {
        synchronized (gate) {
            requireRecoveryObservationTime(deadline);
            if (stopping || manifestAdmissionMutation != expected || expected != null && !expected.drained()) {
                throw new IOException("Manifest CLOSED mutation owner retired or already submitted");
            }
            manifestAdmissionMutation = mutation;
        }
    }

    void requireManifestAdmissionLive(long deadline) throws IOException, InterruptedException {
        requireRecoveryObservationLive(deadline);
    }

    private List<ProfileClosedReconstruction.Member> auditClosedSources(RecoveryDependencies graph,
            SegmentClosedReconstruction.ManifestClosedCohort cohort, List<ClosedArenaData> images,
            SegmentClosedReconstruction.Sources sources, Map<ProfileClosedReconstructionSources, String> registrations)
            throws Exception {
        var verified = new ArrayList<ProfileClosedReconstruction.Member>(cohort.members().size());
        for (int i = 0; i < cohort.members().size(); i++) {
            requireClosedAuditLive(cohort);
            var member = cohort.members().get(i);
            String digest;
            if (member.kind() == ProfileClosedReconstruction.Kind.EMPTY_TERMINAL) {
                digest = ProfileClosedReconstruction.emptySourceDigest(member.closedDigest());
            } else {
                var observed = cohort.readVerified(graph, i);
                var entries = images.get(member.route().arena()).entries().get(member.ledger());
                try (var pair = ProfileClosedReconstructionSources.open(sources.sdk(), sources.eventLoop(),
                        sources.tls(), sources.registry(), sources.cold(), observed.snapshot(),
                        bookieIdentity.bookieId(), maxEntryBytes, cohort.reader().deadline())) {
                    for (int entry = 0; entry < entries.size(); entry++) {
                        requireClosedAuditLive(cohort);
                        var local = entries.get(entry);
                        pair.verify(entry, local.cumulativeLength(), local.payloadLength(), local.payloadSha256());
                    }
                    digest = pair.revalidate();
                    registrations.put(pair, digest);
                }
            }
            verified.add(new ProfileClosedReconstruction.Member(member.ledger().ledgerId(), member.ledger(),
                    member.closedDigest(), digest, member.kind()));
        }
        return List.copyOf(verified);
    }

    private List<ClosedArenaData> auditClosedData(RecoveryDependencies graph,
            SegmentClosedReconstruction.ManifestClosedCohort cohort, int maximumEntries, NativeIOImpl nativeIo)
            throws IOException {
        var ledgers = new ArrayList<List<SegmentDataRecovery.ClosedImageMember>>(members.size());
        for (int i = 0; i < members.size(); i++) {
            ledgers.add(new ArrayList<>());
        }
        long totalEntries = 0;
        int[] entryCounts = new int[members.size()];
        for (var ledger : cohort.members()) {
            if (ledger.lastEntry() < -1 || ledger.lastEntry() >= maximumEntries) {
                throw new IOException("Manifest CLOSED audit exceeds its total entry limit");
            }
            int count = Math.toIntExact(ledger.lastEntry() + 1);
            totalEntries = Math.addExact(totalEntries, count);
            if (totalEntries > maximumEntries) {
                throw new IOException("Manifest CLOSED audit exceeds its total entry limit");
            }
            int arena = ledger.route().arena();
            entryCounts[arena] += count;
            ledgers.get(arena).add(new SegmentDataRecovery.ClosedImageMember(ledger.ledger(),
                    ledger.lastEntry(), ledger.length()));
        }

        SegmentDataRecovery.AuditCheckpoint checkpoint = () -> requireClosedAuditLive(cohort);
        var objects = new HashSet<FileIdentity>();
        var images = new ArrayList<ClosedArenaData>(members.size());
        for (int i = 0; i < members.size(); i++) {
            checkpoint.check();
            var member = members.get(i);
            var arena = graph.arenas().get(i).control();
            if (!arena.cut().recordedQuarantineFiles().isEmpty()) {
                throw new IOException("Manifest CLOSED audit encountered a quarantined Arena");
            }
            SegmentStorageInspector.requireReconstructionMode(arena, graph.bookie().observedSequence(), arena.mode());
            Path root = member.config.directory();
            var rootObject = SegmentClosedReconstruction.observeDirectory(member.owned, nativeIo, root);
            var audit = new SegmentDataRecovery.ClosedImageAudit(member.config, member.identity, arena, ledgers.get(i),
                    dataBytes(member.config), Math.max(1, entryCounts[i]));
            var files = SegmentClosedReconstruction.auditOriginals(member.config, root, rootObject, member.owned,
                    nativeIo, audit, objects, checkpoint);
            images.add(new ClosedArenaData(member.identity, rootObject, files, audit.finish()));
        }
        return List.copyOf(images);
    }

    private static long dataBytes(IsolatedSegmentConfig config) {
        return Math.multiplyExact(config.bytesPerFile(), config.dataFiles());
    }

    private void requireClosedAuditLive(SegmentClosedReconstruction.ManifestClosedCohort cohort) throws IOException {
        requireClosedAuditLive(cohort.reader());
    }

    private void requireClosedAuditLive(ZKProfileReservationStore.ClosedReconstructionReader reader)
            throws IOException {
        reader.requireTime();
        synchronized (gate) {
            if (stopping) {
                throw new IOException("Manifest CLOSED audit retired");
            }
        }
    }

    private RecoveryDependencies readRecoveryDependencies(SegmentStorageInspector.RecoveryRows rows, long deadline)
            throws IOException, InterruptedException {
        return readRecoveryDependencies(rows, deadline, List.of(), List.of());
    }

    private RecoveryDependencies readRecoveryDependencies(SegmentStorageInspector.RecoveryRows rows, long deadline,
            List<Path> stages, List<List<SegmentManifestSwitchPrefix.Phase>> placement)
            throws IOException, InterruptedException {
        requireRecoveryObservationLive(deadline);
        var shared = SegmentBookieControlLog.inspectRecoveryDependencies(control, bookieIdentity,
                limits.controlLogBytes(), key, validator, rows, bookieGuard, bookieFiles, List.of());
        var arenas = new ArrayList<ArenaRecoveryDependencies>(members.size());
        for (int i = 0; i < members.size(); i++) {
            requireRecoveryObservationLive(deadline);
            var member = members.get(i);
            member.dataGuard.requireHeld(member.config.directory().resolve("isolated.lock"));
            member.identity.requireStoredManifest(member.config, -4, member.owned);
            var originalPaths = placement.isEmpty() ? List.<Path>of() : SegmentManifestSwitchPrefix.originalPaths(
                    member.config.directory(), stages.get(i), placement.get(i));
            var dependency = SegmentArenaControlLog.inspectRecoveryDependencies(member.config, member.identity,
                    limits.controlLogBytes(), rows, member.controlGuard, member.owned, originalPaths);
            arenas.add(new ArenaRecoveryDependencies(member.identity, dependency));
        }
        var ledgerRoutes = new HashMap<ProfileLedgerContext, LedgerRoute>();
        for (var ledger : shared.ledgers()) {
            int shard = shard(ledger.context());
            ledgerRoutes.put(ledger.context(), new LedgerRoute(shard, manifest.arenaForShard(shard)));
        }
        return new RecoveryDependencies(manifest.identity(), bookieIdentity, shared, List.copyOf(arenas),
                Map.copyOf(ledgerRoutes));
    }

    private void requireRecoveryPaths(List<FileIdentity> expected, long deadline)
            throws IOException, InterruptedException {
        requireRecoveryObservationLive(deadline);
        if (!expected.equals(recoveryPathIdentities())) {
            throw new IOException("Manifest recovery observation path identity changed");
        }
        requireRecoveryObservationLive(deadline);
    }

    private List<FileIdentity> recoveryPathIdentities() throws IOException {
        var paths = new ArrayList<FileIdentity>();
        for (Path root : roots) {
            paths.add(recoveryPathIdentity(root, true));
        }
        paths.add(recoveryPathIdentity(manifest.path(), false));
        var nativeIo = new NativeIOImpl();
        paths.add(recoveryGuardIdentity(nativeIo, bookieGuard, lockPaths.get(0)));
        for (int i = 0; i < members.size(); i++) {
            paths.add(recoveryGuardIdentity(nativeIo, members.get(i).dataGuard, lockPaths.get(2 * i + 1)));
            paths.add(recoveryGuardIdentity(nativeIo, members.get(i).controlGuard, lockPaths.get(2 * i + 2)));
        }
        return paths;
    }

    private static FileIdentity recoveryGuardIdentity(NativeIOImpl nativeIo, SegmentDataFileLock guard, Path path)
            throws IOException {
        guard.requireHeld(path);
        FileIdentity actual = recoveryPathIdentity(path, false);
        if (!actual.equals(nativeIo.fileIdentity(guard.channel()))) {
            throw new IOException("Manifest recovery guard differs from its original path: " + path);
        }
        return actual;
    }

    private static FileIdentity recoveryPathIdentity(Path path, boolean directory) throws IOException {
        return SegmentOwnedFiles.pathIdentity(path, directory);
    }

    private void requireRecoveryObservationLive(long deadline) throws IOException, InterruptedException {
        requireRecoveryObservationTime(deadline);
        synchronized (gate) {
            if (stopping) {
                throw new IOException("Manifest recovery observation retired");
            }
        }
    }

    private static void requireRecoveryObservationTime(long deadline) throws IOException, InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException("Manifest recovery observation interrupted");
        }
        if (deadline - System.nanoTime() <= 0) {
            throw new IOException("Manifest recovery observation deadline elapsed");
        }
    }

    /** A one-use offline observer. A timed-out result may leave the caller responsible for an explicit drain. */
    SegmentManifestAccessObservation observeAccess(SegmentManifestAccessObservation.OldScope old, long newUid,
            Path probe, Duration timeout) throws IOException, InterruptedException {
        boolean claimed = false;
        Throwable failed = null;
        try {
            SegmentManifestAccessObservation.Probe pending;
            synchronized (lifecycle) {
                claimStartup();
                claimed = true;
                reserveCapacity();
                requireRoots(true);
                acquireGuards(true);
                var requiredWrites = new HashSet<Path>();
                preflightRestart(requiredWrites);
                synchronized (gate) {
                    if (stopping) {
                        throw new IOException("Manifest access observation retired");
                    }
                }
                pending = SegmentManifestAccessObservation.startProbe(manifest, control, old, newUid, probe,
                        requiredWrites, timeout);
                accessProbe = pending;
                observingAccess = true;
            }
            var result = pending.await(timeout);
            if (Thread.interrupted()) {
                throw new InterruptedException("Manifest access observation interrupted");
            }
            synchronized (gate) {
                if (stopping) {
                    throw new IOException("Manifest access observation retired");
                }
            }
            return result;
        } catch (IOException | InterruptedException | RuntimeException | Error failure) {
            failed = failure;
            throw failure;
        } finally {
            if (claimed) {
                finishOfflineObservation(failed);
            }
        }
    }

    private void finishOfflineObservation(Throwable failed) throws IOException, InterruptedException {
        boolean interrupted = failed instanceof InterruptedException;
        synchronized (lifecycle) {
            observingAccess = false;
            observingRecoveryDependencies = false;
            try {
                if (!close(Duration.ofSeconds(5)) && failed == null) {
                    throw new IOException("Manifest offline observation did not drain");
                }
            } catch (IOException | InterruptedException cleanup) {
                interrupted |= cleanup instanceof InterruptedException;
                if (failed == null) {
                    throw cleanup;
                }
                if (failed != cleanup) {
                    failed.addSuppressed(cleanup);
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void claimStartup() {
        synchronized (gate) {
            if (attempted || stopping) {
                throw new IllegalStateException("Manifest storage startup is one-use");
            }
            attempted = true;
        }
    }

    private void start(boolean existing, SegmentManifestAccessObservation observed, PreflightEpisode preflight)
            throws IOException, InterruptedException {
        start(existing, observed, preflight, null, null);
    }

    private void start(boolean existing, SegmentManifestAccessObservation observed, PreflightEpisode preflight,
            RecoveryStartup recovery, ZKProfileRegistrationStore registry) throws IOException, InterruptedException {
        synchronized (lifecycle) {
            claimStartup();
            try {
                if (recovery == null) {
                    prepareRegularStartup(existing, observed, preflight);
                } else {
                    preflight = prepareContinuationStartup(preflight, recovery, registry);
                }
                for (Member member : members) {
                    if (recovery != null) {
                        requireRestartTime(preflight);
                    }
                    member.files.startSession(member.arena);
                }
                execution = SegmentExecutionGroup.prepareOff(control, settings);
                execution.startThreads();
                controls = new SegmentBookieControlDriver(execution.owner(0), execution.io(), bookie,
                        this::controlAdmission);
                bootstrapShards();
                if (recovery != null) {
                    requireRestartTime(preflight);
                }
                synchronized (gate) {
                    if (stopping || !execution.accepting() || execution.hasFailedOwner()) {
                        throw new IOException("Manifest startup lost the complete local graph");
                    }
                    recovered = existing;
                    startupPreflight = preflight;
                    accepting = true;
                }
            } catch (IOException | InterruptedException | RuntimeException | Error failure) {
                try {
                    if (!close(Duration.ofSeconds(5))) {
                        failure.addSuppressed(new IOException("Manifest startup cleanup is still draining"));
                    }
                } catch (IOException | InterruptedException cleanup) {
                    if (failure != cleanup) {
                        failure.addSuppressed(cleanup);
                    }
                    if (cleanup instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                }
                throw failure;
            }
        }
    }

    private void prepareRegularStartup(boolean existing, SegmentManifestAccessObservation observed,
            PreflightEpisode preflight) throws IOException, InterruptedException {
        reserveCapacity();
        requireRoots(existing);
        acquireGuards(existing);
        RestartPlan restart = null;
        if (existing) {
            Set<Path> writes = observed == null ? null : new HashSet<>();
            restart = preflightRestart(writes);
            if (observed != null) {
                observed.requireCurrent(manifest, control, writes);
            }
            requireRestartTime(preflight);
        } else {
            SegmentBookieControlLog.formatManifestControl(control, bookieIdentity, bookieGuard, bookieFiles,
                    new SegmentFileIo());
        }
        bookie = SegmentBookieControlLog.openManifestWhileLocked(control, bookieIdentity,
                limits.controlLogBytes(), key, validator, new SegmentFileIo(), bookieGuard, bookieFiles);
        if (restart != null) {
            settleRestartSessions(restart, preflight);
        }
        for (Member member : members) {
            prepareMember(member, existing);
        }
    }

    static Capacity manifestContinuationCapacity(Capacity base, SegmentArenaManifest manifest, int maximumRows,
            long controlLogBytes, int pendingEntries) throws IOException {
        return base.withRecoveryDependencies(manifest.arenas().size(), maximumRows)
                .withAdditionalData(manifestImageDataBytes())
                .withAdditionalControl(SegmentControlCapacity.sum(
                        SegmentControlCapacity.Layout.hotSpot().refs(manifest.arenas().size()),
                        manifestContinuationControlBytes(manifest, controlLogBytes, pendingEntries),
                        SegmentArenaControlLog.controlCapacity(SegmentControlCapacity.Layout.hotSpot(),
                                controlLogBytes, pendingEntries, manifest.arenas().stream()
                                        .mapToInt(SegmentArenaManifest.Arena::dataFiles).max().orElseThrow())));
    }

    private static long manifestContinuationControlBytes(SegmentArenaManifest manifest, long controlLogBytes,
            int pendingEntries) throws IOException {
        return SegmentControlCapacity.sum(manifestSwitchControlBytes(manifest),
                ZKProfileReservationStore.manifestAdmissionControlBytes(),
                SegmentManifestAccessObservation.observationControlBytes(),
                SegmentBookieControlLog.originalCutWorkingBytes(controlLogBytes, pendingEntries,
                        manifest.shardArenas().size()));
    }

    /** Explicit offline maintenance of the common Bookie on the same healthy continuation graph. */
    SegmentControlRotation.Root rotateContinuationBookie(SegmentManifestStartupPolicy.PreOpen preflight,
            RecoveryStartup startup, ProfileLedgerMetadataStore metadata, ZKProfileRegistrationStore registry,
            Duration timeout, SegmentFileIo io) throws Exception {
        requireSwitchScope(startup.scope());
        if (startup.maximumDataReadBytes() < manifestFirstOpenDataReadBytes(manifest)) {
            throw new IOException("Manifest Bookie rotation needs the bounded original DATA placement proof");
        }
        preflight.reservations.requireManifestRecoveryClients(registry, metadata, preflight.requirements,
                preflight.source, manifest.bookieId().toString());
        long deadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
        var episode = new PreflightEpisode(preflight, metadata, null, deadline);
        return withRecoveryGuardsUntil(startup.maximumRows(), deadline, manifestImageDataBytes(),
                manifestContinuationControlBytes(manifest, limits.controlLogBytes(), control.maxPendingEntries()),
                paths -> {
                    var checked = inspectContinuation(episode, startup, registry, paths, true, null);
                    openContinuationBookie(startup, checked);
                    var permit = new BookieHistoryRotation(bookie, checked.bookie().history(),
                            () -> checkContinuationMaintenance(episode, checked, registry, paths));
                    var root = bookie.rotateManifestBookie(io, permit);
                    permit.live().check();
                    verifyContinuationBookieRotation(startup, checked.recovery(), paths, permit.history(), root);
                    return root;
                });
    }

    private void verifyContinuationBookieRotation(RecoveryStartup startup, ManifestRecovery recovery,
            List<FileIdentity> paths, SegmentBookieCutHistory history, SegmentControlRotation.Root root)
            throws IOException {
        var actual = inspectContinuationBookie(startup, recovery, false,
                new SegmentStorageInspector.RecoveryRows(startup.maximumRows()));
        requireOriginalSwitchBookie(recovery.ready().admitted().admission(), paths, actual.original());
        if (actual.history() == null || actual.current().observedSequence() != root.through()
                || actual.current().physicalGeneration() != root.generation()
                || !actual.history().bytes().equals(history.bytes())) {
            throw new IOException("Manifest Bookie rotation did not recover its root and history");
        }
    }

    /** Explicit offline maintenance of one member, with the same locked native and local continuation proof. */
    SegmentControlRotation.Root rotateContinuationArena(SegmentManifestStartupPolicy.PreOpen preflight,
            RecoveryStartup startup, ProfileLedgerMetadataStore metadata, ZKProfileRegistrationStore registry,
            UUID arenaId, Duration timeout, SegmentFileIo io) throws Exception {
        requireSwitchScope(startup.scope());
        var member = members.stream().filter(candidate -> candidate.identity.arenaId().equals(arenaId)).findFirst()
                .orElseThrow(() -> new IOException("Arena rotation requires an original manifest member"));
        int ordinal = members.indexOf(member);
        if (startup.maximumDataReadBytes() < manifestFirstOpenDataReadBytes(manifest)) {
            throw new IOException("Manifest Arena rotation needs the bounded original DATA placement proof");
        }
        preflight.reservations.requireManifestRecoveryClients(registry, metadata, preflight.requirements,
                preflight.source, manifest.bookieId().toString());
        long deadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
        var episode = new PreflightEpisode(preflight, metadata, null, deadline);
        long verifierBytes = SegmentArenaControlLog.controlCapacity(SegmentControlCapacity.Layout.hotSpot(),
                limits.controlLogBytes(), member.config.maxPendingEntries(), member.config.dataFiles());
        return withRecoveryGuardsUntil(startup.maximumRows(), deadline, manifestImageDataBytes(),
                SegmentControlCapacity.sum(verifierBytes,
                        manifestContinuationControlBytes(manifest, limits.controlLogBytes(),
                                control.maxPendingEntries())), paths -> {
                    var checked = inspectContinuation(episode, startup, registry, paths, true, member);
                    SegmentControlRotation.Root root;
                    ArenaHistoryRotation permit;
                    var coordinate = ByteBuffer.allocate(88);
                    try (var arena = openContinuationArena(member, startup, checked.recovery(), ordinal, false)) {
                        arena.requireContinuationJournal(checked.access());
                        if (!arena.manifestContinuationState(checked.bookie().current().observedSequence(),
                                coordinate, null, false).equals(checked.arenas().get(ordinal))) {
                            throw new IOException("Manifest Arena rotation lost its checked control cut");
                        }
                        permit = new ArenaHistoryRotation(arena, ordinal, startup.maximumRows(),
                                checked.bookie().current().observedSequence(), checked.recovery(), checked.openVector(),
                                () -> checkContinuationMaintenance(episode, checked, registry, paths));
                        permit.requireCoordinate(coordinate.array());
                        root = arena.rotateManifestContinuation(io, permit);
                    }
                    permit.live().check();
                    try (var actual = openContinuationArena(member, startup, checked.recovery(), ordinal, true)) {
                        coordinate.clear();
                        var state = actual.manifestContinuationState(permit.bookieCut(), coordinate, null, false);
                        permit.requireCoordinate(coordinate.array());
                        if (!state.continued() || state.restart().cut() != root.through()
                                || state.checkpoint() != root.second().generation()
                                || !actual.manifestRestartJournal().equals(SegmentControlRotation.path(member.config,
                                    SegmentControlFormat.Owner.ARENA, root.generation()))) {
                            throw new IOException("Manifest Arena rotation did not cold recover its published root");
                        }
                    }
                    permit.live().check();
                    return root;
                });
    }

    private void checkContinuationMaintenance(PreflightEpisode episode, ContinuationInspection checked,
            ZKProfileRegistrationStore registry, List<FileIdentity> paths) throws IOException {
        try {
            requireContinuationCurrent(episode.preflight(), checked.retained(), checked.recovery(),
                    registry, paths, episode.deadline());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            var error = new InterruptedIOException("Manifest continuation maintenance interrupted");
            error.initCause(interrupted);
            throw error;
        }
    }

    private ContinuationInspection inspectContinuation(PreflightEpisode episode, RecoveryStartup startup,
            ZKProfileRegistrationStore registry, List<FileIdentity> paths, boolean maintenance, Member rotatingArena)
            throws IOException, InterruptedException {
        var preflight = episode.preflight();
        var reservations = preflight.reservations;
        long deadline = episode.deadline();
        requireRecoveryPaths(paths, deadline);
        var retained = preflight.requireCurrent(manifest, control, episode.metadata(), deadline);
        requireContinuationOffline(registry, deadline);
        var ready = reservations.readManifestClosedReady(startup.scope(), deadline);
        if (ready == null || !ready.ready().operation().equals(startup.operation())) {
            throw new IOException("Manifest continuation requires its protected original READY");
        }
        var consumed = reservations.readManifestWriterConsumption(ready, deadline);
        if (consumed == null) {
            throw new IOException("Manifest continuation requires its protected writer consumption");
        }
        var recovery = new ManifestRecovery(ready, consumed);
        var admitted = ready.admitted().admission();
        var rows = new SegmentStorageInspector.RecoveryRows(startup.maximumRows());
        boolean rotatingBookie = maintenance && rotatingArena == null;
        var inspected = inspectContinuationBookie(startup, recovery, rotatingBookie, rows);
        var historical = inspected.original();
        var current = inspected.current();
        requireOriginalSwitchBookie(admitted, paths, historical);
        if (!maintenance && limits.controlLogBytes() - Files.size(current.activeJournal()) < 4096) {
            throw new IOException("Manifest continuation requires writable Bookie suffix space");
        }
        var writes = new HashSet<Path>();
        collectBookieRestartWrites(writes, current.activeJournal());
        addCheckpointPublicationWrites(writes, control, current.checkpointGeneration());
        if (rotatingBookie) {
            addRotationWrites(writes, control, SegmentControlFormat.Owner.BOOKIE);
        }
        var coordinate = manifestOpenVector();
        var arenas = new ArrayList<SegmentArenaControlLog.ManifestContinuationState>(members.size());
        long rounds = -1;
        for (int i = 0; i < members.size(); i++) {
            requireRecoveryPaths(paths, deadline);
            var member = members.get(i);
            if (!paths.get(i + 1).equals(admitted.arenas().get(i).control().root())) {
                throw new IOException("Manifest continuation lost its original Arena root");
            }
            try (var arena = openContinuationArena(member, startup, recovery, i, true)) {
                var state = arena.manifestContinuationState(current.observedSequence(), coordinate, rows,
                        !maintenance);
                long round = state.restart().epoch() - admitted.scope().arenas().get(i).epoch() - 1;
                if (round < 0 || state.continued() != (round > 0) || rounds >= 0 && rounds != round) {
                    throw new IOException("Manifest continuation has a mixed successor epoch prefix");
                }
                rounds = round;
                arenas.add(state);
                collectArenaRestartWrites(member, writes, arena.manifestRestartJournal());
                addCheckpointPublicationWrites(writes, member.config, state.checkpoint());
                if (member == rotatingArena) {
                    addRotationWrites(writes, member.config, SegmentControlFormat.Owner.ARENA);
                }
            }
        }
        if (!consumed.record().openVectorDigest().equals(manifestOpenDigest(coordinate))
                || rounds == 0 && (maintenance || !current.equals(historical))) {
            throw new IOException("Manifest continuation differs from its native OPEN vector or original Bookie cut");
        }
        var stages = members.stream().map(member -> member.config.directory()
                .resolve(".closed-manifest-image-" + startup.operation())).toList();
        var live = (SegmentDataRecovery.AuditCheckpoint) () -> requireSwitchAuditLive(deadline);
        var nativeIo = new NativeIOImpl();
        var buffer = ByteBuffer.allocate(SegmentClosedReconstruction.COPY_BYTES);
        requireInstalledSwitch(observeSwitchPlacements(ready, stages, new HashSet<>(paths), nativeIo, buffer,
                live, rounds > 0));
        var access = observeSettledAccess(preflight.policy, writes, startup.probe(), deadline);
        access.requirePolicyScope(preflight.policy);
        access.requireCurrent(manifest, control, writes);
        requireContinuationCurrent(preflight, retained, recovery, registry, paths, deadline);
        return new ContinuationInspection(recovery, retained, inspected, List.copyOf(arenas), stages, writes, access,
                rounds > 0, coordinate.array());
    }

    private static void addRotationWrites(Set<Path> writes, IsolatedSegmentConfig config,
            SegmentControlFormat.Owner owner) {
        for (int slot = 0; slot < 2; slot++) {
            writes.add(SegmentControlCheckpoint.superblock(config, slot));
            Path image = SegmentControlCheckpoint.path(config, owner, slot);
            if (Files.exists(image, LinkOption.NOFOLLOW_LINKS)) {
                writes.add(image);
            }
        }
    }

    private SegmentBookieControlLog.ManifestBookieInspection inspectContinuationBookie(RecoveryStartup startup,
            ManifestRecovery recovery, boolean retain, SegmentStorageInspector.RecoveryRows rows) throws IOException {
        return SegmentBookieControlLog.inspectManifestBookie(control, bookieIdentity, limits.controlLogBytes(), key,
                validator, bookieGuard, bookieFiles, startup.maximumRows(), rows, recovery.ready().admitted(), retain);
    }

    boolean rotatePressuredControl(OwnedListener owner, SegmentManifestColdPublication publication,
            UUID arenaId, Duration timeout, SegmentFileIo io) throws IOException, InterruptedException {
        long deadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
        var executing = execution;
        if (executing != null && executing.onOwnerThread()) {
            throw new IllegalStateException("Online manifest control rotation requires an external thread");
        }
        var target = arenaId == null ? null : members.stream()
                .filter(candidate -> candidate.identity.arenaId().equals(arenaId)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Arena rotation requires an original manifest member"));
        var operation = tryStartOnlineRotation(owner, publication, target, deadline, () -> io, null);
        return operation != null && operation.await();
    }

    boolean compactAllocations(OwnedListener owner, SegmentManifestColdPublication publication, UUID arenaId,
            UUID operationId, List<Long> allocationIds, Duration timeout,
            IsolatedSegmentStorage.CompactionRequest request, SegmentFileIo publicationIo)
            throws IOException, InterruptedException {
        var ids = IsolatedSegmentStorage.validateCompactionIds(operationId, allocationIds);
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(publicationIo, "publicationIo");
        var group = execution;
        if (group != null && group.onOwnerThread()) {
            throw new IllegalStateException("Online manifest compaction requires an external thread");
        }
        var member = members.stream().filter(candidate -> candidate.identity.arenaId().equals(arenaId))
                .findFirst().orElseThrow(() -> new IllegalArgumentException("Compaction requires a manifest Arena"));
        ManifestCompaction admitted;
        synchronized (gate) {
            if (maintenancePausesAdmission() || freeing || !canCompact(owner, publication, member)) {
                return false;
            }
            var victims = IsolatedSegmentStorage.compactionSources(member.arena, ids);
            var first = victims.get(0);
            int shard = first.ownerShard();
            if (members.get(manifest.arenaForShard(shard)) != member
                    || first.file() != shard % member.config.dataFiles()
                    || !member.arena.dataFileAvailable(first.file())) {
                throw new IOException("Compaction sources differ from their original manifest DATA stream");
            }
            var drain = new MaintenanceDrain(member, -1, null, timeout, true);
            maintenanceDrain = drain;
            try {
                while (maintenanceDrain == drain && canCompact(owner, publication, member)) {
                    long remaining = drain.deadline - System.nanoTime();
                    if (remaining <= 0) {
                        return false;
                    }
                    if (compactionDrained(member, first.file(), shard)) {
                        break;
                    }
                    TimeUnit.NANOSECONDS.timedWait(gate, Math.min(remaining, drain.recheckNanos));
                }
                if (maintenanceDrain != drain || !canCompact(owner, publication, member)
                        || !victims.equals(IsolatedSegmentStorage.compactionSources(member.arena, ids))) {
                    return false;
                }
                IsolatedSegmentStorage.requireUnusedCompactionOperation(member.arena, operationId);
                if (System.nanoTime() - drain.deadline >= 0) {
                    return false;
                }
                admitted = prepareCompaction(owner, publication, member, operationId, victims, request,
                        publicationIo, null);
            } finally {
                if (maintenanceDrain == drain) {
                    clearMaintenanceDrain();
                }
            }
        }
        if (admitted == null) {
            return false;
        }
        admitted.start();
        return true;
    }

    private boolean compactionDrained(Member member, int file, int shard) {
        return bookie.quiescentForRotation() && member.files.canProtectReclamation(member.arena, file)
                && workersDrained() && execution.owner(shard).hasMaintenanceBuffers(2)
                && execution.owner(0).hasMaintenanceBuffers(1);
    }

    private ManifestCompaction prepareCompaction(OwnedListener owner, SegmentManifestColdPublication publication,
            Member member, UUID operationId, List<SegmentArenaControlLog.Allocation> victims,
            IsolatedSegmentStorage.CompactionRequest request, SegmentFileIo io, CompactionCandidate automatic)
            throws IOException {
        ProfileReceiveBudget.DataWorkingSet credit;
        try {
            credit = budget.reserveDataWorkingSet(compactionWorkingBytes(member.config,
                    limits.indexedEntries(), settings.bufferBytes()));
        } catch (ProfileReceiveBudget.CapacityExceededException unavailable) {
            return null;
        }
        try {
            manifestCompaction = new ManifestCompaction(owner, publication, member, operationId,
                    victims, request, io, credit, automatic);
            return manifestCompaction;
        } catch (RuntimeException | Error failure) {
            credit.close();
            throw failure;
        }
    }

    static long compactionWorkingBytes(IsolatedSegmentConfig config, int maximumEntries, int bufferBytes)
            throws IOException {
        var layout = SegmentControlCapacity.Layout.hotSpot();
        return SegmentControlCapacity.sum(SegmentDataRecovery.compactionCapacity(config, maximumEntries, bufferBytes,
                layout), layout.object(ManifestCompaction.class), layout.object(CompactionCheckpointDrain.class),
                layout.object(IsolatedSegmentStorage.IndexCheckpointRequest.class),
                layout.object(AtomicReference.class),
                SegmentControlCapacity.times(4, layout.captured(2)));
    }

    private boolean canCompact(OwnedListener owner, SegmentManifestColdPublication publication, Member member) {
        return onlineHistory != null && onlineRotationOwner(owner, publication)
                && member.config.maxPendingEntries() >= 2 && !bookie.rotationRequired()
                && !member.arena.rotationRequired();
    }

    private boolean workersDrained() {
        for (int worker = 0; worker < settings.workers(); worker++) {
            if (execution.owner(worker).hasPendingCommands()) {
                return false;
            }
        }
        return true;
    }

    private final class ManifestCompaction {
        private final OwnedListener owner;
        private final SegmentManifestColdPublication publication;
        private final Member member;
        private final IsolatedSegmentStorage.CompactionRequest request;
        private final IsolatedSegmentStorage.CompactionOperation operation;
        private final CompactionCandidate automatic;
        private boolean initialPageRefused;
        private IsolatedSegmentStorage.CompactionResult result;
        private Throwable failure;

        ManifestCompaction(OwnedListener owner, SegmentManifestColdPublication publication, Member member,
                UUID operationId, List<SegmentArenaControlLog.Allocation> victims,
                IsolatedSegmentStorage.CompactionRequest request, SegmentFileIo io,
                ProfileReceiveBudget.DataWorkingSet credit, CompactionCandidate automatic) {
            this.owner = owner;
            this.publication = publication;
            this.member = member;
            this.request = request;
            this.automatic = automatic;
            var completion = new IsolatedSegmentStorage.CompactionRequest(this::reported, this::drained);
            var driver = writes[victims.get(0).ownerShard()].physicalDriver();
            operation = new IsolatedSegmentStorage.CompactionOperation(operationId, victims, completion, io,
                    automatic != null, null, credit, execution, member.files, member.arena, bookie,
                    member.allocator, driver,
                    limits, this::checkRows, (active, checkpoint, publicationIo) ->
                            startCheckpoint(checkpoint, publicationIo, false), () -> { });
        }

        private void checkRows(SegmentDataRecovery.CompactionPlan plan, boolean newGrant) throws IOException {
            synchronized (gate) {
                if (manifestCompaction != this || !canCompact(owner, publication, member)) {
                    throw new IOException("Manifest compaction lost its original owner before writing");
                }
            }
            try (var lease = bookie.protectReclamation(member.config, member.identity)) {
                if (lease.cut() != plan.bookieCut()) {
                    throw new IOException("Manifest compaction Bookie cut changed before writing");
                }
                var history = onlineHistory;
                var rows = new SegmentStorageInspector.RecoveryRows(history.startup().maximumRows());
                bookie.chargeRecoveryRows(rows);
                rows.charge(history.originalBookieRows(), "Original Bookie cut");
                for (var arena : members) {
                    arena.arena.chargeRecoveryRows(rows);
                }
                member.arena.chargeCompactionRows(rows, plan, newGrant);
            }
        }

        void start() {
            if (!startCheckpoint(new IsolatedSegmentStorage.IndexCheckpointRequest(operation::prepared),
                    new SegmentFileIo(), true)) {
                operation.prepared(new IsolatedSegmentStorage.IndexCheckpointResult(
                        IsolatedSegmentStorage.IndexCheckpointStatus.TRANSIENT_UNAVAILABLE, null), null);
            }
        }

        private boolean startCheckpoint(IsolatedSegmentStorage.IndexCheckpointRequest request,
                SegmentFileIo io, boolean cleanup) {
            IsolatedSegmentStorage.IndexCheckpoint checkpoint;
            synchronized (gate) {
                if (manifestCompaction != this || !canCompact(owner, publication, member)) {
                    return false;
                }
                var terminal = new CompactionCheckpointDrain(request);
                var observed = new IsolatedSegmentStorage.IndexCheckpointRequest(terminal::reported, terminal::drained);
                var check = indexPageCheck(member, () -> manifestCompaction == this);
                checkpoint = new IsolatedSegmentStorage.IndexCheckpoint(observed, io, cleanup, execution,
                        settings.workers(), member.files, member.arena, bookie, member.index, hot, lease -> {
                            var accountPage = check.prepare(lease);
                            if (cleanup && accountPage == null) {
                                initialPageRefused = true;
                            }
                            return accountPage;
                        }, done -> indexCheckpointCompleted(member, done));
            }
            checkpoint.start();
            return true;
        }

        private void reported(IsolatedSegmentStorage.CompactionResult result, Throwable failure) {
            this.result = result;
            this.failure = failure;
            if (result.status() == IsolatedSegmentStorage.CompactionStatus.UNKNOWN
                    && !(failure instanceof SegmentControlCapacityException)) {
                synchronized (gate) {
                    accepting = false;
                    execution.stopAdmission();
                }
                owner.service.retireAfterLocalMaintenance(publication);
            }
        }

        private void drained() {
            synchronized (gate) {
                if (manifestCompaction == this) {
                    // Keep the window and its ordinary retry until canRetryIndexPage sees a fresh sample.
                    boolean waitForPage = initialPageRefused && failure == null
                            && result.status() == IsolatedSegmentStorage.CompactionStatus.TRANSIENT_UNAVAILABLE;
                    if (automatic != null && accepting && !stopping && !waitForPage) {
                        automaticCompactionCompleted(member, automatic, result, failure);
                    }
                    manifestCompaction = null;
                }
            }
            if (request != null) {
                try {
                    request.complete(result, failure);
                } finally {
                    request.terminal();
                }
            }
        }
    }

    /** The next phase needs both the index result and the actual return of every worker ticket. */
    private static final class CompactionCheckpointDrain {
        private final IsolatedSegmentStorage.IndexCheckpointRequest request;
        private IsolatedSegmentStorage.IndexCheckpointResult result;
        private Throwable failure;
        private boolean drained;

        CompactionCheckpointDrain(IsolatedSegmentStorage.IndexCheckpointRequest request) {
            this.request = request;
        }

        synchronized void reported(IsolatedSegmentStorage.IndexCheckpointResult result, Throwable failure) {
            this.result = result;
            this.failure = failure;
            if (drained) {
                request.complete(result, failure);
            }
        }

        synchronized void drained() {
            drained = true;
            if (result != null) {
                request.complete(result, failure);
            }
        }
    }

    void pollAutomaticRotation(OwnedListener owner, SegmentManifestColdPublication publication, Duration timeout,
            Duration arenaDrainTimeout, Duration pollInterval, Supplier<SegmentFileIo> io,
            ScheduledExecutorService scheduler) {
        pollAutomaticRotation(owner, publication, timeout, arenaDrainTimeout, pollInterval, io, scheduler, null);
    }

    private void pollAutomaticRotation(OwnedListener owner, SegmentManifestColdPublication publication,
            Duration timeout, Duration drainTimeout, Duration pollInterval, Supplier<SegmentFileIo> io,
            ScheduledExecutorService scheduler, MaintenanceDrain expected) {
        OnlineControlRotation operation = null;
        ManifestIndexCleanup cleanup = null;
        ManifestCompaction compaction = null;
        synchronized (gate) {
            if (maintenanceDrain != null && maintenanceDrain.explicitCompaction) {
                return;
            }
            if (expected != null) {
                if (maintenanceDrain != expected) {
                    return;
                }
                expected.alarm = null;
            }
            if (maintenanceDrain != null && System.nanoTime() - maintenanceDrain.deadline >= 0) {
                expireMaintenanceDrain(pollInterval);
                if (expected != null) {
                    return;
                }
            }
            if (onlineControlRotation != null || indexCleanup != null || manifestCompaction != null || freeing
                    || physicalDelete != null
                    || onlineHistory == null
                    || !onlineRotationOwner(owner, publication)) {
                clearMaintenanceDrain();
                return;
            }
            long deadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
            if (canAutomaticallyRotateBookie()) {
                clearMaintenanceDrain();
                operation = tryStartOnlineRotation(owner, publication, null, deadline, io, null);
            } else {
                if (maintenanceDrain == null || !maintenanceDrain.rotatesArena()) {
                    var rotation = selectArenaRotationDrain(drainTimeout);
                    if (rotation != null) {
                        clearMaintenanceDrain();
                        maintenanceDrain = rotation;
                    }
                }
                if (maintenanceDrain == null || maintenanceDrain.freeCandidate != null
                        || maintenanceDrain.compactionCandidate != null) {
                    var index = selectIndexCleanupDrain(drainTimeout);
                    if (index != null) {
                        clearMaintenanceDrain();
                        maintenanceDrain = index;
                    }
                }
                if (maintenanceDrain == null || maintenanceDrain.compactionCandidate != null) {
                    var free = selectAutomaticFreeDrain(drainTimeout);
                    if (free != null) {
                        clearMaintenanceDrain();
                        maintenanceDrain = free;
                    }
                }
                if (maintenanceDrain == null) {
                    maintenanceDrain = selectAutomaticCompaction(drainTimeout);
                }
                var drain = maintenanceDrain;
                if (drain != null) {
                    if (drain.rotatesArena()) {
                        operation = tryStartOnlineRotation(owner, publication, drain.target, deadline, io, drain);
                    } else if (drain.cleansIndex()) {
                        cleanup = tryStartIndexCleanup(drain);
                    } else if (drain.compactionCandidate != null) {
                        compaction = tryStartAutomaticCompaction(owner, publication, drain, pollInterval);
                    } else {
                        tryStartAutomaticFree(owner, publication, drain, pollInterval);
                    }
                }
            }
            var pending = maintenanceDrain;
            if (pending != null && pending.alarm == null) {
                scheduleMaintenanceDrainCheck(pending, scheduler, () -> pollAutomaticRotation(owner, publication,
                        timeout, drainTimeout, pollInterval, io, scheduler, pending));
            }
        }
        if (operation != null) {
            operation.expireOn(scheduler);
        }
        if (cleanup != null) {
            cleanup.checkpoint.start();
        }
        if (compaction != null) {
            compaction.start();
        }
    }

    private record IndexPageRefusal(long device, long refusedAt) { }

    /** Only automatic work waits for a fresh sample. Every admitted checkpoint checks the real store again. */
    private boolean canRetryIndexPage(Member member) {
        var refusal = member.indexPageRefusal;
        return refusal == null || ownedListener.service.indexPageSpaceRecovered(refusal.device(), refusal.refusedAt());
    }

    private IsolatedSegmentStorage.IndexPageCheck indexPageCheck(Member member, BooleanSupplier current) {
        var owner = ownedListener;
        var publication = coldPublication;
        var index = member.index;
        return lease -> {
            synchronized (gate) {
                if (!current.getAsBoolean() || !onlineRotationOwner(owner, publication)) {
                    throw new IOException("Manifest index checkpoint lost its original owner");
                }
            }
            var scope = owner.service.maintenanceFilesystemScope();
            var root = scope.directory(member.config.directory());
            var nativeRoot = scope.directory(SegmentDerivedIndex.directory(member.config));
            long device = root.identity().device();
            long cut = member.arena.requireStartupRecovered(member.config, member.identity);
            index.requireStartupRecovered(member.config, member.identity);
            nativeRoot.requireCurrent();
            root.requireCurrent();
            var pages = coverageIdentities(member.config, device);
            // Coverage is beside the control log. A separately mounted native DB has no SST budget here.
            long usable = owner.service.usableFilesystemBytes(Files.getFileStore(root.path()));
            nativeRoot.requireCurrent();
            root.requireCurrent();
            if (usable < 0 || !Arrays.equals(pages, coverageIdentities(member.config, device))) {
                throw new IOException("Invalid manifest index coverage space or changed publication paths");
            }
            index.requireStartupRecovered(member.config, member.identity);
            synchronized (gate) {
                if (!current.getAsBoolean() || !onlineRotationOwner(owner, publication) || member.index != index
                        || !member.arena.permitsDataWriter(member.files)
                        || cut != member.arena.requireStartupRecovered(member.config, member.identity)
                        || lease.cut() != bookie.indexAppliedCut(member.config, member.identity)) {
                    throw new IOException("Manifest index checkpoint lost its original owner or cut");
                }
                if (usable < SegmentDerivedIndex.COVERAGE_BYTES) {
                    member.indexPageRefusal = new IndexPageRefusal(device, System.nanoTime());
                    owner.service.indexPageSpace(device, usable);
                    return null;
                }
                member.indexPageRefusal = null;
                return () -> owner.service.afterIndexPage(root, nativeRoot,
                        usable - SegmentDerivedIndex.COVERAGE_BYTES);
            }
        };
    }

    private static FileIdentity[] coverageIdentities(IsolatedSegmentConfig config, long device) throws IOException {
        var pages = new FileIdentity[2];
        for (int slot = 0; slot < pages.length; slot++) {
            try {
                pages[slot] = SegmentOwnedFiles.pathIdentity(SegmentDerivedIndex.publication(config, slot), false);
                if (pages[slot].device() != device) {
                    throw new IOException("Manifest coverage page outside its original filesystem");
                }
            } catch (NoSuchFileException absent) {
                // A slot need not exist until its first publication.
            }
        }
        return pages;
    }

    // A successful flush settles this DB's entire outstanding count, even if its optional page then fails.
    private void indexCheckpointCompleted(Member member, IsolatedSegmentStorage.IndexCheckpoint checkpoint) {
        if (checkpoint.flushed()) {
            synchronized (gate) {
                member.pendingIndexFlush = null;
            }
        }
    }

    private boolean needsIndexCleanup(Member member, int shard) {
        return hot[shard].coordinatePressure()
                && member.indexCleanupAttemptedThrough < bookie.indexCleanupThrough(shard);
    }

    private MaintenanceDrain selectIndexCleanupDrain(Duration timeout) {
        if (bookie.rotationRequired() || System.nanoTime() - automaticIndexRetryAt < 0) {
            return null;
        }
        int settle = -1;
        for (int shard = 0; shard < hot.length; shard++) {
            var member = members.get(manifest.arenaForShard(shard));
            boolean cleanup = needsIndexCleanup(member, shard);
            if (!cleanup && (settle >= 0 || !member.needsIndexFlush())) {
                continue;
            }
            if (member.arena.rotationRequired() || !canRetryIndexPage(member)) {
                continue;
            }
            if (cleanup) {
                return new MaintenanceDrain(member, shard, null, timeout);
            }
            settle = shard;
        }
        return settle < 0 ? null
                : new MaintenanceDrain(members.get(manifest.arenaForShard(settle)), settle, null, timeout);
    }

    private ManifestIndexCleanup tryStartIndexCleanup(MaintenanceDrain drain) {
        var member = drain.target;
        boolean cleanup = needsIndexCleanup(member, drain.cleanupShard);
        if (bookie.rotationRequired() || member.arena.rotationRequired()
                || !cleanup && !member.needsIndexFlush()) {
            clearMaintenanceDrain();
            return null;
        }
        if (!bookie.quiescentForRotation()) {
            return null;
        }
        // Old DATA, index Put/Get and owner callbacks must finish before the shared Bookie lease.
        if (!workersDrained()) {
            return null;
        }
        for (int file = 0; file < member.config.dataFiles(); file++) {
            if (!member.files.canProtectReclamation(member.arena, file)) {
                return null;
            }
        }
        if (System.nanoTime() - drain.deadline >= 0) {
            return null;
        }
        indexCleanup = new ManifestIndexCleanup(member, cleanup, cleanup
                ? bookie.indexCleanupThrough(drain.cleanupShard) : member.indexCleanupAttemptedThrough);
        clearMaintenanceDrain();
        return indexCleanup;
    }

    private final class ManifestIndexCleanup {
        private final Member member;
        private final boolean cleanup;
        private final long through;
        private final IsolatedSegmentStorage.IndexCheckpoint checkpoint;
        private boolean reported;
        private boolean terminal;

        ManifestIndexCleanup(Member member, boolean cleanup, long through) {
            this.member = member;
            this.cleanup = cleanup;
            this.through = through;
            var request = new IsolatedSegmentStorage.IndexCheckpointRequest(this::completed, this::drained);
            checkpoint = new IsolatedSegmentStorage.IndexCheckpoint(request, new SegmentFileIo(), cleanup, execution,
                    settings.workers(), member.files, member.arena, bookie, member.index, hot,
                    indexPageCheck(member, () -> indexCleanup == this), done -> indexCheckpointCompleted(member, done));
        }

        private void completed(IsolatedSegmentStorage.IndexCheckpointResult result, Throwable failure) {
            synchronized (gate) {
                if (result.status() != IsolatedSegmentStorage.IndexCheckpointStatus.TRANSIENT_UNAVAILABLE) {
                    if (cleanup) {
                        member.indexCleanupAttemptedThrough = through;
                        if (checkpoint.retiredWithoutFlush() && !member.index.failed()) {
                            member.pendingIndexFlush = member.index;
                        }
                    } else {
                        // Only a preflight refusal or a busy worker can defer this one follow-up checkpoint.
                        member.pendingIndexFlush = null;
                    }
                    if (result.status() == IsolatedSegmentStorage.IndexCheckpointStatus.UNKNOWN) {
                        LOG.warn("Unconfirmed terminal index cleanup for Arena {} at Bookie sequence {}",
                                member.identity.arenaId(), through, failure);
                    }
                }
                reported = true;
                releaseIfDrained();
            }
        }

        private void drained() {
            synchronized (gate) {
                terminal = true;
                releaseIfDrained();
            }
        }

        private void releaseIfDrained() {
            if (reported && terminal && indexCleanup == this) {
                indexCleanup = null;
            }
        }
    }

    private boolean canAutomaticallyRotateBookie() {
        if (bookieRotationBlock != null && !bookieRotationBlock.cut().equals(bookie.rotationCut())) {
            bookieRotationBlock = null;
            publishRotationMinimums(ownedListener, null);
        }
        return bookie.retainedManifestCut() != null && bookie.rotationRequired()
                && (bookieRotationBlock == null || rotationSpaceRecovered(bookieRotationBlock.failure()));
    }

    private boolean rotationSpaceRecovered(IOException failure) {
        return failure instanceof SegmentControlRotation.SpaceRefusal space
                && ownedListener.service.rotationSpaceRecovered(space);
    }

    private static final class FreeSweep {
        final long arenaCut;
        final long bookieCut;
        long afterOffset = -1;
        long retriedAllocation;
        boolean reachedEnd;
        boolean incomplete;

        FreeSweep(long arenaCut, long bookieCut) {
            this.arenaCut = arenaCut;
            this.bookieCut = bookieCut;
        }

        boolean completeAt(long arenaCut, long bookieCut) {
            return reachedEnd && !incomplete && this.arenaCut == arenaCut && this.bookieCut == bookieCut;
        }
    }

    private record FreeCandidate(SegmentArenaControlLog.Allocation allocation, FreeSweep sweep) { }

    private static final class CompactionSweep {
        long arenaCut;
        final long throughOrder;
        final long bookieCut;
        int shard;
        long afterOrder = -1;
        boolean retried;
        boolean skippedPartial;
        long partialDestination = -1;
        long[] rowRefusalCuts;

        CompactionSweep(long arenaCut, long bookieCut) {
            this.arenaCut = arenaCut;
            this.throughOrder = arenaCut;
            this.bookieCut = bookieCut;
        }
    }

    private record CompactionCandidate(int file, CompactionSweep sweep,
                                       SegmentArenaControlLog.CompactionWindow window) { }

    private MaintenanceDrain selectAutomaticCompaction(Duration timeout) {
        long now = System.nanoTime();
        if (bookie.rotationRequired() || now - automaticCompactionRetryAt < 0 || now - automaticFreeRetryAt < 0) {
            return null;
        }
        long bookieCut = bookie.appliedThrough();
        for (var member : members) {
            if (member.arena.rotationRequired() || !member.arena.hasSpacePressure() || !canRetryIndexPage(member)
                    || member.config.maxPendingEntries() < 2) {
                continue;
            }
            long arenaCut = member.arena.appliedThrough();
            for (int file = 0; file < member.compactionSweeps.length; file++) {
                var free = member.freeSweeps[file];
                if (!member.arena.spacePressure(file) || !member.arena.dataFileAvailable(file)
                        || free == null || !free.completeAt(arenaCut, bookieCut)) {
                    continue;
                }
                var sweep = member.compactionSweeps[file];
                if (sweep == null || sweep.arenaCut != arenaCut || sweep.bookieCut != bookieCut
                        || sweep.shard == hot.length && compactionRowCutsChanged(member, sweep)) {
                    sweep = new CompactionSweep(arenaCut, bookieCut);
                    member.compactionSweeps[file] = sweep;
                }
                while (sweep.shard < hot.length && (!member.identity.ownsShard(sweep.shard)
                        || sweep.shard % member.config.dataFiles() != file)) {
                    sweep.shard++;
                }
                if (sweep.shard == hot.length) {
                    continue;
                }
                try {
                    var window = member.arena.compactionCandidates(sweep.shard, sweep.afterOrder, sweep.throughOrder);
                    if (window.allocations().isEmpty()) {
                        sweep.shard++;
                        sweep.afterOrder = -1;
                        return null;
                    }
                    var drain = new MaintenanceDrain(member, -1, null, timeout);
                    drain.compactionCandidate = new CompactionCandidate(file, sweep, window);
                    return drain;
                } catch (IOException busy) {
                    // Selection can race an already admitted Arena control. It reserved no drain.
                    continue;
                }
            }
        }
        return null;
    }

    private boolean compactionRowCutsChanged(Member target, CompactionSweep sweep) {
        if (sweep.rowRefusalCuts != null) {
            for (int i = 0; i < members.size(); i++) {
                var member = members.get(i);
                if (member != target && sweep.rowRefusalCuts[i] != member.arena.appliedThrough()) {
                    return true;
                }
            }
        }
        return false;
    }

    private ManifestCompaction tryStartAutomaticCompaction(OwnedListener owner,
            SegmentManifestColdPublication publication, MaintenanceDrain drain, Duration pollInterval) {
        var member = drain.target;
        var candidate = drain.compactionCandidate;
        int file = candidate.file();
        var sweep = candidate.sweep();
        var free = member.freeSweeps[file];
        if (!canCompact(owner, publication, member) || !member.arena.spacePressure(file)
                || member.compactionSweeps[file] != sweep || free == null
                || !free.completeAt(member.arena.appliedThrough(), bookie.appliedThrough())
                || free.arenaCut != sweep.arenaCut || free.bookieCut != sweep.bookieCut) {
            expireMaintenanceDrain(pollInterval);
            return null;
        }
        if (!compactionDrained(member, file, sweep.shard)) {
            return null;
        }
        try {
            if (member.arena.restoreForegroundCapacity(file, limits.poolBlocks(), limits.maintenanceBlocks())) {
                member.compactionSweeps[file] = null;
                member.freeSweeps[file] = null;
                clearMaintenanceDrain();
                return null;
            }
            var window = member.arena.compactionCandidates(sweep.shard, sweep.afterOrder, sweep.throughOrder);
            if (candidate.window().equals(window) && System.nanoTime() - drain.deadline < 0) {
                var admitted = prepareCompaction(owner, publication, member, UUID.randomUUID(),
                        window.allocations(), null, new SegmentFileIo(), candidate);
                if (admitted != null) {
                    clearMaintenanceDrain();
                    return admitted;
                }
            }
        } catch (IOException unavailable) {
            LOG.debug("Cannot prepare automatic compaction for Arena {} DATA {}", member.identity.arenaId(), file,
                    unavailable);
        }
        expireMaintenanceDrain(pollInterval);
        return null;
    }

    private void automaticCompactionCompleted(Member member, CompactionCandidate candidate,
            IsolatedSegmentStorage.CompactionResult result, Throwable failure) {
        var sweep = candidate.sweep();
        int file = candidate.file();
        long arenaCut = member.arena.appliedThrough();
        long bookieCut = bookie.appliedThrough();
        try {
            if (result.freedAllocations() != 0 && member.arena.restoreForegroundCapacity(file, limits.poolBlocks(),
                    limits.maintenanceBlocks())) {
                member.compactionSweeps[file] = null;
                member.freeSweeps[file] = null;
                return;
            }
        } catch (IOException unavailable) {
            LOG.warn("Cannot check foreground capacity after compaction for Arena {} DATA {}",
                    member.identity.arenaId(), file, unavailable);
        }
        if (result.status() == IsolatedSegmentStorage.CompactionStatus.RECLAIMED && !sweep.skippedPartial) {
            // Known progress may still leave the foreground width short. Replan at the new cut.
            member.compactionSweeps[file] = null;
            return;
        }
        if (bookieCut != sweep.bookieCut) {
            return; // Only already admitted Bookie work can change this cut.
        }
        boolean partial = result.status() == IsolatedSegmentStorage.CompactionStatus.PARTIAL;
        if (partial || result.status() == IsolatedSegmentStorage.CompactionStatus.RECLAIMED) {
            // Compaction drained and excluded other Arena writes. Recheck at its new cut but seek
            // only through the original allocation order, so the new destination cannot become a source.
            sweep.arenaCut = arenaCut;
            sweep.skippedPartial |= partial;
            sweep.partialDestination = partial && result.destinationBytes() != 0 && result.movedEntries() == 0
                    ? result.destinationAllocation() : -1;
        } else if (arenaCut != sweep.arenaCut) {
            return;
        } else if (failure instanceof SegmentStorageInspector.RecoveryRowLimitException) {
            if (sweep.rowRefusalCuts == null) {
                sweep.rowRefusalCuts = new long[members.size()];
                for (int i = 0; i < members.size(); i++) {
                    sweep.rowRefusalCuts[i] = members.get(i).arena.appliedThrough();
                }
            }
        } else if (result.status() == IsolatedSegmentStorage.CompactionStatus.TRANSIENT_UNAVAILABLE && !sweep.retried) {
            sweep.retried = true;
            return;
        }
        sweep.retried = false;
        sweep.afterOrder = candidate.window().lastOrder();
    }

    /** Select one candidate even if an accepted request still holds a common Bookie admission. */
    private MaintenanceDrain selectAutomaticFreeDrain(Duration timeout) {
        if (bookie.rotationRequired() || System.nanoTime() - automaticFreeRetryAt < 0) {
            return null;
        }
        long bookieCut = bookie.appliedThrough();
        for (var member : members) {
            if (member.arena.rotationRequired() || !member.arena.hasSpacePressure()) {
                continue;
            }
            long arenaCut = member.arena.appliedThrough();
            for (int file = 0; file < member.freeSweeps.length; file++) {
                if (!member.arena.spacePressure(file) || !member.arena.dataFileAvailable(file)) {
                    member.freeSweeps[file] = null;
                    member.compactionSweeps[file] = null;
                    continue;
                }
                var sweep = member.freeSweeps[file];
                if (sweep == null || sweep.afterOffset == Long.MAX_VALUE
                        && (sweep.arenaCut != arenaCut || sweep.bookieCut != bookieCut)) {
                    sweep = new FreeSweep(arenaCut, bookieCut);
                    member.freeSweeps[file] = sweep;
                }
                if (sweep.afterOffset == Long.MAX_VALUE) {
                    continue;
                }
                try {
                    if (member.arena.restoreForegroundCapacity(file, limits.poolBlocks(),
                            limits.maintenanceBlocks())) {
                        member.freeSweeps[file] = null;
                        continue;
                    }
                } catch (IOException unavailable) {
                    sweep.afterOffset = Long.MAX_VALUE;
                    LOG.warn("Cannot check foreground capacity for Arena {} DATA {}", member.identity.arenaId(),
                            file, unavailable);
                    continue;
                }
                var candidate = member.arena.nextReclamationCandidate(file, sweep.afterOffset);
                if (candidate == null) {
                    sweep.afterOffset = Long.MAX_VALUE;
                    sweep.reachedEnd = true;
                    continue;
                }
                if (candidate.blocks() != limits.poolBlocks()) {
                    sweep.afterOffset = candidate.offset();
                    return null;
                }
                return new MaintenanceDrain(member, -1, new FreeCandidate(candidate, sweep), timeout);
            }
        }
        return null;
    }

    private void tryStartAutomaticFree(OwnedListener owner, SegmentManifestColdPublication publication,
            MaintenanceDrain drain, Duration pollInterval) {
        var member = drain.target;
        var candidate = drain.freeCandidate.allocation();
        var sweep = drain.freeCandidate.sweep();
        int file = candidate.file();
        if (bookie.rotationRequired() || member.arena.rotationRequired() || !member.arena.spacePressure(file)
                || !member.arena.dataFileAvailable(file) || member.freeSweeps[file] != sweep) {
            expireMaintenanceDrain(pollInterval);
            return;
        }
        if (!bookie.quiescentForRotation() || !member.files.canProtectReclamation(member.arena, file)) {
            return;
        }
        if (!workersDrained()) {
            return;
        }
        if (!candidate.equals(member.arena.nextReclamationCandidate(file, sweep.afterOffset))
                || System.nanoTime() - drain.deadline >= 0) {
            expireMaintenanceDrain(pollInterval);
            return;
        }
        // Keep the same gate closed across ticket submission and the transition to freeing.
        var request = new IsolatedSegmentStorage.FreeRequest((result, failure) ->
                automaticFreeCompleted(owner, publication, member, candidate, sweep, result, failure));
        if (submitFree(member, UUID.randomUUID(), candidate.allocationId(), request, () -> { })) {
            clearMaintenanceDrain();
        } else {
            expireMaintenanceDrain(pollInterval);
        }
    }

    private void automaticFreeCompleted(OwnedListener owner, SegmentManifestColdPublication publication,
            Member member, SegmentArenaControlLog.Allocation candidate, FreeSweep sweep,
            IsolatedSegmentStorage.FreeResult result, Throwable failure) {
        boolean retire = false;
        synchronized (gate) {
            freeing = false;
            if (stopping) {
                return;
            }
            if (failure instanceof SegmentControlCapacityException) {
                // The append was refused before I/O. A later control cut can permit another sweep.
                sweep.afterOffset = Long.MAX_VALUE;
            } else if (result.status() == IsolatedSegmentStorage.FreeStatus.UNKNOWN) {
                LOG.warn("Unknown automatic FREE outcome for Arena {} allocation {}", member.identity.arenaId(),
                        candidate.allocationId(), failure);
                retire = true;
            } else if (result.status() == IsolatedSegmentStorage.FreeStatus.APPLIED_DURABLE) {
                sweep.afterOffset = candidate.offset();
                var compaction = member.compactionSweeps[candidate.file()];
                long arenaCut = member.arena.appliedThrough();
                if (compaction != null && compaction.partialDestination == candidate.allocationId()
                        && compaction.bookieCut == bookie.appliedThrough()
                        && compaction.arenaCut == arenaCut - 1 && result.control().sequence() == arenaCut) {
                    // Retiring this attempt's orphan must not restart the same failed group.
                    compaction.arenaCut = arenaCut;
                    compaction.partialDestination = -1;
                }
                try {
                    if (member.arena.restoreForegroundCapacity(candidate.file(), limits.poolBlocks(),
                            limits.maintenanceBlocks())) {
                        member.freeSweeps[candidate.file()] = null;
                        member.compactionSweeps[candidate.file()] = null;
                    }
                } catch (IOException unavailable) {
                    LOG.warn("Cannot check foreground capacity after FREE in Arena {} DATA {}",
                            member.identity.arenaId(), candidate.file(), unavailable);
                    retire = true;
                }
            } else if (failure instanceof SegmentDataRecovery.DeadAllocationProofFailure proofFailure) {
                if (!proofFailure.observedLiveRecord() && sweep.retriedAllocation != candidate.allocationId()) {
                    // Keep this candidate for one new proof at the next maintenance opportunity.
                    sweep.retriedAllocation = candidate.allocationId();
                } else {
                    if (!proofFailure.observedLiveRecord()) {
                        sweep.incomplete = true;
                        LOG.warn("Cannot prove that Arena {} allocation {} is dead after retry",
                                member.identity.arenaId(), candidate.allocationId(), failure);
                    }
                    sweep.afterOffset = candidate.offset();
                }
            } else if (result.status() == IsolatedSegmentStorage.FreeStatus.CONDITION_FAILED) {
                sweep.incomplete = true;
                sweep.afterOffset = candidate.offset();
            }
            if (retire) {
                accepting = false;
                execution.stopAdmission();
            }
        }
        if (retire) {
            owner.service.retireAfterLocalMaintenance(publication);
        }
    }

    private static final class MaintenanceDrain {
        final Member target;
        final int cleanupShard;
        final FreeCandidate freeCandidate;
        final long deadline;
        final long recheckNanos;
        final boolean explicitCompaction;
        CompactionCandidate compactionCandidate;
        ScheduledFuture<?> alarm;

        MaintenanceDrain(Member target, int cleanupShard, FreeCandidate freeCandidate, Duration timeout) {
            this(target, cleanupShard, freeCandidate, timeout, false);
        }

        MaintenanceDrain(Member target, int cleanupShard, FreeCandidate freeCandidate, Duration timeout,
                boolean explicitCompaction) {
            this.target = target;
            this.cleanupShard = cleanupShard;
            this.freeCandidate = freeCandidate;
            this.explicitCompaction = explicitCompaction;
            deadline = SegmentClosedReconstruction.manifestClosedDeadline(timeout);
            recheckNanos = Math.min(MAX_MAINTENANCE_DRAIN_RECHECK_NANOS,
                    Math.max(TimeUnit.MILLISECONDS.toNanos(1), timeout.toNanos() / 4));
        }

        boolean cleansIndex() {
            return cleanupShard >= 0;
        }

        boolean rotatesArena() {
            return !cleansIndex() && freeCandidate == null && compactionCandidate == null;
        }

        void cancelAlarm() {
            if (alarm != null) {
                alarm.cancel(false);
            }
        }
    }

    private MaintenanceDrain selectArenaRotationDrain(Duration timeout) {
        if (System.nanoTime() - automaticArenaRetryAt < 0) {
            return null;
        }
        for (var member : members) {
            if (member.rotationBlock != null && !member.rotationBlock.cut().equals(member.arena.rotationCut())) {
                member.rotationBlock = null;
                publishRotationMinimums(ownedListener, null);
            }
            if (!member.arena.recoveredManifestImage() || !member.arena.rotationRequired()
                    || member.rotationBlock != null && !rotationSpaceRecovered(member.rotationBlock.failure())) {
                continue;
            }
            return new MaintenanceDrain(member, -1, null, timeout);
        }
        return null;
    }

    private void scheduleMaintenanceDrainCheck(MaintenanceDrain drain,
            ScheduledExecutorService scheduler, Runnable retry) {
        // A G1 poll can fall after the current window has expired.
        long delay = Math.max(0, Math.min(drain.recheckNanos, drain.deadline - System.nanoTime()));
        try {
            drain.alarm = scheduler.schedule(retry, delay, TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException stopped) {
            clearMaintenanceDrain();
        }
    }

    private void expireMaintenanceDrain(Duration pollInterval) {
        long retryAt = System.nanoTime() + pollInterval.toNanos();
        if (maintenanceDrain.cleansIndex()) {
            automaticIndexRetryAt = retryAt;
        } else if (maintenanceDrain.freeCandidate != null) {
            automaticFreeRetryAt = retryAt;
        } else if (maintenanceDrain.compactionCandidate != null) {
            automaticCompactionRetryAt = retryAt;
        } else {
            automaticArenaRetryAt = retryAt;
        }
        clearMaintenanceDrain();
    }

    private void clearMaintenanceDrain() {
        if (maintenanceDrain != null) {
            maintenanceDrain.cancelAlarm();
            maintenanceDrain = null;
        }
    }

    private boolean maintenancePausesAdmission() {
        return onlineControlRotation != null || maintenanceDrain != null || indexCleanup != null
                || manifestCompaction != null || physicalDelete != null;
    }

    private record BookieRotationBlock(SegmentBookieControlLog.RotationCut cut, IOException failure) { }

    private record ArenaRotationBlock(SegmentArenaControlLog.RotationCut cut, IOException failure) { }

    /** Under gate, replace the full set so a smaller refusal cannot displace a different owner's cut. */
    private void publishRotationMinimums(OwnedListener owner, ManifestFilesystemPressure.RotationSpend spend) {
        var minimums = new ArrayList<ManifestFilesystemPressure.RotationMinimum>();
        if (bookieRotationBlock != null
                && bookieRotationBlock.failure() instanceof SegmentControlRotation.SpaceRefusal space) {
            minimums.add(new ManifestFilesystemPressure.RotationMinimum(space));
        }
        for (var member : members) {
            if (member.rotationBlock != null
                    && member.rotationBlock.failure() instanceof SegmentControlRotation.SpaceRefusal space) {
                minimums.add(new ManifestFilesystemPressure.RotationMinimum(space));
            }
        }
        owner.service.setRotationMinimums(minimums, spend);
    }

    IOException bookieRotationCapacityFailure() {
        synchronized (gate) {
            return bookieRotationBlock == null ? null : bookieRotationBlock.failure();
        }
    }

    IOException arenaRotationCapacityFailure(int ordinal) {
        synchronized (gate) {
            var block = members.get(ordinal).rotationBlock;
            return block == null ? null : block.failure();
        }
    }

    private OnlineControlRotation tryStartOnlineRotation(OwnedListener owner,
            SegmentManifestColdPublication publication, Member target, long deadline, Supplier<SegmentFileIo> io,
            MaintenanceDrain drain) {
        synchronized (gate) {
            if (onlineControlRotation != null || indexCleanup != null || manifestCompaction != null
                    || physicalDelete != null
                    || maintenanceDrain != drain
                    || onlineHistory == null || freeing
                    || !onlineRotationOwner(owner, publication) || !bookie.quiescentForRotation()) {
                return null;
            }
            if (target == null ? bookie.retainedManifestCut() == null || !bookie.rotationRequired()
                    : !target.arena.recoveredManifestImage() || !target.arena.rotationRequired()) {
                return null;
            }
            if (!workersDrained()) {
                return null;
            }
            for (var member : members) {
                if (!member.files.quiescentForControlRotation(member.arena)) {
                    return null;
                }
            }
            if (drain != null && System.nanoTime() - drain.deadline >= 0) {
                return null;
            }
            var operation = new OnlineControlRotation(owner, publication, onlineHistory, target, deadline, io);
            // reserveMaintenance reenters controlAdmission. Move the pause under this same gate.
            maintenanceDrain = null;
            boolean reserved = false;
            boolean submitted = false;
            try {
                reserved = controls.reserveMaintenance();
                if (!reserved) {
                    return null;
                }
                for (var member : members) {
                    if (!member.allocator.reserveMaintenance()) {
                        return null;
                    }
                    operation.arenaReservations++;
                }
                // Index pumps submit directly to their owners, outside the storage admission gate.
                for (int worker = 0; worker < settings.workers(); worker++) {
                    if (!execution.owner(worker).tryPauseIndexForRotation()) {
                        return null;
                    }
                    operation.pausedWorkers++;
                }
                if (drain != null && (System.nanoTime() - drain.deadline >= 0 || canAutomaticallyRotateBookie())) {
                    return null;
                }
                onlineControlRotation = operation;
                submitted = execution.owner(0).submitControl(operation);
                return submitted ? operation : null;
            } finally {
                if (!submitted) {
                    if (reserved) {
                        operation.releaseReservations();
                    }
                    maintenanceDrain = drain;
                } else if (drain != null) {
                    drain.cancelAlarm();
                }
            }
        }
    }

    private boolean onlineRotationOwner(OwnedListener owner, SegmentManifestColdPublication publication) {
        return !stopping && owner != null && publication != null && ownedListener == owner
                && coldPublication == publication && owner.listener.isListening()
                && owner.admission.allows(manifest.bookieId().toString(), manifest.incarnation()) && isLive();
    }

    private final class OnlineControlRotation implements SegmentOwnerLoop.Command {
        private final OwnedListener owner;
        private final SegmentManifestColdPublication publication;
        private final OnlineHistory history;
        private final Member target;
        private final long deadline;
        private final Supplier<SegmentFileIo> rotationIo;
        private final CompletableFuture<Boolean> result = new CompletableFuture<>();
        private final IsolatedSegmentFiles.ReclamationGuard[] paused = new IsolatedSegmentFiles.ReclamationGuard[
                members.size()];
        private final SegmentDerivedIndex[] pausedIndexes = new SegmentDerivedIndex[members.size()];
        private ManifestFilesystemPressure.Scope filesystems;
        private ManifestFilesystemPressure.BoundPath controlRoot;
        private ManifestFilesystemPressure.RotationSpend spend;
        private int arenaReservations;
        private int pausedWorkers;
        private SegmentBookieControlLog.ReclamationLease lease;
        private SegmentControlRotation.Root root;
        private boolean authorityLost;
        private boolean abandoned;

        private OnlineControlRotation(OwnedListener owner, SegmentManifestColdPublication publication,
                OnlineHistory history, Member target, long deadline, Supplier<SegmentFileIo> rotationIo) {
            this.owner = owner;
            this.publication = publication;
            this.history = history;
            this.target = target;
            this.deadline = deadline;
            this.rotationIo = rotationIo;
        }

        @Override
        public void run(SegmentOwnerLoop.Ticket ticket) {
            execution.io().submitControl(ticket, this::rotate, this::finished);
        }

        private void rotate() throws IOException {
            if (!bookie.quiescentForRotation()) {
                return;
            }
            lease = bookie.protectReclamation(control, bookieIdentity);
            for (int i = 0; i < members.size(); i++) {
                var member = members.get(i);
                paused[i] = member.files.pauseForControlRotation(member.arena, bookie);
                if (paused[i] == null) {
                    return;
                }
            }
            var io = rotationIo.get();
            Throwable failure = null;
            try {
                pauseIndexes();
                rotateJournal(io);
            } catch (IOException | RuntimeException | Error failed) {
                failure = failed;
                throw failed;
            } finally {
                resumeIndexes(failure);
            }
        }

        private void pauseIndexes() throws IOException {
            try {
                requireLive();
                filesystems = owner.service.maintenanceFilesystemScope();
                controlRoot = filesystems.directory((target == null ? control : target.config).directory());
                // Include open indexes with no mapped shard. DATA and its index need not share a device.
                for (int i = 0; i < members.size(); i++) {
                    var member = members.get(i);
                    var path = filesystems.directory(SegmentDerivedIndex.directory(member.config));
                    path.requireCurrent();
                    if (path.identity().device() != controlRoot.identity().device()) {
                        continue;
                    }
                    var index = member.index;
                    index.requireStartupRecovered(member.config, member.identity);
                    controlRoot.requireCurrent();
                    requireLive();
                    index.pauseBackgroundWork();
                    pausedIndexes[i] = index;
                    requireLive();
                    path.requireCurrent();
                    controlRoot.requireCurrent();
                }
                requireLive();
            } catch (IOException | RuntimeException | Error failed) {
                authorityLost = true;
                throw failed;
            }
        }

        private void resumeIndexes(Throwable primary) throws IOException {
            IOException lost = null;
            for (int i = pausedIndexes.length - 1; i >= 0; i--) {
                if (pausedIndexes[i] == null) {
                    continue;
                }
                try {
                    pausedIndexes[i].continueBackgroundWork();
                } catch (IOException | RuntimeException | Error failed) {
                    authorityLost = true;
                    // A failed resume must not escape as a retryable pre-write capacity refusal.
                    if (lost == null) {
                        lost = new IOException("Cannot restore manifest index background work", primary);
                    }
                    lost.addSuppressed(failed);
                }
            }
            if (lost != null) {
                throw lost;
            }
        }

        private void requireIndexDevices() throws IOException {
            controlRoot.requireCurrent();
            for (int i = 0; i < members.size(); i++) {
                var member = members.get(i);
                var path = filesystems.directory(SegmentDerivedIndex.directory(member.config));
                path.requireCurrent();
                if (path.identity().device() == controlRoot.identity().device() && pausedIndexes[i] != member.index) {
                    throw new IOException("Online rotation lost its original paused index");
                }
            }
        }

        private long usableBytes(FileStore store, long plannedBytes) throws IOException {
            try {
                requireIndexDevices();
                requireLive();
            } catch (IOException | RuntimeException failed) {
                authorityLost = true;
                throw failed;
            }
            long usable = owner.service.usableFilesystemBytes(store);
            if (usable >= plannedBytes) {
                spend = new ManifestFilesystemPressure.RotationSpend(controlRoot.identity().device(),
                        usable - plannedBytes);
            }
            return usable;
        }

        private void rotateJournal(SegmentFileIo io) throws IOException {
            if (target == null) {
                var permit = new BookieHistoryRotation(bookie, bookie.retainedManifestCut(), this::checkAuthority,
                        this::usableBytes, this::requireLive);
                root = bookie.rotateManifestBookie(io, permit);
                verifyContinuationBookieRotation(history.startup(), history.recovery(), history.paths(),
                        permit.history(), root);
            } else {
                int ordinal = members.indexOf(target);
                var permit = new ArenaHistoryRotation(target.arena, ordinal, history.startup().maximumRows(),
                        lease.cut(), history.recovery(), history.openVector(), this::checkAuthority,
                        this::usableBytes, this::requireLive);
                root = target.arena.rotateOpenManifestContinuation(io, permit, paused[ordinal]);
                try (var actual = openContinuationArena(target, history.startup(), history.recovery(), ordinal, true)) {
                    target.arena.verifyOpenManifestRoot(actual, root, permit);
                }
            }
            checkAuthority();
        }

        private void checkAuthority() throws IOException {
            try {
                requireLive();
                var episode = startupPreflight;
                var preflight = episode.preflight();
                var head = episode.retained().nextProbe(deadline).readHead();
                if (head.status() != ProfileControlStore.ReadStatus.FOUND
                        || head.head().assignmentGeneration() != owner.admission.openedAssignmentGeneration()
                        || !preflight.requirements.revalidateManifestSource(
                                preflight.source, preflight.reservations, deadline)
                        || !history.recovery().consumed().equals(preflight.reservations.readManifestWriterConsumption(
                                history.recovery().ready(), deadline))) {
                    throw new IOException("Online manifest control rotation lost its original native scope");
                }
                publication.requireOnlineRegistration(deadline);
                requireIndexDevices();
                if (!history.paths().equals(recoveryPathIdentities())) {
                    throw new IOException("Online manifest control rotation lost its locked paths");
                }
                var nativeIo = new NativeIOImpl();
                bookie.requireOwnedJournals(nativeIo, lease);
                if (target != null && bookie.recoveryReadCut(control, bookieIdentity) != lease.cut()) {
                    throw new IOException("Online Arena rotation lost its original shared Bookie cut");
                }
                for (int i = 0; i < members.size(); i++) {
                    var member = members.get(i);
                    if (!member.arena.permitsDataWriter(member.files)) {
                        throw new IOException("Online manifest control rotation lost an original Arena writer");
                    }
                    if (member == target) {
                        member.arena.requireOpenManifestRotation(member.files, paused[i]);
                    } else {
                        member.arena.requireStartupRecovered(member.config, member.identity);
                    }
                    member.arena.requireOwnedJournals(nativeIo, member.files, paused[i]);
                    member.files.requireOwnedData(nativeIo);
                    member.index.requireStartupRecovered(member.config, member.identity);
                }
                requireLive();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                authorityLost = true;
                throw new IOException("Online manifest control rotation authority check interrupted", interrupted);
            } catch (IOException | RuntimeException failed) {
                authorityLost = true;
                throw failed;
            }
        }

        private void requireLive() throws IOException {
            synchronized (gate) {
                if (abandoned || onlineControlRotation != this || System.nanoTime() >= deadline
                        || !onlineRotationOwner(owner, publication)) {
                    throw new IOException("Online manifest control rotation no longer has its original live owner");
                }
            }
        }

        @Override
        public void failed(Throwable failure) {
            finished(failure);
        }

        private void finished(Throwable failure) {
            execution.owner(0).requireOwner();
            if (failure != null && target != null && !(failure instanceof SegmentControlRotation.SpaceRefusal)) {
                var protection = paused[members.indexOf(target)];
                if (protection != null) {
                    try {
                        target.files.retireFailedArenaRotation(target.arena, protection);
                    } catch (IOException lost) {
                        failure.addSuppressed(lost);
                    }
                }
            }
            for (var release : paused) {
                if (release != null) {
                    release.close();
                }
            }
            if (lease != null) {
                lease.close();
            }
            boolean retire;
            synchronized (gate) {
                if (failure == null && (abandoned || System.nanoTime() >= deadline
                        || !onlineRotationOwner(owner, publication))) {
                    failure = new IOException("Online manifest control rotation retired before confirmation");
                    authorityLost = true;
                }
                retire = failure != null && (authorityLost || root != null
                        || !bookie.matchesScope(control, bookieIdentity)
                        || target != null && !target.arena.manifestAccepting());
                if (retire) {
                    accepting = false;
                    execution.stopAdmission();
                }
                if (target == null && !retire && !abandoned
                        && (failure instanceof SegmentBookieControlLog.RotationCapacityRefusal
                            || failure instanceof SegmentControlRotation.SpaceRefusal)) {
                    bookieRotationBlock = new BookieRotationBlock(bookie.rotationCut(), (IOException) failure);
                } else if (target == null && root != null && failure == null) {
                    bookieRotationBlock = null;
                } else if (target != null && !retire && !abandoned
                        && (failure instanceof SegmentArenaControlLog.RotationCapacityRefusal
                            || failure instanceof SegmentControlRotation.SpaceRefusal)) {
                    target.rotationBlock = new ArenaRotationBlock(target.arena.rotationCut(), (IOException) failure);
                } else if (target != null && root != null && failure == null) {
                    target.rotationBlock = null;
                }
                if (!retire && !abandoned) {
                    publishRotationMinimums(owner, failure == null && root != null ? spend : null);
                }
                releaseReservations();
                if (failure == null) {
                    result.complete(root != null);
                } else {
                    result.completeExceptionally(failure);
                }
            }
            if (retire) {
                owner.service.retireAfterLocalMaintenance(publication);
            } else if (failure instanceof SegmentControlRotation.SpaceRefusal space) {
                LOG.info("{}", space.getMessage());
            }
        }

        private void releaseReservations() {
            for (int i = 0; i < arenaReservations; i++) {
                members.get(i).allocator.releaseMaintenance();
            }
            controls.releaseMaintenance();
            if (onlineControlRotation == this) {
                onlineControlRotation = null;
            }
            for (int worker = 0; worker < pausedWorkers; worker++) {
                execution.owner(worker).resumeIndexAfterRotation();
            }
        }

        private boolean await() throws IOException, InterruptedException {
            try {
                try {
                    return result.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                } catch (TimeoutException expired) {
                    if (abandon()) {
                        throw new IOException(
                                "Online manifest control rotation did not confirm before its deadline", expired);
                    }
                    return result.get();
                }
            } catch (InterruptedException interrupted) {
                abandon();
                throw interrupted;
            } catch (ExecutionException failed) {
                if (failed.getCause() instanceof SegmentControlRotation.SpaceRefusal space) {
                    throw space;
                }
                throw new IOException("Online manifest control rotation failed", failed.getCause());
            }
        }

        private void expireOn(ScheduledExecutorService scheduler) {
            try {
                var alarm = scheduler.schedule(this::abandon, Math.max(0, deadline - System.nanoTime()),
                        TimeUnit.NANOSECONDS);
                result.whenComplete((confirmed, failure) -> alarm.cancel(false));
            } catch (RejectedExecutionException stopped) {
                abandon();
            }
        }

        private boolean abandon() {
            synchronized (gate) {
                if (abandoned || result.isDone() || onlineControlRotation != this) {
                    return false;
                }
                abandoned = true;
                accepting = false;
                execution.stopAdmission();
            }
            owner.service.retireAfterLocalMaintenance(publication);
            return true;
        }
    }

    private void openContinuationBookie(RecoveryStartup startup, ContinuationInspection checked) throws IOException {
        bookie = SegmentBookieControlLog.openManifestWithHistory(control, bookieIdentity, limits.controlLogBytes(),
                key, validator, new SegmentFileIo(), bookieGuard, bookieFiles, checked.recovery().ready().admitted(),
                startup.maximumRows());
        bookie.requireObservedJournal(checked.access());
        if (bookie.appliedThrough() != checked.bookie().current().observedSequence()) {
            throw new IOException("Manifest continuation lost its current shared Bookie cut");
        }
    }

    private PreflightEpisode prepareContinuationStartup(PreflightEpisode episode, RecoveryStartup startup,
            ZKProfileRegistrationStore registry) throws IOException, InterruptedException {
        var preflight = episode.preflight();
        long deadline = episode.deadline();
        reserveCapacity(manifestContinuationCapacity(capacity(manifest, control, settings, limits),
                manifest, startup.maximumRows(), limits.controlLogBytes(), control.maxPendingEntries()));
        requireRoots(true);
        acquireGuards(true);
        var paths = recoveryPathIdentities();
        var checked = inspectContinuation(episode, startup, registry, paths, false, null);
        var recovery = checked.recovery();
        var ready = recovery.ready();
        var retained = checked.retained();
        var access = checked.access();
        var writes = checked.writes();
        var live = (SegmentDataRecovery.AuditCheckpoint) () -> requireSwitchAuditLive(deadline);
        var nativeIo = new NativeIOImpl();
        var buffer = ByteBuffer.allocate(SegmentClosedReconstruction.COPY_BYTES);
        openContinuationBookie(startup, checked);
        var reopened = manifestOpenVector();
        for (int i = 0; i < members.size(); i++) {
            requireRecoveryPaths(paths, deadline);
            var member = members.get(i);
            member.arena = openContinuationArena(member, startup, recovery, i, false);
            member.arena.requireContinuationJournal(access);
            var state = member.arena.manifestContinuationState(bookie.appliedThrough(), reopened, null);
            if (!checked.arenas().get(i).equals(state)) {
                throw new IOException("Manifest continuation changed its Arena control cut after cold preflight");
            }
        }
        if (!recovery.consumed().record().openVectorDigest().equals(manifestOpenDigest(reopened))) {
            throw new IOException("Manifest continuation changed its historical OPEN vector after cold preflight");
        }
        var rebuilt = new ArrayList<SegmentDerivedIndex.Coverage>(members.size());
        var coverageFiles = new HashSet<Path>();
        for (var member : members) {
            requireRecoveryPaths(paths, deadline);
            member.arena.authorizeManifestContinuation(recovery);
            member.index = SegmentDerivedIndex.open(member.config, member.identity, limits.indexedEntries(),
                    member.owned);
            member.files = IsolatedSegmentFiles.prepareManifestContinuation(member.config, member.identity,
                    member.arena, bookie, new SegmentFileIo(), limits.indexedEntries(), this.writes.length,
                    member.index, member.dataGuard, member.owned, access, live);
            var coverage = member.index.coverage().orElseThrow(
                    () -> new IOException("Manifest continuation did not publish recovered index coverage"));
            if (coverage.arenaCut() != member.arena.appliedThrough()
                    || coverage.bookieCut() != bookie.appliedThrough()) {
                throw new IOException("Manifest continuation index coverage differs from its recovered cuts");
            }
            rebuilt.add(coverage);
            int slot = (int) ((coverage.publication() - 1) % 2);
            coverageFiles.add(SegmentDerivedIndex.publication(member.config, slot));
            collectArenaRestartWrites(member, writes, member.arena.manifestRestartJournal());
        }
        var fresh = observeSettledAccess(preflight.policy, writes, startup.probe(), deadline, true);
        fresh.requirePolicyScope(preflight.policy);
        access.requireOnlyDerivedChanges(fresh, manifest, control, coverageFiles);
        fresh.requireCurrentWithOpenIndexes(manifest, control, writes);
        for (int i = 0; i < members.size(); i++) {
            if (!rebuilt.get(i).equals(members.get(i).index.coverage().orElse(null))) {
                throw new IOException("Manifest continuation index coverage changed during access observation");
            }
        }
        requireInstalledSwitch(observeSwitchPlacements(ready, checked.stages(), new HashSet<>(paths), nativeIo,
                buffer, live, checked.continued()));
        requireContinuationCurrent(preflight, retained, recovery, registry, paths, deadline);
        onlineHistory = new OnlineHistory(startup, recovery, List.copyOf(paths), reopened.array(),
                checked.bookie().originalRows());
        return new PreflightEpisode(preflight, episode.metadata(), retained, deadline);
    }

    private SegmentArenaControlLog openContinuationArena(Member member, RecoveryStartup startup,
            ManifestRecovery recovery, int ordinal, boolean readOnly) throws IOException {
        return SegmentArenaControlLog.openManifestContinuation(member.config, member.identity, limits.controlLogBytes(),
                startup.arenaIo(), member.controlGuard, member.owned, readOnly, recovery, ordinal);
    }

    private void requireContinuationCurrent(SegmentManifestStartupPolicy.PreOpen preflight,
            ZKProfileReservationStore.RetainedG1DeleteReplay retained, ManifestRecovery recovery,
            ZKProfileRegistrationStore registry, List<FileIdentity> paths, long deadline)
            throws IOException, InterruptedException {
        requireRecoveryPaths(paths, deadline);
        var next = retained.nextProbe(deadline).readHead();
        if (!preflight.requirements.revalidateManifestSource(preflight.source, preflight.reservations, deadline)
                || next.status() != ProfileControlStore.ReadStatus.FOUND || next.head().assignmentGeneration() != 1
                || !recovery.consumed().equals(preflight.reservations.readManifestWriterConsumption(
                        recovery.ready(), deadline))) {
            throw new IOException("Manifest continuation lost the commissioned source, retained G1 or consumption");
        }
        requireContinuationOffline(registry, deadline);
        requireRecoveryPaths(paths, deadline);
    }

    private void requireContinuationOffline(ZKProfileRegistrationStore registry, long deadline) throws IOException {
        try {
            ProfileClosedReconstructionSources.requireOffline(registry, manifest.bookieId(), deadline);
        } catch (TimeoutException timeout) {
            throw new IOException("Manifest continuation could not confirm the target is offline", timeout);
        }
    }

    private void reserveCapacity() throws IOException {
        reserveCapacity(capacity(manifest, control, settings, limits));
    }

    private void reserveCapacity(Capacity capacity) throws IOException {
        try {
            dataCredit = budget.reserveDataWorkingSet(capacity.dataBytes());
            controlCredit = budget.reserveControlWorkingSet(capacity.controlBytes());
        } catch (ProfileReceiveBudget.CapacityExceededException exhausted) {
            throw new IOException("Insufficient budget for the complete manifest storage graph", exhausted);
        }
    }

    private void requireRoots(boolean existing) throws IOException {
        for (int i = 0; i < roots.size(); i++) {
            Path root = roots.get(i);
            if (existing) {
                if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS) || !root.equals(root.toRealPath())) {
                    throw new IOException("Required manifest root must be an existing canonical directory: " + root);
                }
                for (int j = 0; j < i; j++) {
                    if (Files.isSameFile(root, roots.get(j))) {
                        throw new IOException("Manifest roots alias each other");
                    }
                }
            } else {
                Path parent = root.getParent();
                if (!parent.equals(parent.toRealPath()) || !Files.isDirectory(parent, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("Fresh manifest root needs a canonical existing parent: " + root);
                }
                try {
                    Files.readAttributes(root, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    throw new IOException("Fresh manifest cannot adopt an existing root: " + root);
                } catch (NoSuchFileException absent) {
                    // All roots must be new before any file is created.
                }
            }
        }
        if (existing) {
            requireDistinctLocks();
        }
    }

    private void requireDistinctLocks() throws IOException {
        for (int i = 0; i < lockPaths.size(); i++) {
            Path path = lockPaths.get(i);
            if (!Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).isRegularFile()) {
                throw new IOException("Required manifest lock must be a regular file: " + path);
            }
            for (int j = 0; j < i; j++) {
                if (Files.isSameFile(path, lockPaths.get(j))) {
                    throw new IOException("Manifest locks alias each other");
                }
            }
        }
    }

    private void acquireGuards(boolean existing) throws IOException {
        if (!existing) {
            createRoot(control.directory());
        }
        bookieGuard = controlGuard(control.directory().resolve("bookie-control.lock"), existing);
        bookieGuard.initialize();
        for (Member member : members) {
            Path directory = member.config.directory();
            if (!existing) {
                createRoot(directory);
            }
            member.dataGuard = SegmentDataFileLock.dataOwner(directory, !existing);
            member.dataGuard.initialize();
            member.controlGuard = controlGuard(directory.resolve("arena-control.lock"), existing);
            member.controlGuard.initialize();
        }
        requireDistinctLocks();
    }

    private static SegmentDataFileLock controlGuard(Path path, boolean existing) {
        return existing ? SegmentDataFileLock.existingControlOwner(path)
                : SegmentDataFileLock.creatingControlOwner(path);
    }

    private static void createRoot(Path directory) throws IOException {
        Files.createDirectory(directory,
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    }

    private RestartPlan preflightRestart(Set<Path> writes) throws IOException {
        var bookieInspection = SegmentBookieControlLog.inspectManifestWhileLocked(control, bookieIdentity,
                limits.controlLogBytes(), key, validator, bookieGuard, bookieFiles);
        long bookieCut = bookieInspection.cut();
        var arenas = new ArrayList<SegmentArenaControlLog.ManifestRestart>(members.size());
        collectBookieRestartWrites(writes, bookieInspection.activeJournal());
        for (Member member : members) {
            member.dataGuard.requireHeld(member.config.directory().resolve("isolated.lock"));
            Path journal;
            try (var arena = SegmentArenaControlLog.openManifestWhileLocked(member.config, member.identity,
                    limits.controlLogBytes(), new SegmentFileIo(), member.controlGuard, member.owned, true)) {
                arenas.add(arena.manifestRestart(bookieCut));
                journal = arena.manifestRestartJournal();
            }
            collectArenaRestartWrites(member, writes, journal);
        }
        return new RestartPlan(bookieCut, List.copyOf(arenas));
    }

    private void collectBookieRestartWrites(Set<Path> writes, Path activeJournal) {
        if (writes != null) {
            writes.addAll(lockPaths);
            writes.add(control.directory().resolve("bookie-control"));
            writes.add(activeJournal);
            for (String name : List.of("local-readiness", "local-readiness.lock")) {
                Path file = control.directory().resolve(name);
                if (Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
                    writes.add(file);
                }
            }
        }
    }

    private void collectArenaRestartWrites(Member member, Set<Path> writes, Path activeJournal) throws IOException {
        SegmentDerivedIndex.requireExistingScope(member.config, member.identity);
        if (writes != null) {
            writes.add(member.config.directory().resolve("arena-control"));
            writes.add(activeJournal);
            writes.add(SegmentDerivedIndex.directory(member.config).resolve("LOCK"));
            for (int file = 0; file < member.config.dataFiles(); file++) {
                writes.add(IsolatedSegmentFiles.dataPath(member.config, file));
            }
        }
        for (int slot = 0; slot < 2; slot++) {
            Path coverage = SegmentDerivedIndex.publication(member.config, slot);
            if (Files.exists(coverage, LinkOption.NOFOLLOW_LINKS)) {
                if (writes != null) {
                    writes.add(coverage);
                }
                for (Path lock : lockPaths) {
                    if (Files.isSameFile(coverage, lock)) {
                        throw new IOException("Index coverage aliases a manifest lock");
                    }
                }
            }
        }
    }

    private void settleRestartSessions(RestartPlan restart, PreflightEpisode preflight)
            throws IOException, InterruptedException {
        if (bookie.appliedThrough() != restart.bookieCut()) {
            throw new IOException("Shared Bookie cut changed after manifest preflight");
        }
        for (int index = 0; index < members.size(); index++) {
            requireRestartTime(preflight);
            Member member = members.get(index);
            openMemberControl(member);
            if (!restart.arenas().get(index).equals(member.arena.manifestRestart(restart.bookieCut()))) {
                throw new IOException("Arena session or cut changed after manifest preflight");
            }
        }
        for (int index = 0; index < members.size(); index++) {
            if (restart.arenas().get(index).open()) {
                requireRestartTime(preflight);
                Member member = members.get(index);
                member.arena.resolveUnclosedDataSession(member.dataGuard);
            }
        }
        requireRestartTime(preflight);
    }

    private static void requireRestartTime(PreflightEpisode preflight) throws IOException, InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Manifest restart interrupted before mutable recovery");
        }
        if (preflight != null && System.nanoTime() >= preflight.deadline()) {
            throw new IOException("Manifest startup preflight deadline elapsed before mutable recovery");
        }
    }

    private void prepareMember(Member member, boolean existing) throws IOException {
        if (!existing) {
            member.files = IsolatedSegmentFiles.createWhileLocked(member.config, member.identity,
                    new SegmentFileIo(), member.dataGuard, member.owned);
            openMemberControl(member);
        }
        member.index = SegmentDerivedIndex.open(member.config, member.identity, limits.indexedEntries(), member.owned);
        if (existing) {
            member.files = IsolatedSegmentFiles.prepareLocalResults(member.config, member.identity, member.arena,
                    bookie, new SegmentFileIo(), limits.indexedEntries(), writes.length, member.index,
                    member.dataGuard, member.owned);
        }
    }

    private void openMemberControl(Member member) throws IOException {
        member.arena = SegmentArenaControlLog.openManifestWhileLocked(member.config, member.identity,
                limits.controlLogBytes(), new SegmentFileIo(), member.controlGuard, member.owned, false);
    }

    private void bootstrapShards() throws IOException, InterruptedException {
        for (int i = 0; i < members.size(); i++) {
            Member member = members.get(i);
            int controlShard = Math.max(0, manifest.shardArenas().indexOf(i));
            member.allocator = new SegmentArenaControlDriver(execution.owner(controlShard), execution.io(),
                    member.arena, limits.maintenanceBlocks());
        }
        int[] counts = new int[members.size()];
        for (int arena : manifest.shardArenas()) {
            counts[arena]++;
        }
        int[] ordinals = new int[members.size()];
        long end = System.nanoTime() + settings.startupTimeout().toNanos();
        for (int shard = 0; shard < writes.length; shard++) {
            int selected = shard;
            int mapped = manifest.arenaForShard(shard);
            Member member = members.get(mapped);
            int coordinates = share(limits.indexedEntries(), counts[mapped], ordinals[mapped]++);
            SegmentOwnerLoop owner = execution.owner(shard);
            var task = new FutureTask<Void>(() -> {
                var stream = member.arena.restartStreamForShard(selected).orElse(
                        new SegmentArenaControlLog.SingleStream(new Generation(1), 1));
                int capacity = share(limits.hotEntries(), writes.length, selected);
                var directory = new SegmentHotDirectory(owner, member.config, member.identity, capacity, coordinates);
                hot[selected] = directory;
                directory.attachIndex(selected, member.index, execution.io());
                var driver = new SegmentDataPhysicalDriver(selected, owner, execution.io(), member.files, member.arena,
                        new SegmentPhysicalPrefix(owner, selected, stream.generation(), stream.firstSequence(),
                                member.config.maxPendingEntries()), directory, foregroundDataAdmission);
                writes[selected] = driver.enableNormalBatching(bookie, limits.batches(), member.allocator,
                        limits.poolBlocks());
                reads[selected] = SegmentPointRead.Reader.live(owner, execution.io(), member.files, member.arena,
                        bookie, directory);
                return null;
            });
            if (!owner.control(task)) {
                throw new IOException("Manifest shard bootstrap control capacity exhausted");
            }
            IsolatedSegmentStorage.await(task, end);
        }
        for (int worker = 0; worker < settings.workers(); worker++) {
            var owner = execution.owner(worker);
            while (owner.hasPendingCommands()) {
                long remaining = end - System.nanoTime();
                if (remaining <= 0) {
                    throw new IOException("Manifest bootstrap commands did not terminate");
                }
                if (Thread.interrupted()) {
                    throw new InterruptedException("Manifest startup interrupted");
                }
                LockSupport.parkNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(1)));
            }
            if (owner.failure() != null) {
                throw new IOException("Manifest bootstrap owner failed", owner.failure());
            }
        }
    }

    private static int share(int total, int count, int ordinal) {
        return total / count + (ordinal < total % count ? 1 : 0);
    }

    SegmentBookieControlDriver controls() {
        synchronized (gate) {
            if (!isLive()) {
                throw new IllegalStateException("Manifest storage is not accepting control requests");
            }
            return controls;
        }
    }

    /** Pure scope validation available before any local graph or mutable file is opened. */
    static void requireRecoverySourceScope(SegmentArenaManifest manifest,
            ZKProfileStartupRequirementsStore.Observation source) throws IOException {
        var commissioned = source.commissionedCompatibility();
        var devices = source.requiredDevices();
        if (!source.isManifestSource() || !manifest.classicRoots().isEmpty()
                || !commissioned.bookieId().equals(manifest.bookieId().toString())
                || !commissioned.storageIncarnation().equals(manifest.incarnation())
                || !commissioned.deviceManifestIdentity().equals(manifest.identity())
                || !devices.identity().equals(manifest.identity())
                || !commissioned.deviceManifestGeneration().equals(INITIAL_GENERATION)
                || !commissioned.localFormatGeneration().equals(INITIAL_GENERATION)
                || !devices.generation().equals(INITIAL_GENERATION)
                || !commissioned.effectiveDeleteAssignmentGeneration().equals(INITIAL_GENERATION)
                || !source.compatibility().effectiveDeleteAssignmentGeneration().equals(INITIAL_GENERATION)
                || devices.devices().size() != manifest.arenas().size()) {
            throw new IOException("Required source differs from the fixed Profile manifest or G1 scope");
        }
        for (int i = 0; i < manifest.arenas().size(); i++) {
            var required = devices.devices().get(i);
            if (!required.deviceId().equals(manifest.arenas().get(i).id().toString())
                    || !required.storageIncarnation().equals(manifest.incarnation())
                    || !required.manifestGeneration().equals(INITIAL_GENERATION)) {
                throw new IOException("Required device differs from the original complete Arena vector");
            }
        }
    }

    /** Cold, source-bound recovery observation. This produces no publication or runtime admission policy. */
    RecoveryFactsAttempt recoveredStartupFacts(ZKProfileStartupRequirementsStore requirements,
            ZKProfileStartupRequirementsStore.Observation source, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, String domain, int maxEvents, Duration timeout) {
        IsolatedSegmentStorage.requireDeleteReplayArguments(reservations, metadata, domain, maxEvents, timeout,
                this::coldRecoveryAvailable);
        return recoveredStartupFactsUntil(requirements, source, reservations, metadata, domain, maxEvents,
                System.nanoTime() + timeout.toNanos(), null);
    }

    /** Consume only the original graph opened by the preflight. Keep any real DELETE completion on rejection. */
    StartupPreflightAttempt checkRecoveredStartup(String domain, int maxEvents) {
        PreflightEpisode episode;
        synchronized (gate) {
            episode = startupPreflight;
            if (episode == null || !coldRecoveryAvailable()) {
                return new StartupPreflightAttempt(
                        new RecoveryFactsAttempt(RecoveryFactsStatus.GRAPH_UNAVAILABLE, null, null), null);
            }
        }
        long remaining = episode.deadline() - System.nanoTime();
        if (remaining <= 0) {
            return new StartupPreflightAttempt(
                    new RecoveryFactsAttempt(RecoveryFactsStatus.DEADLINE_EXPIRED, null, null), null);
        }
        var preflight = episode.preflight();
        IsolatedSegmentStorage.requireDeleteReplayArguments(preflight.reservations, episode.metadata(), domain,
                maxEvents, Duration.ofNanos(remaining), this::coldRecoveryAvailable);
        var result = recoveredStartupFactsUntil(preflight.requirements, preflight.source, preflight.reservations,
                episode.metadata(), domain, maxEvents, episode.deadline(), episode.retained());
        if (result.status() != RecoveryFactsStatus.COMPLETE) {
            return new StartupPreflightAttempt(result, null);
        }
        var checked = new CheckedStartup(this, preflight.policy, preflight.source.requiredDevices(), result.facts());
        try {
            requireOriginalGraph(checked, episode.deadline());
            return new StartupPreflightAttempt(result, checked);
        } catch (IOException stale) {
            var status = System.nanoTime() >= episode.deadline()
                    ? RecoveryFactsStatus.DEADLINE_EXPIRED : RecoveryFactsStatus.GRAPH_UNAVAILABLE;
            return new StartupPreflightAttempt(new RecoveryFactsAttempt(status, null, result.delete()), null);
        }
    }

    /** Local-only recheck. Native authority and publication, if later implemented, need their own fences. */
    ProfileControlRequest.DeleteBinding requireOriginalGraph(CheckedStartup checked, long deadline) throws IOException {
        return requireOriginalGraph(checked, deadline, null);
    }

    ProfileControlRequest.DeleteBinding requireOriginalGraph(CheckedStartup checked, long deadline,
            OwnedListener pending) throws IOException {
        synchronized (gate) {
            if (checked.owner != this || System.nanoTime() >= deadline) {
                throw new IOException("Checked startup does not belong to this live original graph or deadline");
            }
            LocalCuts actual;
            if (pending == null) {
                actual = recoveredCuts();
            } else {
                if (ownedListener != pending || pending.checked != checked || !listenerBorrowed
                        || !pending.listener.isListening()
                        || !pending.admission.isPending() || !recovered || freeing || !isLive()) {
                    throw new IOException("Original owned pending listener is no longer available");
                }
                actual = inspectRecoveredCuts();
            }
            var expected = checked.facts();
            if (actual.bookie() != expected.bookieControlThrough() || !actual.arenas().equals(expected.arenas())
                    || !actual.rollback().equals(expected.rollback())
                    || !Objects.equals(actual.applied(), expected.appliedDelete()) || System.nanoTime() >= deadline) {
                throw new IOException("Checked startup no longer matches the original recovered cuts");
            }
            return actual.applied();
        }
    }

    /** Bind one isolated cold publication to this graph. The caller owns its actual session and demotion. */
    SegmentManifestColdPublication bindColdPublication(CheckedStartup checked, ZKProfileRegistrationStore persistent,
            ZKProfileEphemeralRegistrationStore publisher, ZKProfileEphemeralRegistrationStore.Admission admission,
            Generation readiness, Generation capabilities, String endpoint, List<Integer> hints) throws IOException {
        return bindPublication(checked, persistent, publisher, admission, readiness, capabilities,
                endpoint, hints, null);
    }

    SegmentManifestColdPublication bindOwnedPublication(OwnedListener pending, ZKProfileRegistrationStore persistent,
            ZKProfileEphemeralRegistrationStore publisher, Generation readiness, Generation capabilities,
            List<Integer> hints) throws IOException {
        var bound = pending.listener.bound().getNow(null);
        if (bound == null || !bound.getAddress().isLoopbackAddress() || bound.getPort() <= 0) {
            throw new IOException("Original owned manifest listener has no actual bound loopback address");
        }
        String host = bound.getAddress().getHostAddress();
        String endpoint = "tls://" + (host.contains(":") ? "[" + host + "]" : host) + ":" + bound.getPort();
        return bindPublication(pending.checked, persistent, publisher, pending.admission, readiness, capabilities,
                endpoint, hints, pending);
    }

    private SegmentManifestColdPublication bindPublication(CheckedStartup checked,
            ZKProfileRegistrationStore persistent,
            ZKProfileEphemeralRegistrationStore publisher, ZKProfileEphemeralRegistrationStore.Admission admission,
            Generation readiness, Generation capabilities, String endpoint, List<Integer> hints, OwnedListener pending)
            throws IOException {
        synchronized (gate) {
            var episode = startupPreflight;
            if (episode == null || coldPublication != null && !coldPublication.drained()) {
                throw new IOException("Original manifest graph has no available cold publication attempt");
            }
            requireOriginalGraph(checked, episode.deadline(), pending);
            coldPublication = new SegmentManifestColdPublication(new ColdPublicationOwner(this, checked, pending),
                    persistent, publisher, admission, readiness, capabilities, endpoint, hints);
            return coldPublication;
        }
    }

    private RecoveryFactsAttempt recoveredStartupFactsUntil(ZKProfileStartupRequirementsStore requirements,
            ZKProfileStartupRequirementsStore.Observation source, ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, String domain, int maxEvents, long deadline,
            ZKProfileReservationStore.RetainedG1DeleteReplay original) {
        Objects.requireNonNull(requirements, "requirements");
        Objects.requireNonNull(source, "source");
        try {
            requireRecoverySourceScope(manifest, source);
        } catch (IOException mismatch) {
            return new RecoveryFactsAttempt(RecoveryFactsStatus.SOURCE_UNVERIFIED, null, null);
        }

        LocalCuts before;
        IsolatedSegmentStorage.DeleteReplayTarget replay;
        synchronized (gate) {
            try {
                before = recoveredCuts();
                replay = deleteReplayTarget();
            } catch (IOException unavailable) {
                return new RecoveryFactsAttempt(RecoveryFactsStatus.GRAPH_UNAVAILABLE, null, null);
            }
        }
        if (!requirements.revalidateManifestSource(source, reservations, deadline)) {
            return new RecoveryFactsAttempt(RecoveryFactsStatus.SOURCE_UNVERIFIED, null, null);
        }
        var target = new ProfileDeleteRecord.Target(manifest.bookieId().toString(), manifest.incarnation().value());
        var retained = original == null ? reservations.retainedG1DeleteReplay(metadata, target, deadline) : original;
        var deletion = IsolatedSegmentStorage.replayProfileDeletesUntil(replay, reservations, metadata, domain,
                maxEvents, deadline, this::coldRecoveryAvailable, retained);
        if (deletion.status() != IsolatedSegmentStorage.DeleteCatchUpStatus.CAUGHT_UP) {
            return new RecoveryFactsAttempt(RecoveryFactsStatus.DELETE_INCOMPLETE, null, deletion);
        }
        if (!requirements.revalidateManifestSource(source, reservations, deadline)) {
            return new RecoveryFactsAttempt(RecoveryFactsStatus.SOURCE_UNVERIFIED, null, deletion);
        }
        var head = deletion.required();
        var fresh = retained.readHead();
        if (fresh.status() != ProfileControlStore.ReadStatus.FOUND || !head.equals(fresh.head())) {
            return new RecoveryFactsAttempt(RecoveryFactsStatus.DELETE_INCOMPLETE, null, deletion);
        }
        synchronized (gate) {
            LocalCuts after;
            try {
                after = recoveredCuts();
            } catch (IOException unavailable) {
                return new RecoveryFactsAttempt(RecoveryFactsStatus.GRAPH_UNAVAILABLE, null, deletion);
            }
            if (!after.arenas().equals(before.arenas())) {
                return new RecoveryFactsAttempt(RecoveryFactsStatus.GRAPH_UNAVAILABLE, null, deletion);
            }
            var progress = ProfileDeleteDelivery.Progress.fromEvent(after.applied());
            if (progress == null ? head.committedThrough() != 0 : !progress.matches(head)) {
                return new RecoveryFactsAttempt(RecoveryFactsStatus.DELETE_INCOMPLETE, null, deletion);
            }
            if (System.nanoTime() >= deadline) {
                return new RecoveryFactsAttempt(RecoveryFactsStatus.DEADLINE_EXPIRED, null, deletion);
            }
            var status = LocalRecoveryFacts.RecoveryStatus.RECOVERED;
            var recovery = new LocalRecoveryFacts(manifest.incarnation(), INITIAL_GENERATION, status, status, status,
                    new Generation(head.assignmentGeneration()));
            var facts = new RecoveredFacts(source.sourceIdentity(), source.commissionedCompatibility(),
                    manifest.bookieId(), manifest.incarnation(), manifest.identity(), NATIVE_FORMATS, after.bookie(),
                    after.arenas(), recovery, after.rollback(), head, after.applied());
            return new RecoveryFactsAttempt(RecoveryFactsStatus.COMPLETE, facts, deletion);
        }
    }

    private boolean coldRecoveryAvailable() {
        synchronized (gate) {
            return recovered && !listenerBorrowed && !freeing && isLive();
        }
    }

    private LocalCuts recoveredCuts() throws IOException {
        if (!coldRecoveryAvailable()) {
            throw new IOException("Original cold recovered manifest graph is unavailable");
        }
        return inspectRecoveredCuts();
    }

    private LocalCuts inspectRecoveredCuts() throws IOException {
        if (execution.onOwnerThread()) {
            throw new IllegalArgumentException("Manifest recovery observation requires an external cold caller");
        }
        for (int worker = 0; worker < settings.workers(); worker++) {
            if (execution.owner(worker).hasPendingCommands()) {
                throw new IOException("Original manifest owner still has work");
            }
        }
        bookieGuard.requireHeld(control.directory().resolve("bookie-control.lock"));
        long cut = bookie.recoveryReadCut(control, bookieIdentity);
        var arenas = new ArrayList<ArenaCut>(members.size());
        for (Member member : members) {
            member.dataGuard.requireHeld(member.config.directory().resolve("isolated.lock"));
            member.controlGuard.requireHeld(member.config.directory().resolve("arena-control.lock"));
            member.files.requireStartupRecovered(member.config, member.identity, member.arena, bookie);
            member.index.requireStartupRecovered(member.config, member.identity);
            arenas.add(new ArenaCut(member.identity.arenaId(),
                    member.arena.requireStartupRecovered(member.config, member.identity)));
        }
        var applied = bookie.deleteAppliedCursor();
        var controls = bookie.rollbackSafetyFacts();
        if (controls.durabilityUnknown() || cut != bookie.recoveryReadCut(control, bookieIdentity) || !isLive()) {
            throw new IOException("Shared recovered Bookie cut changed or is unresolved");
        }
        var rollback = new RollbackSafetyFacts(controls.localSuccess(), controls.routeOrInstall(),
                controls.activation(), controls.fenceOrGrant(), controls.tombstone(),
                arenas.stream().anyMatch(arena -> arena.controlThrough() >= 0), controls.durabilityUnknown());
        return new LocalCuts(cut, List.copyOf(arenas), rollback, applied);
    }

    IsolatedSegmentStorage.DeleteCatchUpAttempt followOwnedG1(OwnedListener original, PreflightEpisode episode,
            String domain, int maxEvents, long deadline, BooleanSupplier live) {
        IsolatedSegmentStorage.DeleteReplayTarget local;
        synchronized (gate) {
            if (ownedListener != original || startupPreflight != episode || !controlAdmission()
                    || !original.admission.allows(bookieIdentity.bookieId().toString(), manifest.incarnation())) {
                return new IsolatedSegmentStorage.DeleteCatchUpAttempt(
                        IsolatedSegmentStorage.DeleteCatchUpStatus.UNAVAILABLE, null,
                        CompletableFuture.completedFuture(null));
            }
            local = deleteReplayTarget();
        }
        var nativeProbe = episode.retained().nextProbe(deadline);
        return IsolatedSegmentStorage.replayProfileDeletesUntil(local, episode.preflight().reservations,
                episode.metadata(), domain, maxEvents, deadline, live, nativeProbe);
    }

    /** Observe and apply the original retained G1 journal on the sole recovered Bookie control owner. */
    IsolatedSegmentStorage.DeleteCatchUpAttempt catchUpProfileDeletes(ZKProfileReservationStore reservations,
            ProfileLedgerMetadataStore metadata, String domain, int maxEvents, Duration timeout) {
        IsolatedSegmentStorage.requireDeleteReplayArguments(reservations, metadata, domain, maxEvents, timeout,
                this::controlAdmission);
        IsolatedSegmentStorage.DeleteReplayTarget local;
        synchronized (gate) {
            if (!controlAdmission()) {
                return new IsolatedSegmentStorage.DeleteCatchUpAttempt(
                        IsolatedSegmentStorage.DeleteCatchUpStatus.UNAVAILABLE, null,
                        CompletableFuture.completedFuture(null));
            }
            local = deleteReplayTarget();
        }
        return IsolatedSegmentStorage.replayProfileDeletes(local, reservations, metadata, domain, maxEvents, timeout,
                this::controlAdmission);
    }

    private IsolatedSegmentStorage.DeleteReplayTarget deleteReplayTarget() {
        if (execution.onOwnerThread()) {
            throw new IllegalArgumentException("Manifest delete replay requires an external cold caller");
        }
        return new IsolatedSegmentStorage.DeleteReplayTarget(bookieIdentity, controls,
                () -> ProfileDeleteDelivery.Progress.fromEvent(profileDeleteProgress()), gate,
                this::controlAdmission, true);
    }

    ProfileControlRequest.DeleteBinding profileDeleteProgress() {
        synchronized (gate) {
            if (!isLive()) {
                throw new IllegalStateException("Complete manifest graph is not available for delete replay");
            }
            return bookie.deleteAppliedCursor();
        }
    }

    @Override
    public SegmentProfileInstallStore profileInstallStore(Duration timeout) {
        return new SegmentProfileInstallStore(controls(), bookieIdentity, timeout);
    }

    @Override
    public boolean hasAppliedDeleteEvent(ProfileControlRequest request) {
        synchronized (gate) {
            return onlineHistory != null && onlineRotationOwner(ownedListener, coldPublication)
                    && bookie.hasAppliedDeleteEvent(request);
        }
    }

    @Override
    public SegmentProfilePhysicalDelete.Attempt reclaimDeletedLedger(ProfileLedgerContext context,
            ThreadPoolExecutor cold, int maxAllocations, int maxCompactions, Duration timeout) {
        return SegmentProfilePhysicalDelete.begin(new ManifestPhysicalDelete(context), cold, physicalDeleteRunning,
                maxAllocations, maxCompactions, timeout);
    }

    private final class ManifestPhysicalDelete implements SegmentProfilePhysicalDelete.Target {
        private final ProfileLedgerContext context;
        private final int shard;
        private final Member member;
        private final int file;
        private OwnedListener owner;
        private SegmentManifestColdPublication publication;
        private long deadline;
        private BooleanSupplier stopped;

        ManifestPhysicalDelete(ProfileLedgerContext context) {
            this.context = Objects.requireNonNull(context);
            shard = shard(context);
            member = members.get(manifest.arenaForShard(shard));
            file = shard % member.config.dataFiles();
        }

        @Override
        public SegmentProfilePhysicalDelete.Status prepare(long deadline, BooleanSupplier stopped) throws IOException {
            synchronized (gate) {
                if (stopped.getAsBoolean() || maintenancePausesAdmission() || freeing
                        || !canCompact(ownedListener, coldPublication, member) || !bookie.quiescentForRotation()
                        || !workersDrained() || !member.files.canProtectReclamation(member.arena, file)) {
                    return SegmentProfilePhysicalDelete.Status.PENDING;
                }
                if (!bookie.hasTerminalTombstone(context)) {
                    return SegmentProfilePhysicalDelete.Status.NOT_DELETED;
                }
                // The drivers also cover requests that passed admission before the gate closed.
                if (!controls.reserveMaintenance()) {
                    return SegmentProfilePhysicalDelete.Status.PENDING;
                }
                if (!member.allocator.reserveMaintenance()) {
                    controls.releaseMaintenance();
                    return SegmentProfilePhysicalDelete.Status.PENDING;
                }
                owner = ownedListener;
                publication = coldPublication;
                this.deadline = deadline;
                this.stopped = stopped;
                physicalDelete = this;
            }
            publication.requireOnlineRegistration(deadline);
            return null;
        }

        @Override
        public boolean cleanup(IsolatedSegmentStorage.IndexCheckpointRequest request) {
            IsolatedSegmentStorage.IndexCheckpoint checkpoint;
            synchronized (gate) {
                if (!live()) {
                    return false;
                }
                checkpoint = new IsolatedSegmentStorage.IndexCheckpoint(request, new SegmentFileIo(), true,
                        execution, settings.workers(), member.files, member.arena, bookie, member.index, hot,
                        indexPageCheck(member, () -> physicalDelete == this && !stopped.getAsBoolean()),
                        done -> indexCheckpointCompleted(member, done));
            }
            checkpoint.start();
            return true;
        }

        @Override
        public CompletableFuture<IsolatedSegmentStorage.DeletedScan> scan(int maximum) {
            var result = new CompletableFuture<IsolatedSegmentStorage.DeletedScan>();
            synchronized (gate) {
                if (!live() || !execution.owner(shard).submit(shard, new Scan(maximum, result))) {
                    result.completeExceptionally(new IOException("Manifest physical deletion scan is unavailable"));
                }
            }
            return result;
        }

        private final class Scan implements SegmentOwnerLoop.Command {
            private final int maximum;
            private final CompletableFuture<IsolatedSegmentStorage.DeletedScan> result;
            private SegmentBufferPool.Lease buffer;
            private IsolatedSegmentStorage.DeletedScan observed;
            private Throwable failure;

            Scan(int maximum, CompletableFuture<IsolatedSegmentStorage.DeletedScan> result) {
                this.maximum = maximum;
                this.result = result;
            }

            @Override
            public void run(SegmentOwnerLoop.Ticket ticket) {
                var pool = execution.owner(shard).pool();
                buffer = pool.acquire(pool.bufferBytes());
                if (buffer == null) {
                    ticket.complete(() -> finish(new IOException("Manifest physical deletion scan buffer is busy")));
                    return;
                }
                execution.io().submitContinuing(ticket, () -> observed = inspect(maximum, buffer.bytes()),
                        cause -> ticket.complete(() -> finish(cause)));
            }

            private void finish(Throwable cause) {
                if (buffer != null) {
                    buffer.close();
                    buffer = null;
                }
                failure = cause;
            }

            @Override
            public void failed(Throwable cause) {
                finish(cause);
            }

            @Override
            public void terminal() {
                if (failure == null && observed != null) {
                    result.complete(observed);
                } else {
                    result.completeExceptionally(failure != null ? failure
                            : new IOException("Manifest physical deletion has no scan result"));
                }
            }
        }

        private IsolatedSegmentStorage.DeletedScan inspect(int maximum, ByteBuffer workspace) throws IOException {
            try (var lease = bookie.protectReclamation(member.config, member.identity);
                    var data = member.files.protectReclamation(member.arena, file, lease)) {
                if (!member.arena.dataFileAvailable(file) || !bookie.hasTerminalTombstone(context)) {
                    throw new IOException("Manifest physical deletion lacks its current DATA or terminal context");
                }
                // Restart and all writers enforce ledger ID -> shard -> member and shard -> file.
                // Include every current grant on that shard, including committed or orphan COPY data.
                long cut = member.arena.appliedThrough();
                long after = -1;
                int scanned = 0;
                while (!stopped.getAsBoolean()) {
                    var window = member.arena.compactionCandidates(shard, after, cut);
                    if (window.allocations().isEmpty()) {
                        return new IsolatedSegmentStorage.DeletedScan(true, List.of(), scanned, lease.cut(), cut);
                    }
                    for (var allocation : window.allocations()) {
                        if (scanned == maximum || stopped.getAsBoolean()) {
                            return new IsolatedSegmentStorage.DeletedScan(false, List.of(), scanned, lease.cut(), cut);
                        }
                        scanned++;
                        if (data.containsAllocatedInstance(allocation, bookie, context, workspace)) {
                            return new IsolatedSegmentStorage.DeletedScan(false, List.of(allocation), scanned,
                                    lease.cut(), cut);
                        }
                    }
                    after = window.lastOrder();
                }
                throw new IOException("Manifest physical deletion scan expired");
            }
        }

        @Override
        public boolean compact(IsolatedSegmentStorage.DeletedScan scan,
                IsolatedSegmentStorage.CompactionRequest request) {
            return false;
        }

        @Override
        public void requireReusable() throws IOException {
            publication.requireOnlineRegistration(deadline);
            synchronized (gate) {
                if (!live() || !bookie.hasTerminalTombstone(context)) {
                    throw new IOException("Manifest physical deletion lost its original live owner");
                }
            }
        }

        private boolean live() {
            return physicalDelete == this && !stopped.getAsBoolean() && onlineRotationOwner(owner, publication);
        }

        @Override
        public void release() {
            synchronized (gate) {
                if (physicalDelete == this) {
                    member.allocator.releaseMaintenance();
                    controls.releaseMaintenance();
                    physicalDelete = null;
                }
            }
        }
    }

    /** One explicitly borrowed loopback listener. The borrower drains it before retiring this graph. */
    SegmentProfileListener listen(TLSContextFactory tls, SegmentProfileListener.Settings settings,
            InetSocketAddress address, EventLoopGroup acceptor, EventLoopGroup worker,
            SegmentProfileControlConfig control, SegmentProfileReadConfig read) {
        Objects.requireNonNull(control, "control");
        Objects.requireNonNull(read, "read");
        if (address.getAddress() == null || !address.getAddress().isLoopbackAddress()) {
            throw new IllegalArgumentException("Manifest Profile listener requires a resolved loopback address");
        }
        synchronized (gate) {
            if (!isLive() || listenerBorrowed || coldPublication != null && !coldPublication.drained()) {
                throw new IllegalStateException("Manifest listener requires one complete live graph");
            }
            return bindListener(tls, settings, address, acceptor, worker, control, read);
        }
    }

    OwnedListener listenOwned(SegmentManifestOwnedService service, CheckedStartup checked,
            ZKProfileEphemeralRegistrationStore.Admission admission, SegmentProfileService.Transport transport,
            long deadline) throws IOException {
        requireLoopbackTransport(transport);
        synchronized (gate) {
            requireOriginalGraph(checked, deadline);
            if (!service.owns(this) || coldPublication != null || !admission.isPending()
                    || !admission.bookieId().equals(manifest.bookieId().toString())) {
                throw new IOException("Original manifest graph needs its pending owned admission");
            }
            var listener = bindListener(transport.tls(), transport.settings(), transport.address(),
                    transport.acceptor(), transport.worker(), transport.control(), transport.read());
            ownedListener = new OwnedListener(service, checked, admission, listener);
            return ownedListener;
        }
    }

    private SegmentProfileListener bindListener(TLSContextFactory tls, SegmentProfileListener.Settings settings,
            InetSocketAddress address, EventLoopGroup acceptor, EventLoopGroup worker,
            SegmentProfileControlConfig control, SegmentProfileReadConfig read) {
        int base = SegmentProfileAddHandler.connectionBaseBytes(settings.connectionBaseBytes(),
                this.control.maxPendingEntries());
        listenerBorrowed = true;
        return new SegmentProfileListener(tls, budget, settings, address, acceptor, worker,
                base, new Connection(settings, control, read, base));
    }

    private final class Connection implements SegmentProfileListener.ConnectionInstaller {
        private final SegmentProfileListener.Settings listenerSettings;
        private final SegmentProfileControlConfig controlConfig;
        private final SegmentProfileReadConfig read;
        private final int base;

        private Connection(SegmentProfileListener.Settings listenerSettings, SegmentProfileControlConfig controlConfig,
                SegmentProfileReadConfig read, int base) {
            this.listenerSettings = listenerSettings;
            this.controlConfig = controlConfig;
            this.read = read;
            this.base = base;
        }

        @Override
        public void install(ChannelPipeline pipeline, TLSContextFactory tls) throws SecurityException {
            synchronized (gate) {
                if (!isLive() || !ProfileInboundPipeline.admitConnection(pipeline.channel(), budget,
                        listenerSettings.connectionBytes(), base)) {
                    pipeline.channel().close();
                    return;
                }
                boolean installed = false;
                try {
                    boolean physicalDeleteSupported = control.maxPendingEntries() >= 2 && onlineHistory != null
                            && onlineRotationOwner(ownedListener, coldPublication);
                    var hello = SegmentProfileAddHandler.hello(bookieIdentity, listenerSettings.readinessGeneration(),
                            true, false, physicalDeleteSupported, read);
                    var handler = new SegmentProfileAddHandler(ManifestSegmentStorage.this, tls,
                            listenerSettings.trustDomain(), hello, maxEntryBytes, control.maxPendingEntries(),
                            controlConfig, read);
                    installed = ProfileInboundPipeline.install(pipeline, tls, budget,
                            listenerSettings.connectionBytes(), base, 100 + maxEntryBytes, 144 + maxEntryBytes,
                            handler, true, handler.frameMetadataBytes());
                } finally {
                    if (!installed) {
                        pipeline.channel().close();
                    }
                }
            }
        }
    }

    private int shard(ProfileLedgerContext context) {
        return SegmentOwnerLoop.shardFor(context.ledgerId(), writes.length);
    }

    private boolean accepts(int shard) {
        return !maintenancePausesAdmission() && isLive() && !freeing && !bookie.rotationRequired()
                && !members.get(manifest.arenaForShard(shard)).arena.rotationRequired();
    }

    private boolean isLive() {
        if (accepting && (!execution.accepting() || execution.hasFailedOwner() || !bookieFiles.healthy()
                || !bookie.matchesScope(control, bookieIdentity)
                || members.stream().anyMatch(member -> !member.owned.healthy() || !member.arena.manifestAccepting()))) {
            accepting = false;
            execution.stopAdmission();
        }
        return accepting;
    }

    private boolean controlAdmission() {
        synchronized (gate) {
            return !maintenancePausesAdmission() && !freeing && isLive();
        }
    }

    @Override
    public boolean ownedStartupAllowsRequests() {
        synchronized (gate) {
            return isLive() && (ownedListener == null
                    || ownedListener.admission.hasCompletedFirstOpen(manifest.incarnation()));
        }
    }

    @Override
    public SegmentBookieControlLog.NormalRejection submitProfileNormal(ProfileLedgerContext context, byte[] credential,
            long entryId, ByteBuf entry, SegmentDataPhysicalDriver.NormalRequest request) throws IOException {
        synchronized (gate) {
            if (!isLive() || ownedListener != null && !ownedListener.admission.allows(
                    manifest.bookieId().toString(), manifest.incarnation())) {
                return SegmentBookieControlLog.NormalRejection.UNAVAILABLE;
            }
            var rejection = bookie.normalRejection(context, credential);
            if (rejection != null) {
                return rejection;
            }
            IsolatedSegmentStorage.requireProfileCoordinate(context, entryId, entry, "Profile");
            if (submitNormal(context, credential, entry, request)) {
                return null;
            }
            rejection = bookie.normalRejection(context, credential);
            return rejection != null ? rejection : SegmentBookieControlLog.NormalRejection.UNAVAILABLE;
        }
    }

    @Override
    public SegmentBookieControlLog.NormalRejection submitProfileRecovery(ProfileOperationCodec.AddRecovery request,
            ByteBuf entry, SegmentDataPhysicalDriver.RecoveryRequest response) throws IOException {
        synchronized (gate) {
            int shard = shard(request.context());
            return accepts(shard)
                    ? IsolatedSegmentStorage.submitLocalProfileRecovery(execution, bookie, writes[shard],
                            request, entry, response)
                    : SegmentBookieControlLog.NormalRejection.UNAVAILABLE;
        }
    }

    @Override
    public SegmentBookieControlLog.NormalRejection profileFenceRejection(ProfileOperationCodec.FenceLedger request) {
        synchronized (gate) {
            return isLive() ? bookie.fenceRejection(request.context(), request.credential())
                    : SegmentBookieControlLog.NormalRejection.UNAVAILABLE;
        }
    }

    @Override
    public SegmentBookieControlLog.NormalRejection submitProfileFence(ProfileOperationCodec.FenceLedger request,
            SegmentBookieControlDriver.FenceCompletion completion) {
        synchronized (gate) {
            var rejection = profileFenceRejection(request);
            if (rejection != null) {
                return rejection;
            }
            return controls.submitFence(request, completion)
                    ? null : SegmentBookieControlLog.NormalRejection.UNAVAILABLE;
        }
    }

    @Override
    public SegmentBookieControlLog.NormalRejection profileLacRejection(ProfileOperationCodec.WriteLac request) {
        synchronized (gate) {
            return isLive() ? bookie.explicitLacRejection(request)
                    : SegmentBookieControlLog.NormalRejection.UNAVAILABLE;
        }
    }

    @Override
    public SegmentBookieControlLog.NormalRejection submitProfileLac(ProfileOperationCodec.WriteLac request,
            SegmentBookieControlDriver.LacCompletion completion) {
        synchronized (gate) {
            var rejection = profileLacRejection(request);
            if (rejection != null) {
                return rejection;
            }
            return controls.submitExplicitLac(request, completion)
                    ? null : SegmentBookieControlLog.NormalRejection.UNAVAILABLE;
        }
    }

    @Override
    public boolean profileReadVisible(ProfileLedgerContext context, long entryId) {
        synchronized (gate) {
            return isLive() && bookie.networkReadable(context, entryId);
        }
    }

    @Override
    public boolean submitLacRead(ProfileLedgerContext context, SegmentPointRead.ReadRequest request) {
        synchronized (gate) {
            int shard = shard(context);
            return accepts(shard) && reads[shard].submitLac(context, request);
        }
    }

    @Override
    public boolean submitLatestRead(ProfileLedgerContext context, SegmentPointRead.ReadRequest request) {
        synchronized (gate) {
            int shard = shard(context);
            return accepts(shard) && reads[shard].submitLatest(context, request);
        }
    }

    boolean submitNormal(ProfileLedgerContext context, byte[] credential, ByteBuf entry,
            SegmentDataPhysicalDriver.NormalRequest request) throws IOException {
        synchronized (gate) {
            int shard = shard(context);
            return accepts(shard) && IsolatedSegmentStorage.submitLocalNormal(execution, bookie, writes[shard],
                    context, credential, entry, request);
        }
    }

    boolean submitRecovery(ProfileOperationCodec.AddRecovery request,
            SegmentDataPhysicalDriver.RecoveryRequest response) throws IOException {
        synchronized (gate) {
            Objects.requireNonNull(response, "response");
            int shard = shard(request.context());
            if (!accepts(shard)) {
                return false;
            }
            var admission = bookie.admitRecovery(request).orElse(null);
            if (admission == null) {
                return false;
            }
            try {
                return writes[shard].submitRecovery(admission, response);
            } catch (IOException | RuntimeException | Error failure) {
                admission.releaseUnclaimed();
                throw failure;
            }
        }
    }

    @Override
    public boolean submitRead(ProfileLedgerContext context, long entryId, SegmentPointRead.ReadRequest request) {
        synchronized (gate) {
            int shard = shard(context);
            return accepts(shard) && reads[shard].submit(context, entryId, request);
        }
    }

    boolean reclaimAllocation(int arena, UUID operation, long allocationId,
            IsolatedSegmentStorage.FreeRequest request) {
        synchronized (gate) {
            Member member = members.get(arena);
            if (maintenancePausesAdmission() || !isLive() || freeing || bookie.rotationRequired()
                    || member.arena.rotationRequired()) {
                return false;
            }
            return submitFree(member, Objects.requireNonNull(operation), allocationId, Objects.requireNonNull(request),
                    () -> {
                        synchronized (gate) {
                            freeing = false;
                        }
                    });
        }
    }

    private boolean submitFree(Member member, UUID operation, long allocationId,
            IsolatedSegmentStorage.FreeRequest request, Runnable finished) {
        var free = new IsolatedSegmentStorage.FreeOperation(operation, allocationId, request,
                execution, member.arena, member.files, bookie, member.allocator, finished);
        freeing = true;
        try {
            if (execution.owner(0).submit(0, free)) {
                return true;
            }
        } catch (RuntimeException | Error failure) {
            freeing = false;
            throw failure;
        }
        freeing = false;
        return false;
    }

    boolean close(Duration timeout) throws IOException, InterruptedException {
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("Positive manifest drain timeout required");
        }
        long nanos = timeout.toNanos();
        var group = execution;
        if (group != null && group.onOwnerThread()) {
            throw new IllegalStateException("Manifest drain requires an external thread");
        }
        SegmentManifestColdPublication publication;
        ZKProfileReservationStore.ManifestAdmissionMutation admission;
        synchronized (gate) {
            accepting = false;
            stopping = true;
            clearMaintenanceDrain();
            gate.notifyAll();
            publication = coldPublication;
            admission = manifestAdmissionMutation;
            var active = execution;
            if (active != null) {
                active.stopAdmission();
            }
        }
        if (publication != null) {
            publication.retire();
            if (!publication.drained()) {
                return false;
            }
        }
        synchronized (lifecycle) {
            synchronized (gate) {
                if (preparedReadInCall || writerConsumptionInCall || writerBindingInCall) {
                    return false;
                }
                preparedManifestReads = null;
                writerActivation = null;
            }
            if (observingAccess || observingRecoveryDependencies) {
                return false;
            }
            if (accessProbe != null) {
                if (!accessProbe.closeWhenDrained()) {
                    return false;
                }
                // Its terminal exchange is gone even if the independent native callback is still draining.
                accessProbe = null;
            }
            if (admission != null && !admission.stopAndDrained()) {
                return false;
            }
            if (!cleanupAttempted) {
                if (!drainExecution(nanos)) {
                    return false;
                }
                synchronized (gate) {
                    if (manifestCompaction != null || physicalDelete != null) {
                        return false;
                    }
                }
                for (Member member : members) {
                    closeMember(member);
                }
                closeBookie();
                cleanupAttempted = true;
                if (cleanupFailure == null) {
                    Arrays.fill(writes, null);
                    Arrays.fill(reads, null);
                    Arrays.fill(hot, null);
                    execution = null;
                    controls = null;
                    bookie = null;
                    onlineHistory = null;
                    bookieRotationBlock = null;
                    bookieGuard = null;
                    for (Member member : members) {
                        member.files = null;
                        member.pendingIndexFlush = null;
                        member.index = null;
                        member.arena = null;
                        member.allocator = null;
                        member.controlGuard = null;
                        member.dataGuard = null;
                    }
                    closeResource(dataCredit);
                    closeResource(controlCredit);
                    closeResource(writerConsumptionCredit);
                    synchronized (gate) {
                        manifestWritersBound = false;
                    }
                }
            }
            if (cleanupFailure != null) {
                throw cleanupFailure;
            }
            if (manifestWriterEndFailure != null) {
                throw manifestWriterEndFailure;
            }
            return true;
        }
    }

    private boolean drainExecution(long nanos) throws IOException, InterruptedException {
        if (execution == null) {
            return true;
        }
        try {
            if (!execution.shutdown(Duration.ofNanos(nanos))) {
                return false;
            }
        } catch (IOException failure) {
            if (!execution.terminated() || execution.inputs().usedBytes() != 0) {
                throw failure;
            }
            retainFailure(failure);
        }
        for (SegmentHotDirectory directory : hot) {
            if (directory != null) {
                directory.retireClosedState(execution);
            }
        }
        return true;
    }

    private void closeMember(Member member) throws InterruptedException {
        if (member.files != null) {
            try {
                member.files.close();
            } catch (IsolatedSegmentFiles.ManifestWriterEndException unconfirmed) {
                if (manifestWriterEndFailure == null) {
                    manifestWriterEndFailure = unconfirmed;
                } else {
                    manifestWriterEndFailure.addSuppressed(unconfirmed);
                }
            } catch (Exception failure) {
                retainFailure(failure);
            }
        }
        if (member.files != null && !member.files.closedForDrain()) {
            return;
        }
        boolean indexClosed = closeResource(member.index);
        boolean arenaClosed = closeResource(member.arena);
        boolean filesClosed = closeFiles(member.owned);
        if (indexClosed && arenaClosed && filesClosed) {
            closeResource(member.controlGuard);
            closeResource(member.dataGuard);
            if (member.files != null) {
                member.files.retireClosedInventory();
            }
        }
    }

    private void closeBookie() throws InterruptedException {
        if (bookie != null && !closeResource(bookie::retireOwned)) {
            return;
        }
        if (closeFiles(bookieFiles)) {
            closeResource(bookieGuard);
            if (bookie != null) {
                bookie.releaseClosedState();
            }
        }
    }

    private boolean closeFiles(SegmentOwnedFiles files) throws InterruptedException {
        var result = files.drain();
        if (!result.drained()) {
            retainFailure(new IOException("Manifest native file release is unresolved", result.closeFailure()));
        }
        return result.drained();
    }

    private boolean closeResource(AutoCloseable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception failure) {
                retainFailure(failure);
                return false;
            }
        }
        return true;
    }

    private void retainFailure(Throwable failure) {
        if (cleanupFailure == null) {
            cleanupFailure = new IOException("Manifest storage cleanup failed", failure);
        } else if (failure != cleanupFailure && failure != cleanupFailure.getCause()) {
            cleanupFailure.addSuppressed(failure);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            if (!close(Duration.ofSeconds(5))) {
                throw new IOException("Manifest storage is still draining");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Manifest storage drain interrupted", interrupted);
        }
    }
}
