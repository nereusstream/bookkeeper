/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.bookkeeper.bookie.storage.segment;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import javax.crypto.SecretKey;
import org.apache.bookkeeper.common.profile.ProfileDescriptorValidator;
import org.apache.bookkeeper.common.profile.startup.StorageIncarnation;
import org.apache.bookkeeper.common.profile.wire.ProfileLedgerContext;
import org.apache.bookkeeper.discover.profile.ProfileClosedReconstruction;
import org.apache.bookkeeper.discover.profile.ZKProfileReservationStore;
import org.apache.bookkeeper.net.BookieId;

/** Offline experimental file observation. Does not sync, repair, accept a restore or open service authority. */
public final class SegmentStorageInspector {
    private SegmentStorageInspector() { }

    /** Run with bin/bookkeeper, the fully qualified class name, the directory and a control-log byte limit. */
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Expected storage directory and maximum control-log bytes");
        }
        Map<String, Object> observation = inspect(Path.of(args[0]), Long.parseLong(args[1]));
        System.out.println(new ObjectMapper().writeValueAsString(observation));
    }

    record RecoveryDependencies(SegmentFileHeader identity, SegmentArenaControlLog.RecoveryDependencies arena,
                                SegmentBookieControlLog.RecoveryDependencies bookie) { }

    @FunctionalInterface
    interface DependencyObserver<T> {
        T observe(RecoveryDependencies dependencies) throws Exception;
    }

    static final class RecoveryRowLimitException extends IOException {
        RecoveryRowLimitException(String owner, int maximum, int counted, long requested) {
            super(owner + " recovery dependency observation exceeds its row limit (configured limit=" + maximum
                    + ", rows already counted=" + counted + ", rows required by this charge=" + requested
                    + ", observed lower bound=" + (counted + requested) + "). Later charges may increase the total.");
        }
    }

    static final class RecoveryRows {
        private final int maximum;
        private int remaining;

        RecoveryRows(int maximum) {
            if (maximum < 1 || maximum > 65536) {
                throw new IllegalArgumentException("Recovery dependency observation requires bounded rows");
            }
            this.maximum = maximum;
            remaining = maximum;
        }

        void charge(long rows, String owner) throws IOException {
            if (rows > remaining) {
                throw new RecoveryRowLimitException(owner, maximum, maximum - remaining, rows);
            }
            remaining -= (int) rows;
        }

        int remaining() {
            return remaining;
        }
    }

    @FunctionalInterface
    interface LockedScope<T> {
        T run(Path scope, SegmentDataFileLock data, SegmentDataFileLock arena, SegmentDataFileLock bookie,
                List<Path> locks) throws Exception;
    }

    static void requireClosedReconstructionScope(RecoveryDependencies dependencies,
            List<? extends ZKProfileReservationStore.ClosedReconstructionProof> members) throws IOException {
        var arena = dependencies.arena();
        var bookie = dependencies.bookie();
        long nonempty = members == null ? 0 : members.stream()
                .filter(ZKProfileReservationStore.ClosedReconstructionSelf.class::isInstance).count();
        if (!arena.cut().sessionOpen() || arena.grants().isEmpty()
                || !arena.reconstructionCapacity()
                || !arena.cut().recordedQuarantineFiles().isEmpty()) {
            throw new IOException("Original scope has unsupported CLOSED reconstruction dependencies");
        }
        requireClosedBookieHistory(bookie);
        requireClosedBookieCohort(bookie, members == null ? 0 : members.size(), nonempty);
        requireReconstructionMode(dependencies, arena.mode());
        var remaining = new HashMap<ProfileLedgerContext, SegmentBookieControlLog.ObservedLedger>();
        for (var local : bookie.ledgers()) {
            remaining.put(local.context(), local);
        }
        for (var proof : members) {
            requireClosedBookieMember(remaining.remove(proof.ledger()), proof);
        }
    }

    static void requireClosedBookieHistory(SegmentBookieControlLog.RecoveryDependencies bookie) throws IOException {
        if (bookie.classicHistory() || !bookie.tombstones().isEmpty() || bookie.deleteApplied() != null
                || bookie.deleteHandoff() || bookie.deleteEffective()) {
            throw new IOException("Original Bookie has unsupported CLOSED reconstruction history");
        }
    }

    static void requireClosedBookieCohort(SegmentBookieControlLog.RecoveryDependencies bookie,
            int members, long nonempty) throws IOException {
        if (nonempty == 0 || bookie.ledgers().size() != members || bookie.appliedRecoveryGrants() != nonempty) {
            throw new IOException("Original Bookie has an incomplete CLOSED cohort or additional recovery grants");
        }
    }

    static void requireClosedBookieMember(SegmentBookieControlLog.ObservedLedger local,
            ZKProfileReservationStore.ClosedReconstructionProof proof) throws IOException {
        if (proof instanceof ZKProfileReservationStore.ClosedReconstructionSelf self) {
            requireClosedReconstructionMember(local, self);
        } else {
            requireEmptyReconstructionMember(local, (ZKProfileReservationStore.ClosedReconstructionEmpty) proof);
        }
    }

    static void requireReconstructionMode(RecoveryDependencies dependencies,
            ProfileClosedReconstruction.HistoryMode mode)
            throws IOException {
        requireReconstructionMode(dependencies.arena(), dependencies.bookie().observedSequence(), mode);
    }

    static void requireReconstructionMode(SegmentArenaControlLog.RecoveryDependencies arena, long bookieCut,
            ProfileClosedReconstruction.HistoryMode mode) throws IOException {
        arena.history().requireMode(mode, bookieCut,
                !arena.selections().isEmpty(), arena.retiredSlots().size(), arena.currentReused(), arena.tails());
    }

    static void requireEmptyReconstructionMember(SegmentBookieControlLog.ObservedLedger local,
            ZKProfileReservationStore.ClosedReconstructionEmpty empty) throws IOException {
        var target = empty.target();
        var initial = empty.initial().page();
        if (local == null || !local.fenced() || local.normalActive() || !Objects.equals(local.terminalPrefix(), -1L)
                || local.installGeneration() != initial.installs().get(target.member()).localInstallGeneration()
                || local.activationGeneration() != initial.controlGeneration()
                || !local.recoveryGrants().isEmpty() || local.terminalBoundaries().size() != 1) {
            throw new IOException("Original EMPTY Bookie state lacks its grantless terminal result");
        }
        var terminal = local.terminalBoundaries().get(0);
        if (terminal.sequence() < 0 || !terminal.scope().equals(target.scope())
                || !terminal.binding().equals(target.terminal())) {
            throw new IOException("Original EMPTY terminal result differs from its exact native close");
        }
    }

    private static void requireClosedReconstructionMember(SegmentBookieControlLog.ObservedLedger local,
            ZKProfileReservationStore.ClosedReconstructionSelf self) throws IOException {
        var intent = self.repair().intent();
        if (local == null || !local.fenced() || local.normalActive()
                || !Objects.equals(local.terminalPrefix(), intent.range().lastEntryId())
                || local.recoveryGrants().size() != 1) {
            throw new IOException("Original Bookie has another ledger, grant or terminal boundary");
        }
        var grant = local.recoveryGrants().get(0);
        if (!grant.committedReadable() || !grant.scope().equals(intent.grantScope())
                || !grant.intentId().equals(HexFormat.of().formatHex(intent.intentId()))
                || grant.intentGeneration() != intent.intentGeneration()
                || grant.grantGeneration() != intent.grantGeneration() || grant.grantSequence() < 0
                || grant.terminalSequence() <= grant.grantSequence()
                || !self.closeScope().equals(grant.terminalScope())) {
            throw new IOException("Original Bookie recovery grant and terminal result differ from current native SELF");
        }
    }

    /**
     * Observe the original single-Arena control scope without recovery barriers. The observer must finish using
     * its evidence before returning. No control owner, descriptor or write authority is exposed.
     */
    static <T> T withRecoveryDependencies(IsolatedSegmentConfig config, SegmentFileHeader identity,
            long maximumControlBytes, int maximumRows, SecretKey key, ProfileDescriptorValidator validator,
            DependencyObserver<T> observer) throws Exception {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(validator, "validator");
        Objects.requireNonNull(observer, "observer");
        return withRecoveryLocks(config, identity, (scope, data, arena, bookie, locks) -> {
            var before = readRecoveryDependencies(config, identity, maximumControlBytes, maximumRows,
                    key, validator, arena, bookie, locks);
            T result = observer.observe(before);
            data.requireHeld(scope.resolve("isolated.lock"));
            if (!before.equals(readRecoveryDependencies(config, identity, maximumControlBytes, maximumRows,
                    key, validator, arena, bookie, locks))) {
                throw new IOException("Recovery control dependencies changed during observation");
            }
            return result;
        });
    }

    static <T> T withRecoveryLocks(IsolatedSegmentConfig config, SegmentFileHeader identity, LockedScope<T> action)
            throws Exception {
        if (identity.manifest() != null) {
            throw new IOException("Recovery dependency observation requires an isolated single-Arena scope");
        }
        if (Files.isSymbolicLink(config.directory())) {
            throw new IOException("Recovery dependency observation requires the original canonical scope");
        }
        Path scope = config.directory().toRealPath();
        Path dataPath = scope.resolve("isolated.lock");
        Path arenaPath = scope.resolve("arena-control.lock");
        Path bookiePath = scope.resolve("bookie-control.lock");
        if (Files.isSameFile(dataPath, arenaPath) || Files.isSameFile(dataPath, bookiePath)
                || Files.isSameFile(arenaPath, bookiePath)) {
            throw new IOException("Recovery control locks must identify different files");
        }
        try (var data = SegmentDataFileLock.open(scope);
                var arena = SegmentDataFileLock.openExistingControl(arenaPath);
                var bookie = SegmentDataFileLock.openExistingControl(bookiePath)) {
            var locks = List.of(dataPath, arenaPath, bookiePath);
            data.requireHeld(dataPath);
            return action.run(scope, data, arena, bookie, locks);
        }
    }

    static RecoveryDependencies readRecoveryDependencies(IsolatedSegmentConfig config,
            SegmentFileHeader identity, long maximumControlBytes, int maximumRows, SecretKey key,
            ProfileDescriptorValidator validator, SegmentDataFileLock arena, SegmentDataFileLock bookie,
            List<Path> locks) throws Exception {
        return readRecoveryDependencies(config, identity, maximumControlBytes, maximumRows, key, validator,
                arena, bookie, locks, List.of());
    }

    // READY recovery can supply the already verified retained path for an in-flight DATA rename.
    static RecoveryDependencies readRecoveryDependencies(IsolatedSegmentConfig config,
            SegmentFileHeader identity, long maximumControlBytes, int maximumRows, SecretKey key,
            ProfileDescriptorValidator validator, SegmentDataFileLock arena, SegmentDataFileLock bookie,
            List<Path> locks, List<Path> readyDataPaths) throws Exception {
        if (maximumControlBytes < 6144 || maximumRows < 1 || maximumRows > 65536) {
            throw new IllegalArgumentException("Recovery dependency observation requires bounded control and rows");
        }
        var files = new SegmentOwnedFiles(locks);
        try (AutoCloseable cleanup = () -> {
            var result = files.drain();
            if (!result.drained()) {
                throw new IOException("Recovery control readers did not drain", result.closeFailure());
            }
        }) {
            var arenaDependencies = SegmentArenaControlLog.inspectRecoveryDependencies(config, identity,
                    maximumControlBytes, new RecoveryRows(maximumRows), arena, files, readyDataPaths);
            var bookieDependencies = SegmentBookieControlLog.inspectRecoveryDependencies(config, identity,
                    maximumControlBytes, key, validator, new RecoveryRows(maximumRows), bookie, files,
                    readyDataPaths);
            return new RecoveryDependencies(identity, arenaDependencies, bookieDependencies);
        }
    }

    static Map<String, Object> inspect(Path directory, long maxControlBytes) throws IOException {
        Path scope = directory.toAbsolutePath().normalize();
        if (Files.isSymbolicLink(scope)) {
            throw new IOException("Inspection directory cannot be a symlink");
        }
        // The lock files need write permission for exclusive locking; none is created or written.
        try (SegmentDataFileLock data = SegmentDataFileLock.open(scope);
                SegmentDataFileLock bookie = SegmentDataFileLock.openExistingControl(
                        scope.resolve("bookie-control.lock"))) {
            ByteBuffer header = ByteBuffer.allocate(4096);
            try (FileChannel file = SegmentOwnedFiles.openRegularReadOnly(null, scope.resolve("data-0"))) {
                SegmentFileIo.readFully(file, header, 0);
            }
            header.clear();
            // Derive a diagnostic scope, then validate it with the original immutable-header codec.
            int bookieBytes = header.getInt(120);
            if (bookieBytes < 1 || bookieBytes > 255) {
                throw new IOException("Invalid identity BookieId length");
            }
            byte[] incarnation = new byte[StorageIncarnation.LENGTH];
            header.get(16, incarnation);
            byte[] bookieId = new byte[bookieBytes];
            header.get(124, bookieId);
            SegmentFileHeader identity;
            IsolatedSegmentConfig config;
            try {
                identity = new SegmentFileHeader(new StorageIncarnation(incarnation),
                        new UUID(header.getLong(32), header.getLong(40)),
                        BookieId.parse(new String(bookieId, StandardCharsets.UTF_8)));
                config = new IsolatedSegmentConfig(scope, 1, header.getInt(92), header.getInt(88),
                        header.getLong(96), 4096, 1, 1, "FILE_CHANNEL", "OFF", "SYSTEM", "PARK");
            } catch (IllegalArgumentException | ArithmeticException invalid) {
                throw new IOException("Invalid observed storage identity or geometry", invalid);
            }
            identity.validate(header, config, 0);
            SegmentArenaControlLog.Inspection arena = SegmentArenaControlLog.inspect(config, identity, maxControlBytes);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("schemaVersion", 1);
            result.put("scope", "EXPERIMENTAL_OFFLINE_FILE_OBSERVATION");
            result.put("directory", scope.toString());
            result.put("authority", false);
            result.put("writable", false);
            result.put("recoverySyncExecuted", false);
            result.put("currentMetadataAuthorityChecked", false);
            result.put("bookieControlBodyChecked", false);
            result.put("dataBodyChecked", false);
            result.put("maximumControlLogBytes", maxControlBytes);
            result.put("observedIdentity", Map.of("bookieId", identity.bookieId().toString(),
                    "storageIncarnation", identity.incarnation().toString(), "arenaId", identity.arenaId().toString()));
            result.put("observedGeometry", Map.of("dataFiles", config.dataFiles(),
                    "logicalShards", config.logicalShards(), "bytesPerFile", config.bytesPerFile()));
            result.put("observedArena", arena);
            return result;
        }
    }
}
