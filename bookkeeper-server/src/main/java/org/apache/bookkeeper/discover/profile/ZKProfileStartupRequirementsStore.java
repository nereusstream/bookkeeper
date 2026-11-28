/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance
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
package org.apache.bookkeeper.discover.profile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.common.profile.startup.BookieCompatibilityFact;
import org.apache.bookkeeper.common.profile.startup.ProfileReadinessRecord;
import org.apache.bookkeeper.common.profile.startup.RequiredDeviceManifest;
import org.apache.bookkeeper.common.profile.startup.StartupReadinessInput;
import org.apache.bookkeeper.discover.BookieRouteBinding;
import org.apache.bookkeeper.net.BookieId;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException.Code;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.common.PathUtils;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Id;

/** Immutable initial requirements in an explicitly provisioned namespace; not an old-binary/OS credential fence. */
public final class ZKProfileStartupRequirementsStore {
    public enum Status { FOUND, NOT_FOUND, UNAVAILABLE, CORRUPT }
    public enum ProvisionStatus { APPLIED, ALREADY_APPLIED, CONFLICT, UNAVAILABLE, RESPONSE_LOST }
    public record ReadResult(Status status, Optional<Observation> observation) { }

    /** Fresh native values, not an adoptable session or a readiness observation. */
    public record ClassicBootstrapSnapshot(BookieRouteBinding.Observation nativeBinding,
            BookieCompatibilityFact commissionedCompatibility, RequiredDeviceManifest requiredDevices,
            SourceIdentity requirementsSource) { }

    public record ClassicBootstrapDrain(boolean drained, int pendingCallbacks, Throwable firstReadFailure) { }

    /** Borrowed sources for one explicit offline owner. Never closes the client or the requirements store. */
    public final class ClassicBootstrapSources {
        @FunctionalInterface
        private interface SourceOperation {
            ClassicBootstrapSnapshot run(long deadline) throws IOException, InterruptedException, TimeoutException;
        }

        private final ZKBookieRouteBindingStore nativeBindings;
        private final BookieId bookie;
        private final String writablePath;
        private final String readonlyPath;
        private final long readTimeoutNanos;
        private final ProfileZKReadClient.Pending pending = new ProfileZKReadClient.Pending();
        private final ProfileZKReadClient reader = new ProfileZKReadClient(zk, pending);
        private Thread readingThread;
        private boolean closing;
        private boolean completionAttempted;
        private Throwable firstReadFailure;

        private ClassicBootstrapSources(ZKBookieRouteBindingStore nativeBindings, String ledgersRoot,
                BookieId bookie, Duration timeout) {
            this.nativeBindings = Objects.requireNonNull(nativeBindings, "nativeBindings");
            this.bookie = Objects.requireNonNull(bookie, "bookie");
            nativeBindings.requireSourceClient(zk, ledgersRoot);
            path(bookie.toString());
            String prefix = ledgersRoot.equals("/") ? "" : ledgersRoot;
            writablePath = prefix + "/available/" + bookie;
            readonlyPath = prefix + "/available/readonly/" + bookie;
            PathUtils.validatePath(writablePath);
            PathUtils.validatePath(readonlyPath);
            if (timeout.isNegative() || timeout.isZero() || timeout.compareTo(Duration.ofMinutes(1)) > 0) {
                throw new IllegalArgumentException("Bounded Classic bootstrap read timeout required");
            }
            readTimeoutNanos = timeout.toNanos();
        }

        /** Each use rereads the original native sources. */
        public synchronized ClassicBootstrapSnapshot read() throws IOException {
            return observe(this::readSnapshot);
        }

        /** One conditional native completion. The enclosing owner supplies its actual retained local seal. */
        public synchronized ClassicBootstrapSnapshot completePrepared(ClassicBootstrapSnapshot prepared,
                BookieRouteBinding.BootstrapSeal seal) throws IOException {
            Objects.requireNonNull(prepared, "verified PREPARED source");
            Objects.requireNonNull(seal, "actual control seal");
            var expected = prepared.nativeBinding();
            if (completionAttempted || expected.binding().phase() != BookieRouteBinding.Phase.PREPARED
                    || !expected.binding().bookieId().equals(bookie)) {
                throw new IOException("Native completion requires one original PREPARED source");
            }
            return observe(deadline -> {
                completionAttempted = true;
                if (!prepared.equals(readSnapshot(deadline))) {
                    throw new IOException("Classic bootstrap sources changed before native completion");
                }
                var completed = nativeBindings.complete(expected, seal, deadline, reader);
                if (completed.status() != BookieRouteBinding.WriteStatus.APPLIED
                        && completed.status() != BookieRouteBinding.WriteStatus.ALREADY_APPLIED) {
                    throw new IOException("Classic bootstrap native completion: " + completed.status()
                            + ": " + completed.detail());
                }
                var confirmed = readSnapshot(deadline);
                if (!confirmed.equals(new ClassicBootstrapSnapshot(completed.observation().orElseThrow(),
                        prepared.commissionedCompatibility(), prepared.requiredDevices(),
                        prepared.requirementsSource()))) {
                    throw new IOException("Classic bootstrap sources changed during native completion");
                }
                return confirmed;
            });
        }

        private ClassicBootstrapSnapshot observe(SourceOperation operation) throws IOException {
            if (closing || firstReadFailure != null || readingThread != null) {
                throw new IOException("Classic bootstrap sources are closing or failed", firstReadFailure);
            }
            readingThread = Thread.currentThread();
            try {
                return operation.run(System.nanoTime() + readTimeoutNanos);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                var failure = new IOException("Classic bootstrap requirements read interrupted", interrupted);
                firstReadFailure = failure;
                throw failure;
            } catch (TimeoutException unavailable) {
                var failure = new IOException("Classic bootstrap source deadline elapsed", unavailable);
                firstReadFailure = failure;
                throw failure;
            } catch (IOException | RuntimeException | Error failure) {
                firstReadFailure = failure;
                throw failure;
            } finally {
                readingThread = null;
            }
        }

        private ClassicBootstrapSnapshot readSnapshot(long deadline)
                throws IOException, InterruptedException, TimeoutException {
            var nativeRead = nativeBindings.read(bookie, deadline, reader);
            if (nativeRead.status() != BookieRouteBinding.ReadStatus.FOUND) {
                throw new IOException("Classic bootstrap native source: " + nativeRead.status()
                        + ": " + nativeRead.detail());
            }
            var original = snapshot(bookie.toString(), deadline, reader, false);
            if (original == null) {
                throw new IOException("Commissioned Classic bootstrap requirements are missing");
            }
            var observation = nativeRead.observation().orElseThrow();
            var binding = observation.binding();
            var commissioned = original.commissionedCompatibility();
            if (!commissioned.storageIncarnation().equals(binding.incarnation())
                    || !commissioned.deviceManifestIdentity().equals(binding.manifest())) {
                throw new IOException("Commissioned requirements differ from the native bootstrap scope");
            }
            for (String registration : List.of(writablePath, readonlyPath)) {
                var observed = reader.exists(registration, deadline);
                if (observed.code() != Code.NONODE.intValue()) {
                    throw new IOException(observed.code() == Code.OK.intValue()
                            ? "Classic bootstrap still has a Bookie registration"
                            : "Classic bootstrap registration absence is unavailable");
                }
            }
            return new ClassicBootstrapSnapshot(observation, commissioned, original.requiredDevices(),
                    original.sourceIdentity());
        }

        /** Stop new reads after the actual reader returns; abandoned callbacks retain the borrowed sources. */
        public synchronized ClassicBootstrapDrain closeAndDrain() {
            if (readingThread == Thread.currentThread()) {
                throw new IllegalStateException("Classic bootstrap source reader cannot drain itself");
            }
            closing = true;
            int remaining = pending.stop();
            return new ClassicBootstrapDrain(remaining == 0, remaining, firstReadFailure);
        }
    }

    /** Value for external proof matching, never authority by construction. Includes the original native birth. */
    public record SourceIdentity(String nodePath, UUID birthId, long birthZxid, long modifiedZxid,
                                 int version, byte[] sha256) {
        public SourceIdentity {
            PathUtils.validatePath(nodePath);
            Objects.requireNonNull(birthId, "birthId");
            sha256 = sha256.clone();
            if (nodePath.equals("/") || birthId.equals(new UUID(0, 0)) || birthZxid <= 0 || modifiedZxid != birthZxid
                    || version != 0 || sha256.length != 32) {
                throw new IllegalArgumentException("Invalid immutable requirements source identity");
            }
        }

        @Override
        public byte[] sha256() {
            return sha256.clone();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof SourceIdentity identity && nodePath.equals(identity.nodePath)
                    && birthId.equals(identity.birthId)
                    && birthZxid == identity.birthZxid && modifiedZxid == identity.modifiedZxid
                    && version == identity.version && Arrays.equals(sha256, identity.sha256);
        }

        @Override
        public int hashCode() {
            return Objects.hash(nodePath, birthId, birthZxid, modifiedZxid, version, Arrays.hashCode(sha256));
        }
    }

    /** Only this store's verified persistent bytes can create an observation. */
    public final class Observation {
        private final ProfileStartupRequirementsCodec.Envelope envelope;
        private final BookieCompatibilityFact effectiveCompatibility;
        private final long birthZxid;
        private final long modifiedZxid;
        private final SourceIdentity sourceIdentity;

        private Observation(ProfileStartupRequirementsCodec.Envelope envelope,
                BookieCompatibilityFact effectiveCompatibility,
                long birthZxid, long modifiedZxid, int version, byte[] nativeBytes) {
            this.envelope = envelope;
            this.effectiveCompatibility = effectiveCompatibility;
            this.birthZxid = birthZxid;
            this.modifiedZxid = modifiedZxid;
            sourceIdentity = new SourceIdentity(path(envelope.compatibility().bookieId()), envelope.birth(),
                    birthZxid, modifiedZxid, version, digest(nativeBytes));
        }

        private ZKProfileStartupRequirementsStore owner() {
            return ZKProfileStartupRequirementsStore.this;
        }

        public BookieCompatibilityFact compatibility() {
            return effectiveCompatibility;
        }
        public RequiredDeviceManifest requiredDevices() {
            return envelope.devices();
        }

        public boolean isManifestSource() {
            return envelope.schema() == ProfileStartupRequirementsCodec.FIXED_MANIFEST;
        }

        /** Exact commissioned node bytes, before any current native delete-assignment overlay. */
        public SourceIdentity sourceIdentity() {
            return sourceIdentity;
        }

        /** Original commissioned generations, independent of the current native assignment overlay. */
        public BookieCompatibilityFact commissionedCompatibility() {
            return envelope.compatibility();
        }

        /** Actual graph replaces recovery/device observations later; scope/credential proof is external. */
        public StartupReadinessInput applyTo(StartupReadinessInput requested) {
            if (isManifestSource()) {
                throw new IllegalArgumentException("Fixed manifest requirements have no startup publication adapter");
            }
            return new StartupReadinessInput(compatibility(), requiredDevices(), requested.recoveryFacts(),
                    requested.newScopeFallback(), requested.rollbackSafetyFacts(),
                    requested.targetReadinessGeneration(),
                    requested.capabilityGeneration(), requested.runtimeReaderVersion(),
                    requested.runtimeWriterVersion(),
                    requested.supportedMandatoryFeatures(), requested.profileEndpoint(), requested.capabilityHints());
        }
    }

    private final ZooKeeper zk;
    private final ProfileZKReadClient reads;
    private final String root;
    private final List<ACL> acls;
    private final List<ACL> markerAcls;
    private final long timeoutNanos;
    private ZKProfileReservationStore deleteAssignments;
    private boolean observationStarted;

    public ZKProfileStartupRequirementsStore(ZooKeeper zk, String root, List<ACL> acls, Duration timeout) {
        this.zk = Objects.requireNonNull(zk, "zk");
        reads = new ProfileZKReadClient(zk);
        PathUtils.validatePath(root);
        if (root.equals("/") || acls.isEmpty() || timeout.isZero() || timeout.isNegative()
                || timeout.compareTo(Duration.ofMinutes(1)) > 0) {
            throw new IllegalArgumentException("Invalid initial startup namespace/ACLs/timeout");
        }
        this.root = root;
        this.acls = acls.stream().map(a -> new ACL(a.getPerms(), new Id(a.getId().getScheme(), a.getId().getId())))
                .toList();
        markerAcls = this.acls.stream().filter(a -> (a.getPerms() & org.apache.zookeeper.ZooDefs.Perms.READ) != 0)
                .map(a -> new ACL(org.apache.zookeeper.ZooDefs.Perms.READ,
                        new Id(a.getId().getScheme(), a.getId().getId()))).toList();
        if (markerAcls.isEmpty()) {
            throw new IllegalArgumentException("Startup birth marker requires reader ACL");
        }
        timeoutNanos = timeout.toNanos();
    }

    /** Heap-only native-manager bridge. The supplied client and native namespace must be the actual bound ones. */
    public ClassicBootstrapSources borrowClassicBootstrapSources(ZooKeeper nativeClient,
            ZKBookieRouteBindingStore nativeBindings, String ledgersRoot, BookieId bookie, Duration timeout) {
        if (zk != nativeClient) {
            throw new IllegalArgumentException("Classic bootstrap requirements/native client mismatch");
        }
        return new ClassicBootstrapSources(nativeBindings, ledgersRoot, bookie, timeout);
    }

    /** Bind the actual native assignment producer before consuming this immutable compatibility/device source. */
    public synchronized void bindDeleteAssignments(ZKProfileReservationStore reservations) {
        if (deleteAssignments != null || observationStarted) {
            throw new IllegalStateException("Delete assignment producer must be bound once before observation");
        }
        Objects.requireNonNull(reservations, "reservations").requireDeletePublisherClient(zk);
        deleteAssignments = reservations;
    }

    /** Explicit create-only provisioning. An existing missing/corrupt record is never overwritten or repaired. */
    public ProvisionStatus provision(BookieCompatibilityFact compatibility, RequiredDeviceManifest devices) {
        return provision(new ProfileStartupRequirementsCodec.Envelope(UUID.randomUUID(), compatibility, devices));
    }

    /** Explicit immutable source for a fixed manifest. Does not upgrade an existing requirements node. */
    public ProvisionStatus provisionManifest(BookieCompatibilityFact compatibility, RequiredDeviceManifest devices) {
        return provision(new ProfileStartupRequirementsCodec.Envelope(ProfileStartupRequirementsCodec.FIXED_MANIFEST,
                UUID.randomUUID(), compatibility, devices));
    }

    private ProvisionStatus provision(ProfileStartupRequirementsCodec.Envelope requested) {
        var compatibility = requested.compatibility();
        byte[] bytes = ProfileStartupRequirementsCodec.encode(requested);
        long deadline = System.nanoTime() + timeoutNanos;
        boolean submitted = false;
        try {
            var existing = snapshot(compatibility.bookieId(), deadline, reads,
                    requested.schema() == ProfileStartupRequirementsCodec.SINGLE_ARENA, requested.schema());
            if (existing != null) {
                return existing.envelope.compatibility().equals(compatibility)
                        && existing.requiredDevices().equals(requested.devices())
                        ? ProvisionStatus.ALREADY_APPLIED : ProvisionStatus.CONFLICT;
            }
            var envelope = ProfileStartupRequirementsCodec.decode(bytes);
            ProfileZKReadClient.requireTime(deadline);
            var reply = new CompletableFuture<Integer>();
            submitted = true;
            zk.multi(List.of(Op.create(path(compatibility.bookieId()), bytes, acls, CreateMode.PERSISTENT),
                    Op.create(marker(envelope), new byte[0], markerAcls, CreateMode.PERSISTENT)),
                    (code, ignored, context, results) -> reply.complete(code), null);
            int code = ProfileZKReadClient.await(reply, deadline);
            if (code == Code.OK.intValue()) {
                return ProvisionStatus.APPLIED;
            }
            if (code == Code.NODEEXISTS.intValue()) {
                return ProvisionStatus.CONFLICT;
            }
            return ZKProfileRegistrationStore.knownRejection(code)
                    ? ProvisionStatus.UNAVAILABLE : ProvisionStatus.RESPONSE_LOST;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return submitted ? ProvisionStatus.RESPONSE_LOST : ProvisionStatus.UNAVAILABLE;
        } catch (TimeoutException unavailable) {
            return submitted ? ProvisionStatus.RESPONSE_LOST : ProvisionStatus.UNAVAILABLE;
        } catch (IllegalArgumentException | IllegalStateException corrupt) {
            return ProvisionStatus.UNAVAILABLE;
        }
    }

    public ReadResult read(String bookieId) {
        return read(bookieId, ProfileStartupRequirementsCodec.SINGLE_ARENA);
    }

    /** Read an explicitly commissioned fixed manifest without offering the legacy publication bridge. */
    public ReadResult readManifest(String bookieId) {
        return read(bookieId, ProfileStartupRequirementsCodec.FIXED_MANIFEST);
    }

    private ReadResult read(String bookieId, int schema) {
        try {
            var observed = snapshot(bookieId, System.nanoTime() + timeoutNanos, reads, true, schema);
            return new ReadResult(observed == null ? Status.NOT_FOUND : Status.FOUND, Optional.ofNullable(observed));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new ReadResult(Status.UNAVAILABLE, Optional.empty());
        } catch (TimeoutException | IllegalStateException unavailable) {
            return new ReadResult(Status.UNAVAILABLE, Optional.empty());
        } catch (IllegalArgumentException corrupt) {
            return new ReadResult(Status.CORRUPT, Optional.empty());
        }
    }

    /** Recheck only the original immutable source. Retained replay separately verifies the native G1 head. */
    public boolean revalidateManifestSource(Observation expected, ZKProfileReservationStore reservations,
            long deadline) {
        return checkManifestSource(expected, reservations, deadline) == Status.FOUND;
    }

    /** Distinguish replacement/missing native authority from a transient cold read failure. */
    public Status checkManifestSource(Observation expected, ZKProfileReservationStore reservations, long deadline) {
        synchronized (this) {
            if (expected == null || expected.owner() != this || !expected.isManifestSource()
                    || deleteAssignments == null || deleteAssignments != reservations) {
                return Status.CORRUPT;
            }
        }
        try {
            var current = snapshot(expected.commissionedCompatibility().bookieId(), deadline, reads,
                    false, ProfileStartupRequirementsCodec.FIXED_MANIFEST);
            if (System.nanoTime() >= deadline) {
                return Status.UNAVAILABLE;
            }
            if (current == null) {
                return Status.NOT_FOUND;
            }
            return current.sourceIdentity().equals(expected.sourceIdentity())
                    && current.envelope.equals(expected.envelope)
                    ? Status.FOUND : Status.CORRUPT;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Status.UNAVAILABLE;
        } catch (TimeoutException | IllegalStateException unavailable) {
            return Status.UNAVAILABLE;
        } catch (IllegalArgumentException invalid) {
            return Status.CORRUPT;
        }
    }

    void requirePublisherClient(ZooKeeper client, Observation observed, String bookieId) {
        if (zk != client || observed == null || observed.isManifestSource()
                || !observed.compatibility().bookieId().equals(bookieId)) {
            throw new IllegalArgumentException("Startup requirement source/client/scope mismatch");
        }
        // Also rejects an observation constructed by another instance, including one sharing this client.
        if (observed.owner() != this) {
            throw new IllegalArgumentException("Startup observation belongs to another source");
        }
    }

    List<Op> publicationChecks(Observation expected, ProfileReadinessRecord readiness, long deadline)
            throws InterruptedException, TimeoutException {
        var current = snapshot(expected.compatibility().bookieId(), deadline);
        var checks = sourcePublicationChecks(expected, current, readiness);
        if (deleteAssignments != null) {
            checks.addAll(deleteAssignments.requiredDeleteAssignmentChecks(expected.compatibility(), deadline));
        }
        return List.copyOf(checks);
    }

    void requireManifestPublisherClient(ZooKeeper client, Observation observed, String bookieId,
            ZKProfileReservationStore reservations) {
        if (zk != client || observed == null || observed.owner() != this || !observed.isManifestSource()
                || !observed.compatibility().bookieId().equals(bookieId) || deleteAssignments != reservations
                || observed.compatibility().effectiveDeleteAssignmentGeneration().value() != 1) {
            throw new IllegalArgumentException("Fixed manifest startup source/client/scope mismatch");
        }
    }

    List<Op> manifestPublicationChecks(Observation expected, ProfileReadinessRecord readiness, long deadline)
            throws InterruptedException, TimeoutException {
        var current = snapshot(expected.compatibility().bookieId(), deadline, reads, false,
                ProfileStartupRequirementsCodec.FIXED_MANIFEST);
        return sourcePublicationChecks(expected, current, readiness);
    }

    List<Op> manifestWriterConsumptionChecks(Observation original, ZKProfileReservationStore reservations,
            long deadline) throws IOException {
        if (checkManifestSource(original, reservations, deadline) != Status.FOUND) {
            throw new IOException("Original fixed manifest startup requirements changed before consumption");
        }
        return sourceBirthChecks(original);
    }

    private List<Op> sourcePublicationChecks(Observation expected, Observation current,
            ProfileReadinessRecord readiness) {
        if (current == null || expected.owner() != this || !current.sourceIdentity().equals(expected.sourceIdentity())
                || !current.envelope.equals(expected.envelope)
                || !current.compatibility().equals(expected.compatibility())) {
            throw new IllegalStateException("Required startup source changed or disappeared");
        }
        var c = expected.compatibility();
        if (c.migrationState() != BookieCompatibilityFact.MigrationState.FORMAT_READY
                || !c.bookieId().equals(readiness.bookieId())
                || !c.storageIncarnation().equals(readiness.storageIncarnation())
                || c.activeEngine() != readiness.engine()
                || c.profileWireMajor() != readiness.protocolMajor()
                || c.profileWireMinor() != readiness.protocolMinor()
                || !c.localFormatGeneration().equals(readiness.localFormatGeneration())
                || !c.deviceManifestIdentity().equals(readiness.deviceManifestIdentity())
                || !c.deviceManifestGeneration().equals(readiness.deviceManifestGeneration())
                || !c.effectiveDeleteAssignmentGeneration().equals(readiness.effectiveAssignmentGeneration())
                || c.minimumReaderVersion() != readiness.minimumReaderVersion()
                || c.minimumWriterVersion() != readiness.minimumWriterVersion()) {
            throw new IllegalArgumentException("Readiness does not consume the required startup scope");
        }
        return sourceBirthChecks(expected);
    }

    private List<Op> sourceBirthChecks(Observation expected) {
        var checks = new java.util.ArrayList<Op>();
        checks.add(Op.check(marker(expected.envelope), 0));
        checks.add(Op.check(path(expected.commissionedCompatibility().bookieId()),
                expected.sourceIdentity().version()));
        return checks;
    }

    private Observation snapshot(String bookieId, long deadline) throws InterruptedException, TimeoutException {
        return snapshot(bookieId, deadline, reads, true);
    }

    private Observation snapshot(String bookieId, long deadline, ProfileZKReadClient reader,
            boolean effectiveAssignment)
            throws InterruptedException, TimeoutException {
        return snapshot(bookieId, deadline, reader, effectiveAssignment, ProfileStartupRequirementsCodec.SINGLE_ARENA);
    }

    private Observation snapshot(String bookieId, long deadline, ProfileZKReadClient reader,
            boolean effectiveAssignment, int schema) throws InterruptedException, TimeoutException {
        if (reader.sync(root, deadline) != Code.OK.intValue()) {
            throw new IllegalStateException("Startup requirement sync unavailable");
        }
        var node = reader.get(path(bookieId), deadline);
        if (node.code() == Code.NONODE.intValue()) {
            return null;
        }
        if (node.code() != Code.OK.intValue()) {
            throw new IllegalStateException("Startup requirement read unavailable");
        }
        var envelope = ProfileStartupRequirementsCodec.decode(node.bytes());
        if (envelope.schema() != schema) {
            throw new IllegalArgumentException("Startup requirement schema is outside this reader's scope");
        }
        var stat = node.stat();
        if (stat == null || stat.getVersion() != 0 || stat.getEphemeralOwner() != 0
                || !envelope.compatibility().bookieId().equals(bookieId)) {
            throw new IllegalArgumentException("Invalid immutable startup requirement node");
        }
        var anchor = reader.get(marker(envelope), deadline);
        if (anchor.code() != Code.OK.intValue()) {
            if (anchor.code() == Code.NONODE.intValue()) {
                throw new IllegalArgumentException("Required startup birth marker missing");
            }
            throw new IllegalStateException("Startup requirement anchor unavailable");
        }
        if (anchor.stat() == null || anchor.stat().getVersion() != 0 || anchor.stat().getEphemeralOwner() != 0
                || anchor.bytes() == null || anchor.bytes().length != 0
                || anchor.stat().getCzxid() != stat.getCzxid()) {
            throw new IllegalArgumentException("Invalid startup birth marker");
        }
        var c = envelope.compatibility();
        if (effectiveAssignment && deleteAssignments != null) {
            var target = new ProfileDeleteRecord.Target(c.bookieId(), c.storageIncarnation().value());
            var actual = schema == ProfileStartupRequirementsCodec.FIXED_MANIFEST
                    ? deleteAssignments.readDeleteHead(target, deadline) : deleteAssignments.readDeleteHead(target);
            if (actual.status() != org.apache.bookkeeper.common.profile.control.ProfileControlStore.ReadStatus.FOUND) {
                if (actual.status()
                        == org.apache.bookkeeper.common.profile.control.ProfileControlStore.ReadStatus.QUARANTINED) {
                    throw new IllegalArgumentException("Required native assignment is corrupt");
                }
                throw new IllegalStateException("Required native assignment is unavailable");
            }
            long generation = actual.head().assignmentGeneration();
            if (generation < c.effectiveDeleteAssignmentGeneration().value()) {
                throw new IllegalStateException("Native assignment has not reached its commissioned requirement");
            }
            c = new BookieCompatibilityFact(c.bookieId(), c.storageIncarnation(), c.activeEngine(),
                    c.profileWireMajor(), c.profileWireMinor(), c.descriptorHashSuite(), c.mandatoryLocalFeatures(),
                    c.deviceManifestIdentity(), c.deviceManifestGeneration(), c.localFormatGeneration(),
                    new org.apache.bookkeeper.common.profile.startup.Generation(generation),
                    c.minimumReaderVersion(), c.minimumWriterVersion(), c.migrationState(), c.migrationGeneration());
        }
        synchronized (this) {
            observationStarted = true;
        }
        return new Observation(envelope, c, stat.getCzxid(), stat.getMzxid(), stat.getVersion(), node.bytes());
    }

    private static byte[] digest(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("Requirements source digest is unavailable", unavailable);
        }
    }

    String path(String bookieId) {
        byte[] name = Objects.requireNonNull(bookieId, "bookieId").getBytes(StandardCharsets.UTF_8);
        if (name.length < 1 || name.length > BookieCompatibilityFact.MAX_BOOKIE_ID_BYTES
                || !bookieId.equals(new String(name, StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("Invalid startup Bookie identity");
        }
        return root + "/" + Base64.getUrlEncoder().withoutPadding().encodeToString(name);
    }

    private String marker(ProfileStartupRequirementsCodec.Envelope envelope) {
        return path(envelope.compatibility().bookieId()) + "/birth-" + envelope.birth();
    }
}
