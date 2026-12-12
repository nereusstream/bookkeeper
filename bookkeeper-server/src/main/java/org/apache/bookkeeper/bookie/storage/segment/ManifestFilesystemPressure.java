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

import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.bookkeeper.common.util.nativeio.NativeIO.FileIdentity;
import org.apache.bookkeeper.util.DiskChecker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Sampled foreground DATA gate for an adopted manifest service. */
final class ManifestFilesystemPressure {
    private static final Logger LOG = LoggerFactory.getLogger(ManifestFilesystemPressure.class);

    @FunctionalInterface
    interface SpaceReader {
        long usableBytes(FileStore store) throws IOException;
    }

    private record DeviceSpace(long total, long usable) {
        float used() {
            return 1f - (float) usable / (float) total;
        }
    }

    record BoundPath(Path path, boolean directory, FileIdentity identity) {
        static BoundPath bind(Path path, boolean directory) throws IOException {
            return new BoundPath(path, directory, SegmentOwnedFiles.pathIdentity(path, directory));
        }

        void requireCurrent() throws IOException {
            if (!identity.equals(SegmentOwnedFiles.pathIdentity(path, directory))) {
                throw new IOException("Manifest filesystem path changed: " + path);
            }
        }
    }

    record Journal(BoundPath root, Supplier<Path> active, long maintenanceBytes) {
        void requireCurrentDevice() throws IOException {
            Path path = active.get();
            if (!root.path().equals(path.getParent())
                    || SegmentOwnedFiles.pathIdentity(path, false).device() != root.identity().device()
                    || !path.equals(active.get())) {
                throw new IOException("Manifest active journal changed filesystem or generation: " + path);
            }
        }
    }

    record Scope(List<BoundPath> paths, List<Journal> journals, List<Set<Long>> shardDevices) {
        Scope {
            paths = List.copyOf(paths);
            journals = List.copyOf(journals);
            shardDevices = List.copyOf(shardDevices);
        }

        BoundPath directory(Path root) throws IOException {
            for (var bound : paths) {
                if (bound.directory() && bound.path().equals(root)) {
                    return bound;
                }
            }
            throw new IOException("Directory outside the original manifest filesystem scope: " + root);
        }

        Map<Long, Long> foregroundBudgets() {
            // A control rotation and a runtime index checkpoint cannot hold the same owner's gate together.
            var budgets = new HashMap<Long, Long>();
            for (var journal : journals) {
                if (journal.maintenanceBytes() > 0) {
                    budgets.merge(journal.root().identity().device(), journal.maintenanceBytes(), Math::max);
                }
            }
            return Map.copyOf(budgets);
        }

        Map<Long, DeviceSpace> sample(SpaceReader spaceReader) throws IOException {
            var devices = new LinkedHashMap<Long, BoundPath>();
            for (BoundPath path : paths) {
                path.requireCurrent();
                devices.putIfAbsent(path.identity().device(), path);
            }
            for (Journal journal : journals) {
                journal.requireCurrentDevice();
            }
            var usage = new HashMap<Long, DeviceSpace>();
            for (var device : devices.entrySet()) {
                var path = device.getValue();
                var store = Files.getFileStore(path.path());
                long total = store.getTotalSpace();
                long usable = spaceReader.usableBytes(store);
                path.requireCurrent();
                if (total <= 0 || usable < 0 || usable > total) {
                    throw new IOException("Invalid manifest filesystem capacity: " + path.path());
                }
                usage.put(device.getKey(), new DeviceSpace(total, usable));
            }
            return usage;
        }
    }

    @FunctionalInterface
    interface ScopeReader {
        Scope read() throws IOException;
    }

    record RotationMinimum(long device, long plannedBytes, long refusedAt) {
        RotationMinimum(SegmentControlRotation.SpaceRefusal refusal) {
            this(refusal.device, refusal.plannedBytes, refusal.refusedAt);
        }

        boolean met(Map<Long, DeviceSpace> usage, long started) {
            var space = usage.get(device);
            return started - refusedAt > 0 && space != null && space.usable() >= plannedBytes;
        }
    }

    record RotationSpend(long device, long remainingBytes) { }

    private record Observation(boolean[] admits, Map<Long, DeviceSpace> usage, long started, long expires) { }

    enum Band {
        NORMAL, WARNING, PRESSURED;

        static Band observe(float used, float hard, float low, float warn, Band previous) {
            if (used > hard || previous == PRESSURED && used >= low) {
                return PRESSURED;
            }
            return used > warn ? WARNING : NORMAL;
        }
    }

    private final ScopeReader scopeReader;
    private final float hard;
    private final float warn;
    private final float low;
    private final long period;
    private final long timeout;
    private final long freshness;
    private final ScheduledExecutorService scheduler;
    private final Executor cold;
    private volatile SpaceReader spaceReader = FileStore::getUsableSpace;

    private Scope scope;
    private Map<Long, Long> foregroundBudgets;
    private final Set<Long> reportedShortfalls = new HashSet<>();
    private final Map<Long, Long> refreshAfter = new HashMap<>();
    private Map<Long, Band> bands = Map.of();
    private List<RotationMinimum> rotationMinimums = List.of();
    private volatile Observation observation;
    private CompletableFuture<Void> flight = CompletableFuture.completedFuture(null);
    private CompletableFuture<Void> terminal = flight;
    private ScheduledFuture<?> tick;
    private boolean retired;

    ManifestFilesystemPressure(ScopeReader scopeReader, DiskChecker checker, float low, int periodMillis,
            Duration timeout, ScheduledExecutorService scheduler, Executor cold) {
        hard = checker.getDiskUsageThreshold();
        warn = checker.getDiskUsageWarnThreshold();
        if (!(hard > 0 && hard < 1 && low >= 0 && low - hard <= 1e-6) || periodMillis <= 0) {
            throw new IllegalArgumentException("Invalid manifest filesystem hard threshold, low watermark or period");
        }
        this.scopeReader = scopeReader;
        this.low = low;
        this.period = TimeUnit.MILLISECONDS.toNanos(periodMillis);
        this.timeout = timeout.toNanos();
        freshness = Math.addExact(period, this.timeout);
        this.scheduler = scheduler;
        this.cold = cold;
    }

    boolean admits(int shard) {
        var sampled = observation;
        return sampled != null && sampled.expires() - System.nanoTime() > 0 && sampled.admits()[shard];
    }

    boolean hasUsableBytesAfter(long device, long minimum, long after) {
        var sampled = observation;
        return sampled != null && sampled.expires() - System.nanoTime() > 0
                && new RotationMinimum(device, minimum, after).met(sampled.usage(), sampled.started());
    }

    /** Serialize with sample publication, never with filesystem I/O. Reusing a sample cannot extend its lifetime. */
    synchronized void setRotationMinimums(List<RotationMinimum> minimums, RotationSpend spend) {
        rotationMinimums = List.copyOf(minimums);
        if (spend != null) {
            requireRefreshIfShort(spend.device(), spend.remainingBytes());
        }
        republish();
    }

    /** A sufficient observation never authorizes DATA or extends an earlier sample. */
    synchronized boolean indexPageSpace(long device, long remainingBytes) {
        if (retired) {
            return false;
        }
        if (requireRefreshIfShort(device, remainingBytes)) {
            republish();
            return false;
        }
        return true;
    }

    /** Original checkpoint I/O, after leaving the index monitor and before resuming the owners. */
    void afterIndexPage(BoundPath root, BoundPath index, long remainingBytes) {
        long device = root.identity().device();
        if (!indexPageSpace(device, remainingBytes) || index.identity().device() != device) {
            return;
        }
        long usable;
        try {
            root.requireCurrent();
            index.requireCurrent();
            usable = usableBytes(Files.getFileStore(root.path()));
            index.requireCurrent();
            root.requireCurrent();
            if (usable < 0) {
                throw new IOException("Negative usable space after index checkpoint");
            }
        } catch (IOException | RuntimeException failure) {
            // A failed observation cannot change the flush or publication outcome.
            synchronized (this) {
                refreshAfter.put(device, System.nanoTime());
                republish();
            }
            LOG.warn("Cannot confirm space after index checkpoint on device {}, awaiting a fresh sample",
                    device, failure);
            return;
        }
        // The store already reflects any allocated SST and page bytes.
        indexPageSpace(device, usable);
    }

    private boolean requireRefreshIfShort(long device, long remainingBytes) {
        if (remainingBytes >= foregroundBudgets.getOrDefault(device, 0L)) {
            return false;
        }
        // The latest confirmed shortfall or publication supersedes even a high sample still in flight.
        refreshAfter.put(device, System.nanoTime());
        return true;
    }

    private void republish() {
        var sampled = observation;
        if (sampled != null) {
            publish(sampled.usage(), sampled.started(), sampled.expires());
        }
    }

    private void publish(Map<Long, DeviceSpace> usage, long started, long expires) {
        // Rotations are single-flight. Each live cut must fit individually on its device.
        var ready = new HashSet<Long>();
        bands.forEach((device, band) -> {
            if (band != Band.PRESSURED && usage.get(device).usable() >= foregroundBudgets.getOrDefault(device, 0L)) {
                ready.add(device);
            }
        });
        for (var minimum : rotationMinimums) {
            if (!minimum.met(usage, started)) {
                ready.remove(minimum.device());
            }
        }
        refreshAfter.entrySet().removeIf(entry -> started - entry.getValue() > 0 && ready.contains(entry.getKey()));
        ready.removeAll(refreshAfter.keySet());
        var admits = new boolean[scope.shardDevices().size()];
        for (int shard = 0; shard < admits.length; shard++) {
            admits[shard] = ready.containsAll(scope.shardDevices().get(shard));
        }
        observation = new Observation(admits, usage, started, expires);
    }

    long usableBytes(FileStore store) throws IOException {
        return spaceReader.usableBytes(store);
    }

    /** Only the initial sample binds paths. Refreshes keep that scope and replace the usage observation. */
    synchronized Scope boundScope() throws IOException {
        if (retired || scope == null) {
            throw new IOException("Manifest filesystem scope is not active");
        }
        return scope;
    }

    void useSpaceReaderForTest(SpaceReader reader) {
        spaceReader = Objects.requireNonNull(reader);
    }

    synchronized CompletableFuture<Void> initial(long deadline) {
        if (retired) {
            return CompletableFuture.failedFuture(new IOException("Manifest filesystem sampler retired"));
        }
        submit(deadline);
        return flight;
    }

    synchronized void startRefresh() {
        var initial = observation;
        if (retired || tick != null || initial == null || initial.expires() - System.nanoTime() <= 0) {
            throw new IllegalStateException("Manifest filesystem sampler has no current initial observation");
        }
        tick = scheduler.scheduleWithFixedDelay(this::refresh, period, period, TimeUnit.NANOSECONDS);
    }

    private synchronized void refresh() {
        if (!retired && flight.isDone()) {
            submit(System.nanoTime() + timeout);
        }
    }

    private void submit(long deadline) {
        var actual = new CompletableFuture<Void>();
        flight = actual;
        terminal = actual.handle((ignored, failure) -> null);
        var bound = scope;
        try {
            cold.execute(() -> sample(bound, deadline, actual));
        } catch (RejectedExecutionException unavailable) {
            observation = null;
            actual.completeExceptionally(unavailable);
        }
    }

    private void sample(Scope bound, long deadline, CompletableFuture<Void> actual) {
        Throwable failure = null;
        try {
            synchronized (this) {
                if (retired || deadline - System.nanoTime() <= 0) {
                    throw new IOException("Manifest filesystem sample expired or retired");
                }
            }
            var selected = bound == null ? scopeReader.read() : bound;
            long started = System.nanoTime();
            var usage = selected.sample(spaceReader);
            var previous = bands;
            var next = new HashMap<Long, Band>();
            usage.forEach((device, space) -> next.put(device,
                    Band.observe(space.used(), hard, low, warn, previous.getOrDefault(device, Band.NORMAL))));
            synchronized (this) {
                long now = System.nanoTime();
                if (retired || deadline - now <= 0) {
                    throw new IOException("Manifest filesystem sample expired or retired");
                }
                if (scope == null) {
                    foregroundBudgets = selected.foregroundBudgets();
                    scope = selected;
                }
                bands = next;
                publish(Map.copyOf(usage), started, now + freshness);
            }
            // Only the cold sampler logs transitions. Maintenance still checks its exact plan against raw usage.
            foregroundBudgets.forEach((device, budget) -> {
                var space = usage.get(device);
                if (space.usable() >= budget) {
                    reportedShortfalls.remove(device);
                } else if (reportedShortfalls.add(device)) {
                    LOG.warn("Manifest device {} blocks new foreground DATA with {} usable of {} bytes,"
                                    + " maintenance budget {} bytes",
                            device, space.usable(), space.total(), budget);
                }
            });
            next.forEach((device, band) -> {
                if (band != previous.getOrDefault(device, Band.NORMAL)) {
                    if (band == Band.WARNING) {
                        LOG.warn("Manifest filesystem device {} above warning threshold at usage {}",
                                device, usage.get(device).used());
                    } else {
                        LOG.info("Manifest filesystem device {} foreground DATA band {} at usage {}",
                                device, band, usage.get(device).used());
                    }
                }
            });
        } catch (IOException | RuntimeException | Error unavailable) {
            synchronized (this) {
                observation = null;
            }
            failure = unavailable;
        } finally {
            if (failure == null) {
                actual.complete(null);
            } else {
                actual.completeExceptionally(failure);
                LOG.debug("Manifest filesystem sample not available", failure);
            }
        }
        if (failure instanceof Error fatal) {
            throw fatal;
        }
    }

    synchronized void stop() {
        retired = true;
        observation = null;
        if (tick != null) {
            tick.cancel(false);
        }
    }

    /** The sampler result may fail; drain is interested in the actual cold operation returning. */
    synchronized CompletableFuture<Void> terminal() {
        return terminal;
    }
}
