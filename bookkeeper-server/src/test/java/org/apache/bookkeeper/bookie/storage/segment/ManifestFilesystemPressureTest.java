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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ManifestFilesystemPressureTest {
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void onlyHardThresholdClosesAndOnlyBelowLowWatermarkReopens() {
        var normal = ManifestFilesystemPressure.Band.NORMAL;
        var warning = ManifestFilesystemPressure.Band.WARNING;
        var pressured = ManifestFilesystemPressure.Band.PRESSURED;
        assertEquals(normal, ManifestFilesystemPressure.Band.observe(.85f, .95f, .90f, .85f, normal));
        assertEquals(warning, ManifestFilesystemPressure.Band.observe(.95f, .95f, .90f, .85f, normal));
        assertEquals(pressured, ManifestFilesystemPressure.Band.observe(.96f, .95f, .90f, .85f, warning));
        assertEquals(pressured, ManifestFilesystemPressure.Band.observe(.93f, .95f, .90f, .85f, pressured));
        assertEquals(pressured, ManifestFilesystemPressure.Band.observe(.90f, .95f, .90f, .85f, pressured));
        assertEquals(warning, ManifestFilesystemPressure.Band.observe(.89f, .95f, .90f, .85f, pressured));
    }

    @Test
    public void foregroundRequiresOneRotationButExactRetryCanUseLess() throws Exception {
        var first = temporary.newFolder().toPath().toRealPath();
        var second = temporary.newFolder().toPath().toRealPath();
        var firstArena = ManifestFilesystemPressure.BoundPath.bind(first, true);
        var secondArena = ManifestFilesystemPressure.BoundPath.bind(second, true);
        long device = firstArena.identity().device();
        assertEquals(device, secondArena.identity().device());
        var firstLog = Files.createFile(first.resolve("arena-control"));
        var secondLog = Files.createFile(second.resolve("arena-control"));
        var selected = Files.getFileStore(first);
        long total = selected.getTotalSpace();
        // On large volumes the fixed 32 KiB log's budget can round to 100% usage at float precision.
        long logBytes = Math.max(32768, (long) Math.ulp((float) total));
        long budget = SegmentControlRotation.manifestRotationBudget(logBytes);
        assertTrue(1f - (float) (budget - 1) / total <= Math.nextDown(1f));
        var separate = System.getProperty("bookkeeper.test.arenaRotationScratch");
        var other = separate == null ? null : ManifestFilesystemPressure.BoundPath.bind(
                Path.of(separate).toRealPath(), true);
        var paths = other == null ? List.of(firstArena, secondArena) : List.of(firstArena, secondArena, other);
        var shards = other == null ? List.of(Set.of(device))
                : List.of(Set.of(device), Set.of(other.identity().device()));
        var scope = new ManifestFilesystemPressure.Scope(paths, List.of(
                new ManifestFilesystemPressure.Journal(firstArena, () -> firstLog, budget),
                new ManifestFilesystemPressure.Journal(secondArena, () -> secondLog,
                        SegmentControlRotation.manifestRotationBudget(16384))), shards);
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var pressure = new ManifestFilesystemPressure(() -> scope, new DiskChecker(Math.nextDown(1f), .90f),
                Math.nextDown(1f), 100, Duration.ofSeconds(5), scheduler, Runnable::run);
        try {
            long exact = SegmentControlRotation.manifestWriteBytes(2, 20248, false);
            long refused = System.nanoTime();
            pressure.useSpaceReaderForTest(store -> selected.equals(store) ? budget - 1 : store.getTotalSpace() / 2);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertFalse(pressure.admits(0));
            if (other != null) {
                assertTrue(other.identity().device() != device);
                assertTrue(pressure.admits(1));
            }
            assertTrue(pressure.hasUsableBytesAfter(device, exact, refused));
            pressure.setRotationMinimums(List.of(new ManifestFilesystemPressure.RotationMinimum(
                    device, exact, refused)), null);
            assertFalse(pressure.admits(0));
            pressure.useSpaceReaderForTest(store -> selected.equals(store) ? budget : store.getTotalSpace() / 2);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertTrue(pressure.admits(0));
            pressure.setRotationMinimums(List.of(), new ManifestFilesystemPressure.RotationSpend(device, budget));
            assertTrue(pressure.admits(0));
            pressure.setRotationMinimums(List.of(), new ManifestFilesystemPressure.RotationSpend(device, budget - 1));
            assertFalse(pressure.admits(0));
            pressure.setRotationMinimums(List.of(), null);
            assertFalse(pressure.admits(0));
            if (other != null) {
                assertTrue(pressure.admits(1));
                pressure.setRotationMinimums(List.of(), new ManifestFilesystemPressure.RotationSpend(
                        other.identity().device(), 0));
                assertFalse(pressure.admits(0));
                assertTrue(pressure.admits(1));
            }
            assertTrue(pressure.hasUsableBytesAfter(device, exact, refused));
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertTrue(pressure.admits(0));
            pressure.indexPageSpace(device, budget);
            assertTrue(pressure.admits(0));
            pressure.indexPageSpace(device, budget - 1);
            pressure.setRotationMinimums(List.of(), null);
            assertFalse(pressure.admits(0));
            if (other != null) {
                assertTrue(pressure.admits(1));
            }
            var larger = new ManifestFilesystemPressure.RotationMinimum(device, budget + 1, System.nanoTime());
            pressure.setRotationMinimums(List.of(larger), null);
            pressure.indexPageSpace(device, 0);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertFalse(pressure.admits(0));
            pressure.setRotationMinimums(List.of(), null);
            assertTrue(pressure.admits(0));
        } finally {
            pressure.stop();
            scheduler.shutdown();
        }
    }

    @Test
    public void postFlushObservationCanOnlyInvalidateTheOriginalDeviceSample() throws Exception {
        var directory = temporary.newFolder().toPath().toRealPath();
        var root = ManifestFilesystemPressure.BoundPath.bind(directory, true);
        var index = ManifestFilesystemPressure.BoundPath.bind(Files.createDirectory(directory.resolve("index")), true);
        var log = Files.createFile(directory.resolve("arena-control"));
        long device = root.identity().device();
        long budget = SegmentDerivedIndex.COVERAGE_BYTES;
        var scope = new ManifestFilesystemPressure.Scope(List.of(root, index),
                List.of(new ManifestFilesystemPressure.Journal(root, () -> log, budget)), List.of(Set.of(device)));
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var pressure = new ManifestFilesystemPressure(() -> scope, new DiskChecker(.95f, .85f),
                .90f, 100, Duration.ofSeconds(5), scheduler, Runnable::run);
        try {
            pressure.useSpaceReaderForTest(store -> store.getTotalSpace() / 2);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertTrue(pressure.admits(0));
            long before = System.nanoTime();
            pressure.useSpaceReaderForTest(store -> {
                assertFalse(Thread.holdsLock(pressure));
                return budget;
            });
            pressure.afterIndexPage(root, index, budget);
            assertTrue(pressure.admits(0));
            assertFalse(pressure.hasUsableBytesAfter(device, budget, before));
            pressure.useSpaceReaderForTest(store -> {
                throw new IOException("Injected post-flush observation failure");
            });
            var separate = System.getProperty("bookkeeper.test.arenaRotationScratch");
            if (separate != null) {
                var other = ManifestFilesystemPressure.BoundPath.bind(Path.of(separate).toRealPath(), true);
                assertTrue(other.identity().device() != device);
                pressure.afterIndexPage(root, other, budget);
                assertTrue(pressure.admits(0));
            }
            pressure.afterIndexPage(root, index, budget);
            assertFalse(pressure.admits(0));
            pressure.useSpaceReaderForTest(store -> store.getTotalSpace() / 2);
            pressure.afterIndexPage(root, index, budget);
            assertFalse(pressure.admits(0));
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertTrue(pressure.admits(0));
        } finally {
            pressure.stop();
            scheduler.shutdown();
        }
    }

    @Test
    public void sharedDeviceNeedsEveryLiveRotationToFitIndividually() throws Exception {
        var root = temporary.newFolder().toPath().toRealPath();
        var path = ManifestFilesystemPressure.BoundPath.bind(root, true);
        long device = path.identity().device();
        long total = Files.getFileStore(root).getTotalSpace();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var pressure = new ManifestFilesystemPressure(() -> new ManifestFilesystemPressure.Scope(
                List.of(path), List.of(), List.of(Set.of(device))),
                new DiskChecker(.95f, .85f), .90f, 100, Duration.ofSeconds(5), scheduler, Runnable::run);
        try {
            pressure.useSpaceReaderForTest(store -> total / 2);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertTrue(pressure.admits(0));
            var larger = new ManifestFilesystemPressure.RotationMinimum(device, total / 2, System.nanoTime());
            var smaller = new ManifestFilesystemPressure.RotationMinimum(device, total / 4, System.nanoTime());
            pressure.setRotationMinimums(List.of(larger, smaller), null);
            assertFalse(pressure.admits(0));
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertTrue(pressure.admits(0));
            pressure.useSpaceReaderForTest(store -> total / 2 - 1);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertFalse(pressure.admits(0));
            pressure.setRotationMinimums(List.of(smaller), null);
            assertTrue(pressure.admits(0));
            pressure.useSpaceReaderForTest(store -> total / 100);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            pressure.setRotationMinimums(List.of(), null);
            assertFalse(pressure.admits(0));
            pressure.useSpaceReaderForTest(store -> total / 12);
            pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).get();
            assertFalse(pressure.admits(0));
        } finally {
            pressure.stop();
            scheduler.shutdown();
        }
    }

    @Test
    public void retiredSamplerDrainsItsRealColdWorkBeforeResolving() throws Exception {
        var root = temporary.newFolder().toPath().toRealPath();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var cold = Executors.newSingleThreadExecutor();
        var pressure = new ManifestFilesystemPressure(() -> {
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("Fixture did not release the cold sample");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException(interrupted);
            }
            var path = ManifestFilesystemPressure.BoundPath.bind(root, true);
            return new ManifestFilesystemPressure.Scope(List.of(path), List.of(),
                    List.of(Set.of(path.identity().device())));
        }, new DiskChecker(.99f, .98f), .95f, 100, Duration.ofSeconds(5), scheduler, cold);
        try {
            var initial = pressure.initial(System.nanoTime() + TimeUnit.SECONDS.toNanos(5));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            pressure.stop();
            var terminal = pressure.terminal();
            assertSame(terminal, pressure.terminal());
            assertFalse(terminal.isDone());
            assertFalse(pressure.admits(0));
            release.countDown();
            assertThrows(ExecutionException.class, () -> initial.get(5, TimeUnit.SECONDS));
            terminal.get(5, TimeUnit.SECONDS);
            assertFalse(pressure.admits(0));
            assertThrows(IllegalStateException.class, pressure::startRefresh);
        } finally {
            release.countDown();
            pressure.stop();
            scheduler.shutdown();
            cold.shutdown();
            assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(cold.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
