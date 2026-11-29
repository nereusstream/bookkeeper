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
