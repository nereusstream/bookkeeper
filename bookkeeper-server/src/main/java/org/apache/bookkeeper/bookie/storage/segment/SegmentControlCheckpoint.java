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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32C;
import org.apache.bookkeeper.common.profile.startup.Generation;

/** Shared bounded control image codec; each owner retains its own commit order and publication page. */
final class SegmentControlCheckpoint {
    static final int IMAGE_PREFIX_BYTES = 4224;
    private static final int MAX_RECORD_BYTES = 65536;
    static final int VERIFICATION_BUFFER_BYTES = 4096 + 128 + 16 + MAX_RECORD_BYTES;
    // Verification scratch plus body/record pairs for both independent control writers.
    static final int WORKING_SET_BYTES = VERIFICATION_BUFFER_BYTES + 4 * MAX_RECORD_BYTES;

    record Reference(long generation, int slot, long through, long logOffset, int payloadBytes, String digest) {
        Reference {
            if (generation < 1 || slot < 0 || slot > 1 || through < -1 || logOffset < 4096
                    || payloadBytes < 0 || digest == null || !digest.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid Control checkpoint reference");
            }
        }

        ByteBuffer encode() {
            return ByteBuffer.allocate(64).putLong(generation).putInt(slot).putLong(through).putLong(logOffset)
                    .putInt(payloadBytes).put(HexFormat.of().parseHex(digest)).flip();
        }
    }

    /** A frozen result whose canonical bytes may be encoded on demand, independently of later owner state. */
    interface ImageRecord {
        long sequence();
        int status();
        ByteBuffer record();
    }

    record Operation(long sequence, int status, ByteBuffer record) implements ImageRecord {
        Operation {
            record = record.asReadOnlyBuffer();
        }

        @Override
        public ByteBuffer record() {
            return record.asReadOnlyBuffer();
        }
    }

    record Snapshot(long through, long logOffset, List<? extends ImageRecord> operations,
                    boolean compactedCheckpointHistory, SegmentBookieCutHistory bookieHistory,
                    SegmentControlRotation.ArenaOpenOrigin arenaOrigin) {
        Snapshot(long through, long logOffset, List<? extends ImageRecord> operations,
                boolean compactedCheckpointHistory, SegmentBookieCutHistory bookieHistory) {
            this(through, logOffset, operations, compactedCheckpointHistory, bookieHistory, null);
        }

        Snapshot(long through, long logOffset, List<? extends ImageRecord> operations,
                boolean compactedCheckpointHistory) {
            this(through, logOffset, operations, compactedCheckpointHistory, null, null);
        }

        Snapshot(long through, long logOffset, List<? extends ImageRecord> operations) {
            this(through, logOffset, operations, false);
        }

        Snapshot {
            if (bookieHistory != null && arenaOrigin != null) {
                throw new IllegalArgumentException("Control checkpoint cannot contain two owner extensions");
            }
            operations = List.copyOf(operations);
        }

        private ByteBuffer extension() {
            return bookieHistory != null ? bookieHistory.bytes() : arenaOrigin != null ? arenaOrigin.encode() : null;
        }
    }

    static Reference reference(long generation, int slot, Snapshot snapshot, long maxLogBytes) throws IOException {
        MessageDigest digest = sha256();
        long length = 0;
        ByteBuffer prefix = ByteBuffer.allocate(16);
        for (ImageRecord operation : snapshot.operations()) {
            ByteBuffer record = operation.record();
            length += 16L + record.remaining();
            if (length > Integer.MAX_VALUE || length - maxLogBytes > maxLogBytes) {
                throw new IOException("Control checkpoint exceeds its control-state budget");
            }
            digest.update(prefix(prefix, operation, record.remaining()));
            digest.update(record);
        }
        ByteBuffer extension = snapshot.extension();
        if (extension != null) {
            length += extension.remaining();
            if (length > Integer.MAX_VALUE || length - maxLogBytes > maxLogBytes) {
                throw new IOException("Control checkpoint and its original history exceed the control-state budget");
            }
            digest.update(extension);
        }
        return new Reference(generation, slot, snapshot.through(), snapshot.logOffset(), (int) length,
                HexFormat.of().formatHex(digest.digest()));
    }

    static void write(IsolatedSegmentConfig config, SegmentFileHeader identity, SegmentControlFormat.Owner owner,
                      Reference reference, Snapshot snapshot, SegmentFileIo io) throws IOException {
        write(config, identity, owner, reference, snapshot, io, null);
    }

    static void write(IsolatedSegmentConfig config, SegmentFileHeader identity, SegmentControlFormat.Owner owner,
                      Reference reference, Snapshot snapshot, SegmentFileIo io, SegmentOwnedFiles files)
            throws IOException {
        var history = snapshot.bookieHistory();
        if (history != null && (owner != SegmentControlFormat.Owner.BOOKIE || !snapshot.compactedCheckpointHistory()
                || history.through > snapshot.through())) {
            throw new IOException("Original Bookie history is outside the current compacted Bookie image");
        }
        var origin = snapshot.arenaOrigin();
        if (origin != null && (owner != SegmentControlFormat.Owner.ARENA || !snapshot.compactedCheckpointHistory()
                || identity.manifest() == null || identity.bookieScope() || snapshot.operations().isEmpty()
                || origin.root() != null && origin.root().through() >= snapshot.through())) {
            throw new IOException("Arena OPEN origin is outside the current compacted manifest Arena image");
        }
        ByteBuffer extension = snapshot.extension();
        try (FileChannel file = SegmentOwnedFiles.open(files, path(config, owner, reference.slot()),
                StandardOpenOption.CREATE,
                StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING,
                LinkOption.NOFOLLOW_LINKS)) {
            io.writeFully(file, identity.encode(config, fileId(owner, reference.slot())), 0);
            ByteBuffer header = envelope(128, imageMagic(owner), reference);
            int version = origin != null ? 4 : history != null ? 3 : snapshot.compactedCheckpointHistory() ? 2 : 1;
            header.putInt(8, version);
            header.putInt(80, snapshot.operations().size());
            if (extension != null) {
                header.putInt(84, extension.remaining());
            }
            checksum(header);
            io.writeFully(file, header, 4096);
            long offset = IMAGE_PREFIX_BYTES;
            ByteBuffer prefix = ByteBuffer.allocate(16);
            for (ImageRecord operation : snapshot.operations()) {
                ByteBuffer record = operation.record();
                io.writeFully(file, prefix(prefix, operation, record.remaining()), offset);
                io.writeFully(file, record, offset + 16);
                offset += 16L + record.remaining();
            }
            if (extension != null) {
                io.writeFully(file, extension, offset);
            }
            io.force(file, true);
        }
        SegmentOwnedFiles.syncDirectory(files, config.directory());
    }

    static void verify(IsolatedSegmentConfig config, SegmentFileHeader identity, SegmentControlFormat.Owner owner,
                       Reference reference, Snapshot expected, long maxLogBytes) throws IOException {
        verify(config, identity, owner, reference, expected, maxLogBytes, null);
    }

    static void verify(IsolatedSegmentConfig config, SegmentFileHeader identity, SegmentControlFormat.Owner owner,
                       Reference reference, Snapshot expected, long maxLogBytes, SegmentOwnedFiles files)
            throws IOException {
        read(config, identity, owner, reference, maxLogBytes,
                Objects.requireNonNull(expected, "expected"), null, null, files);
    }

    @FunctionalInterface
    interface RecordReplay {
        void accept(Operation operation, boolean compactedHistory) throws IOException;
    }

    @FunctionalInterface
    interface ArenaOriginReplay {
        void accept(SegmentControlRotation.ArenaOpenOrigin origin) throws IOException;
    }

    /** Loan each record only until its callback returns; recovery state is tentative until full validation. */
    static void replayRecords(IsolatedSegmentConfig config, SegmentFileHeader identity,
                              SegmentControlFormat.Owner owner, Reference reference, long maxLogBytes,
                              RecordReplay replay) throws IOException {
        replayRecords(config, identity, owner, reference, maxLogBytes, replay, null);
    }

    static void replayRecords(IsolatedSegmentConfig config, SegmentFileHeader identity,
                              SegmentControlFormat.Owner owner, Reference reference, long maxLogBytes,
                              RecordReplay replay, SegmentOwnedFiles files) throws IOException {
        read(config, identity, owner, reference, maxLogBytes,
                null, Objects.requireNonNull(replay, "replay"), null, files);
    }

    static void replayArenaRecords(IsolatedSegmentConfig config, SegmentFileHeader identity,
            Reference reference, long maxLogBytes, ArenaOriginReplay origin, RecordReplay replay,
            SegmentOwnedFiles files) throws IOException {
        read(config, identity, SegmentControlFormat.Owner.ARENA, reference, maxLogBytes, null,
                Objects.requireNonNull(replay, "replay"), Objects.requireNonNull(origin, "origin"), files);
    }

    static Snapshot read(IsolatedSegmentConfig config, SegmentFileHeader identity, SegmentControlFormat.Owner owner,
                         Reference reference, long maxLogBytes) throws IOException {
        return read(config, identity, owner, reference, maxLogBytes, null);
    }

    static Snapshot read(IsolatedSegmentConfig config, SegmentFileHeader identity, SegmentControlFormat.Owner owner,
                         Reference reference, long maxLogBytes, SegmentOwnedFiles files) throws IOException {
        return read(config, identity, owner, reference, maxLogBytes, null, null, null, files);
    }

    /** Retained reads own records; verification and replay consume scratch before reuse. */
    private static Snapshot read(IsolatedSegmentConfig config, SegmentFileHeader identity,
                                 SegmentControlFormat.Owner owner, Reference reference, long maxLogBytes,
                                 Snapshot expected, RecordReplay replay, ArenaOriginReplay originReplay,
                                 SegmentOwnedFiles files) throws IOException {
        if (reference.payloadBytes() - maxLogBytes > maxLogBytes) {
            throw new IOException("Control checkpoint exceeds its control-state budget");
        }
        try (FileChannel file = SegmentOwnedFiles.openRegularReadOnly(
                files, path(config, owner, reference.slot()))) {
            if (file.size() != IMAGE_PREFIX_BYTES + (long) reference.payloadBytes()) {
                throw new IOException("Incomplete or extra Control checkpoint bytes");
            }
            ByteBuffer identityBytes = ByteBuffer.allocate(4096);
            SegmentFileIo.readFully(file, identityBytes, 0);
            identity.validate(identityBytes, config, fileId(owner, reference.slot()));
            ByteBuffer header = ByteBuffer.allocate(128);
            SegmentFileIo.readFully(file, header, 4096);
            int maxVersion = owner == SegmentControlFormat.Owner.BOOKIE ? 3 : 4;
            if (!reference.equals(parseEnvelope(header, imageMagic(owner), maxVersion))) {
                throw new IOException("Control checkpoint content identity differs from its commit");
            }
            int version = header.getInt(8);
            int extensionBytes = version >= 3 ? header.getInt(84) : 0;
            if (version == 3 && (owner != SegmentControlFormat.Owner.BOOKIE || replay != null
                    || extensionBytes <= 0 || extensionBytes >= reference.payloadBytes())) {
                throw new IOException("Invalid original Bookie history segment or reader");
            }
            if (version == 4 && (identity.manifest() == null || replay != null && originReplay == null
                    || extensionBytes != SegmentControlRotation.ArenaOpenOrigin.UNROTATED_BYTES
                        && extensionBytes != SegmentControlRotation.ArenaOpenOrigin.ROTATED_BYTES
                    || extensionBytes >= reference.payloadBytes())) {
                throw new IOException("Invalid Arena OPEN origin segment or reader");
            }
            long endOfRecords = file.size() - extensionBytes;
            int count = header.getInt(80);
            if (count < 0 || count > (reference.payloadBytes() - extensionBytes) / 160
                    || (reference.through() == -1) != (count == 0)) {
                throw new IOException("Invalid Control checkpoint operation count");
            }
            zero(header, version >= 3 ? 88 : 84, 124);
            boolean compactedHistory = version >= 2;
            ByteBuffer expectedExtension = expected == null ? null : expected.extension();
            if (expected != null && (expected.through() != reference.through()
                    || expected.logOffset() != reference.logOffset() || expected.operations().size() != count
                    || expected.compactedCheckpointHistory() != compactedHistory
                    || (expectedExtension == null ? 0 : expectedExtension.remaining()) != extensionBytes)) {
                throw new IOException("Control checkpoint differs from its frozen applied state");
            }
            ByteBuffer arenaExtension = null;
            SegmentControlRotation.ArenaOpenOrigin origin = null;
            if (version == 4) {
                arenaExtension = ByteBuffer.allocate(extensionBytes);
                SegmentFileIo.readFully(file, arenaExtension, endOfRecords);
                origin = SegmentControlRotation.ArenaOpenOrigin.decode(arenaExtension, reference.through(),
                        maxLogBytes);
                if (expected != null && !arenaExtension.equals(expectedExtension)) {
                    throw new IOException("Arena OPEN origin differs from its frozen physical context");
                }
                if (originReplay != null) {
                    originReplay.accept(origin);
                }
            }
            MessageDigest digest = sha256();
            boolean retain = expected == null && replay == null;
            List<Operation> operations = retain ? new ArrayList<>(count) : null;
            ByteBuffer scratch = retain || count == 0 ? null
                    : ByteBuffer.allocate(Math.min(MAX_RECORD_BYTES, reference.payloadBytes() - 16));
            ByteBuffer prefix = ByteBuffer.allocate(16);
            long offset = IMAGE_PREFIX_BYTES;
            long sequence = -1;
            for (int index = 0; index < count; index++) {
                if (endOfRecords - offset < 16) {
                    throw new IOException("Truncated Control checkpoint operation");
                }
                prefix.clear();
                SegmentFileIo.readFully(file, prefix, offset);
                digest.update(prefix.duplicate());
                long nextSequence = prefix.getLong();
                int status = prefix.getInt();
                int length = prefix.getInt();
                if (nextSequence <= sequence || nextSequence > reference.through()
                        || (version == 1 && index == 0 && nextSequence != 0) || status < 1 || status > 4
                        || length < 144 || length > MAX_RECORD_BYTES || length > endOfRecords - offset - 16) {
                    throw new IOException("Invalid Control checkpoint operation");
                }
                ByteBuffer record = retain ? ByteBuffer.allocate(length) : scratch.clear().limit(length);
                SegmentFileIo.readFully(file, record, offset + 16);
                digest.update(record.duplicate());
                SegmentControlParser.parse(record, owner, new Generation(1), nextSequence);
                if (retain) {
                    operations.add(new Operation(nextSequence, status, record));
                } else if (expected != null) {
                    ImageRecord frozen = expected.operations().get(index);
                    if (frozen.sequence() != nextSequence || frozen.status() != status
                            || !frozen.record().equals(record)) {
                        throw new IOException("Control checkpoint record differs from its frozen applied state");
                    }
                } else {
                    replay.accept(new Operation(nextSequence, status, record), compactedHistory);
                }
                offset += 16L + length;
                sequence = nextSequence;
            }
            if (offset != endOfRecords) {
                throw new IOException("Control checkpoint record segment did not end at its boundary");
            }
            SegmentBookieCutHistory history = null;
            if (version == 3) {
                ByteBuffer encoded = ByteBuffer.allocate(extensionBytes);
                SegmentFileIo.readFully(file, encoded, endOfRecords);
                digest.update(encoded.duplicate());
                history = SegmentBookieCutHistory.decode(encoded, maxLogBytes);
                if (history.through > reference.through()
                        || expected != null && !encoded.equals(expectedExtension)) {
                    throw new IOException("Bookie checkpoint history differs from its frozen original cut");
                }
            }
            if (arenaExtension != null) {
                digest.update(arenaExtension);
            }
            if (!reference.digest().equals(HexFormat.of().formatHex(digest.digest()))) {
                throw new IOException("Control checkpoint payload digest mismatch");
            }
            if (replay != null) {
                return null; // The replay callback owns decoded fields, never the borrowed record backing.
            }
            return expected != null ? expected
                    : new Snapshot(reference.through(), reference.logOffset(), operations, compactedHistory,
                            history, origin);
        }
    }

    static void publish(IsolatedSegmentConfig config, SegmentControlFormat.Owner owner,
                        Reference reference, SegmentFileIo io) throws IOException {
        publish(config, owner, reference, io, null);
    }

    static void publish(IsolatedSegmentConfig config, SegmentControlFormat.Owner owner,
                        Reference reference, SegmentFileIo io, SegmentOwnedFiles files) throws IOException {
        try (FileChannel file = SegmentOwnedFiles.open(files, superblock(config, reference.slot()),
                StandardOpenOption.READ,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            io.writeFully(file, envelope(4096, publicationMagic(owner), reference), publicationOffset(owner));
            // The other owner's page may already exist; never truncate it during this publication.
            io.force(file, true);
        }
    }

    static Reference publication(IsolatedSegmentConfig config, SegmentControlFormat.Owner owner, int slot)
            throws IOException {
        return publication(config, owner, slot, null);
    }

    static Reference publication(IsolatedSegmentConfig config, SegmentControlFormat.Owner owner, int slot,
            SegmentOwnedFiles files) throws IOException {
        try (FileChannel file = SegmentOwnedFiles.openRegularReadOnly(files, superblock(config, slot))) {
            if (file.size() < publicationOffset(owner) + 4096 || file.size() > 12288) {
                throw new IOException("No complete Control checkpoint publication");
            }
            ByteBuffer page = ByteBuffer.allocate(4096);
            SegmentFileIo.readFully(file, page, publicationOffset(owner));
            Reference reference = parseEnvelope(page, publicationMagic(owner));
            if (page.getLong(80) != 0) {
                SegmentControlRotation.parseExtension(page, owner);
            } else {
                zero(page, 80, 4092);
            }
            if (reference.slot() != slot) {
                throw new IOException("Control checkpoint publication slot mismatch");
            }
            return reference;
        }
    }

    static void syncPublication(IsolatedSegmentConfig config, int slot) throws IOException {
        syncPublication(config, slot, null);
    }

    static void syncPublication(IsolatedSegmentConfig config, int slot, SegmentOwnedFiles files) throws IOException {
        try (FileChannel file = SegmentOwnedFiles.open(files, superblock(config, slot), StandardOpenOption.READ,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            file.force(true);
        }
    }

    static Reference decodeReference(ByteBuffer bytes) throws IOException {
        if (bytes.remaining() != 64) {
            throw new IOException("Invalid Control checkpoint reference length");
        }
        ByteBuffer b = bytes.duplicate();
        try {
            long generation = b.getLong();
            int slot = b.getInt();
            long through = b.getLong();
            long offset = b.getLong();
            int length = b.getInt();
            byte[] digest = new byte[32];
            b.get(digest);
            return new Reference(generation, slot, through, offset, length, HexFormat.of().formatHex(digest));
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Invalid Control checkpoint reference", invalid);
        }
    }

    private static ByteBuffer prefix(ByteBuffer bytes, ImageRecord operation, int recordBytes) {
        return bytes.clear().putLong(operation.sequence()).putInt(operation.status()).putInt(recordBytes).flip();
    }

    private static ByteBuffer envelope(int size, long magic, Reference reference) {
        ByteBuffer bytes = ByteBuffer.allocate(size).putLong(magic).putInt(1).putInt(64).put(reference.encode());
        checksum(bytes);
        bytes.clear();
        return bytes;
    }

    private static Reference parseEnvelope(ByteBuffer bytes, long magic) throws IOException {
        return parseEnvelope(bytes, magic, 1);
    }

    private static Reference parseEnvelope(ByteBuffer bytes, long magic, int maxVersion)
            throws IOException {
        CRC32C crc = new CRC32C();
        crc.update(bytes.slice(0, bytes.limit() - 4));
        if (bytes.getLong(0) != magic || bytes.getInt(8) < 1 || bytes.getInt(8) > maxVersion
                || bytes.getInt(12) != 64
                || bytes.getInt(bytes.limit() - 4) != (int) crc.getValue()) {
            throw new IOException("Control checkpoint envelope or CRC mismatch");
        }
        return decodeReference(bytes.slice(16, 64));
    }

    private static void checksum(ByteBuffer bytes) {
        CRC32C crc = new CRC32C();
        crc.update(bytes.slice(0, bytes.limit() - 4));
        bytes.putInt(bytes.limit() - 4, (int) crc.getValue());
    }

    private static void zero(ByteBuffer bytes, int start, int end) throws IOException {
        for (int index = start; index < end; index++) {
            if (bytes.get(index) != 0) {
                throw new IOException("Unsupported Control checkpoint extension");
            }
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("Required SHA-256 unavailable", unavailable);
        }
    }

    static Path path(IsolatedSegmentConfig config, SegmentControlFormat.Owner owner, int slot) {
        String prefix = owner == SegmentControlFormat.Owner.ARENA ? "arena-checkpoint-" : "bookie-checkpoint-";
        return config.directory().resolve(prefix + (slot == 0 ? "a" : "b"));
    }

    private static int fileId(SegmentControlFormat.Owner owner, int slot) {
        return (owner == SegmentControlFormat.Owner.ARENA ? -5 : -7) - slot;
    }

    private static long imageMagic(SegmentControlFormat.Owner owner) {
        return owner == SegmentControlFormat.Owner.ARENA ? 0x5557414350303031L : 0x5557424350303031L;
    }

    private static long publicationMagic(SegmentControlFormat.Owner owner) {
        return owner == SegmentControlFormat.Owner.ARENA ? 0x5557415342303031L : 0x5557425342303031L;
    }

    private static long publicationOffset(SegmentControlFormat.Owner owner) {
        return owner == SegmentControlFormat.Owner.ARENA ? 4096 : 8192;
    }

    static Path superblock(IsolatedSegmentConfig config, int slot) {
        return config.directory().resolve(slot == 0 ? "superblock-a" : "superblock-b");
    }

    private SegmentControlCheckpoint() {
    }
}
