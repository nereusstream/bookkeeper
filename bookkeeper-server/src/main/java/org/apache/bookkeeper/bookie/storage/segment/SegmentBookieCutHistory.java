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
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.apache.bookkeeper.common.profile.startup.Generation;
import org.apache.bookkeeper.common.profile.startup.ManifestIdentity;
import org.apache.bookkeeper.common.util.nativeio.NativeIO.FileIdentity;
import org.apache.bookkeeper.discover.profile.ProfileManifestClosedAdmission;

/** The actual selected Bookie image and following journal records through one original UWMA cut. */
final class SegmentBookieCutHistory {
    private static final long MAGIC = 0x5557424849535431L; // UWBHIST1
    private static final int HEADER = 208;
    private static final int BASE = 1;
    private static final int COMPACTED = 2;
    private static final int ROTATED = 4;
    private static final SegmentControlFormat.Owner BOOKIE = SegmentControlFormat.Owner.BOOKIE;
    private static final HexFormat HEX = HexFormat.of();

    private final ByteBuffer bytes;
    private final ManifestIdentity manifest;
    private final long admissionBirth;
    private final String admissionDigest;
    private final FileIdentity storageRoot;
    final long physical;
    final long checkpoint;
    final long through;
    final long logOffset;
    final SegmentControlRotation.Root rotation;
    final SegmentControlCheckpoint.Reference base;
    final SegmentControlCheckpoint.Snapshot baseImage;
    final List<SegmentControlCheckpoint.Operation> suffix;

    private SegmentBookieCutHistory(ByteBuffer bytes, ManifestIdentity manifest, long admissionBirth,
            String admissionDigest, FileIdentity storageRoot, long physical, long checkpoint, long through,
            long logOffset, SegmentControlRotation.Root rotation, SegmentControlCheckpoint.Reference base,
            SegmentControlCheckpoint.Snapshot baseImage, List<SegmentControlCheckpoint.Operation> suffix) {
        this.bytes = bytes.asReadOnlyBuffer();
        this.manifest = manifest;
        this.admissionBirth = admissionBirth;
        this.admissionDigest = admissionDigest;
        this.storageRoot = storageRoot;
        this.physical = physical;
        this.checkpoint = checkpoint;
        this.through = through;
        this.logOffset = logOffset;
        this.rotation = rotation;
        this.base = base;
        this.baseImage = baseImage;
        this.suffix = List.copyOf(suffix);
    }

    ByteBuffer bytes() {
        return bytes.asReadOnlyBuffer();
    }

    void requireAdmission(ProfileManifestClosedAdmission.Receipt receipt) throws IOException {
        var point = receipt.admission().bookie();
        if (!manifest.equals(receipt.admission().scope().manifest()) || admissionBirth != receipt.birth()
                || !admissionDigest.equals(receipt.digest()) || !storageRoot.equals(point.root())
                || physical != point.physical() || checkpoint != point.checkpoint() || through != point.cut()) {
            throw new IOException("Bookie checkpoint history does not belong to its original UWMA cut");
        }
    }

    static SegmentBookieCutHistory capture(ProfileManifestClosedAdmission.Receipt receipt, long physical,
            long checkpoint, long through, long logOffset, SegmentControlRotation.Root rotation,
            SegmentControlCheckpoint.Reference base, SegmentControlCheckpoint.Snapshot baseImage,
            List<SegmentControlCheckpoint.Operation> suffix, long maxLogBytes) throws IOException {
        var original = receipt.admission().bookie();
        var prefix = baseImage == null ? List.<SegmentControlCheckpoint.ImageRecord>of() : baseImage.operations();
        long length = HEADER + (rotation == null ? 0L : 4096L);
        for (var record : prefix) {
            length += 16L + record.record().remaining();
        }
        for (var record : suffix) {
            length += 16L + record.record().remaining();
        }
        if (length > Integer.MAX_VALUE || length - maxLogBytes > maxLogBytes) {
            throw new IOException("Original Bookie cut evidence exceeds the checkpoint capacity");
        }
        int flags = (base == null ? 0 : BASE) | (rotation == null ? 0 : ROTATED)
                | (baseImage != null && baseImage.compactedCheckpointHistory() ? COMPACTED : 0);
        var encoded = ByteBuffer.allocate((int) length).putLong(MAGIC).putInt(1).putInt(flags)
                .putLong(physical).putLong(checkpoint).putLong(through).putLong(logOffset).putLong(receipt.birth())
                .put(receipt.admission().scope().manifest().value()).put(HEX.parseHex(receipt.digest()))
                .putLong(original.root().device()).putLong(original.root().inode())
                .putInt(prefix.size()).putInt(suffix.size());
        if (base == null) {
            encoded.position(HEADER);
        } else {
            encoded.put(base.encode());
        }
        if (rotation != null) {
            encoded.put(SegmentControlRotation.header(BOOKIE, rotation));
        }
        putRecords(encoded, prefix);
        putRecords(encoded, suffix);
        var history = decode(encoded.flip(), maxLogBytes);
        history.requireAdmission(receipt);
        return history;
    }

    static SegmentBookieCutHistory decode(ByteBuffer source, long maxLogBytes) throws IOException {
        var buffer = source.slice();
        if (buffer.remaining() < HEADER || buffer.remaining() - maxLogBytes > maxLogBytes
                || buffer.getLong() != MAGIC || buffer.getInt() != 1) {
            throw new IOException("Invalid Bookie checkpoint history envelope or capacity");
        }
        int flags = buffer.getInt();
        long physical = buffer.getLong();
        long checkpoint = buffer.getLong();
        long through = buffer.getLong();
        long logOffset = buffer.getLong();
        long birth = buffer.getLong();
        byte[] manifest = new byte[32];
        buffer.get(manifest);
        byte[] admissionDigest = new byte[32];
        buffer.get(admissionDigest);
        var storageRoot = new FileIdentity(buffer.getLong(), buffer.getLong());
        int baseCount = buffer.getInt();
        int suffixCount = buffer.getInt();
        if ((flags & ~(BASE | COMPACTED | ROTATED)) != 0 || physical < 1 || checkpoint < 0 || through < 0
                || logOffset < 4096 || logOffset > maxLogBytes || birth <= 0
                || baseCount < 0 || suffixCount < 0
                || (baseCount + (long) suffixCount) > (buffer.limit() - HEADER) / 160
                || ((flags & ROTATED) != 0) != (physical > 1)) {
            throw new IOException("Invalid Bookie checkpoint history coordinates or record counts");
        }
        var reference = (flags & BASE) == 0 ? null : SegmentControlCheckpoint.decodeReference(buffer.slice(144, 64));
        if (reference == null) {
            if ((flags & (COMPACTED | ROTATED)) != 0 || baseCount != 0) {
                throw new IOException("Bookie checkpoint history is missing its selected original image");
            }
            for (int i = 144; i < HEADER; i++) {
                if (buffer.get(i) != 0) {
                    throw new IOException("Unexpected bytes in absent Bookie checkpoint history reference");
                }
            }
        } else if (reference.generation() > checkpoint || reference.through() > through
                || reference.logOffset() > maxLogBytes || (reference.through() == -1) != (baseCount == 0)) {
            throw new IOException("Invalid selected image in Bookie checkpoint history");
        }
        buffer.position(HEADER);
        SegmentControlRotation.Root rotation = null;
        if ((flags & ROTATED) != 0) {
            if (buffer.remaining() < 4096) {
                throw new IOException("Truncated Bookie checkpoint history root");
            }
            rotation = SegmentControlRotation.decodeHeader(buffer.slice(buffer.position(), 4096), BOOKIE);
            buffer.position(buffer.position() + 4096);
            if (rotation.generation() != physical || rotation.through() > through
                    || !reference.equals(rotation.first()) && !reference.equals(rotation.second())
                        && (reference.generation() <= rotation.second().generation()
                            || reference.through() < rotation.through())) {
                throw new IOException("Bookie checkpoint history image is outside its original rotation root");
            }
        }
        SegmentControlCheckpoint.Snapshot image = null;
        long baseThrough = reference == null ? -1 : reference.through();
        if (reference != null) {
            var records = records(buffer, baseCount, -1, baseThrough, false);
            boolean compacted = (flags & COMPACTED) != 0;
            if (!compacted && baseCount > 0 && records.get(0).sequence() != 0) {
                throw new IOException("Selected Bookie checkpoint history image did not start at sequence zero");
            }
            image = new SegmentControlCheckpoint.Snapshot(baseThrough, reference.logOffset(), records, compacted);
            if (!reference.equals(SegmentControlCheckpoint.reference(
                    reference.generation(), reference.slot(), image, maxLogBytes))) {
                throw new IOException("Selected Bookie checkpoint history image differs from its original reference");
            }
        }
        if (through - baseThrough != suffixCount) {
            throw new IOException("Bookie checkpoint history has an incomplete original journal suffix");
        }
        var suffix = records(buffer, suffixCount, baseThrough, through, true);
        if (buffer.hasRemaining()) {
            throw new IOException("Extra Bookie checkpoint history bytes");
        }
        requireJournalBoundary(logOffset, rotation, reference, suffix);
        return new SegmentBookieCutHistory(source, new ManifestIdentity(manifest), birth,
                HEX.formatHex(admissionDigest), storageRoot, physical, checkpoint, through, logOffset, rotation,
                reference, image, suffix);
    }

    private static void requireJournalBoundary(long expected, SegmentControlRotation.Root rotation,
            SegmentControlCheckpoint.Reference base, List<SegmentControlCheckpoint.Operation> suffix)
            throws IOException {
        long end = base == null ? 4096 : base.logOffset();
        int firstPhysical = 0;
        if (rotation != null && (base.equals(rotation.first()) || base.equals(rotation.second()))) {
            if (base.equals(rotation.first())) {
                requireRootCommit(suffix.get(firstPhysical++), rotation.firstId(), rotation.first());
            }
            requireRootCommit(suffix.get(firstPhysical++), rotation.secondId(), rotation.second());
            end = SegmentControlRotation.FIRST_RECORD;
        }
        for (int i = firstPhysical; i < suffix.size(); i++) {
            end += suffix.get(i).record().remaining();
            if (end > expected) {
                throw new IOException("Original Bookie journal records cross their captured boundary");
            }
        }
        if (end != expected) {
            throw new IOException("Original Bookie journal records do not reach their captured boundary");
        }
    }

    private static void requireRootCommit(SegmentControlCheckpoint.Operation row, UUID id,
            SegmentControlCheckpoint.Reference reference) throws IOException {
        var parsed = SegmentControlParser.parse(row.record(), BOOKIE, new Generation(1), row.sequence());
        if (parsed.type() != SegmentControlFormat.Type.BOOKIE_CHECKPOINT_COMMIT || !parsed.operationId().equals(id)
                || !SegmentControlCheckpoint.decodeReference(parsed.body()).equals(reference)) {
            throw new IOException("Original Bookie journal history omitted an exact rotation root commit");
        }
    }

    private static void putRecords(ByteBuffer encoded, List<? extends SegmentControlCheckpoint.ImageRecord> rows) {
        for (var row : rows) {
            var record = row.record();
            encoded.putLong(row.sequence()).putInt(row.status()).putInt(record.remaining()).put(record);
        }
    }

    private static List<SegmentControlCheckpoint.Operation> records(ByteBuffer buffer, int count, long after,
            long through, boolean consecutive) throws IOException {
        var records = new ArrayList<SegmentControlCheckpoint.Operation>(count);
        for (int i = 0; i < count; i++) {
            if (buffer.remaining() < 16) {
                throw new IOException("Truncated Bookie checkpoint history record prefix");
            }
            long sequence = buffer.getLong();
            int status = buffer.getInt();
            int length = buffer.getInt();
            if (sequence <= after || sequence > through || consecutive && sequence != after + 1
                    || status < 1 || status > 4 || length < 144 || length > 65536 || length > buffer.remaining()) {
                throw new IOException("Invalid Bookie checkpoint history record coordinates or size");
            }
            var record = buffer.slice(buffer.position(), length).asReadOnlyBuffer();
            SegmentControlParser.parse(record, BOOKIE, new Generation(1), sequence);
            records.add(new SegmentControlCheckpoint.Operation(sequence, status, record));
            buffer.position(buffer.position() + length);
            after = sequence;
        }
        return records;
    }
}
