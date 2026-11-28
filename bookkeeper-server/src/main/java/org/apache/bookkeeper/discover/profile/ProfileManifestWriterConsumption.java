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
package org.apache.bookkeeper.discover.profile;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.UUID;

/** One permanent consumption of a native READY's complete, prepared successor OPEN vector. */
public record ProfileManifestWriterConsumption(long readyBirth, String readyDigest, UUID attempt,
        String openVectorDigest) {
    private static final int MAGIC = 0x55574d43; // UWMC
    private static final int VERSION = 1;
    private static final int BYTES = 96;
    private static final HexFormat HEX = HexFormat.of();

    public ProfileManifestWriterConsumption {
        if (readyBirth <= 0 || !readyDigest.matches("[0-9a-f]{64}") || !openVectorDigest.matches("[0-9a-f]{64}")
                || attempt.version() != 4 || attempt.variant() != 2) {
            throw new IllegalArgumentException("Invalid manifest writer consumption identity");
        }
    }

    public record Receipt(ProfileManifestWriterConsumption record, long birth) { }

    public byte[] encode() {
        return ByteBuffer.allocate(BYTES).putInt(MAGIC).putInt(VERSION).putLong(readyBirth)
                .put(HEX.parseHex(readyDigest)).putLong(attempt.getMostSignificantBits())
                .putLong(attempt.getLeastSignificantBits()).put(HEX.parseHex(openVectorDigest)).array();
    }

    public static ProfileManifestWriterConsumption decode(byte[] bytes) {
        if (bytes.length != BYTES) {
            throw new IllegalArgumentException("Invalid manifest writer consumption length");
        }
        ByteBuffer input = ByteBuffer.wrap(bytes);
        if (input.getInt() != MAGIC || input.getInt() != VERSION) {
            throw new IllegalArgumentException("Unsupported manifest writer consumption format");
        }
        long birth = input.getLong();
        byte[] ready = new byte[32];
        input.get(ready);
        UUID attempt = new UUID(input.getLong(), input.getLong());
        byte[] opens = new byte[32];
        input.get(opens);
        return new ProfileManifestWriterConsumption(birth, HEX.formatHex(ready), attempt, HEX.formatHex(opens));
    }

    boolean matches(ProfileManifestClosedReady.Receipt ready) {
        return readyBirth == ready.birth() && readyDigest.equals(ready.digest());
    }
}
