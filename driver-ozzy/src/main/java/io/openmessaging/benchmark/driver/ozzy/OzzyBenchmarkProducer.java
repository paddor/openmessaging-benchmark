/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.openmessaging.benchmark.driver.ozzy;

import io.openmessaging.benchmark.driver.BenchmarkProducer;
import io.ozzy.PendingRecord;
import io.ozzy.Producer;
import io.ozzy.SendOptions;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Completes each send once the broker confirms the record durable: locally on a single broker, on
 * two of three copies in disk quorum.
 */
final class OzzyBenchmarkProducer implements BenchmarkProducer {
    private final Producer producer;
    private byte[] scratch = new byte[0];

    OzzyBenchmarkProducer(Producer producer) {
        this.producer = producer;
    }

    @Override
    public synchronized CompletableFuture<Void> sendAsync(Optional<String> key, byte[] payload) {
        // Stamp a copy: OMB shares payload arrays between producers. `send` copies the
        // body before it returns, so the scratch array is free again afterwards.
        if (scratch.length != payload.length) scratch = new byte[payload.length];
        System.arraycopy(payload, 0, scratch, 0, payload.length);
        if (scratch.length >= Long.BYTES)
            ByteBuffer.wrap(scratch).putLong(0, System.currentTimeMillis());
        SendOptions options =
                key.map(k -> SendOptions.key(k.getBytes(StandardCharsets.UTF_8)))
                        .orElse(SendOptions.AUTOMATIC);
        try {
            // Blocks only while client admission is full, like a full Kafka buffer.
            PendingRecord pending = producer.send(scratch, options);
            return pending.confirmedAsync().thenApply(receipt -> null);
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    // Synchronized with sendAsync: OMB may close while a producer thread waits in send, and
    // a handle runs one operation at a time.
    @Override
    public synchronized void close() {
        producer.close();
    }
}
