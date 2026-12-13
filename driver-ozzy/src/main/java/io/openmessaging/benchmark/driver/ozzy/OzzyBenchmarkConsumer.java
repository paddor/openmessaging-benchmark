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

import io.openmessaging.benchmark.driver.BenchmarkConsumer;
import io.openmessaging.benchmark.driver.ConsumerCallback;
import io.ozzy.GroupConsumer;
import io.ozzy.OzzyException;
import io.ozzy.Record;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One group member on its own thread: deliver, then acknowledge each record. */
final class OzzyBenchmarkConsumer implements BenchmarkConsumer {
    private static final Logger log = LoggerFactory.getLogger(OzzyBenchmarkConsumer.class);
    private final GroupConsumer consumer;
    private final ConsumerCallback callback;
    private final CountDownLatch assigned = new CountDownLatch(1);
    private final Thread thread;
    private volatile boolean closing;

    /**
     * Start delivery and wait until the member holds partitions, at most {@code waitMillis}. A new
     * group starts at the confirmed end when first assigned, so records sent before then are not
     * delivered; OMB's readiness probe must come after.
     */
    OzzyBenchmarkConsumer(GroupConsumer consumer, ConsumerCallback callback, long waitMillis)
            throws InterruptedException {
        this.consumer = consumer;
        this.callback = callback;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMillis);
        thread =
                Thread.ofPlatform()
                        .name("ozzy-consumer")
                        .daemon()
                        .start(() -> run(deadline));
        assigned.await(waitMillis, TimeUnit.MILLISECONDS);
    }

    private void run(long deadline) {
        try {
            // Membership changes apply while polling; a blocked next() would hide them here.
            while (!closing && System.nanoTime() < deadline) {
                consumer.tryNext().ifPresent(this::deliver);
                if (!consumer.partitions().isEmpty()) break;
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            if (consumer.partitions().isEmpty())
                log.warn("Group member has no partitions after the assignment wait");
            assigned.countDown();
            while (!closing) deliver(consumer.next());
        } catch (OzzyException error) {
            if (!closing) log.error("Ozzy group consumer failed", error);
        } finally {
            assigned.countDown();
        }
    }

    private void deliver(Record record) {
        // The SDK generates each message ID as a UUIDv7 at send: its top 48 bits are the
        // publish time in Unix milliseconds.
        long published = record.messageId().getMostSignificantBits() >>> 16;
        callback.messageReceived(record.body(), published);
        try {
            consumer.acknowledge(record);
        } catch (OzzyException moved) {
            // The partition moved to another member, which delivers it again.
        }
    }

    @Override
    public void close() throws InterruptedException {
        closing = true;
        thread.interrupt();
        thread.join();
        consumer.close();
    }
}
