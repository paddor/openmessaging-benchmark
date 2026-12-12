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

import java.util.List;

/** Driver configuration. Ozzy topics exist at broker startup; OMB topic i maps to topics[i]. */
public class OzzyConfig {
    /** One broker, or all three brokers of a disk-quorum deployment. */
    public List<Broker> brokers;

    /** Broker topics, in OMB topic index order. */
    public List<String> topics;

    /** APPEND payload packing: lz4 or raw. */
    public String compression = "lz4";

    /**
     * SDK clients per worker process. Each owns one SDK thread (batching, compression,
     * confirmations) and its OMQ I/O threads. Producers and consumers go round-robin over them.
     */
    public int clients = 1;

    /** Rust SDK owner threads per client; partition writers take them in turn. */
    public int ownerThreads = 1;

    /** Client reservations, per worker process and client. */
    public int partitions = 16;

    public int producers = 8;
    public int consumers = 8;
    public int readerQueueMessages = 32;

    /**
     * Producer batching per partition. The defaults match the Iggy driver files: 1 MiB batches,
     * five in flight. {@code batchRecords} bounds the records in one APPEND.
     */
    public int batchTargetBytes = 1_048_576;

    public int inflightAppends = 5;
    public int batchRecords = 2048;

    /**
     * Unconfirmed bytes one producer may hold across its partitions; {@code send} waits beyond
     * it. 6 MiB matches the Iggy driver files' {@code producerMaxPendingBytes}. 0 bounds each
     * partition only.
     */
    public long pendingBytes = 6_291_456;

    /** How long a new group member waits for its first partitions. */
    public long assignmentWaitMillis = 15_000;

    /** One broker's identity and endpoints, as in its deployment file. */
    public static class Broker {
        public String id;
        public String peer;
        public String dataPeer;
    }
}
