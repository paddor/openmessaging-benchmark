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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.openmessaging.benchmark.driver.BenchmarkConsumer;
import io.openmessaging.benchmark.driver.BenchmarkDriver;
import io.openmessaging.benchmark.driver.BenchmarkProducer;
import io.openmessaging.benchmark.driver.ConsumerCallback;
import io.ozzy.BrokerAddress;
import io.ozzy.Client;
import io.ozzy.ClientConfig;
import io.ozzy.GroupOptions;
import io.ozzy.Producer;
import io.ozzy.ReaderOptions;
import java.io.File;
import java.io.IOException;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.bookkeeper.stats.StatsLogger;

/**
 * OMB driver for Ozzy. Brokers own topics, so `createTopic` maps OMB topic i onto the configured
 * topic i and checks its partition count. Each OMB subscription is an Ozzy consumer group.
 */
public class OzzyBenchmarkDriver implements BenchmarkDriver {
    // OMB names topics "<prefix>-<7-digit index>-<random>" on every worker. The
    // random part is base64url and may contain "-", so match from the start.
    private static final Pattern INDEX = Pattern.compile("^ozzy-(\\d{7})-");
    private static final ObjectMapper MAPPER =
            new ObjectMapper(new YAMLFactory())
                    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private OzzyConfig config;
    // One SDK thread per client: producers and consumers go round-robin over them.
    private Client[] clients;
    private final AtomicInteger next = new AtomicInteger();
    // Joins block until assignment; keep them off the threads that complete SDK futures.
    private final ExecutorService joins =
            Executors.newCachedThreadPool(
                    work -> Thread.ofPlatform().name("ozzy-join").daemon().unstarted(work));

    @Override
    public void initialize(File configurationFile, StatsLogger statsLogger) throws IOException {
        config = MAPPER.readValue(configurationFile, OzzyConfig.class);
        var brokers =
                config.brokers.stream()
                        .map(b -> new BrokerAddress(UUID.fromString(b.id), b.peer, b.dataPeer))
                        .toList();
        var clientConfig =
                new ClientConfig(brokers)
                        .withCompression(
                                ClientConfig.Compression.valueOf(
                                        config.compression.toUpperCase(Locale.ROOT)))
                        .withCapacity(
                                new ClientConfig.Capacity(
                                        config.partitions,
                                        config.producers,
                                        config.consumers,
                                        config.readerQueueMessages))
                        .withLimits(
                                new ClientConfig.Limits(
                                        1_048_576,
                                        65536,
                                        config.batchRecords,
                                        config.batchRecords,
                                        2048,
                                        2048))
                        .withBatching(
                                new ClientConfig.Batching(
                                        config.batchTargetBytes,
                                        config.inflightAppends,
                                        config.pendingBytes))
                        .withOwnerThreads(config.ownerThreads);
        clients = new Client[Math.max(1, config.clients)];
        for (int i = 0; i < clients.length; i++) clients[i] = Client.connect(clientConfig);
    }

    private Client pick() {
        return clients[Math.floorMod(next.getAndIncrement(), clients.length)];
    }

    @Override
    public String getTopicNamePrefix() {
        return "ozzy";
    }

    private String topic(String name) {
        Matcher match = INDEX.matcher(name);
        if (!match.find()) throw new IllegalArgumentException("unexpected OMB topic name " + name);
        int index = Integer.parseInt(match.group(1));
        if (index >= config.topics.size())
            throw new IllegalArgumentException(
                    "workload needs topic "
                            + index
                            + "; the driver configures "
                            + config.topics.size());
        return config.topics.get(index);
    }

    @Override
    public CompletableFuture<Void> createTopic(String name, int partitions) {
        return CompletableFuture.runAsync(
                () -> {
                    String topic = topic(name);
                    try (Producer probe = open(() -> clients[0].producerAsync(topic)).join()) {
                        if (probe.partitionCount() != partitions)
                            throw new IllegalStateException(
                                    topic
                                            + " has "
                                            + probe.partitionCount()
                                            + " partitions; the workload needs "
                                            + partitions);
                    }
                },
                joins);
    }

    @Override
    public CompletableFuture<BenchmarkProducer> createProducer(String name) {
        Client client = pick();
        return open(() -> client.producerAsync(topic(name))).thenApply(OzzyBenchmarkProducer::new);
    }

    @Override
    public CompletableFuture<BenchmarkConsumer> createConsumer(
            String name, String subscription, ConsumerCallback callback) {
        String topic = topic(name);
        Client client = pick();
        return CompletableFuture.supplyAsync(
                () -> {
                    // OMB reuses broker topics across runs and names a new subscription per
                    // run: start at the end, like Kafka's latest reset on a fresh topic.
                    var options = new GroupOptions(UUID.randomUUID(), ReaderOptions.Start.LATEST);
                    var member =
                            open(() -> client.groupConsumerAsync(topic, subscription, options))
                                    .join();
                    try {
                        return new OzzyBenchmarkConsumer(
                                member, callback, config.assignmentWaitMillis);
                    } catch (InterruptedException interrupted) {
                        member.close();
                        Thread.currentThread().interrupt();
                        throw new CompletionException(interrupted);
                    }
                },
                joins);
    }

    // A client open leases the client during its native call; overlapping opens from OMB
    // threads would raise BusyException, so starts take turns. Waits run outside the lock.
    private synchronized <T> CompletableFuture<T> open(Supplier<CompletableFuture<T>> start) {
        return start.get();
    }

    @Override
    public void close() {
        joins.shutdownNow();
        if (clients != null) for (Client client : clients) if (client != null) client.close();
    }
}
