# Ozzy driver

Runs the OpenMessaging Benchmark against [Ozzy](https://github.com/paddor/ozzy) through its Java
SDK (`io.github.paddor:ozzy-java`, platform classifier `linux-x86_64`).

## Requirements

* Linux x86-64, JDK 22 or newer (the SDK uses FFM) and Maven 3.8+.
* Broker `ozzy-broker` 0.15.0: `cargo install ozzy-broker --version 0.15.0 --locked`. The module
  depends on SDK 0.15.0 from Maven Central; keep broker and SDK on the same release.

## Topics

Ozzy brokers own their topics: the deployment file declares them, and brokers create them at
startup. `ozzy.yaml` lists them in `topics`, and the driver maps OMB topic `i` onto `topics[i]`.
Each one needs the workload's `partitionsPerTopic`. Each OMB subscription is an Ozzy consumer
group. Give every workload a fresh broker data directory.

A single-broker deployment for a workload with 12 topics of one partition:

```toml
[cluster]
mode = "single"

[topics.omb-0]
partitions = 1
# ... omb-1 to omb-11

[brokers.broker-0.endpoints]
peer = "tcp://127.0.0.1:7300"
data_peer = "tcp://127.0.0.1:7303"
reader_pub = "tcp://127.0.0.1:7301"
admin = "ipc://@omb-broker-0-admin"

[brokers.broker-0.devices.ssd]
root = "/data/ozzy/broker-0"
controller = "ssd"
```

`mode = "three"` with three brokers (each with a `follower_pub` endpoint) is disk quorum: a
record is confirmed once two of three copies are on stable storage. A single broker confirms
once its copy is.

## Running

1. Provision and start the broker:

   ```
   mkdir -p /data/ozzy/broker-0
   ozzy --config deployment.toml init --identity shared.identity
   for step in init-broker init-volumes format; do
     ozzy --config deployment.toml $step --broker broker-0 \
       --identity shared.identity --local-identity broker-0.identity
   done
   ozzy --config deployment.toml serve --broker broker-0 \
     --identity shared.identity --local-identity broker-0.identity --trusted-transport
   ```
2. Copy `ozzy.yaml`, set each broker `id` from `shared.identity`, its endpoints, and the
   `topics`. `producers`, `consumers`, and `partitions` reserve client capacity per worker;
   `ownerThreads` spreads one client's partition writers over several SDK threads.
   `pendingBytes` (6 MiB, like the Iggy driver's `producerMaxPendingBytes`) bounds each
   producer's unconfirmed bytes across its partitions; it needs ozzy-java with
   `Batching.pendingBytes`.
3. Build from the repository root and run a workload. `bin/benchmark` exits 0 also for a failed
   run, so check that the `publishLatency*` and `endToEndLatency*` series are not zero.

   ```
   mvn -DskipTests -Dspotless.check.skip=true -Dspotbugs.skip=true clean install
   JDK_JAVA_OPTIONS=--enable-native-access=ALL-UNNAMED \
     bin/benchmark --drivers driver-ozzy/ozzy.yaml workloads/iggy/omb-pp-12-50.yaml
   ```

## Payloads

The suite's randomized payloads are half random bytes and half zeros from a pool of 1000, which
a compressing producer shrinks far more than real data. A workload can set `payloadCorpusFile`
to a file (gzip when its name ends in `.gz`) that every producer worker cuts into
`messageSize`-byte payloads. Compare compressing systems on a corpus of real records.
