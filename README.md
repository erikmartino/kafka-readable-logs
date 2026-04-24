# kafka-readable-logs

A lightweight Kafka consumer interceptor library that replaces cryptic Kafka client log messages with structured, human-readable diagnostics — including deep root-cause analysis for rebalances.

## The problem

Kafka consumer logs are verbose and hard to interpret:

```
[Consumer clientId=vectorTransactionConsumer-0, groupId=prod.3re.watcher-ingest.watcher-ingest-prod-0-transaction-BITCOIN_MAINNET-e0a0c1p0t0] (Re-)joining group
[Consumer clientId=vectorTransactionConsumer-0, groupId=prod.3re.watcher-ingest.watcher-ingest-prod-0-transaction-BITCOIN_MAINNET-e0a0c1p0t0] Discovered group coordinator warpstream-cluster-b7d4fc444-nb6qc.warpstream.eu-central-1-plat-prod-1.platform-prod.e.chainalysis.com:9092 (id: 1571410117 rack: null isFenced: false)
```

When a rebalance happens, you get a wall of interleaved log lines across dozens of consumer groups with no explanation of *why*.

## What this library does

Drop-in interceptor that produces logs like this:

```
=== REBALANCE EVENT ===
  Group: prod.3re.watcher-ingest.watcher-ingest-prod-0
  Cause: COORDINATOR_CHANGED — The group coordinator broker changed — all consumers must rejoin
  Generation: 42
  Members: 2 -> 2
  Time since last rebalance: 3h22m

  Partition changes:
    Revoked (6): bitcoin.mainnet.id-clustering.G1.E0[0,1,2,3,4,5]
    Assigned (6): bitcoin.mainnet.id-clustering.G1.E0[0,1,2,3,4,5]
    Resulting (6): bitcoin.mainnet.id-clustering.G1.E0[0,1,2,3,4,5]

  --- Diagnosis ---
  GROUP COORDINATOR CHANGED — all consumers must rejoin

    What changed:
      Old coordinator: node 1571410117 (warpstream-cluster-b7d4fc444-nb6qc...)
      New coordinator: node 1571410118 (warpstream-cluster-b7d4fc444-x9k2m...)

    Why this causes a rebalance:
      The group coordinator manages this consumer group's membership, heartbeats,
      and offset commits. When it changes, all consumers must rejoin from scratch.

    Why the coordinator might have changed:
      1. The old coordinator broker was restarted or crashed
      2. The __consumer_offsets partition leadership moved
      3. The old coordinator became overloaded and was fenced
      4. WarpStream agent restart: an agent pod was rescheduled

    Network error observed before coordinator change:
      DisconnectException: Connection to node 1571410117 was disconnected

  --- Reference ---
  Suggested actions:
    1. Check broker/agent logs around the time of the rebalance
    2. Check Kubernetes events: kubectl get events --sort-by=.lastTimestamp
    3. If using WarpStream: check agent health in WarpStream console
=== END REBALANCE ===
```

For poll timeouts, it traces the full chain:

```
CONSUMER KICKED OUT: Exceeded max.poll.interval.ms

  Timeline:
    Last poll() call: 5m32s ago
    max.poll.interval.ms: 300000ms (5m0s)
    Exceeded by: 32.0s

  Last batch processing:
    Records in batch: 500 (max.poll.records=500)
    Processing time: 5m28s
    Per-record time: 656ms
    Projected time at max batch: 5m28s > max.poll.interval.ms!

  ROOT CAUSE: Record processing is too slow for the current configuration.
  At 656ms/record with max.poll.records=500, a full batch would take
  5m28s which exceeds the 5m0s poll interval.

  Pattern: This is poll timeout #4 for this consumer group.
  SYSTEMIC ISSUE: Repeated poll timeouts indicate the consumer
  consistently cannot keep up with the processing load.
```

## Components

| Class | Description |
|---|---|
| `ReadableConsumerInterceptor` | `ConsumerInterceptor` — add to your consumer config for consumption/commit logging |
| `ReadableRebalanceListener` | `ConsumerRebalanceListener` — produces rebalance diagnostics |
| `RebalanceDiagnostics` | Tracks signals and infers root causes for rebalances |
| `RebalanceCause` | Enum with causal chains: broker perspective, consumer perspective, likely root causes, suggested actions |
| `ConsumerState` | Tracks per-consumer runtime state (partitions, lag, counts) |
| `ConsumerStateRegistry` | Global registry for all consumers — useful for health endpoints |

## Usage

### Plain Kafka consumer

```java
var props = new Properties();
props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group");
props.put(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
    "io.github.erikmartino.kafka.logging.ReadableConsumerInterceptor");

var consumer = new KafkaConsumer<>(props);

var diagnostics = new RebalanceDiagnostics("my-group");
diagnostics.setMaxPollInterval(Duration.ofMinutes(5));
diagnostics.setSessionTimeout(Duration.ofSeconds(45));

consumer.subscribe(List.of("my-topic"),
    new ReadableRebalanceListener(diagnostics));
```

### Spring Kafka

```java
@Bean
public ConsumerFactory<String, String> consumerFactory() {
    var props = new HashMap<String, Object>();
    props.put(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
        "io.github.erikmartino.kafka.logging.ReadableConsumerInterceptor");
    // ... other config
    return new DefaultKafkaConsumerFactory<>(props);
}
```

### Configuration

Optional properties (set in consumer config):

| Property | Default | Description |
|---|---|---|
| `readable.log.interval.ms` | `60000` | Minimum interval between consumption log messages |
| `readable.log.batch.threshold` | 80% of `max.poll.records` | Log immediately if batch exceeds this size |

## Building

```bash
./gradlew build
```

## License

Apache License 2.0
