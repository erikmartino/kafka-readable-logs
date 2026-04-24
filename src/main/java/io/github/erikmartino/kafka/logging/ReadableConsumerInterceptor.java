package io.github.erikmartino.kafka.logging;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * A Kafka {@link ConsumerInterceptor} that produces structured, human-readable
 * log messages with deep rebalance diagnostics.
 *
 * <h2>What it logs</h2>
 * <ul>
 *   <li><strong>Consumption:</strong> Periodic summaries of records consumed,
 *       including per-topic counts and processing rates. Not every poll is logged
 *       — only when a configurable interval has passed or the batch is unusually
 *       large/slow.</li>
 *   <li><strong>Commits:</strong> Offset commits with the topics and partitions
 *       committed.</li>
 *   <li><strong>State:</strong> Consumer state changes (startup, shutdown).</li>
 * </ul>
 *
 * <p>Rebalance logging is handled by {@link ReadableRebalanceListener}, which
 * should be used as the {@code ConsumerRebalanceListener}.</p>
 *
 * <h2>Configuration</h2>
 * <p>Add this interceptor to your consumer config:</p>
 * <pre>
 * props.put(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
 *     "io.github.erikmartino.kafka.logging.ReadableConsumerInterceptor");
 * </pre>
 *
 * <p>Optional configuration properties (prefix: {@code readable.log.}):</p>
 * <ul>
 *   <li>{@code readable.log.interval.ms} — Minimum interval between consumption
 *       log messages (default: 60000ms = 1 minute)</li>
 *   <li>{@code readable.log.batch.threshold} — Log immediately if a batch
 *       exceeds this size (default: 80% of max.poll.records)</li>
 * </ul>
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class ReadableConsumerInterceptor<K, V> implements ConsumerInterceptor<K, V> {

    private static final Logger log = LoggerFactory.getLogger(ReadableConsumerInterceptor.class);

    private String groupId;
    private String clientId;
    private ConsumerState state;
    private RebalanceDiagnostics diagnostics;

    private long logIntervalMs = 60_000;
    private int batchThreshold = -1; // set from max.poll.records
    private int maxPollRecords = 500;

    private Instant lastLogTime;
    private long recordsSinceLastLog;
    private long pollsSinceLastLog;
    private Instant batchStartTime;

    @Override
    public void configure(Map<String, ?> configs) {
        groupId = (String) configs.get(ConsumerConfig.GROUP_ID_CONFIG);
        clientId = (String) configs.get(ConsumerConfig.CLIENT_ID_CONFIG);

        if (groupId == null) groupId = "unknown";
        if (clientId == null) clientId = "unknown";

        state = ConsumerStateRegistry.getOrCreate(groupId, clientId);
        diagnostics = new RebalanceDiagnostics(groupId);

        // Read consumer config for diagnostics
        if (configs.containsKey(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG)) {
            int ms = Integer.parseInt(configs.get(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG).toString());
            diagnostics.setMaxPollInterval(Duration.ofMillis(ms));
        }
        if (configs.containsKey(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG)) {
            int ms = Integer.parseInt(configs.get(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG).toString());
            diagnostics.setSessionTimeout(Duration.ofMillis(ms));
        }
        if (configs.containsKey(ConsumerConfig.MAX_POLL_RECORDS_CONFIG)) {
            maxPollRecords = Integer.parseInt(configs.get(ConsumerConfig.MAX_POLL_RECORDS_CONFIG).toString());
            diagnostics.setMaxPollRecords(maxPollRecords);
        }
        if (configs.containsKey(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG)) {
            diagnostics.setGroupInstanceId(
                    (String) configs.get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG));
        }

        // Custom config
        if (configs.containsKey("readable.log.interval.ms")) {
            logIntervalMs = Long.parseLong(configs.get("readable.log.interval.ms").toString());
        }
        if (configs.containsKey("readable.log.batch.threshold")) {
            batchThreshold = Integer.parseInt(configs.get("readable.log.batch.threshold").toString());
        } else {
            batchThreshold = (int) (maxPollRecords * 0.8);
        }

        log.info("Kafka Readable Logs initialized: group={}, client={}, logInterval={}ms, "
                        + "batchThreshold={}, maxPollRecords={}",
                groupId, clientId, logIntervalMs, batchThreshold, maxPollRecords);
    }

    @Override
    public ConsumerRecords<K, V> onConsume(ConsumerRecords<K, V> records) {
        diagnostics.recordPoll();
        batchStartTime = Instant.now();

        int count = records.count();
        if (count == 0) return records;

        // Track per-partition offsets
        var endOffsets = records.partitions().stream()
                .collect(Collectors.toMap(
                        tp -> tp,
                        tp -> {
                            var partRecords = records.records(tp);
                            return partRecords.get(partRecords.size() - 1).offset();
                        }
                ));
        state.onRecordsConsumed(count, endOffsets);

        recordsSinceLastLog += count;
        pollsSinceLastLog++;

        // Decide whether to log
        boolean shouldLog = false;
        String logReason = null;

        if (lastLogTime == null) {
            shouldLog = true;
            logReason = "first batch";
        } else {
            long elapsed = Duration.between(lastLogTime, Instant.now()).toMillis();
            if (elapsed >= logIntervalMs) {
                shouldLog = true;
                logReason = "periodic";
            } else if (count >= batchThreshold) {
                shouldLog = true;
                logReason = "large batch (" + count + " >= " + batchThreshold + ")";
            }
        }

        if (shouldLog) {
            try {
                MDC.put("kafka.group", groupId);
                MDC.put("kafka.client", clientId);
                MDC.put("kafka.records", String.valueOf(recordsSinceLastLog));
                MDC.put("kafka.polls", String.valueOf(pollsSinceLastLog));

                var topicCounts = records.partitions().stream()
                        .collect(Collectors.groupingBy(
                                TopicPartition::topic,
                                Collectors.summingInt(tp -> records.records(tp).size())
                        ));

                var sb = new StringBuilder();
                sb.append("Consumed ").append(recordsSinceLastLog).append(" records in ")
                        .append(pollsSinceLastLog).append(" polls");
                if (logReason != null) sb.append(" (").append(logReason).append(")");
                sb.append(", topics: ");
                topicCounts.forEach((topic, c) -> sb.append(topic).append("=").append(c).append(" "));

                log.info(sb.toString().trim());
            } finally {
                MDC.remove("kafka.group");
                MDC.remove("kafka.client");
                MDC.remove("kafka.records");
                MDC.remove("kafka.polls");
            }

            lastLogTime = Instant.now();
            recordsSinceLastLog = 0;
            pollsSinceLastLog = 0;
        }

        return records;
    }

    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        if (offsets.isEmpty()) return;

        var committedOffsets = offsets.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
        state.onCommit(committedOffsets);

        // Record batch processing time if we have a batch start
        if (batchStartTime != null) {
            Duration processingTime = Duration.between(batchStartTime, Instant.now());
            diagnostics.recordBatchProcessed(
                    state.getTotalRecordsConsumed(), processingTime);
        }

        if (log.isDebugEnabled()) {
            var topicPartitions = offsets.keySet().stream()
                    .collect(Collectors.groupingBy(
                            TopicPartition::topic,
                            Collectors.mapping(tp -> String.valueOf(tp.partition()),
                                    Collectors.joining(","))
                    ));
            log.debug("Committed offsets: {}", topicPartitions);
        }
    }

    @Override
    public void close() {
        log.info("Consumer shutting down: {}", state.summary());
        log.info("Rebalance history:\n{}", diagnostics.causeHistorySummary());
        ConsumerStateRegistry.remove(groupId);
    }

    /**
     * Returns the diagnostics instance for use by the rebalance listener.
     */
    public RebalanceDiagnostics getDiagnostics() {
        return diagnostics;
    }

    /**
     * Returns the consumer state for use by the rebalance listener.
     */
    public ConsumerState getState() {
        return state;
    }
}
